#!/usr/bin/env python3
"""Run a build/test with a process-group RSS budget; no third-party modules."""
import argparse
import os
from pathlib import Path
import signal
import resource
import subprocess
import sys
import time

parser = argparse.ArgumentParser()
parser.add_argument("--mb", type=int, default=512)
parser.add_argument("command", nargs=argparse.REMAINDER)
args = parser.parse_args()
command = args.command[1:] if args.command[:1] == ["--"] else args.command
if not command or args.mb < 1:
    parser.error("a positive budget and command are required")
try:
    process = subprocess.Popen(command, start_new_session=True)
except OSError as error:
    parser.error(str(error))
peak = 0
limited = False
try:
    while process.poll() is None:
        rss = 0
        for entry in Path("/proc").iterdir():
            if not entry.name.isdecimal():
                continue
            try:
                fields = (entry / "stat").read_text().rsplit(")", 1)[1].split()
                if int(fields[2]) == process.pid:
                    rss += int((entry / "statm").read_text().split()[1]) * os.sysconf("SC_PAGE_SIZE")
            except (OSError, ValueError, IndexError):
                continue
        peak = max(peak, rss)
        if rss > args.mb * 1024 * 1024:
            limited = True
            os.killpg(process.pid, signal.SIGTERM)
            try:
                process.wait(timeout=3)
            except subprocess.TimeoutExpired:
                os.killpg(process.pid, signal.SIGKILL)
            break
        time.sleep(0.05)
except KeyboardInterrupt:
    os.killpg(process.pid, signal.SIGINT)
finally:
    status = process.wait()
    print(f"Peak process-group RSS: {peak / 1024 / 1024:.1f} MiB; budget: {args.mb} MiB", file=sys.stderr)
usage = resource.getrusage(resource.RUSAGE_CHILDREN)
print(f"Child CPU: user {usage.ru_utime:.3f}s; system {usage.ru_stime:.3f}s", file=sys.stderr)
if limited:
    print("Stopped: RSS budget exceeded", file=sys.stderr)
    sys.exit(125)
sys.exit(status if status >= 0 else 128 - status)
