#!/bin/bash
set -euo pipefail
test_dir=$(mktemp -d /stage2/mysql-test-XXXXXX)
chmod 0777 "$test_dir"
export MYSQL_ALLOW_EMPTY_PASSWORD=yes
docker-entrypoint.sh mysqld --server-id=123 --skip-networking --socket="$test_dir/mysql.sock" --log-bin="$test_dir/mysql-bin" --binlog-format=ROW --binlog-row-image=FULL --innodb-buffer-pool-size=32M --key-buffer-size=4M --performance-schema=OFF --max-connections=20 --tmp-table-size=8M --max-heap-table-size=8M > "$test_dir/mysql.log" 2>&1 &
test_server_pid=$!
trap 'kill "$test_server_pid" 2>/dev/null || true; wait "$test_server_pid" 2>/dev/null || true' EXIT
test_ready=0
for ((test_attempt=0; test_attempt<60; test_attempt++)); do
    if grep -q 'MySQL init process done' "$test_dir/mysql.log" && mysqladmin --protocol=socket --socket="$test_dir/mysql.sock" -uroot ping --silent >/dev/null 2>&1; then
        test_ready=1
        break
    fi
    if ! kill -0 "$test_server_pid" 2>/dev/null; then
        tail -n 30 "$test_dir/mysql.log"
        exit 1
    fi
    sleep 1
done
if [ "$test_ready" != 1 ]; then
    tail -n 30 "$test_dir/mysql.log"
    exit 1
fi
export BINLOG_EXPLORER_TEST_DSN="root@unix($test_dir/mysql.sock)/?timeout=5s&readTimeout=10s&writeTimeout=10s"
export BINLOG_EXPLORER_TEST_BINLOG_DIR="$test_dir"
export GOMAXPROCS=1 GOMEMLIMIT=96MiB GOGC=30
/stage2/sqlgen.test -test.run '^TestMySQLBinlogReplayAndUndoExactValues$' -test.v -test.timeout 45s
