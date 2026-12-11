#!/bin/bash
# Offline, disposable MySQL integration. Build completes before containers start.
set -euo pipefail
cd "$(dirname "$0")/.."
python3 scripts/run-limited.py --mb 1024 -- cargo test --locked --offline --no-default-features --test rust_mysql --no-run
test_work_dir=$(mktemp -d /tmp/binlog-explorer-rust-mysql-XXXXXX)
chmod 0777 "$test_work_dir"
test_container=""
cleanup() { if [ -n "$test_container" ]; then docker stop --time 10 "$test_container" >/dev/null; fi; }
trap cleanup EXIT
if [ "$#" -eq 0 ]; then set -- 8.0 5.7; fi
for test_mysql_version in "$@"; do
    test_stage_dir="$test_work_dir/$test_mysql_version"
    mkdir -m 0777 "$test_stage_dir"
    test_container="bex-rust-$$-${test_mysql_version//./-}"
    docker run --pull=never --detach --rm --name "$test_container" --network none --memory=512m --memory-swap=768m --cpus=1 \
        --mount "type=bind,src=$test_stage_dir,dst=/stage2" -e MYSQL_ALLOW_EMPTY_PASSWORD=yes \
        "mysql:$test_mysql_version" --socket=/stage2/mysql.sock --skip-networking --server-id=1 --log-bin=/stage2/binlog --binlog-format=ROW --binlog-row-image=FULL >/dev/null
    test_ready=false
    for test_attempt in $(seq 1 120); do
        # The image starts a temporary init server first. Wait for PID 1 to
        # become the final mysqld before accepting a successful socket ping.
        if docker exec "$test_container" /bin/sh -c 'test "$(cat /proc/1/comm)" = mysqld' >/dev/null 2>&1 && \
           docker exec "$test_container" mysqladmin --socket=/stage2/mysql.sock -uroot ping >/dev/null 2>&1; then test_ready=true; break; fi
        sleep 1
    done
    if [ "$test_ready" != true ]; then docker logs "$test_container"; exit 1; fi
    printf 'Rust integration on MySQL %s\n' "$test_mysql_version"
    BEX_MYSQL_SOCKET="$test_stage_dir/mysql.sock" BEX_TEST_CONTAINER="$test_container" \
        python3 scripts/run-limited.py -- cargo test --locked --offline --no-default-features --test rust_mysql -- --test-threads=1
    docker stop --time 10 "$test_container" >/dev/null
    test_container=""
done
printf 'Disposable fixture artifacts: %s\n' "$test_work_dir"
