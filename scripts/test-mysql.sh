#!/bin/bash
# Optional integration suite using cached MySQL images and disposable containers.
set -euo pipefail
test_repo_dir=$(cd "$(dirname "$0")/.." && pwd)
test_work_dir=$(mktemp -d /tmp/binlog-explorer-mysql-XXXXXX)
chmod 0777 "$test_work_dir"
printf 'MySQL fixture logs: %s\n' "$test_work_dir"
cd "$test_repo_dir"
GOMAXPROCS=1 GOMEMLIMIT=96MiB GOGC=30 CGO_ENABLED=0 go test -vet=off -p 1 -c ./tests/sqlgen -o "$test_work_dir/sqlgen.test"
cp scripts/mysql-fixture.sh "$test_work_dir/run-mysql-tests.sh"
if [ "$#" -eq 0 ]; then set -- 8.0 5.7; fi
for test_mysql_version in "$@"; do
    # --pull=never avoids an implicit dependency download. Fixtures have no network
    # or published ports, and bind only the temporary test directory.
    docker run --pull=never --rm --network none --memory=512m --memory-swap=768m --cpus=1 --entrypoint /bin/bash \
        --mount "type=bind,src=$test_work_dir,dst=/stage2" \
        "mysql:$test_mysql_version" /stage2/run-mysql-tests.sh
done
