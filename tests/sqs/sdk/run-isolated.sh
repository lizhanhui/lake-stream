#!/usr/bin/env bash
# Run from the repository root on Linux. Only enter the disposable DB's network
# namespace, so test binaries and SDK dependencies still come from the host.
set -euo pipefail
cargo build --locked -p partition-manager
cargo test --locked --features fault-injection --test sqs_interop

export MYSQL_HOST=127.0.0.1 MYSQL_PORT=3306 MYSQL_DATABASE=lake_unified_test MYSQL_USER=lake_test
export MYSQL_PASSWORD
MYSQL_PASSWORD=$(openssl rand -hex 32)
db=$(docker run --rm -d --network none --tmpfs /var/lib/mysql -e MYSQL_RANDOM_ROOT_PASSWORD=yes \
    -e MYSQL_DATABASE -e MYSQL_USER -e MYSQL_PASSWORD mysql:8.4 --socket="/var/run/mysqld/lake-$(openssl rand -hex 12).sock")
trap 'docker stop "$db" >/dev/null' EXIT
pid=$(docker inspect --format '{{.State.Pid}}' "$db")
for _ in {1..60}; do
    if docker exec "$db" sh -c 'MYSQL_PWD="$MYSQL_PASSWORD" mysql -h127.0.0.1 -u"$MYSQL_USER" "$MYSQL_DATABASE" -e "SELECT 1"' >/dev/null 2>&1; then
        nsenter -t "$pid" -n cargo test --offline --locked --features fault-injection --test sqs_interop -- --ignored --nocapture --test-threads=1 "$@"
        exit 0
    fi
    sleep 1
done
echo 'Disposable database did not become ready' >&2
exit 1
