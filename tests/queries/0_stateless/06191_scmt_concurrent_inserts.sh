#!/usr/bin/env bash
# Tags: no-ordinary-database, no-fasttest
# no-fasttest: needs Keeper and the `local_disk_2` object storage disk of the full test configuration.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -e

$CLICKHOUSE_CLIENT -q "
    DROP TABLE IF EXISTS scmt_concurrent_inserts;
    CREATE TABLE scmt_concurrent_inserts (k UInt64) ENGINE = SharedCatalogMergeTree
    ORDER BY k SETTINGS disk = 'local_disk_2';
"

# All inserts use the same partition and the same provisional block number.
pids=()
for k in $(seq 1 20); do
    $CLICKHOUSE_CLIENT --async_insert=0 -q "INSERT INTO scmt_concurrent_inserts VALUES ($k)" &
    pids+=("$!")
done

succeeded=0
for pid in "${pids[@]}"; do
    if wait "$pid"; then
        succeeded=$((succeeded + 1))
    fi
done

echo "Successful inserts: $succeeded"
$CLICKHOUSE_CLIENT -q "
    SELECT count(), uniqExact(k), min(k), max(k) FROM scmt_concurrent_inserts;
    DROP TABLE scmt_concurrent_inserts;
"

