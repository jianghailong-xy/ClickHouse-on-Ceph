#!/usr/bin/env bash
# Tags: no-ordinary-database, no-fasttest, no-parallel
# no-fasttest: needs Keeper.
# no-parallel: drops the server's own SharedCatalogMergeTree table and checks `system.scmt_gc` with no tables remaining.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

for _ in $(seq 1 1200); do
    $CLICKHOUSE_CLIENT --send_logs_level=fatal -q "SYSTEM SCMT GC" > /dev/null 2>&1 && break
    sleep 0.1
done

disk_name="${CLICKHOUSE_TEST_UNIQUE_NAME}_gc_last_drop"
disk_path="${CLICKHOUSE_DISKS_FILES%/}/${CLICKHOUSE_TEST_UNIQUE_NAME}_gc_last_drop_blobs/"
disk_definition="disk = disk(name = '${disk_name}', type = 'object_storage', object_storage_type = 'local_blob_storage', metadata_type = 'local', path = '${disk_path}')"
rm -rf "$disk_path"

$CLICKHOUSE_CLIENT -q "
    DROP TABLE IF EXISTS scmt_last_drop SYNC;
    CREATE TABLE scmt_last_drop (k UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k SETTINGS ${disk_definition};
    INSERT INTO scmt_last_drop SELECT number FROM numbers(10);
"

uuid=$($CLICKHOUSE_CLIENT -q "SELECT uuid FROM system.tables WHERE database = currentDatabase() AND name = 'scmt_last_drop'")
table_root="/clickhouse/scmt/tables/${uuid}"

$CLICKHOUSE_CLIENT -q "DROP TABLE scmt_last_drop SYNC"

# `CatalogNode` stays alive on a GC-leader-eligible server after its last table is dropped.
$CLICKHOUSE_CLIENT -q "SELECT eligible, is_leader FROM system.scmt_gc"

# `SYSTEM SCMT GC` purges the dropped catalog and its objects once `drop_delay_sec` has elapsed.
for _ in $(seq 1 300); do
    $CLICKHOUSE_CLIENT --send_logs_level=fatal -q "SYSTEM SCMT GC"
    left=$($CLICKHOUSE_CLIENT -q "SELECT count() FROM system.zookeeper WHERE path = '/clickhouse/scmt/tables' AND name = '${uuid}'")
    [ "$left" == "0" ] && break
    sleep 0.2
done
$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.zookeeper WHERE path = '/clickhouse/scmt/tables' AND name = '${uuid}'"
find "$disk_path" -type f ! -path '*/scmt/meta/gc_state*' ! -path '*/scmt/meta/tombstones*' ! -path '*/scmt/meta/orphans*' | wc -l

# `clickhouse-local` does not start a catalog node or become GC-leader-eligible.
$CLICKHOUSE_LOCAL -q "SELECT count() FROM system.scmt_gc"

rm -rf "$disk_path"
