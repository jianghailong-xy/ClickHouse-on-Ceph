#!/usr/bin/env bash
# Tags: no-ordinary-database, no-replicated-database, no-fasttest, no-parallel
# no-ordinary-database, no-replicated-database: `UNDROP TABLE` needs an `Atomic` database.
# no-fasttest: needs Keeper.
# no-parallel: a GC round acts on the catalogs of all tables of the server, and the test arms server-global failpoints.
#
# P1.17: `UNDROP TABLE` and the purge of tables whose log is truncated (design sections 5.8, 5.12; protocol section 11.4). The log
# no longer names the parts, so the purge takes them from the final snapshot, which it publishes before it deletes the last
# entries. A purge that stops at any step is resumed, and leaves no blobset, no object of a part and no object of a snapshot.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

disk_name="${CLICKHOUSE_TEST_UNIQUE_NAME}_purge"
disk_path="${CLICKHOUSE_DISKS_FILES%/}/${CLICKHOUSE_TEST_UNIQUE_NAME}_purge_blobs/"
disk_definition="disk = disk(name = '${disk_name}', type = 'object_storage', object_storage_type = 'local_blob_storage', metadata_type = 'local', path = '${disk_path}')"
rm -rf "$disk_path"

failpoints="scmt_table_purge_after_log_removed scmt_table_purge_before_snapshots_removed scmt_snapshot_between_write_and_publish
    scmt_m_snapshot_publish_before scmt_m_snapshot_publish_after scmt_m_log_delete_before scmt_m_log_delete_after"

cleanup()
{
    for failpoint in scmt_gc_snapshot_every_commit $failpoints; do
        $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT ${failpoint}" >/dev/null 2>&1 || true
    done
    for i in 1 2 3; do $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS scmt_purge_$i" >/dev/null 2>&1 || true; done
}
trap cleanup EXIT

# The local drop stays in the queue of dropped tables, so that `UNDROP` finds it.
SETTINGS="--async_insert=0 --max_insert_threads=1 --optimize_on_insert=0 --insert_keeper_fault_injection_probability=0 --scmt_keeper_fault_injection_probability=0 --mutations_sync=1 --optimize_throw_if_noop=0 --database_atomic_wait_for_drop_and_detach_synchronously=0"

function q()
{
    $CLICKHOUSE_CLIENT $SETTINGS -q "$1"
}

# Rounds until the query `$1` returns `$2`.
function gc_until()
{
    local result=""
    for _ in $(seq 1 300); do
        $CLICKHOUSE_CLIENT --send_logs_level=fatal -q "SYSTEM SCMT GC" > /dev/null 2>&1
        result=$(q "$1")
        [ "$result" == "$2" ] && break
        sleep 0.1
    done
    echo "$result"
}

for i in 1 2 3; do
    q "DROP TABLE IF EXISTS scmt_purge_$i SYNC"
    q "CREATE TABLE scmt_purge_$i (k UInt64, p UInt8, v UInt64) ENGINE = SharedCatalogMergeTree PARTITION BY p ORDER BY k
        SETTINGS ${disk_definition}, merges_executor = 'local', max_bytes_to_merge_at_max_space_in_pool = 1" || exit 1
    q "INSERT INTO scmt_purge_$i SELECT number, number % 3, 0 FROM numbers(30)"
    q "INSERT INTO scmt_purge_$i SELECT number, number % 3, 0 FROM numbers(30, 30)"
done
uuids=$(q "SELECT groupArray(toString(uuid)) FROM system.tables WHERE database = currentDatabase() AND name LIKE 'scmt_purge_%'")

echo "-- the first two tables are truncated, the third has no snapshot"
q "SYSTEM ENABLE FAILPOINT scmt_gc_snapshot_every_commit"
q "DETACH TABLE scmt_purge_3 SYNC"
gc_until "SELECT countIf(snapshot_position = applied_position AND truncated_below = applied_position) FROM system.scmt_catalog WHERE database = currentDatabase()" 2
q "SYSTEM DISABLE FAILPOINT scmt_gc_snapshot_every_commit"
q "ATTACH TABLE scmt_purge_3"
for i in 1 2 3; do
    q "OPTIMIZE TABLE scmt_purge_$i PARTITION 0 FINAL"
    q "ALTER TABLE scmt_purge_$i DETACH PARTITION 1"
    q "ALTER TABLE scmt_purge_$i DROP PARTITION 2"
    q "INSERT INTO scmt_purge_$i SELECT number, 3, 0 FROM numbers(10)"
done

echo "-- UNDROP of a truncated table"
q "DROP TABLE scmt_purge_1"
q "UNDROP TABLE scmt_purge_1"
q "SELECT p, count(), sum(k) FROM scmt_purge_1 GROUP BY p ORDER BY p"
q "ALTER TABLE scmt_purge_1 ATTACH PARTITION 1"
q "SELECT p, count(), sum(k) FROM scmt_purge_1 GROUP BY p ORDER BY p"

echo "-- purge, which stops once at each step"
for failpoint in $failpoints; do q "SYSTEM ENABLE FAILPOINT ${failpoint}"; done
for i in 1 2 3; do q "DROP TABLE scmt_purge_$i"; done
echo "catalogs left: $(gc_until "SELECT count() FROM system.zookeeper WHERE path = '/clickhouse/scmt/tables' AND has(${uuids}, name)" 0)"
q "SELECT count() FROM system.fail_points WHERE enabled AND name IN ('${failpoints//[[:space:]]/\', \'}')"
echo "blobsets left: $(gc_until "SELECT count() FROM system.scmt_blobsets WHERE has(${uuids}, toString(\`table\`))" 0)"
# The local metadata of the dropped tables is not an object, and GC keeps its state and the records of what it deleted.
echo "objects left: $(find "$disk_path" -type f ! -path "*/scmt/meta/gc_state/*" ! -path "*/scmt/meta/tombstones/*" ! -path "*/scmt/meta/orphans/*" | wc -l)"
rm -rf "$disk_path"
