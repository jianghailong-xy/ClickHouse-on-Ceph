#!/usr/bin/env bash
# Tags: no-ordinary-database, no-fasttest, no-parallel
# no-ordinary-database: `SharedCatalogMergeTree` requires a table UUID.
# no-fasttest: needs Keeper.
# no-parallel: arms the server-global failpoint `scmt_merge_executor_idle`.
#
# P5.5: what `BACKUP` of a `SharedCatalogMergeTree` table refuses, because the data in the backup would not be the data of the
# table (protocol section 9.2), and what works instead.
#  - Lightweight updates that are not applied: their patch parts are never backed up (I-PATCH).
#  - Parts that an `ALTER` has not converted to the new definition yet.

# `BACKUP` to a disk of the type `local_blob_storage` warns that `fsync_backup_files` has no effect on it.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=error
CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

disk_name="${CLICKHOUSE_TEST_UNIQUE_NAME}_scmt"
disk_path="${CLICKHOUSE_DISKS_FILES%/}/${CLICKHOUSE_TEST_UNIQUE_NAME}_scmt_blobs/"
disk_definition="disk = disk(name = '${disk_name}', type = 'object_storage', object_storage_type = 'local_blob_storage', metadata_type = 'local', path = '${disk_path}')"
rm -rf "$disk_path"

cleanup()
{
    $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT scmt_merge_executor_idle" >/dev/null 2>&1 || true
    for table in t t2 restored; do
        $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS ${table} SYNC" >/dev/null 2>&1 || true
    done
    rm -rf "$disk_path" "${CLICKHOUSE_DISKS_FILES%/}/backups_local_blob_storage/${CLICKHOUSE_TEST_UNIQUE_NAME}"_*
}
trap cleanup EXIT

SETTINGS="--async_insert=0 --max_insert_threads=1 --insert_keeper_fault_injection_probability=0 --scmt_keeper_fault_injection_probability=0 --enable_lightweight_update=1"

function q()
{
    $CLICKHOUSE_CLIENT $SETTINGS -q "$1"
}

attempt=0
# Prints the status of the backup, or the error with the given text.
function backup() # what, error, settings
{
    attempt=$((attempt + 1))
    q "BACKUP $1 TO Disk('backups_local_blob_storage', '${CLICKHOUSE_TEST_UNIQUE_NAME}_${attempt}') ${3:-}" 2>&1 | grep -o -m1 -E "BACKUP_CREATED|${2:-no error is expected}" || echo "FAIL: another error"
}

q "CREATE TABLE t (k UInt64, p UInt8, v UInt64) ENGINE = SharedCatalogMergeTree PARTITION BY p ORDER BY k
   SETTINGS ${disk_definition}, enable_block_number_column = 1, enable_block_offset_column = 1"
q "INSERT INTO t SELECT number, number % 2, 0 FROM numbers(10)"
q "SYSTEM ENABLE FAILPOINT scmt_merge_executor_idle"

echo "-- a lightweight update that is not applied to the parts of its partition"
q "UPDATE t SET v = 1 WHERE p = 0"
backup "TABLE t" "Apply them with .ALTER TABLE ... APPLY PATCHES"
backup "TABLE t" "Apply them with .ALTER TABLE ... APPLY PATCHES" "SETTINGS shared_catalog_in_place = 1"
backup "DATABASE ${CLICKHOUSE_DATABASE}" "Apply them with .ALTER TABLE ... APPLY PATCHES"
echo "-- ... does not concern another partition, nor a backup of the definition"
backup "TABLE t PARTITIONS '1'"
backup "TABLE t" "" "SETTINGS structure_only = 1"
echo "-- ... nor a part that was inserted after the update"
q "ALTER TABLE t DROP PARTITION 0"
q "INSERT INTO t SELECT number, 0, 5 FROM numbers(3)"
backup "TABLE t"
echo "-- after APPLY PATCHES the backup has the updated rows"
q "UPDATE t SET v = 7 WHERE k = 1"
backup "TABLE t" "Apply them with .ALTER TABLE ... APPLY PATCHES"
q "SYSTEM DISABLE FAILPOINT scmt_merge_executor_idle"
q "ALTER TABLE t APPLY PATCHES SETTINGS mutations_sync = 2"
backup "TABLE t"
q "RESTORE TABLE t AS restored FROM Disk('backups_local_blob_storage', '${CLICKHOUSE_TEST_UNIQUE_NAME}_${attempt}')" | cut -f2
q "SELECT p, count(), sum(v) FROM restored GROUP BY p ORDER BY p"
q "SELECT p, count(), sum(v) FROM t GROUP BY p ORDER BY p"
echo "-- the restored table takes lightweight updates"
q "UPDATE restored SET v = 100 WHERE k = 1"
q "SELECT p, count(), sum(v) FROM restored GROUP BY p ORDER BY p"
q "SYSTEM CHECK SCMT CATALOG restored"

echo "-- an ALTER that has not converted the parts yet"
q "CREATE TABLE t2 (k UInt64, v UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k SETTINGS ${disk_definition}"
q "INSERT INTO t2 SELECT number, number FROM numbers(10)"
q "SYSTEM ENABLE FAILPOINT scmt_merge_executor_idle"
q "ALTER TABLE t2 MODIFY COLUMN v String SETTINGS alter_sync = 0, mutations_sync = 0"
backup "TABLE t2" "still converts its parts"
q "SYSTEM DISABLE FAILPOINT scmt_merge_executor_idle"
q "ALTER TABLE t2 UPDATE v = v WHERE 1 SETTINGS mutations_sync = 2"
backup "TABLE t2"

echo "-- an ordinary mutation that is not applied: the backup has the rows of the parts, and the mutation for information"
q "SYSTEM ENABLE FAILPOINT scmt_merge_executor_idle"
q "ALTER TABLE t2 UPDATE v = 'mutated' WHERE 1 SETTINGS mutations_sync = 0"
backup "TABLE t2"
q "SYSTEM DISABLE FAILPOINT scmt_merge_executor_idle"
q "DROP TABLE restored SYNC"
q "RESTORE TABLE t2 AS restored FROM Disk('backups_local_blob_storage', '${CLICKHOUSE_TEST_UNIQUE_NAME}_${attempt}')" | cut -f2
q "SELECT count(), countIf(v = 'mutated') FROM restored"
q "SELECT count() FROM system.mutations WHERE database = currentDatabase() AND table = 'restored'"

echo "-- an in-place backup with ON CLUSTER"
backup "TABLE t2 ON CLUSTER test_shard_localhost" "shared_catalog_in_place is not supported with ON CLUSTER" "SETTINGS shared_catalog_in_place = 1"

echo "-- the operations of the backups that failed are gone, or are abandoned for GC"
for table in t t2; do
    q "SELECT countIf(substring(value, 3, 1) != 'A') FROM system.zookeeper WHERE path = '/clickhouse/scmt/tables/$(q "SELECT uuid FROM system.tables WHERE database = currentDatabase() AND name = '${table}'")/ops'"
done
