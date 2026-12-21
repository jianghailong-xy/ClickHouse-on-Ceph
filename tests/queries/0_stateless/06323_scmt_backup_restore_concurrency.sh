#!/usr/bin/env bash
# Tags: no-ordinary-database, no-fasttest, no-parallel
# no-ordinary-database: `SharedCatalogMergeTree` requires a table UUID.
# no-fasttest: needs Keeper.
# no-parallel: arms server-global failpoints, and runs GC rounds.
#
# P5.5: `BACKUP` and `RESTORE` of a `SharedCatalogMergeTree` table while the table changes and GC runs, and a `BACKUP` that is
# killed (protocol sections 9.2 to 9.7).

# `BACKUP` to a disk of the type `local_blob_storage` warns that `fsync_backup_files` has no effect on it.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=error
CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# A server that restarted moments ago is not the GC leader until the Keeper session of its previous process expires and
# that process's candidate goes away.
for _ in $(seq 1 1200); do
    $CLICKHOUSE_CLIENT --send_logs_level=fatal -q "SYSTEM SCMT GC" > /dev/null 2>&1 && break
    sleep 0.1
done

disk_name="${CLICKHOUSE_TEST_UNIQUE_NAME}_scmt"
disk_path="${CLICKHOUSE_DISKS_FILES%/}/${CLICKHOUSE_TEST_UNIQUE_NAME}_scmt_blobs/"
disk_definition="disk = disk(name = '${disk_name}', type = 'object_storage', object_storage_type = 'local_blob_storage', metadata_type = 'local', path = '${disk_path}')"
rm -rf "$disk_path"

pauses="scmt_op_after_ref_batch_k scmt_op_before_final_commit"
write_failpoints="scmt_attach_copy_after_blob_write scmt_attach_copy_after_manifest_write scmt_restore_attach_after_manifest_write"

cleanup()
{
    for failpoint in $pauses $write_failpoints; do
        $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT ${failpoint}" >/dev/null 2>&1 || true
    done
    $CLICKHOUSE_CLIENT -q "SYSTEM DROP SCMT BACKUP '${CLICKHOUSE_TEST_UNIQUE_NAME}_in_place'" >/dev/null 2>&1 || true
    for table in t restored; do
        $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS ${table} SYNC" >/dev/null 2>&1 || true
    done
    rm -rf "$disk_path" "${CLICKHOUSE_DISKS_FILES%/}/backups_local_blob_storage/${CLICKHOUSE_TEST_UNIQUE_NAME}"_*
}
trap cleanup EXIT

SETTINGS="--async_insert=0 --max_insert_threads=1 --insert_keeper_fault_injection_probability=0 --insert_keeper_max_retries=100 --mutations_sync=2"

function q()
{
    $CLICKHOUSE_CLIENT $SETTINGS --scmt_keeper_fault_injection_probability=0 -q "$1"
}

function backup_name()
{
    echo "Disk('backups_local_blob_storage', '${CLICKHOUSE_TEST_UNIQUE_NAME}_$1')"
}

function contents() # table
{
    q "SELECT count(), sum(k), groupBitXor(cityHash64(*)) FROM $1"
}

function operations() # table
{
    q "SELECT count() FROM system.zookeeper WHERE path = '/clickhouse/scmt/tables/$(q "SELECT uuid FROM system.tables WHERE database = currentDatabase() AND name = '$1'")/ops'"
}

q "CREATE TABLE t (k UInt64, p UInt8) ENGINE = SharedCatalogMergeTree PARTITION BY p ORDER BY k
   SETTINGS ${disk_definition}, max_parts_per_commit = 2"
q "INSERT INTO t SELECT number, number % 5 FROM numbers(100)"
before=$(contents t)
echo "$before"

echo "-- the parts are merged, dropped and collected by GC while the backup still has to read them"
q "SYSTEM ENABLE FAILPOINT scmt_op_after_ref_batch_k"
q "BACKUP TABLE t TO $(backup_name concurrent)" | cut -f2 &
q "SYSTEM WAIT FAILPOINT scmt_op_after_ref_batch_k PAUSE"
# The first batch of references is committed, the others are not.
q "INSERT INTO t SELECT number, 0 FROM numbers(1000, 10)"
q "OPTIMIZE TABLE t FINAL"
q "TRUNCATE TABLE t"
for _ in 1 2 3; do $CLICKHOUSE_CLIENT --send_logs_level=fatal -q "SYSTEM SCMT GC"; done
q "SYSTEM DISABLE FAILPOINT scmt_op_after_ref_batch_k"
wait
q "SELECT count() FROM t"
q "RESTORE TABLE t FROM $(backup_name concurrent)" | cut -f2
[ "$(contents t)" == "$before" ] && echo "the same rows"

echo "-- RESTORE fails while it writes the data: nothing of the batch is committed, and GC deletes its blobsets"
in_place_id="${CLICKHOUSE_TEST_UNIQUE_NAME}_in_place"
q "BACKUP TABLE t TO $(backup_name in_place) SETTINGS shared_catalog_in_place = 1, id = '${in_place_id}' FORMAT Null"
# All parts are in one batch.
q "CREATE TABLE restored (k UInt64, p UInt8) ENGINE = SharedCatalogMergeTree PARTITION BY p ORDER BY k SETTINGS ${disk_definition}, max_parts_per_commit = 100"
for failpoint in $write_failpoints; do
    name="concurrent"
    [[ "$failpoint" == scmt_restore_attach* ]] && name="in_place"
    q "SYSTEM ENABLE FAILPOINT ${failpoint}"
    q "RESTORE TABLE t AS restored FROM $(backup_name "$name") SETTINGS allow_different_table_def = 1" 2>&1 | grep -o -m1 -E "Injected failure after [a-z -]*|RESTORED"
    q "SELECT count() FROM restored"
    q "SYSTEM CHECK SCMT CATALOG restored"
done
uuid=$(q "SELECT uuid FROM system.tables WHERE database = currentDatabase() AND name = 'restored'")
for _ in $(seq 1 100); do
    $CLICKHOUSE_CLIENT --send_logs_level=fatal -q "SYSTEM SCMT GC"
    left="$(operations restored) $(q "SELECT countIf(position(value, toString(reinterpretAsFixedString(toUUID('${uuid}')))) > 0) FROM system.zookeeper WHERE path = '/clickhouse/scmt/blobsets'")"
    [ "$left" == "0 0" ] && break
    sleep 0.1
done
echo "operations and blobsets left: ${left}"
q "RESTORE TABLE t AS restored FROM $(backup_name in_place) SETTINGS allow_different_table_def = 1" | cut -f2
[ "$(contents restored)" == "$before" ] && echo "the same rows"
q "SYSTEM DROP SCMT BACKUP '${in_place_id}'"
q "DROP TABLE restored SYNC"

echo "-- DROP PARTITION during a RESTORE: the parts that it was to drop do not appear after it"
q "CREATE TABLE restored AS t"
q "SYSTEM ENABLE FAILPOINT scmt_op_before_final_commit"
q "RESTORE TABLE t AS restored FROM $(backup_name concurrent)" 2>&1 | grep -o -m1 "ABORTED" &
q "SYSTEM WAIT FAILPOINT scmt_op_before_final_commit PAUSE"
q "ALTER TABLE restored DROP PARTITION 0"
q "SYSTEM DISABLE FAILPOINT scmt_op_before_final_commit"
wait
q "SELECT count() FROM restored"
q "SYSTEM CHECK SCMT CATALOG restored"

echo "-- a BACKUP is killed: nothing holds the parts any more"
q "SYSTEM ENABLE FAILPOINT scmt_op_after_ref_batch_k"
query_id="${CLICKHOUSE_TEST_UNIQUE_NAME}_killed"
$CLICKHOUSE_CLIENT $SETTINGS --scmt_keeper_fault_injection_probability=0 --query_id "$query_id" \
    -q "BACKUP TABLE t TO $(backup_name killed) SETTINGS shared_catalog_in_place = 1, id = '${CLICKHOUSE_TEST_UNIQUE_NAME}_killed'" 2>&1 | grep -o -m1 "QUERY_WAS_CANCELLED" &
q "SYSTEM WAIT FAILPOINT scmt_op_after_ref_batch_k PAUSE"
q "KILL QUERY WHERE query_id = '${query_id}' ASYNC FORMAT Null"
q "SYSTEM DISABLE FAILPOINT scmt_op_after_ref_batch_k"
wait
for _ in $(seq 1 100); do
    $CLICKHOUSE_CLIENT --send_logs_level=fatal -q "SYSTEM SCMT GC"
    left="$(operations t) $(q "SELECT countIf(value LIKE '%${CLICKHOUSE_TEST_UNIQUE_NAME}%') FROM system.zookeeper WHERE path = '/clickhouse/scmt/backups'")"
    [ "$left" == "0 0" ] && break
    sleep 0.1
done
echo "operations and backups left: ${left}"
q "SYSTEM CHECK SCMT CATALOG t"
