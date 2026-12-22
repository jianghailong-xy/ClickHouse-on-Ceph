#!/usr/bin/env bash
# Tags: no-ordinary-database, no-fasttest, no-parallel
# no-ordinary-database: `SharedCatalogMergeTree` requires a table UUID.
# no-fasttest: needs Keeper.
# no-parallel: arms the server-global failpoints of the catalog writes, and runs GC rounds.
#
# P5.5: `BACKUP` and `RESTORE` of a `SharedCatalogMergeTree` table when the Keeper connection is lost (protocol sections 3.6, 9.2
# to 9.7). The failpoints `*_before` and `*_after` lose the connection before and after the `multi` is applied: the writer does
# not know the outcome in both cases.

# `BACKUP` to a disk of the type `local_blob_storage` warns that `fsync_backup_files` has no effect on it.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=error
CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

disk_name="${CLICKHOUSE_TEST_UNIQUE_NAME}_scmt"
disk_path="${CLICKHOUSE_DISKS_FILES%/}/${CLICKHOUSE_TEST_UNIQUE_NAME}_scmt_blobs/"
disk_definition="disk = disk(name = '${disk_name}', type = 'object_storage', object_storage_type = 'local_blob_storage', metadata_type = 'local', path = '${disk_path}')"
rm -rf "$disk_path"

backup_failpoints="scmt_m_op_pin_before scmt_m_op_pin_after scmt_m_op_ref_before scmt_m_op_ref_after scmt_m_op_done_before scmt_m_op_done_after scmt_m_op_release_before scmt_m_op_release_after scmt_m_op_finish_before scmt_m_op_finish_after"
restore_failpoints="scmt_m_op_start_before scmt_m_op_start_after scmt_m_attach_copy_before scmt_m_attach_copy_after scmt_m_op_finish_before scmt_m_op_finish_after"
in_place_failpoints="scmt_m_op_backup_convert_before scmt_m_op_backup_convert_after scmt_m_backup_activate_before scmt_m_backup_activate_after"
in_place_restore_failpoints="scmt_m_restore_attach_before scmt_m_restore_attach_after"
drop_failpoints="scmt_m_backup_delete_before scmt_m_backup_delete_after scmt_m_backup_release_before scmt_m_backup_release_after scmt_m_backup_finish_before scmt_m_backup_finish_after"

cleanup()
{
    for failpoint in $backup_failpoints $restore_failpoints $in_place_failpoints $in_place_restore_failpoints $drop_failpoints; do
        $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT ${failpoint}" >/dev/null 2>&1 || true
    done
    for table in t restored; do
        $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS ${table} SYNC" >/dev/null 2>&1 || true
    done
    rm -rf "$disk_path" "${CLICKHOUSE_DISKS_FILES%/}/backups_local_blob_storage/${CLICKHOUSE_TEST_UNIQUE_NAME}"_*
}
trap cleanup EXIT

# No random Keeper faults except where the test asks for them.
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

# Runs the query once per failpoint with the failpoint enabled, and checks after each that the failpoint was hit.
function with_failpoint() # failpoint, query
{
    q "SYSTEM ENABLE FAILPOINT $1"
    local result
    result=$(q "$2" | cut -f2)
    echo "$1: ${result:-ok}, triggered: $(q "SELECT enabled = 0 FROM system.fail_points WHERE name = '$1'")"
}

q "CREATE TABLE t (k UInt64, p UInt8) ENGINE = SharedCatalogMergeTree PARTITION BY p ORDER BY k
   SETTINGS ${disk_definition}, max_parts_per_commit = 2"
q "INSERT INTO t SELECT number, number % 5 FROM numbers(100)"
before=$(contents t)
echo "$before"

echo "-- BACKUP"
for failpoint in $backup_failpoints; do
    with_failpoint "$failpoint" "BACKUP TABLE t TO $(backup_name "$failpoint")"
done
echo "operations left: $(operations t)"

echo "-- RESTORE"
for failpoint in $restore_failpoints; do
    with_failpoint "$failpoint" "RESTORE TABLE t AS restored FROM $(backup_name scmt_m_op_ref_after)"
    [ "$(contents restored)" == "$before" ] || echo "FAIL: $(contents restored)"
    echo "operations left: $(operations restored)"
    # `M-OP-START` applied, but its answer was lost: the `RESTORE` went on with a new operation ID (protocol section 3.7). The
    # self-cleanup of this node, which the `RESTORE` asked for, abandons the lost record, and GC removes it.
    if [ "$failpoint" == "scmt_m_op_start_after" ]; then
        for _ in $(seq 1 300); do
            $CLICKHOUSE_CLIENT --send_logs_level=fatal -q "SYSTEM SCMT GC" > /dev/null 2>&1
            [ "$(operations restored)" == "0" ] && break
            sleep 0.1
        done
        echo "operations left after the self-cleanup and GC: $(operations restored)"
    fi
    q "SYSTEM CHECK SCMT CATALOG restored"
    q "DROP TABLE restored SYNC"
done

echo "-- in-place BACKUP"
for failpoint in $in_place_failpoints; do
    with_failpoint "$failpoint" "BACKUP TABLE t TO $(backup_name "$failpoint") SETTINGS shared_catalog_in_place = 1, id = '${CLICKHOUSE_TEST_UNIQUE_NAME}_${failpoint}'"
done
echo "operations left: $(operations t)"

echo "-- in-place RESTORE"
for failpoint in $in_place_restore_failpoints; do
    with_failpoint "$failpoint" "RESTORE TABLE t AS restored FROM $(backup_name scmt_m_backup_activate_after)"
    [ "$(contents restored)" == "$before" ] || echo "FAIL: $(contents restored)"
    q "SYSTEM CHECK SCMT CATALOG restored"
    q "DROP TABLE restored SYNC"
done

echo "-- SYSTEM DROP SCMT BACKUP"
i=0
for failpoint in $drop_failpoints; do
    i=$((i + 1))
    id="${CLICKHOUSE_TEST_UNIQUE_NAME}_$(echo "$in_place_failpoints" | cut -d ' ' -f "$i")"
    # Two more backups than the four above.
    [ "$i" -gt 4 ] && id="${CLICKHOUSE_TEST_UNIQUE_NAME}_more_${i}" \
        && q "BACKUP TABLE t TO $(backup_name "more_${i}") SETTINGS shared_catalog_in_place = 1, id = '${id}' FORMAT Null"
    with_failpoint "$failpoint" "SYSTEM DROP SCMT BACKUP '${id}'"
done
q "SELECT countIf(value LIKE '%${CLICKHOUSE_TEST_UNIQUE_NAME}%') FROM system.zookeeper WHERE path = '/clickhouse/scmt/backups'"

echo "-- random Keeper faults"
for i in 1 2 3; do
    $CLICKHOUSE_CLIENT $SETTINGS --scmt_keeper_fault_injection_probability=0.05 -q "BACKUP TABLE t TO $(backup_name "random_${i}")" | cut -f2
    $CLICKHOUSE_CLIENT $SETTINGS --scmt_keeper_fault_injection_probability=0.05 -q "RESTORE TABLE t AS restored FROM $(backup_name "random_${i}")" | cut -f2
    [ "$(contents restored)" == "$before" ] || echo "FAIL: $(contents restored)"
    q "SYSTEM CHECK SCMT CATALOG restored"
    q "DROP TABLE restored SYNC"
done
