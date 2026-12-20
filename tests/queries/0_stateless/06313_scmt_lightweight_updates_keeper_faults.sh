#!/usr/bin/env bash
# Tags: no-ordinary-database, no-fasttest, no-parallel
# no-ordinary-database: `SharedCatalogMergeTree` requires a table UUID.
# no-fasttest: needs Keeper.
# no-parallel: arms the server-global failpoints of the catalog writes.
#
# P2.8: a lightweight update is applied exactly once or fails and changes nothing, whatever happens to the Keeper connection
# and to the blob writes (protocol sections 3.6, 7.11). `UPDATE a = a + 1` is not idempotent. `scmt_m_patch_before` and
# `scmt_m_patch_after` lose the connection before and after Keeper applies the `multi`, and with `scmt_m_patch_late` Keeper
# gets the first copy of it after the commit was resolved.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

disk_name="${CLICKHOUSE_TEST_UNIQUE_NAME}_lwf"
disk_path="${CLICKHOUSE_DISKS_FILES%/}/${CLICKHOUSE_TEST_UNIQUE_NAME}_lwf_blobs/"
disk_definition="disk = disk(name = '${disk_name}', type = 'object_storage', object_storage_type = 'local_blob_storage', metadata_type = 'local', path = '${disk_path}')"
rm -rf "$disk_path"

commit_failpoints="scmt_m_patch_before scmt_m_patch_after scmt_m_patch_late"
write_failpoints="scmt_patch_after_blob_write scmt_patch_after_manifest_write"
cleanup()
{
    for failpoint in $commit_failpoints $write_failpoints; do
        $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT ${failpoint}" >/dev/null 2>&1 || true
    done
    $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS scmt_lwf SYNC" >/dev/null 2>&1 || true
    rm -rf "$disk_path"
}
trap cleanup EXIT

SETTINGS="--async_insert=0 --max_insert_threads=1 --optimize_on_insert=0 --insert_keeper_fault_injection_probability=0 --insert_keeper_max_retries=100 --enable_lightweight_update=1 --alter_update_mode=heavy --apply_patch_parts=1 --apply_mutations_on_fly=1 --optimize_throw_if_noop=0"

function q()
{
    $CLICKHOUSE_CLIENT $SETTINGS --scmt_keeper_fault_injection_probability=0 -q "$1"
}

# Wide parts without small files in the manifest: the updates write blobs.
q "
    DROP TABLE IF EXISTS scmt_lwf SYNC;
    CREATE TABLE scmt_lwf (k UInt64, p UInt8, a UInt64) ENGINE = SharedCatalogMergeTree PARTITION BY p ORDER BY k
    SETTINGS ${disk_definition}, enable_block_number_column = 1, enable_block_offset_column = 1;
    INSERT INTO scmt_lwf SELECT number, 0, 0 FROM numbers(10000);
    INSERT INTO scmt_lwf SELECT number, 1, 0 FROM numbers(10000);
" || exit 1

function check()
{
    q "SELECT count(), min(a), max(a) FROM scmt_lwf"
}

function triggered()
{
    echo "triggered: $(q "SELECT enabled = 0 FROM system.fail_points WHERE name = '$1'")"
}

echo "-- the outcome of M-PATCH is unknown"
for failpoint in $commit_failpoints; do
    q "SYSTEM ENABLE FAILPOINT ${failpoint}"
    q "UPDATE scmt_lwf SET a = a + 1 WHERE 1"
    triggered "$failpoint"
    check
done

echo "-- the update fails before the commit"
for failpoint in $write_failpoints; do
    q "SYSTEM ENABLE FAILPOINT ${failpoint}"
    q "UPDATE scmt_lwf SET a = a + 1 WHERE 1" 2>&1 | grep -o -m1 "Injected failure after patch [a-z]* write"
    triggered "$failpoint"
    check
done
q "SYSTEM CHECK SCMT CATALOG scmt_lwf"

echo "-- concurrent updates with random Keeper faults"
function update_in_loop()
{
    for _ in $(seq 1 5); do
        $CLICKHOUSE_CLIENT $SETTINGS --scmt_keeper_fault_injection_probability=0.05 --update_parallel_mode="$1" -q "UPDATE scmt_lwf SET a = a + 1 WHERE 1"
    done
}
update_in_loop auto & update_in_loop async & update_in_loop sync &
wait
check
q "OPTIMIZE TABLE scmt_lwf FINAL"
q "SELECT count(), min(a), max(a) FROM scmt_lwf SETTINGS apply_patch_parts = 0"
q "SYSTEM CHECK SCMT CATALOG scmt_lwf"
