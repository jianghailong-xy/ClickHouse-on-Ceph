#!/usr/bin/env bash
# Tags: no-ordinary-database, no-fasttest, no-parallel
# no-ordinary-database: `SharedCatalogMergeTree` requires a table UUID.
# no-fasttest: needs Keeper.
# no-parallel: arms the server-global failpoints of the catalog writes.
#
# P2.6: a mutation is committed and applied exactly once, whatever happens to the Keeper connection (protocol sections 3.6,
# 7.2, 7.8, 7.9). `UPDATE a = a + 1` is not idempotent: a lost or repeated mutation, or a result applied twice, changes the
# sum. The failpoints `*_before` and `*_after` lose the connection before and after the `multi` is applied: the writer does
# not know the outcome in both cases.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

disk_name="${CLICKHOUSE_TEST_UNIQUE_NAME}_mkf"
disk_path="${CLICKHOUSE_DISKS_FILES%/}/${CLICKHOUSE_TEST_UNIQUE_NAME}_mkf_blobs/"
disk_definition="disk = disk(name = '${disk_name}', type = 'object_storage', object_storage_type = 'local_blob_storage', metadata_type = 'local', path = '${disk_path}')"
rm -rf "$disk_path"

failpoints="scmt_m_mutation_before scmt_m_mutation_after scmt_m_merge_before scmt_m_merge_after scmt_m_kill_mutation_before scmt_m_kill_mutation_after scmt_merge_executor_idle"
cleanup()
{
    for failpoint in $failpoints; do
        $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT ${failpoint}" >/dev/null 2>&1 || true
    done
    $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS scmt_mkf SYNC" >/dev/null 2>&1 || true
    rm -rf "$disk_path"
}
trap cleanup EXIT

# Single-part inserts; no random Keeper faults except where the test asks for them.
SETTINGS="--async_insert=0 --max_insert_threads=1 --optimize_on_insert=0 --insert_keeper_fault_injection_probability=0 --insert_keeper_max_retries=100"

function q()
{
    $CLICKHOUSE_CLIENT $SETTINGS --scmt_keeper_fault_injection_probability=0 -q "$1"
}

$CLICKHOUSE_CLIENT -q "
    DROP TABLE IF EXISTS scmt_mkf SYNC;
    CREATE TABLE scmt_mkf (k UInt64, p UInt8, a UInt64) ENGINE = SharedCatalogMergeTree PARTITION BY p ORDER BY k
    SETTINGS ${disk_definition}, merges_executor = 'local', merge_failure_backoff_initial_ms = 100, merge_failure_backoff_max_ms = 200;
" || exit 1
q "INSERT INTO scmt_mkf SELECT number, 0, 0 FROM numbers(10)"
q "INSERT INTO scmt_mkf SELECT number, 1, 0 FROM numbers(10)"

function check()
{
    q "SELECT count(), min(a), max(a) FROM scmt_mkf"
    q "SELECT count(), min(is_done) FROM system.mutations WHERE database = currentDatabase() AND table = 'scmt_mkf'"
}

function triggered()
{
    echo "triggered: $(q "SELECT enabled = 0 FROM system.fail_points WHERE name = '$1'")"
}

echo "-- the outcome of M-MUTATION is unknown"
for failpoint in scmt_m_mutation_before scmt_m_mutation_after; do
    q "SYSTEM ENABLE FAILPOINT ${failpoint}"
    q "ALTER TABLE scmt_mkf UPDATE a = a + 1 WHERE 1 SETTINGS mutations_sync = 1"
    triggered "$failpoint"
    check
done

echo "-- the outcome of the commit of a mutated part is unknown"
for failpoint in scmt_m_merge_before scmt_m_merge_after; do
    q "SYSTEM ENABLE FAILPOINT ${failpoint}"
    q "ALTER TABLE scmt_mkf UPDATE a = a + 1 WHERE 1 SETTINGS mutations_sync = 1"
    triggered "$failpoint"
    check
done

echo "-- the outcome of M-KILL-MUTATION is unknown"
q "SYSTEM ENABLE FAILPOINT scmt_merge_executor_idle"
for failpoint in scmt_m_kill_mutation_before scmt_m_kill_mutation_after; do
    q "ALTER TABLE scmt_mkf UPDATE a = a + 1000 WHERE 1 SETTINGS mutations_sync = 0"
    q "SYSTEM ENABLE FAILPOINT ${failpoint}"
    q "KILL MUTATION WHERE database = currentDatabase() AND table = 'scmt_mkf' AND NOT is_done" | cut -f 1
    triggered "$failpoint"
done
q "SYSTEM DISABLE FAILPOINT scmt_merge_executor_idle"
q "SELECT count(), sum(is_killed), min(is_done) FROM system.mutations WHERE database = currentDatabase() AND table = 'scmt_mkf'"

echo "-- concurrent mutations with random Keeper faults"
function mutate_in_loop()
{
    for _ in $(seq 1 5); do
        $CLICKHOUSE_CLIENT $SETTINGS --scmt_keeper_fault_injection_probability=0.05 -q "ALTER TABLE scmt_mkf UPDATE a = a + 1 WHERE 1 SETTINGS mutations_sync = 0"
    done
}
mutate_in_loop & mutate_in_loop & mutate_in_loop &
# Inserts of rows at their final value: a mutation must not change the parts committed after it, so each part gets only
# the mutations that follow it, and partition 2 tells how many: at most the 15 of the loops.
for i in 1 2 3; do
    q "INSERT INTO scmt_mkf SELECT number, 2, 0 FROM numbers(${i})"
done
wait
q "ALTER TABLE scmt_mkf UPDATE a = a + 1 WHERE 1 SETTINGS mutations_sync = 1"
q "SELECT p, count(), min(a), max(a) FROM scmt_mkf WHERE p < 2 GROUP BY p ORDER BY p"
q "SELECT p, count(), min(a) >= 1, max(a) <= 16 FROM scmt_mkf WHERE p = 2 GROUP BY p"
q "SELECT count(), sum(is_killed), min(is_done) FROM system.mutations WHERE database = currentDatabase() AND table = 'scmt_mkf'"
q "SYSTEM CHECK SCMT CATALOG scmt_mkf"
