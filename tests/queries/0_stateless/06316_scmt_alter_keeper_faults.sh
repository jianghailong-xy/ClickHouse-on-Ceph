#!/usr/bin/env bash
# Tags: no-ordinary-database, no-fasttest, no-parallel
# no-ordinary-database: `SharedCatalogMergeTree` requires a table UUID.
# no-fasttest: needs Keeper.
# no-parallel: arms the server-global failpoints of the catalog writes.
#
# P2.7: an `ALTER` is committed exactly once, whatever happens to the Keeper connection (protocol sections 3.6, 7.10). Issued
# again after it was applied, `ADD COLUMN` would fail with `DUPLICATE_COLUMN`; given up, the client would not know. The
# failpoints `scmt_m_alter_before` and `scmt_m_alter_after` lose the connection before and after the `multi` is applied.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

disk_name="${CLICKHOUSE_TEST_UNIQUE_NAME}_akf"
disk_path="${CLICKHOUSE_DISKS_FILES%/}/${CLICKHOUSE_TEST_UNIQUE_NAME}_akf_blobs/"
disk_definition="disk = disk(name = '${disk_name}', type = 'object_storage', object_storage_type = 'local_blob_storage', metadata_type = 'local', path = '${disk_path}')"
rm -rf "$disk_path"

cleanup()
{
    for failpoint in scmt_m_alter_before scmt_m_alter_after; do
        $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT ${failpoint}" >/dev/null 2>&1 || true
    done
    $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS scmt_akf SYNC" >/dev/null 2>&1 || true
    rm -rf "$disk_path"
}
trap cleanup EXIT

SETTINGS="--async_insert=0 --max_insert_threads=1 --optimize_on_insert=0 --insert_keeper_fault_injection_probability=0 --insert_keeper_max_retries=100 --mutations_sync=1 --alter_sync=1"

function q()
{
    $CLICKHOUSE_CLIENT $SETTINGS --scmt_keeper_fault_injection_probability=0 -q "$1"
}

$CLICKHOUSE_CLIENT -q "
    DROP TABLE IF EXISTS scmt_akf SYNC;
    CREATE TABLE scmt_akf (k UInt64, a UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k
    SETTINGS ${disk_definition}, merges_executor = 'local', merge_failure_backoff_initial_ms = 100, merge_failure_backoff_max_ms = 200;
" || exit 1
uuid=$(q "SELECT uuid FROM system.tables WHERE database = currentDatabase() AND name = 'scmt_akf'")
q "INSERT INTO scmt_akf SELECT number, number FROM numbers(10)"

function versions()
{
    q "SELECT anyIf(version, name = 'metadata'), anyIf(version, name = 'layout_version'), anyIf(version, name = 'mutation_fence') FROM system.zookeeper WHERE path = '/clickhouse/scmt/tables/${uuid}'"
}

echo "-- the outcome of M-ALTER is unknown: metadata-only, a change of the layout, a conversion"
i=0
for failpoint in scmt_m_alter_before scmt_m_alter_after; do
    i=$((i + 1))
    for alter in "MODIFY COMMENT 'comment ${i}'" "ADD COLUMN b_${i} UInt64 DEFAULT k + ${i}" "MODIFY COLUMN a $([ $i == 1 ] && echo String || echo UInt64)"; do
        q "SYSTEM ENABLE FAILPOINT ${failpoint}"
        q "ALTER TABLE scmt_akf ${alter}"
        echo "triggered: $(q "SELECT enabled = 0 FROM system.fail_points WHERE name = '${failpoint}'"), versions: $(versions | tr '\t' ' ')"
    done
    q "SELECT count(), sum(toUInt64(a)), sum(b_${i}), any(toTypeName(a)) FROM scmt_akf"
done
q "SELECT count(), min(is_done) FROM system.mutations WHERE database = currentDatabase() AND table = 'scmt_akf'"

echo "-- concurrent ALTERs with random Keeper faults"
function alter_in_loop()
{
    for j in $(seq 1 5); do
        $CLICKHOUSE_CLIENT $SETTINGS --scmt_keeper_fault_injection_probability=0.05 -q "ALTER TABLE scmt_akf ADD COLUMN c_$1_${j} UInt8 DEFAULT ${j}"
        $CLICKHOUSE_CLIENT $SETTINGS --scmt_keeper_fault_injection_probability=0.05 -q "ALTER TABLE scmt_akf MODIFY COLUMN c_$1_${j} UInt16"
    done
}
before=$(versions | cut -f 1)
alter_in_loop 1 & alter_in_loop 2 & alter_in_loop 3 &
wait
echo "metadata versions: $(( $(versions | cut -f 1) - before ))"
q "SELECT count(), uniqExact(type), any(type) FROM system.columns WHERE database = currentDatabase() AND table = 'scmt_akf' AND name LIKE 'c_%'"
q "SELECT count(), sum(c_1_5), sum(c_2_5), sum(c_3_5) FROM scmt_akf"
q "SYSTEM CHECK SCMT CATALOG scmt_akf"
