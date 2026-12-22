#!/usr/bin/env bash
# Tags: no-ordinary-database, no-fasttest, no-parallel
# no-ordinary-database: `SharedCatalogMergeTree` requires a table UUID.
# no-fasttest: needs Keeper.
# no-parallel: arms the server-global failpoints of the catalog writes.
#
# P2.9: a late copy of the `multi` of a commit fails (adversary K12; protocol sections 3.6, 7.2, 7.3, 7.8, 7.10; fault-injection
# test plan, section 3.2). The failpoints `scmt_m_*_late` hold back the first `multi`, commit with a second one, and then send
# the first one. A late copy that applies is a `LOGICAL_ERROR`; the versions of the fences, the number of log entries and the
# rows show that each commit applied once. The merges of patch parts and the assignments that only remove parts (`DROP_PATCHES`,
# whole-part TTL drops) commit through the same writes, also with an unknown outcome.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

disk_name="${CLICKHOUSE_TEST_UNIQUE_NAME}_late"
disk_path="${CLICKHOUSE_DISKS_FILES%/}/${CLICKHOUSE_TEST_UNIQUE_NAME}_late_blobs/"
disk_definition="disk = disk(name = '${disk_name}', type = 'object_storage', object_storage_type = 'local_blob_storage', metadata_type = 'local', path = '${disk_path}')"
rm -rf "$disk_path"

cleanup()
{
    for failpoint in scmt_m_mutation_late scmt_m_alter_late scmt_m_part_drop_{before,after,late} scmt_m_merge_{before,after,late}; do
        $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT ${failpoint}" >/dev/null 2>&1 || true
    done
    $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS scmt_late SYNC" >/dev/null 2>&1 || true
    rm -rf "$disk_path"
}
trap cleanup EXIT

SETTINGS="--async_insert=0 --max_insert_threads=1 --optimize_on_insert=0 --insert_keeper_fault_injection_probability=0 --scmt_keeper_fault_injection_probability=0 --mutations_sync=1 --alter_sync=1 --enable_lightweight_update=1 --alter_update_mode=heavy --apply_patch_parts=1 --apply_mutations_on_fly=1 --optimize_throw_if_noop=0 --optimize_skip_merged_partitions=0"

function q()
{
    $CLICKHOUSE_CLIENT $SETTINGS -q "$1"
}

# `$1`: columns, `$2`: more settings, `$3`: TTL. Only the requested merges run, not those of the merge selector (the limit is below the
# size of any two parts).
function create_table()
{
    q "DROP TABLE IF EXISTS scmt_late SYNC"
    q "CREATE TABLE scmt_late ($1) ENGINE = SharedCatalogMergeTree PARTITION BY p ORDER BY k $3
       SETTINGS ${disk_definition}, merges_executor = 'local', merge_failure_backoff_initial_ms = 100, merge_failure_backoff_max_ms = 200,
           enable_block_number_column = 1, enable_block_offset_column = 1, max_bytes_to_merge_at_max_space_in_pool = 1, $2" || exit 1
    uuid=$(q "SELECT uuid FROM system.tables WHERE database = currentDatabase() AND name = 'scmt_late'")
    root="/clickhouse/scmt/tables/${uuid}"
}

# The versions of `metadata`, `layout_version`, `mutation_fence`, `table_fence`, and the number of log
# entries: one for the header of a commit and one for each part that it adds.
function versions()
{
    q "SELECT anyIf(version, name = 'metadata'), anyIf(version, name = 'layout_version'), anyIf(version, name = 'mutation_fence'),
           anyIf(version, name = 'table_fence'), anyIf(numChildren, name = 'log') FROM system.zookeeper WHERE path = '${root}'"
}

# Runs the query `$2` with the failpoint `$1` and prints how much it moved the versions.
function with_failpoint()
{
    local before after
    read -r -a before <<< "$(versions)"
    q "SYSTEM ENABLE FAILPOINT $1"
    q "$2"
    read -r -a after <<< "$(versions)"
    echo "$1: triggered $(triggered "$1"), metadata +$((after[0] - before[0])), layout_version +$((after[1] - before[1])), mutation_fence +$((after[2] - before[2])), table_fence +$((after[3] - before[3])), log entries +$((after[4] - before[4]))"
}

function triggered()
{
    q "SELECT enabled = 0 FROM system.fail_points WHERE name = '$1'"
}

function wait_for()
{
    local result=""
    for _ in $(seq 1 600); do
        result=$(q "$1")
        [ "$result" == "$2" ] && return 0
        sleep 0.1
    done
    echo "Timeout: \`$1\` returned \`$result\`, expected \`$2\`"
}

# The numbers of regular and of patch parts.
parts="SELECT countIf(NOT startsWith(name, 'patch')), countIf(startsWith(name, 'patch')) FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_late' AND active"

create_table "k UInt64, p UInt8, a UInt64" "remove_unused_patch_parts = 0"
q "INSERT INTO scmt_late SELECT number, 0, 0 FROM numbers(10);
   INSERT INTO scmt_late SELECT number, 1, 0 FROM numbers(10);
   INSERT INTO scmt_late SELECT number, 1, 0 FROM numbers(10, 10)"

echo "-- M-MUTATION"
# The mutation, and a commit with one part for each of the three mutated parts.
with_failpoint scmt_m_mutation_late "ALTER TABLE scmt_late UPDATE a = a + 1 WHERE 1"
q "SELECT count(), min(a), max(a) FROM scmt_late"
q "SELECT count(), min(is_done) FROM system.mutations WHERE database = currentDatabase() AND table = 'scmt_late'"

echo "-- M-ALTER: metadata-only, a change of the layout, a conversion"
with_failpoint scmt_m_alter_late "ALTER TABLE scmt_late MODIFY COMMENT 'a comment'"
with_failpoint scmt_m_alter_late "ALTER TABLE scmt_late ADD COLUMN b UInt64 DEFAULT k"
with_failpoint scmt_m_alter_late "ALTER TABLE scmt_late MODIFY COLUMN a String"
q "SELECT count(), sum(toUInt64(a)), sum(b), any(toTypeName(a)) FROM scmt_late"
q "SELECT count(), min(is_done) FROM system.mutations WHERE database = currentDatabase() AND table = 'scmt_late'"

echo "-- M-PART-DROP of DROP PART"
part=$(q "SELECT name FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_late' AND active AND partition = '1' ORDER BY min_block_number LIMIT 1")
with_failpoint scmt_m_part_drop_late "ALTER TABLE scmt_late DROP PART '${part}'"
q "SELECT p, count(), sum(k) FROM scmt_late GROUP BY p ORDER BY p"
q "SYSTEM CHECK SCMT CATALOG scmt_late"

echo "-- M-MERGE of patch parts"
create_table "k UInt64, p UInt8, a UInt64" "remove_unused_patch_parts = 0"
q "INSERT INTO scmt_late SELECT number, 0, 1 FROM numbers(10)"
q "UPDATE scmt_late SET a = a * 10 WHERE k < 8"
for failpoint in scmt_m_merge_before scmt_m_merge_after scmt_m_merge_late; do
    q "UPDATE scmt_late SET a = a + 1 WHERE k >= 5"
    patch_partition=$(q "SELECT any(partition_id) FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_late' AND active AND startsWith(name, 'patch')")
    echo "parts before: $(q "$parts" | tr '\t' ' ')"
    with_failpoint "$failpoint" "OPTIMIZE TABLE scmt_late PARTITION ID '${patch_partition}' FINAL"
    echo "parts after: $(q "$parts" | tr '\t' ' '), rows $(q "SELECT count(), sum(a) FROM scmt_late" | tr '\t' ' ')"
done

echo "-- M-PART-DROP of a DROP_PATCHES assignment"
q "ALTER TABLE scmt_late MODIFY SETTING remove_unused_patch_parts = 1"
for failpoint in scmt_m_part_drop_before scmt_m_part_drop_after scmt_m_part_drop_late; do
    q "SYSTEM ENABLE FAILPOINT ${failpoint}"
    q "OPTIMIZE TABLE scmt_late PARTITION ID '0' FINAL"
    wait_for "$parts" "1	0"
    echo "${failpoint}: triggered $(triggered "$failpoint"), rows $(q "SELECT count(), sum(a) FROM scmt_late" | tr '\t' ' '), without patch parts $(q "SELECT count(), sum(a) FROM scmt_late SETTINGS apply_patch_parts = 0" | tr '\t' ' ')"
    q "UPDATE scmt_late SET a = a + 1 WHERE k = 0"
done
q "SYSTEM CHECK SCMT CATALOG scmt_late"

echo "-- M-PART-DROP of a whole-part TTL drop"
create_table "d DateTime('UTC'), k UInt64, p UInt8" "merge_with_ttl_timeout = 0, ttl_only_drop_parts = 1" "TTL d + INTERVAL 1 DAY"
q "INSERT INTO scmt_late SELECT toDateTime('2100-01-01 00:00:00', 'UTC'), number, 0 FROM numbers(10)"
for failpoint in scmt_m_part_drop_before scmt_m_part_drop_after scmt_m_part_drop_late; do
    entries=$(versions | cut -f 5)
    q "SYSTEM ENABLE FAILPOINT ${failpoint}"
    q "INSERT INTO scmt_late SELECT toDateTime('2000-01-01 00:00:00', 'UTC'), number, 0 FROM numbers(100, 10)"
    # Two entries of the insert, and the header of the drop.
    wait_for "SELECT count() FROM system.zookeeper WHERE path = '${root}/log'" "$((entries + 3))"
    wait_for "$parts" "1	0"
    echo "${failpoint}: triggered $(triggered "$failpoint"), rows $(q "SELECT count(), sum(k) FROM scmt_late" | tr '\t' ' '), log entries +$(($(versions | cut -f 5) - entries))"
done
q "SYSTEM CHECK SCMT CATALOG scmt_late"
