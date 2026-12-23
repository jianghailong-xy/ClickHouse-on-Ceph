#!/usr/bin/env bash
# Tags: no-ordinary-database, no-fasttest, no-parallel
# no-ordinary-database: `SharedCatalogMergeTree` requires a table UUID.
# no-fasttest: needs Keeper.
# no-parallel: arms the server-global failpoints of the catalog writes.
#
# P5.3: unknown outcomes of `M-DETACH`, `M-DROP-DETACHED` and `M-ATTACH-DETACHED` (protocol section 3.6; fault-injection test plan,
# section 3.2): the `multi` is not sent (`_before`), applied with a lost response (`_after`), or arrives after the commit was resolved
# (`_late`, a `LOGICAL_ERROR` if it applies). Each command applies once, also in batches of `max_parts_per_commit` parts.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

disk_name="${CLICKHOUSE_TEST_UNIQUE_NAME}_detach"
disk_path="${CLICKHOUSE_DISKS_FILES%/}/${CLICKHOUSE_TEST_UNIQUE_NAME}_detach_blobs/"
disk_definition="disk = disk(name = '${disk_name}', type = 'object_storage', object_storage_type = 'local_blob_storage', metadata_type = 'local', path = '${disk_path}')"
rm -rf "$disk_path"

function cleanup()
{
    for failpoint in scmt_m_detach_{before,after,late} scmt_m_drop_detached_{before,after,late} scmt_m_attach_detached_{before,after,late}; do
        $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT ${failpoint}" >/dev/null 2>&1 || true
    done
    wait
    $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS scmt_detach SYNC" >/dev/null 2>&1 || true
    rm -rf "$disk_path"
}
trap cleanup EXIT

SETTINGS="--async_insert=0 --max_insert_threads=1 --optimize_on_insert=0 --insert_deduplicate=1 --deduplicate_insert=backward_compatible_choice --insert_keeper_fault_injection_probability=0 --scmt_keeper_fault_injection_probability=0 --enable_lightweight_update=1 --mutations_sync=1 --alter_sync=1 --allow_drop_detached=1"

function q()
{
    $CLICKHOUSE_CLIENT $SETTINGS -q "$1"
}

function detached()
{
    q "SELECT count() FROM system.detached_parts WHERE database = currentDatabase() AND table = 'scmt_detach'"
}

q "CREATE TABLE scmt_detach (k UInt64, p UInt8) ENGINE = SharedCatalogMergeTree PARTITION BY p ORDER BY k
   SETTINGS ${disk_definition}, merges_executor = 'local', max_bytes_to_merge_at_max_space_in_pool = 1, max_parts_per_commit = 2"
uuid=$(q "SELECT uuid FROM system.tables WHERE database = currentDatabase() AND name = 'scmt_detach'")
root="/clickhouse/scmt/tables/${uuid}"
for i in 1 2 3 4 5; do echo "INSERT INTO scmt_detach VALUES ($i, 0);"; done | $CLICKHOUSE_CLIENT $SETTINGS

function log_entries()
{
    q "SELECT numChildren FROM system.zookeeper WHERE path = '${root}' AND name = 'log'"
}

# Runs the query `$2` with the failpoint `$1`. The five parts are three groups: a header each, and for `ATTACH` a node for each part.
function with_failpoint()
{
    local before
    before=$(log_entries)
    q "SYSTEM ENABLE FAILPOINT $1"
    q "$2"
    echo "$1: triggered $(q "SELECT enabled = 0 FROM system.fail_points WHERE name = '$1'"), log entries +$(($(log_entries) - before)), rows $(q "SELECT count(), sum(k) FROM scmt_detach" | tr '\t' ' '), detached $(detached)"
}

for fault in before after late; do
    with_failpoint scmt_m_detach_${fault} "ALTER TABLE scmt_detach DETACH PARTITION 0"
    with_failpoint scmt_m_attach_detached_${fault} "ALTER TABLE scmt_detach ATTACH PARTITION 0"
done
q "SYSTEM CHECK SCMT CATALOG scmt_detach"

for fault in before after late; do
    q "ALTER TABLE scmt_detach DETACH PARTITION 0"
    with_failpoint scmt_m_drop_detached_${fault} "ALTER TABLE scmt_detach DROP DETACHED PARTITION 0"
    for i in 1 2 3 4 5; do echo "INSERT INTO scmt_detach VALUES ($i, 0);"; done | $CLICKHOUSE_CLIENT $SETTINGS
done
q "SYSTEM CHECK SCMT CATALOG scmt_detach"

# A command that takes its own applied commit for a lost one does not find the part any more.
echo "-- one part"
function part()
{
    q "SELECT name FROM system.$1 WHERE database = currentDatabase() AND table = 'scmt_detach' AND partition_id = '1' $2"
}
q "INSERT INTO scmt_detach VALUES (6, 1)"
for fault in after late; do
    with_failpoint scmt_m_detach_${fault} "ALTER TABLE scmt_detach DETACH PART '$(part parts 'AND active')'"
    with_failpoint scmt_m_attach_detached_${fault} "ALTER TABLE scmt_detach ATTACH PART '$(part detached_parts)'"
done
q "ALTER TABLE scmt_detach DETACH PARTITION 1"
with_failpoint scmt_m_drop_detached_after "ALTER TABLE scmt_detach DROP DETACHED PART '$(part detached_parts)'"

echo "-- random Keeper faults"
for _ in $(seq 1 5); do
    for command in "DETACH PARTITION 0" "ATTACH PARTITION 0"; do
        # An outcome that stays unknown is an error of the command; it is repeated then, and does what is left.
        for _ in $(seq 1 20); do
            $CLICKHOUSE_CLIENT $SETTINGS --scmt_keeper_fault_injection_probability=0.1 --insert_keeper_max_retries=20 --send_logs_level=fatal -q "ALTER TABLE scmt_detach ${command}" >/dev/null 2>&1 && break
        done
    done
done
echo "rows $(q "SELECT count(), sum(k) FROM scmt_detach" | tr '\t' ' '), detached $(detached)"
q "SYSTEM CHECK SCMT CATALOG scmt_detach"
