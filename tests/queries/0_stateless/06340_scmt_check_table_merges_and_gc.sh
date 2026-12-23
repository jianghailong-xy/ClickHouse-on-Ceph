#!/usr/bin/env bash
# Tags: no-ordinary-database, no-fasttest, no-parallel
# no-ordinary-database: `SharedCatalogMergeTree` requires a table UUID.
# no-fasttest: needs Keeper.
# no-parallel: a GC round acts on the catalogs of all tables of the server, and a server-global failpoint slows every check.
#
# P5.8: `CHECK TABLE` of `SharedCatalogMergeTree` checks the parts of one catalog state, which stay pinned while it runs: a merge
# and rounds of garbage collection during the check neither fail it nor add parts to it. Once it ends, the parts are collected.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

disk_name="${CLICKHOUSE_TEST_UNIQUE_NAME}_check"
disk_path="${CLICKHOUSE_DISKS_FILES%/}/${CLICKHOUSE_TEST_UNIQUE_NAME}_check_blobs/"
disk_definition="disk = disk(name = '${disk_name}', type = 'object_storage', object_storage_type = 'local_blob_storage', metadata_type = 'local', path = '${disk_path}')"
result_file="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_result"
check_query_id="${CLICKHOUSE_TEST_UNIQUE_NAME}_check"
rm -rf "$disk_path"

function cleanup()
{
    $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT check_table_query_delay_for_part" >/dev/null 2>&1 || true
    wait
    $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS scmt_check_merges SYNC" >/dev/null 2>&1 || true
    rm -rf "$disk_path" "$result_file"
}
trap cleanup EXIT

SETTINGS="--async_insert=0 --max_insert_threads=1 --insert_keeper_fault_injection_probability=0 --scmt_keeper_fault_injection_probability=0 --optimize_throw_if_noop=1"

function q()
{
    $CLICKHOUSE_CLIENT $SETTINGS -q "$1"
}

function active_parts()
{
    q "SELECT name FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_check_merges' AND active ORDER BY name"
}

# The files of the parts, in directories named by a UUID; without the manifests, the journals, and the access check of the disk.
function data_files()
{
    find "$disk_path" -type f -path "${disk_path}*-*-*-*-*/*" ! -path "${disk_path}scmt/*" | wc -l
}

# A server that restarted moments ago is not the GC leader until the session of its previous process expires.
for _ in $(seq 1 1200); do
    $CLICKHOUSE_CLIENT --send_logs_level=fatal -q "SYSTEM SCMT GC" > /dev/null 2>&1 && break
    sleep 0.1
done

q "
    CREATE TABLE scmt_check_merges (k UInt64, s String) ENGINE = SharedCatalogMergeTree ORDER BY k
    SETTINGS ${disk_definition}, merges_executor = 'local', max_bytes_to_merge_at_max_space_in_pool = 1
"
for i in $(seq 1 24); do echo "INSERT INTO scmt_check_merges SELECT number, toString(number) FROM numbers($i, 100);"; done | $CLICKHOUSE_CLIENT $SETTINGS

parts_before=$(active_parts)
files_before=$(data_files)
echo "parts: $(echo "$parts_before" | wc -l)"

# With the failpoint, the check waits up to a second before each part, 12 seconds on average.
q "SYSTEM ENABLE FAILPOINT check_table_query_delay_for_part"
$CLICKHOUSE_CLIENT $SETTINGS --query_id "$check_query_id" -q "
    CHECK TABLE scmt_check_merges SETTINGS check_query_single_value_result = 0, max_threads = 1, max_block_size = 1" > "$result_file" 2>&1 &
check_job=$!
for _ in $(seq 1 600); do
    # The state is taken and pinned before the first part is counted as read.
    [ "$(q "SELECT count() FROM system.processes WHERE query_id = '${check_query_id}' AND read_rows > 0")" == "1" ] && break
    sleep 0.05
done

q "OPTIMIZE TABLE scmt_check_merges FINAL"
q "INSERT INTO scmt_check_merges SELECT number, 'new' FROM numbers(100)"
echo "active parts after the merge and an insert: $(active_parts | wc -l)"
# Without the pin, a round would delete the objects of the merged parts once the node has published its new position.
for _ in $(seq 1 20); do
    q "SYSTEM SCMT GC"
    sleep 0.1
done
echo "the check still runs: $(q "SELECT count() FROM system.processes WHERE query_id = '${check_query_id}'")"
echo "the objects of the merged parts are kept: $([ "$(data_files)" -ge "$files_before" ] && echo 1 || echo 0)"
q "SYSTEM DISABLE FAILPOINT check_table_query_delay_for_part"
wait "$check_job"

echo "failed: $(awk -F'\t' '$2 != 1' "$result_file" | wc -l)"
echo "exactly the parts of the state at the start: $([ "$(cut -f1 "$result_file" | sort)" == "$(echo "$parts_before" | sort)" ] && echo 1 || echo 0)"

# The pin is released: the merged parts are collected, and the table is healthy.
for _ in $(seq 1 300); do
    q "SYSTEM SCMT GC"
    [ "$(data_files)" -lt "$files_before" ] && break
    sleep 0.2
done
echo "the objects of the merged parts are deleted: $([ "$(data_files)" -lt "$files_before" ] && echo 1 || echo 0)"
q "CHECK TABLE scmt_check_merges SETTINGS check_query_single_value_result = 1"
q "SELECT count() FROM scmt_check_merges"
