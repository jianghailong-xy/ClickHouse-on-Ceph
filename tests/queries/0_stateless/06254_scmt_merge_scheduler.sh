#!/usr/bin/env bash
# Tags: no-ordinary-database, no-fasttest, no-parallel
# no-ordinary-database: `SharedCatalogMergeTree` requires a table UUID.
# no-fasttest: needs Keeper.
# no-parallel: arms server-global failpoints and runs `SYSTEM SCMT SELF CLEANUP`, and finds the merge blobset by listing
# the whole catalog.
#
# P2.2: the merge scheduler with `merges_executor = 'local'` (design sections 8.1, 8.2; protocol sections 8.3, 11.5).
# The scheduler leader writes assignments to `T/merges/queue` (`M-ASSIGN`) with the basis (position, range fence,
# `table_fence`, layout version) of its applied state, cancels the stale ones (`M-CANCEL`), and, as the local executor,
# claims them (`M-CLAIM`), merges, and commits `M-MERGE`, which removes the assignment. A claim whose `M-RELEASE` failed
# is released by the owner's self-cleanup, which never touches a claim that the process tracks.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

disk_name="${CLICKHOUSE_TEST_UNIQUE_NAME}_sched"
disk_path="${CLICKHOUSE_DISKS_FILES%/}/${CLICKHOUSE_TEST_UNIQUE_NAME}_sched_blobs/"
disk_definition="disk = disk(name = '${disk_name}', type = 'object_storage', object_storage_type = 'local_blob_storage', metadata_type = 'local', path = '${disk_path}')"
out_file="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_optimize.out"
rm -rf "$disk_path" "$out_file"

cleanup()
{
    $CLICKHOUSE_CLIENT -q "SYSTEM NOTIFY FAILPOINT scmt_merge_after_claim" >/dev/null 2>&1 || true
    for failpoint in scmt_merge_executor_idle scmt_merge_after_claim scmt_merge_after_blob_write scmt_m_release_before; do
        $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT ${failpoint}" >/dev/null 2>&1 || true
    done
    $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS scmt_sched SYNC" >/dev/null 2>&1 || true
    rm -rf "$disk_path" "$out_file"
}
trap cleanup EXIT

# Single-part inserts without retries of their own (`max_insert_threads = 1`, `optimize_on_insert = 0`, no random Keeper
# faults: the test injects explicit failpoints), and an `OPTIMIZE ... FINAL` that does not merge a merged partition again
# and does not throw when there is nothing to do.
SETTINGS="--async_insert=0 --insert_deduplicate=1 --max_insert_threads=1 --optimize_on_insert=0 --insert_keeper_fault_injection_probability=0 --scmt_keeper_fault_injection_probability=0 --optimize_throw_if_noop=0 --optimize_skip_merged_partitions=1"

function q()
{
    $CLICKHOUSE_CLIENT $SETTINGS -q "$1"
}

$CLICKHOUSE_CLIENT -q "
    DROP TABLE IF EXISTS scmt_sched SYNC;
    CREATE TABLE scmt_sched (k UInt64, p UInt8) ENGINE = SharedCatalogMergeTree PARTITION BY p ORDER BY k
    SETTINGS ${disk_definition}, merges_executor = 'local';
" || exit 1

uuid=$(q "SELECT uuid FROM system.tables WHERE database = currentDatabase() AND name = 'scmt_sched'")
table_root="/clickhouse/scmt/tables/${uuid}"
queue="${table_root}/merges/queue"

function log_tip()
{
    q "SELECT max(toUInt64(substring(name, 7))) FROM system.zookeeper WHERE path = '${table_root}/log'"
}

function znode_version()
{
    q "SELECT version FROM system.zookeeper WHERE path = '$1' AND name = '$2'"
}

# The assignments of partition `$1` in the queue.
function assignments_of()
{
    q "SELECT name FROM system.zookeeper WHERE path = '${queue}' AND extract(value, 'partition: ([^\n]*)') = '$1' ORDER BY name"
}

# Field `$2` of assignment `$1` (`-` once the assignment is gone).
function field()
{
    local value
    value=$(q "SELECT extract(value, '(?m)^$2: ([^\n]*)') FROM system.zookeeper WHERE path = '${queue}' AND name = '$1'")
    echo "${value:--}"
}

function wait_for()
{
    local query=$1 expected=$2 result=""
    for _ in $(seq 1 600); do
        result=$(eval "$query")
        [ "$result" == "$expected" ] && break
        sleep 0.1
    done
    echo "$result"
}

# Inserts the rows `$2...` into partition `$1` as one part each (six of them: the merge selector does not merge fewer fresh
# small parts, as with `MergeTree`) while merges are stopped, and lets the scheduler run once all
# of them are applied: its round then has them all in its applied state.
function insert_parts()
{
    local partition=$1 tip
    shift
    q "SYSTEM STOP MERGES scmt_sched"
    for k in "$@"; do
        q "INSERT INTO scmt_sched VALUES (${k}, ${partition})"
    done
    tip=$(log_tip)
    $CLICKHOUSE_CLIENT $SETTINGS --scmt_min_catalog_version="$tip" -q "SELECT count() FROM scmt_sched FORMAT Null"
    q "SYSTEM START MERGES scmt_sched"
}

function parts_of()
{
    q "SELECT count(), max(level) > 0 FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_sched' AND active AND partition = '$1'"
}

function list_blobsets()
{
    q "SELECT name FROM system.zookeeper WHERE path = '/clickhouse/scmt/blobsets' ORDER BY name"
}

echo "-- 1. M-ASSIGN: the basis of an assignment comes from the applied state of the leader"
# The executor claims nothing: the assignments stay in the queue.
q "SYSTEM ENABLE FAILPOINT scmt_merge_executor_idle"
insert_parts 1 1 2 3 4 5 6
tip=$(log_tip)
a1=$(wait_for "assignments_of 1 | wc -l" 1 >/dev/null; assignments_of 1)
echo "assignments of partition 1: $(assignments_of 1 | wc -l)"
echo "type $(field "$a1" type), owner $(field "$a1" 'owner node'), blobset $(field "$a1" blobset), attempts $(field "$a1" attempts)"
echo "basis position is the applied tip: $([ "$(field "$a1" 'basis position')" == "$tip" ] && echo 1 || echo 0)"
echo "range fence $(field "$a1" 'range fence')"
echo "table fence is the version of table_fence: $([ "$(field "$a1" 'table fence')" == "$(znode_version "$table_root" table_fence)" ] && echo 1 || echo 0)"
echo "layout version is the version of layout_version: $([ "$(field "$a1" 'layout version')" == "$(znode_version "$table_root" layout_version)" ] && echo 1 || echo 0)"
# The sources are active parts of the partition.
sources=$(q "SELECT arrayStringConcat(extractAll(value, 'source: ([^\n]*)'), ',') FROM system.zookeeper WHERE path = '${queue}' AND name = '${a1}'")
q "SELECT 'sources are active parts of the partition', count() >= 2, count() = $(field "$a1" sources) FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_sched' AND active AND partition = '1'
    AND has(splitByChar(',', '${sources}'), toString(uuid))"

echo "-- 2. the local executor claims, merges, and the commit removes the assignment"
q "SYSTEM DISABLE FAILPOINT scmt_merge_executor_idle"
q "SYSTEM STOP MERGES scmt_sched"
q "SYSTEM START MERGES scmt_sched"
echo "queue $(wait_for "assignments_of 1 | wc -l" 0), merged $(wait_for "parts_of 1 | cut -f 2" 1)"
q "SELECT count(), sum(k) FROM scmt_sched WHERE p = 1"

echo "-- 3. M-CANCEL after DROP PARTITION; a new assignment carries the range fence"
q "SYSTEM ENABLE FAILPOINT scmt_merge_executor_idle"
insert_parts 2 10 11 12 13 14 15
a2=$(wait_for "assignments_of 2 | wc -l" 1 >/dev/null; assignments_of 2)
echo "assigned: $(echo "$a2" | grep -c .)"
q "ALTER TABLE scmt_sched DROP PARTITION 2"
echo "cancelled: $(wait_for "field '$a2' type" -)"
insert_parts 2 16 17 18 19 20 21
a2=$(wait_for "assignments_of 2 | wc -l" 1 >/dev/null; assignments_of 2)
echo "range fence $(field "$a2" 'range fence'), the version of the fence: $(znode_version "${table_root}/fences" 2)"

echo "-- 4. M-CANCEL after TRUNCATE; a new assignment carries the new table_fence"
table_fence_before=$(znode_version "$table_root" table_fence)
q "TRUNCATE TABLE scmt_sched"
echo "cancelled: $(wait_for "field '$a2' type" -)"
insert_parts 3 30 31 32 33 34 35
a3=$(wait_for "assignments_of 3 | wc -l" 1 >/dev/null; assignments_of 3)
echo "table fence +$(( $(field "$a3" 'table fence') - table_fence_before )), the version of table_fence +$(( $(znode_version "$table_root" table_fence) - table_fence_before ))"

echo "-- 5. a claim whose M-RELEASE failed is released by the self-cleanup"
blobsets_before=$(list_blobsets)
q "SYSTEM ENABLE FAILPOINT scmt_merge_after_blob_write"
q "SYSTEM ENABLE FAILPOINT scmt_m_release_before"
# `OPTIMIZE` executes the queued assignment of the partition; the merge fails after writing its blob, and its
# `M-RELEASE` fails, so the claim stays with this process, untracked: the self-cleanup releases it.
$CLICKHOUSE_CLIENT $SETTINGS -q "OPTIMIZE TABLE scmt_sched PARTITION 3 FINAL" 2>&1 | grep -o -m1 "ABORTED"
for failpoint in scmt_merge_after_blob_write scmt_m_release_before; do
    [ "$(q "SELECT enabled FROM system.fail_points WHERE name = '${failpoint}'")" == "0" ] || echo "FAIL: failpoint ${failpoint} was not triggered"
done
merge_blobset=$(comm -13 <(echo "$blobsets_before") <(list_blobsets) | head -n 1)
echo "owner $(wait_for "field '$a3' 'owner node'" none), blobset $(field "$a3" blobset), attempts $(field "$a3" attempts)"
echo "last exception: $(field "$a3" 'last exception')"
echo "merge blobset: $(q "SELECT substring(value, 2, 1) FROM system.zookeeper WHERE path = '/clickhouse/scmt/blobsets' AND name = '${merge_blobset}'")"

echo "-- 6. the self-cleanup never releases a claim that the process tracks"
q "SYSTEM ENABLE FAILPOINT scmt_merge_after_claim"
( $CLICKHOUSE_CLIENT $SETTINGS -q "OPTIMIZE TABLE scmt_sched PARTITION 3 FINAL" > "$out_file" 2>&1; echo "rc=$?" >> "$out_file" ) &
optimize_pid=$!
q "SYSTEM WAIT FAILPOINT scmt_merge_after_claim PAUSE"
owner=$(field "$a3" 'owner node')
echo "claimed by this server: $([ "$owner" != "none" ] && [ "$owner" != "-" ] && echo 1 || echo 0), attempts $(field "$a3" attempts)"
q "SYSTEM SCMT SELF CLEANUP"
echo "still claimed after the self-cleanup: $([ "$(field "$a3" 'owner node')" == "$owner" ] && echo 1 || echo 0)"
q "SYSTEM NOTIFY FAILPOINT scmt_merge_after_claim"
wait "$optimize_pid"
cat "$out_file"
echo "assignment: $(field "$a3" type), partition 3 merged: $(parts_of 3 | cut -f 2)"
q "SELECT count(), sum(k) FROM scmt_sched"

echo "-- 7. R1, IBS1 and the catalog check"
q "SYSTEM DISABLE FAILPOINT scmt_merge_executor_idle"
q "
    SELECT count() FROM system.zookeeper WHERE path = '/clickhouse/scmt/blobsets'
        AND ((substring(value, 2, 1) IN ('W', 'C') AND numChildren != 1) OR (substring(value, 2, 1) IN ('A', 'D') AND numChildren != 0));
    SELECT count() FROM system.zookeeper WHERE path = '/clickhouse/scmt/blobsets'
        AND ((substring(value, 2, 1) = 'W' AND version != 0) OR (substring(value, 2, 1) IN ('C', 'A') AND version != 1)
            OR (substring(value, 2, 1) = 'D' AND version != 2));
"
q "SYSTEM CHECK SCMT CATALOG scmt_sched"

q "DROP TABLE scmt_sched SYNC"
