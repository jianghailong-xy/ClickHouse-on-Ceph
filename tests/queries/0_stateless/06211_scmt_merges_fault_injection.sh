#!/usr/bin/env bash
# Tags: no-ordinary-database, no-fasttest, no-parallel
# no-ordinary-database: `SharedCatalogMergeTree` requires a table UUID.
# no-fasttest: needs Keeper.
# no-parallel: arms server-global failpoints, runs `SYSTEM SCMT GC`, and removes the server's scheduler leader candidate.
#
# P1.18: Background merges, scheduler eligibility and leader election (`T/leaders/scheduler`, `SCHED-FENCE`), fault
# injection on `MergeSharedCatalogTask` and `M-MERGE` (design sections 5.16, 7.2, 8.1; protocol sections 3.6, 7.2;
# fault-injection test plan sections 3.1, 3.2), GC collection of old merged source parts and abandoned merge blobsets,
# R1 / IBS1 / `SYSTEM CHECK SCMT CATALOG`.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

disk_name="${CLICKHOUSE_TEST_UNIQUE_NAME}_scmt"
disk_path="${CLICKHOUSE_DISKS_FILES%/}/${CLICKHOUSE_TEST_UNIQUE_NAME}_blobs/"
disk_definition="disk = disk(name = '${disk_name}', type = 'object_storage', object_storage_type = 'local_blob_storage', metadata_type = 'local', path = '${disk_path}')"
node_dir="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_node2"
out_dir="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_out"
rm -rf "$node_dir" "$disk_path" "$out_dir"
mkdir -p "$node_dir" "$out_dir"

cleanup()
{
    $CLICKHOUSE_CLIENT -q "SYSTEM NOTIFY FAILPOINT scmt_m_merge_leader_lost" >/dev/null 2>&1 || true
    $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE ALL FAILPOINTS" >/dev/null 2>&1 || true
    $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS scmt_bg_merge SYNC" >/dev/null 2>&1 || true
    $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS scmt_merge_fi SYNC" >/dev/null 2>&1 || true
    rm -rf "$node_dir" "$disk_path" "$out_dir"
}
trap cleanup EXIT

# Pin `async_insert = 0`, `insert_deduplicate = 1`, single-part inserts (`max_insert_threads = 1`, `optimize_on_insert = 0`),
# zero random Keeper fault injection (this test injects explicit failpoints), and strict `OPTIMIZE` no-op checks under randomized settings.
SETTINGS="--async_insert=0 --insert_deduplicate=1 --max_insert_threads=1 --optimize_on_insert=0 --insert_keeper_fault_injection_probability=0 --scmt_keeper_fault_injection_probability=0 --optimize_throw_if_noop=1 --optimize_skip_merged_partitions=0"

function q()
{
    $CLICKHOUSE_CLIENT $SETTINGS -q "$1"
}

keeper_host=$($CLICKHOUSE_CLIENT -q "SELECT host FROM system.zookeeper_connection WHERE name = 'default'")
keeper_port=$($CLICKHOUSE_CLIENT -q "SELECT port FROM system.zookeeper_connection WHERE name = 'default'")
keeper_identity=""
# Probe `/clickhouse`, which exists from server start and requires auth. `ls '/'` succeeds without
# credentials, and `ls '/clickhouse/scmt'` returns `No node` on a fresh Keeper, so either misses auth.
env -u CLICKHOUSE_KEEPER_IDENTITY ${CLICKHOUSE_BINARY} keeper-client --host "$keeper_host" --port "$keeper_port" -q "ls '/clickhouse'" 2>&1 | grep -q "Not authenticated" && keeper_identity="clickhouse:withauth"
keeper_client=(${CLICKHOUSE_BINARY} keeper-client --host "$keeper_host" --port "$keeper_port")
[ -n "$keeper_identity" ] && keeper_client+=(--identity "$keeper_identity")
identity_xml=""
[ -n "$keeper_identity" ] && identity_xml="<identity>${keeper_identity}</identity>"

function list_blobsets()
{
    $CLICKHOUSE_CLIENT -q "SELECT name FROM system.zookeeper WHERE path = '/clickhouse/scmt/blobsets' ORDER BY name"
}

function diff_new_blobset()
{
    local before=$1 after=$2
    comm -13 <(printf '%s\n' "$before" | grep .) <(printf '%s\n' "$after" | grep .) | head -n 1
}

function blobset_state()
{
    local b=$1 state files
    state=$($CLICKHOUSE_CLIENT -q "SELECT substring(value, 2, 1) FROM system.zookeeper WHERE path = '/clickhouse/scmt/blobsets' AND name = '${b}'")
    files=$(find "$disk_path" -type f -path "*${b}*" 2>/dev/null | wc -l)
    echo "${state:--}$([ "$files" -gt 0 ] && echo '+' || echo '0')"
}

function gc_until()
{
    local query=$1 expected=$2 result=""
    for _ in $(seq 1 300); do
        $CLICKHOUSE_CLIENT --send_logs_level=fatal -q "SYSTEM SCMT GC" >/dev/null 2>&1 || true
        result=$(eval "$query")
        [ "$result" == "$expected" ] && break
        sleep 0.2
    done
    echo "$result"
}

function invariants()
{
    $CLICKHOUSE_CLIENT -q "
        SELECT 'R1 violations', count() FROM system.zookeeper WHERE path = '/clickhouse/scmt/blobsets'
            AND ((substring(value, 2, 1) IN ('W', 'C') AND numChildren != 1) OR (substring(value, 2, 1) IN ('A', 'D') AND numChildren != 0));
        SELECT 'IBS1 violations', count() FROM system.zookeeper WHERE path = '/clickhouse/scmt/blobsets'
            AND ((substring(value, 2, 1) = 'W' AND version != 0) OR (substring(value, 2, 1) IN ('C', 'A') AND version != 1)
                OR (substring(value, 2, 1) = 'D' AND version != 2));
    "
}

function assert_consumed()
{
    local enabled
    enabled=$(q "SELECT enabled FROM system.fail_points WHERE name = '$1'")
    [ "$enabled" == "0" ] || echo "FAIL: failpoint $1 was not triggered (enabled=$enabled)"
}

echo "-- 1. background merge convergence without OPTIMIZE"
$CLICKHOUSE_CLIENT -q "
    DROP TABLE IF EXISTS scmt_bg_merge SYNC;
    CREATE TABLE scmt_bg_merge (k UInt64, p UInt8) ENGINE = SharedCatalogMergeTree PARTITION BY p ORDER BY k SETTINGS ${disk_definition};
"
for i in 0 1 2 3 4 5; do
    q "INSERT INTO scmt_bg_merge VALUES (${i}, 1)"
done
bg_parts=""
for _ in $(seq 1 600); do
    bg_parts=$($CLICKHOUSE_CLIENT -q "SELECT count(), max(level) > 0 FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_bg_merge' AND active")
    [ "$bg_parts" == $'1\t1' ] && break
    sleep 0.2
done
echo "background converged: ${bg_parts}"
$CLICKHOUSE_CLIENT -q "SELECT count(), sum(k) FROM scmt_bg_merge"
$CLICKHOUSE_CLIENT -q "SYSTEM CHECK SCMT CATALOG scmt_bg_merge"
$CLICKHOUSE_CLIENT -q "DROP TABLE scmt_bg_merge SYNC"

echo "-- 2. scheduler eligibility and leader election"
# `max_bytes_to_merge_at_max_space_in_pool = 0` keeps background merges from racing explicit OPTIMIZE fault tests.
# Pin P2.4 retry settings: randomized `max_merge_attempts` / backoff would either cancel the leftover
# leader-lost assignment or delay its retry past the wait below, and the later races need an exact catalog `log_delta`.
$CLICKHOUSE_CLIENT -q "
    DROP TABLE IF EXISTS scmt_merge_fi SYNC;
    CREATE TABLE scmt_merge_fi (k UInt64, p UInt8) ENGINE = SharedCatalogMergeTree PARTITION BY p ORDER BY k
    SETTINGS ${disk_definition}, max_bytes_to_merge_at_max_space_in_pool = 0,
        max_merge_attempts = 5,
        merge_failure_backoff_initial_ms = 200,
        merge_failure_backoff_max_ms = 400;
"
uuid=$(q "SELECT uuid FROM system.tables WHERE database = currentDatabase() AND name = 'scmt_merge_fi'")
table_root="/clickhouse/scmt/tables/${uuid}"
node2_definition=$(q "SHOW CREATE TABLE scmt_merge_fi FORMAT TSVRaw" \
    | sed -e 's/^CREATE TABLE [^ (]*//' -e "s|disk = disk([^)]*)|${disk_definition}|")

function log_entries()
{
    q "SELECT count() FROM system.zookeeper WHERE path = '${table_root}/log'"
}
function log_tip()
{
    q "SELECT max(toUInt64(substring(name, 7))) FROM system.zookeeper WHERE path = '${table_root}/log'"
}
function rows_in()
{
    local tip
    tip=$(log_tip)
    $CLICKHOUSE_CLIENT $SETTINGS --scmt_min_catalog_version="$tip" -q "SELECT count() FROM scmt_merge_fi WHERE p = $1"
}
function part_in()
{
    q "SELECT name FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_merge_fi' AND active AND partition = '$1' ORDER BY min_block_number LIMIT 1"
}
function table_fence_version()
{
    q "SELECT version FROM system.zookeeper WHERE path = '${table_root}' AND name = 'table_fence'"
}
function run_node2()
{
    local eligible=$1 query=$2
    cat > "$node_dir/config.xml" <<EOF
<clickhouse>
    <zookeeper>
        <node>
            <host>${keeper_host}</host>
            <port>${keeper_port}</port>
        </node>
        ${identity_xml}
    </zookeeper>
    <shared_catalog>
        <node_id>${CLICKHOUSE_TEST_UNIQUE_NAME}-node2</node_id>
        <scheduler_eligible>${eligible}</scheduler_eligible>
    </shared_catalog>
    <custom_local_disks_base_directory>${CLICKHOUSE_DISKS_FILES}</custom_local_disks_base_directory>
</clickhouse>
EOF
    rm -rf "$node_dir/data"
    ${CLICKHOUSE_BINARY} local --config-file "$node_dir/config.xml" --path "$node_dir/data" -q "
        CREATE DATABASE d ENGINE = Atomic;
        ATTACH TABLE d.scmt_merge_fi UUID '${uuid}' ${node2_definition};
        SET async_insert = 0, insert_deduplicate = 1, optimize_on_insert = 0, insert_keeper_fault_injection_probability = 0, scmt_keeper_fault_injection_probability = 0, optimize_throw_if_noop = 1, optimize_skip_merged_partitions = 0;
        ${query}"
}
function start_background()
{
    rm -f "$out_dir/bg.out"
    ( $CLICKHOUSE_CLIENT $SETTINGS -q "$1" > "$out_dir/bg.out" 2>&1; echo "rc=$?" >> "$out_dir/bg.out" ) &
    bg_pid=$!
}
function wait_background()
{
    wait "$bg_pid" || true
    bg_result=$(grep -o -m1 -E "ABORTED|NOT_A_LEADER|NO_SUCH_DATA_PART|LOGICAL_ERROR|UNKNOWN_STATUS_OF_TRANSACTION" "$out_dir/bg.out" || grep -o "rc=0" "$out_dir/bg.out" || true)
}

q "INSERT INTO scmt_merge_fi VALUES (1, 0)"
q "INSERT INTO scmt_merge_fi VALUES (2, 0)"
entries=$(log_entries)
q "DETACH TABLE scmt_merge_fi SYNC"
# Sole node with scheduler_eligible = 0 must NOT elect itself leader even with zero other candidates.
run_node2 0 "OPTIMIZE TABLE d.scmt_merge_fi PARTITION 0 FINAL;" 2>&1 | grep -o -m1 "NOT_A_LEADER"
echo "sole_eligible_0_log_delta $(( $(log_entries) - entries ))"
# Sole node with scheduler_eligible = 1 elects itself leader and commits the merge.
run_node2 1 "OPTIMIZE TABLE d.scmt_merge_fi PARTITION 0 FINAL;"
echo "sole_eligible_1_log_delta $(( $(log_entries) - entries ))"
# Ensure node2's ephemeral scheduler candidate is gone before node1 re-attaches and claims leadership.
for _ in $(seq 1 100); do
    [ "$(q "SELECT count() FROM system.zookeeper WHERE path = '${table_root}/leaders/scheduler'")" == "0" ] && break
    sleep 0.1
done
q "ATTACH TABLE scmt_merge_fi"
q "OPTIMIZE TABLE scmt_merge_fi PARTITION 0 FINAL"
q "SELECT count() FROM system.zookeeper WHERE path = '${table_root}/leaders/scheduler'"
# While node1 holds leadership, an eligible node2 loses the election and fails with NOT_A_LEADER.
run_node2 1 "OPTIMIZE TABLE d.scmt_merge_fi PARTITION 0 FINAL;" 2>&1 | grep -o -m1 "NOT_A_LEADER"
# Ensure node2's ephemeral scheduler candidate is gone after exit.
for _ in $(seq 1 100); do
    [ "$(q "SELECT count() FROM system.zookeeper WHERE path = '${table_root}/leaders/scheduler'")" == "1" ] && break
    sleep 0.1
done
q "SELECT count() FROM system.zookeeper WHERE path = '${table_root}/leaders/scheduler'"

echo "-- 3. blob, manifest, and commit failpoints (after_blob_write, after_manifest_write, _before, _after, _late)"
q "INSERT INTO scmt_merge_fi VALUES (100, 1)"
q "INSERT INTO scmt_merge_fi VALUES (101, 1)"
entries=$(log_entries)
before_bs=$(list_blobsets)
q "SYSTEM ENABLE FAILPOINT scmt_merge_after_blob_write"
$CLICKHOUSE_CLIENT $SETTINGS -q "OPTIMIZE TABLE scmt_merge_fi PARTITION 1 FINAL" 2>&1 | grep -q "ABORTED" || echo "FAIL: after_blob_write did not return ABORTED"
assert_consumed scmt_merge_after_blob_write
abandoned_bs_1=$(diff_new_blobset "$before_bs" "$(list_blobsets)")
echo "after_blob_write: bs $(blobset_state "$abandoned_bs_1"), log_delta $(( $(log_entries) - entries )), rows $(rows_in 1)"

q "INSERT INTO scmt_merge_fi VALUES (200, 2)"
q "INSERT INTO scmt_merge_fi VALUES (201, 2)"
entries=$(log_entries)
before_bs=$(list_blobsets)
q "SYSTEM ENABLE FAILPOINT scmt_merge_after_manifest_write"
$CLICKHOUSE_CLIENT $SETTINGS -q "OPTIMIZE TABLE scmt_merge_fi PARTITION 2 FINAL" 2>&1 | grep -q "ABORTED" || echo "FAIL: after_manifest_write did not return ABORTED"
assert_consumed scmt_merge_after_manifest_write
abandoned_bs_2=$(diff_new_blobset "$before_bs" "$(list_blobsets)")
echo "after_manifest_write: bs $(blobset_state "$abandoned_bs_2"), log_delta $(( $(log_entries) - entries )), rows $(rows_in 2)"

before_bs=$(list_blobsets)
q "INSERT INTO scmt_merge_fi VALUES (300, 3)"
src_bs_3=$(diff_new_blobset "$before_bs" "$(list_blobsets)")
q "INSERT INTO scmt_merge_fi VALUES (301, 3)"
entries=$(log_entries)
before_bs=$(list_blobsets)
q "SYSTEM ENABLE FAILPOINT scmt_m_merge_before"
q "OPTIMIZE TABLE scmt_merge_fi PARTITION 3 FINAL"
assert_consumed scmt_m_merge_before
merged_res_bs_3=$(diff_new_blobset "$before_bs" "$(list_blobsets)")
echo "m_merge_before: log_delta $(( $(log_entries) - entries )), parts $(q "SELECT count(), max(level) > 0 FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_merge_fi' AND partition = '3' AND active"), sum $(q "SELECT count(), sum(k) FROM scmt_merge_fi WHERE p = 3")"

q "INSERT INTO scmt_merge_fi VALUES (400, 4)"
q "INSERT INTO scmt_merge_fi VALUES (401, 4)"
entries=$(log_entries)
q "SYSTEM ENABLE FAILPOINT scmt_m_merge_after"
q "OPTIMIZE TABLE scmt_merge_fi PARTITION 4 FINAL"
assert_consumed scmt_m_merge_after
echo "m_merge_after: log_delta $(( $(log_entries) - entries )), parts $(q "SELECT count(), max(level) > 0 FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_merge_fi' AND partition = '4' AND active"), sum $(q "SELECT count(), sum(k) FROM scmt_merge_fi WHERE p = 4")"

q "INSERT INTO scmt_merge_fi VALUES (500, 5)"
q "INSERT INTO scmt_merge_fi VALUES (501, 5)"
entries=$(log_entries)
q "SYSTEM ENABLE FAILPOINT scmt_m_merge_late"
q "OPTIMIZE TABLE scmt_merge_fi PARTITION 5 FINAL"
assert_consumed scmt_m_merge_late
echo "m_merge_late: log_delta $(( $(log_entries) - entries )), parts $(q "SELECT count(), max(level) > 0 FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_merge_fi' AND partition = '5' AND active"), sum $(q "SELECT count(), sum(k) FROM scmt_merge_fi WHERE p = 5")"

echo "-- 4. GC collects old merged source parts and abandoned merge blobsets while keeping merged result"
for _ in $(seq 1 1200); do
    $CLICKHOUSE_CLIENT --send_logs_level=fatal -q "SYSTEM SCMT GC" >/dev/null 2>&1 && break
    sleep 0.1
done
echo "abandoned_bs_1 after GC: $(gc_until "blobset_state '$abandoned_bs_1'" "-0")"
echo "abandoned_bs_2 after GC: $(gc_until "blobset_state '$abandoned_bs_2'" "-0")"
echo "src_bs_3 after GC: $(gc_until "blobset_state '$src_bs_3'" "-0")"
echo "merged_res_bs_3 intact: $(blobset_state "$merged_res_bs_3")"
q "SELECT count(), sum(k) FROM scmt_merge_fi WHERE p = 3"
invariants
$CLICKHOUSE_CLIENT -q "SYSTEM CHECK SCMT CATALOG scmt_merge_fi"

echo "-- 5. scmt_m_merge_leader_lost races (candidate removal, DROP PARTITION, DROP PART, concurrent INSERT, TRUNCATE)"
q "INSERT INTO scmt_merge_fi VALUES (600, 6)"
q "INSERT INTO scmt_merge_fi VALUES (601, 6)"
entries=$(log_entries)
q "SYSTEM ENABLE FAILPOINT scmt_m_merge_leader_lost"
start_background "OPTIMIZE TABLE scmt_merge_fi PARTITION 6 FINAL"
q "SYSTEM WAIT FAILPOINT scmt_m_merge_leader_lost PAUSE"
cand=$(q "SELECT name FROM system.zookeeper WHERE path = '${table_root}/leaders/scheduler' ORDER BY name LIMIT 1")
"${keeper_client[@]}" -q "rm '${table_root}/leaders/scheduler/${cand}'" >/dev/null
# The merge itself is done, only its commit is left. Stopped merges keep the background pool from claiming the released
# assignment again: after the backoff of 200 ms it would commit the merge, possibly before `log_delta` is read.
q "SYSTEM STOP MERGES scmt_merge_fi"
q "SYSTEM NOTIFY FAILPOINT scmt_m_merge_leader_lost"
wait_background
echo "leader_lost: ${bg_result}, log_delta $(( $(log_entries) - entries )), rows $(rows_in 6)"
assert_consumed scmt_m_merge_leader_lost
q "SYSTEM START MERGES scmt_merge_fi"
# Re-win scheduler leadership synchronously.
q "OPTIMIZE TABLE scmt_merge_fi PARTITION 0 FINAL"
# The aborted partition-6 OPTIMIZE released its assignment; `M-CANCEL` needs the lost leadership, so the
# assignment stays queued and is retried after the P2.4 backoff. Wait for that merge before the later
# races, whose catalog `log_delta` is exact.
p6_parts=""
for _ in $(seq 1 600); do
    p6_parts=$(q "SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_merge_fi' AND active AND partition = '6'")
    [ "$p6_parts" == "1" ] && break
    sleep 0.1
done
[ "$p6_parts" == "1" ] || echo "FAIL: partition 6 still has ${p6_parts} parts after leader_lost retry"

q "INSERT INTO scmt_merge_fi VALUES (700, 7)"
q "INSERT INTO scmt_merge_fi VALUES (701, 7)"
entries=$(log_entries)
q "SYSTEM ENABLE FAILPOINT scmt_m_merge_leader_lost"
start_background "OPTIMIZE TABLE scmt_merge_fi PARTITION 7 FINAL"
q "SYSTEM WAIT FAILPOINT scmt_m_merge_leader_lost PAUSE"
run_node2 0 "ALTER TABLE d.scmt_merge_fi DROP PARTITION 7;"
q "SYSTEM NOTIFY FAILPOINT scmt_m_merge_leader_lost"
wait_background
echo "drop_partition race: ${bg_result}, log_delta $(( $(log_entries) - entries )), rows $(rows_in 7)"
assert_consumed scmt_m_merge_leader_lost

q "INSERT INTO scmt_merge_fi VALUES (800, 8)"
q "INSERT INTO scmt_merge_fi VALUES (801, 8)"
part_to_drop=$(part_in 8)
entries=$(log_entries)
q "SYSTEM ENABLE FAILPOINT scmt_m_merge_leader_lost"
start_background "OPTIMIZE TABLE scmt_merge_fi PARTITION 8 FINAL"
q "SYSTEM WAIT FAILPOINT scmt_m_merge_leader_lost PAUSE"
run_node2 0 "ALTER TABLE d.scmt_merge_fi DROP PART '${part_to_drop}';"
q "SYSTEM NOTIFY FAILPOINT scmt_m_merge_leader_lost"
wait_background
echo "drop_part race: ${bg_result}, log_delta $(( $(log_entries) - entries )), rows $(rows_in 8), sum $($CLICKHOUSE_CLIENT $SETTINGS --scmt_min_catalog_version="$(log_tip)" -q "SELECT sum(k) FROM scmt_merge_fi WHERE p = 8")"
assert_consumed scmt_m_merge_leader_lost

q "INSERT INTO scmt_merge_fi VALUES (900, 9)"
q "INSERT INTO scmt_merge_fi VALUES (901, 9)"
q "SYSTEM ENABLE FAILPOINT scmt_m_merge_leader_lost"
start_background "OPTIMIZE TABLE scmt_merge_fi PARTITION 9 FINAL"
q "SYSTEM WAIT FAILPOINT scmt_m_merge_leader_lost PAUSE"
run_node2 0 "INSERT INTO d.scmt_merge_fi VALUES (902, 9);"
q "SYSTEM NOTIFY FAILPOINT scmt_m_merge_leader_lost"
wait_background
echo "concurrent_insert race: ${bg_result}, rows $(rows_in 9), sum $($CLICKHOUSE_CLIENT $SETTINGS --scmt_min_catalog_version="$(log_tip)" -q "SELECT sum(k) FROM scmt_merge_fi WHERE p = 9")"
assert_consumed scmt_m_merge_leader_lost

tf_before=$(table_fence_version)
q "SYSTEM ENABLE FAILPOINT scmt_m_merge_leader_lost"
start_background "OPTIMIZE TABLE scmt_merge_fi PARTITION 9 FINAL"
q "SYSTEM WAIT FAILPOINT scmt_m_merge_leader_lost PAUSE"
run_node2 0 "TRUNCATE TABLE d.scmt_merge_fi;"
q "SYSTEM NOTIFY FAILPOINT scmt_m_merge_leader_lost"
wait_background
echo "truncate race: ${bg_result}, total_rows $($CLICKHOUSE_CLIENT $SETTINGS --scmt_min_catalog_version="$(log_tip)" -q "SELECT count() FROM scmt_merge_fi"), table_fence +$(( $(table_fence_version) - tf_before ))"
assert_consumed scmt_m_merge_leader_lost

echo "-- 6. final GC and invariants"
echo "remaining parts after GC: $(gc_until "$CLICKHOUSE_CLIENT -q \"SELECT count() FROM system.zookeeper WHERE path = '${table_root}/parts'\"" "0")"
invariants
$CLICKHOUSE_CLIENT -q "SYSTEM CHECK SCMT CATALOG scmt_merge_fi"

$CLICKHOUSE_CLIENT -q "DROP TABLE scmt_merge_fi SYNC"
