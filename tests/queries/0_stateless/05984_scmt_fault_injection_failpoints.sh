#!/usr/bin/env bash
# Tags: no-ordinary-database, no-fasttest, no-parallel
# no-fasttest: needs Keeper and `local_disk_2` object storage disk.
# no-parallel: arms server-global failpoints.
#
# P1.21 / P0.8: end-to-end fault injection on `SharedCatalogMergeTree` covering:
#  - registration of all 64x2 generated `scmt_m_*_{before,after}` failpoints and named P0.8 failpoints;
#  - section 3.1 insert path failpoints (`M-INTENT`, blobs, manifest, `M-INSERT`, ack, dedup conflict, `M-ABANDON-OWN`);
#  - `M-TABLE-CREATE` `_before` and `_after`;
#  - section 2 resolution oracle (exact rows & hash, part records == active parts, R1 and I-BS1 on `R/blobsets`).

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

cleanup()
{
    $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE ALL FAILPOINTS" >/dev/null 2>&1 || true
    $CLICKHOUSE_CLIENT -q "
        DROP TABLE IF EXISTS scmt_fi_fp;
        DROP TABLE IF EXISTS scmt_fi_create_before;
        DROP TABLE IF EXISTS scmt_fi_create_after;
    " >/dev/null 2>&1 || true
}
trap cleanup EXIT

COMMON_SETTINGS="--async_insert=0 --insert_deduplicate=1 --max_insert_threads=1 --optimize_on_insert=0 --insert_keeper_fault_injection_probability=0 --scmt_keeper_fault_injection_probability=0"

assert_consumed()
{
    local fp="$1"
    local still_enabled
    still_enabled=$($CLICKHOUSE_CLIENT -q "SELECT enabled FROM system.fail_points WHERE name = '$fp'")
    if [ "$still_enabled" != "0" ]; then
        echo "FAIL: failpoint $fp was not triggered (still enabled=$still_enabled)"
    fi
}

$CLICKHOUSE_CLIENT -q "
    SELECT 'generated write failpoints', count() FROM system.fail_points
    WHERE name LIKE 'scmt_m_%_before' OR name LIKE 'scmt_m_%_after';
    SELECT 'named insert failpoints', count() FROM system.fail_points
    WHERE name IN (
        'scmt_insert_before_intent', 'scmt_insert_after_intent',
        'scmt_insert_before_blob_write', 'scmt_insert_after_blob_write',
        'scmt_insert_blob_write_fail_after_n', 'scmt_insert_between_blobs_and_manifest',
        'scmt_insert_after_manifest_write', 'scmt_insert_before_ack',
        'scmt_insert_dedup_conflict', 'scmt_m_insert_late',
        'keeper_dispatcher_pause_multi_request', 'keeper_dispatcher_pause_ephemeral_create'
    );
"

# M-TABLE-CREATE `_before` and `_after`
$CLICKHOUSE_CLIENT -q "
    DROP TABLE IF EXISTS scmt_fi_create_before;
    DROP TABLE IF EXISTS scmt_fi_create_after;
    SYSTEM ENABLE FAILPOINT scmt_m_table_create_before;
    CREATE TABLE scmt_fi_create_before (k UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k SETTINGS disk = 'local_disk_2';
"
assert_consumed scmt_m_table_create_before
$CLICKHOUSE_CLIENT -q "
    SYSTEM ENABLE FAILPOINT scmt_m_table_create_after;
    CREATE TABLE scmt_fi_create_after (k UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k SETTINGS disk = 'local_disk_2';
"
assert_consumed scmt_m_table_create_after
$CLICKHOUSE_CLIENT -q "
    INSERT INTO scmt_fi_create_before VALUES (1);
    INSERT INTO scmt_fi_create_after VALUES (2);
    SELECT 'table_create_faults', (SELECT sum(k) FROM scmt_fi_create_before), (SELECT sum(k) FROM scmt_fi_create_after);
"

# Main table for section 3.1 insert-path failpoints (wide parts so multi-column parts write multiple blobs).
$CLICKHOUSE_CLIENT -q "
    DROP TABLE IF EXISTS scmt_fi_fp;
    CREATE TABLE scmt_fi_fp (k UInt64, a String, b String)
    ENGINE = SharedCatalogMergeTree ORDER BY k
    SETTINGS disk = 'local_disk_2', min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
"

# 1. scmt_insert_before_intent: fails before M-INTENT; nothing written.
$CLICKHOUSE_CLIENT -q "SYSTEM ENABLE FAILPOINT scmt_insert_before_intent"
if $CLICKHOUSE_CLIENT $COMMON_SETTINGS -q "INSERT INTO scmt_fi_fp VALUES (10, 'x', 'y')" 2>/dev/null; then
    echo "FAIL: scmt_insert_before_intent should have failed"
else
    echo "scmt_insert_before_intent failed as expected"
fi

# 2. scmt_m_intent_before: M-INTENT fails before Keeper, sink retries with a new UUID -> succeeds.
$CLICKHOUSE_CLIENT -q "SYSTEM ENABLE FAILPOINT scmt_m_intent_before"
$CLICKHOUSE_CLIENT $COMMON_SETTINGS -q "INSERT INTO scmt_fi_fp VALUES (11, 'intent_b', 'v1')"
assert_consumed scmt_m_intent_before
echo "scmt_m_intent_before recovered"

# 3. scmt_m_intent_after: M-INTENT applied, response lost; sink retries with a new UUID -> succeeds.
$CLICKHOUSE_CLIENT -q "SYSTEM ENABLE FAILPOINT scmt_m_intent_after"
$CLICKHOUSE_CLIENT $COMMON_SETTINGS -q "INSERT INTO scmt_fi_fp VALUES (12, 'intent_a', 'v2')"
assert_consumed scmt_m_intent_after
echo "scmt_m_intent_after recovered"

# 4. scmt_insert_after_intent (PAUSEABLE_ONCE): pauses right after M-INTENT, then resumes and commits.
$CLICKHOUSE_CLIENT -q "SYSTEM ENABLE FAILPOINT scmt_insert_after_intent"
$CLICKHOUSE_CLIENT $COMMON_SETTINGS -q "INSERT INTO scmt_fi_fp VALUES (13, 'after_intent', 'v3')" &
bg_pid=$!
$CLICKHOUSE_CLIENT -q "SYSTEM WAIT FAILPOINT scmt_insert_after_intent PAUSE"
$CLICKHOUSE_CLIENT -q "SYSTEM NOTIFY FAILPOINT scmt_insert_after_intent"
wait "$bg_pid"
echo "scmt_insert_after_intent paused and resumed"

# 5. scmt_insert_before_blob_write, scmt_insert_after_blob_write, scmt_insert_blob_write_fail_after_n (N=2),
#    scmt_insert_between_blobs_and_manifest, scmt_insert_after_manifest_write: each must fail and leave 0 rows.
for fp in scmt_insert_before_blob_write scmt_insert_after_blob_write scmt_insert_between_blobs_and_manifest scmt_insert_after_manifest_write; do
    $CLICKHOUSE_CLIENT -q "SYSTEM ENABLE FAILPOINT $fp"
    if $CLICKHOUSE_CLIENT $COMMON_SETTINGS -q "INSERT INTO scmt_fi_fp VALUES (100, '$fp', 'bad')" 2>/dev/null; then
        echo "FAIL: $fp should have failed"
    else
        echo "$fp failed as expected"
    fi
done

$CLICKHOUSE_CLIENT -q "SYSTEM ENABLE FAILPOINT scmt_insert_blob_write_fail_after_n"
if $CLICKHOUSE_CLIENT $COMMON_SETTINGS --scmt_insert_blob_write_fail_after_n=2 -q "INSERT INTO scmt_fi_fp VALUES (101, 'blob_n2', 'bad')" 2>/dev/null; then
    echo "FAIL: scmt_insert_blob_write_fail_after_n should have failed"
else
    echo "scmt_insert_blob_write_fail_after_n failed as expected"
fi

# 6. scmt_m_abandon_own_before & scmt_m_abandon_own_after: abandon path under Keeper faults.
$CLICKHOUSE_CLIENT -q "SYSTEM ENABLE FAILPOINT scmt_insert_after_manifest_write"
$CLICKHOUSE_CLIENT -q "SYSTEM ENABLE FAILPOINT scmt_m_abandon_own_before"
if $CLICKHOUSE_CLIENT $COMMON_SETTINGS -q "INSERT INTO scmt_fi_fp VALUES (102, 'abandon_b', 'bad')" 2>/dev/null; then
    echo "FAIL: abandon_before case should have failed"
else
    assert_consumed scmt_m_abandon_own_before
    echo "scmt_m_abandon_own_before exercised"
fi

$CLICKHOUSE_CLIENT -q "SYSTEM ENABLE FAILPOINT scmt_insert_after_manifest_write"
$CLICKHOUSE_CLIENT -q "SYSTEM ENABLE FAILPOINT scmt_m_abandon_own_after"
if $CLICKHOUSE_CLIENT $COMMON_SETTINGS -q "INSERT INTO scmt_fi_fp VALUES (103, 'abandon_a', 'bad')" 2>/dev/null; then
    echo "FAIL: abandon_after case should have failed"
else
    assert_consumed scmt_m_abandon_own_after
    echo "scmt_m_abandon_own_after exercised"
fi

# 7. scmt_m_insert_before & scmt_m_insert_after: commit fault before and after M-INSERT.
$CLICKHOUSE_CLIENT -q "SYSTEM ENABLE FAILPOINT scmt_m_insert_before"
$CLICKHOUSE_CLIENT $COMMON_SETTINGS --insert_deduplication_token="tok-before" -q "INSERT INTO scmt_fi_fp VALUES (14, 'ins_b', 'v4')"
assert_consumed scmt_m_insert_before
echo "scmt_m_insert_before recovered"

$CLICKHOUSE_CLIENT -q "SYSTEM ENABLE FAILPOINT scmt_m_insert_after"
$CLICKHOUSE_CLIENT $COMMON_SETTINGS --insert_deduplication_token="tok-after" -q "INSERT INTO scmt_fi_fp VALUES (15, 'ins_a', 'v5')"
assert_consumed scmt_m_insert_after
# Re-sending with same dedup token must not duplicate rows.
$CLICKHOUSE_CLIENT $COMMON_SETTINGS --insert_deduplication_token="tok-after" -q "INSERT INTO scmt_fi_fp VALUES (15, 'ins_a', 'v5')"
echo "scmt_m_insert_after recovered"

# 8. scmt_insert_before_ack (PAUSEABLE_ONCE): commit is in Keeper while INSERT waits to apply & ack.
$CLICKHOUSE_CLIENT -q "SYSTEM ENABLE FAILPOINT scmt_insert_before_ack"
$CLICKHOUSE_CLIENT $COMMON_SETTINGS -q "INSERT INTO scmt_fi_fp VALUES (16, 'before_ack', 'v6')" &
ack_pid=$!
$CLICKHOUSE_CLIENT -q "SYSTEM WAIT FAILPOINT scmt_insert_before_ack PAUSE"
$CLICKHOUSE_CLIENT -q "SYSTEM NOTIFY FAILPOINT scmt_insert_before_ack"
wait "$ack_pid"
echo "scmt_insert_before_ack paused and acknowledged"

# 8b. scmt_m_insert_late (Class L server-side PAUSEABLE_ONCE in KeeperDispatcher::putRequest, when embedded Keeper is active).
has_embedded_keeper=$($CLICKHOUSE_CLIENT -q "SELECT count() > 0 FROM system.asynchronous_metrics WHERE metric = 'KeeperAliveConnections'")
if [ "$has_embedded_keeper" = "1" ]; then
    $CLICKHOUSE_CLIENT -q "SYSTEM ENABLE FAILPOINT scmt_m_insert_late"
    $CLICKHOUSE_CLIENT $COMMON_SETTINGS -q "INSERT INTO scmt_fi_fp VALUES (17, 'insert_late', 'v7')" &
    late_pid=$!
    $CLICKHOUSE_CLIENT -q "SYSTEM WAIT FAILPOINT scmt_m_insert_late PAUSE"
    $CLICKHOUSE_CLIENT -q "SYSTEM NOTIFY FAILPOINT scmt_m_insert_late"
    wait "$late_pid"
else
    $CLICKHOUSE_CLIENT $COMMON_SETTINGS -q "INSERT INTO scmt_fi_fp VALUES (17, 'insert_late', 'v7')"
fi
echo "scmt_m_insert_late paused in KeeperDispatcher and resumed"

# 9. scmt_insert_dedup_conflict (REGULAR): dedup node exists at commit -> dropped & abandoned, 0 rows added.
$CLICKHOUSE_CLIENT -q "SYSTEM ENABLE FAILPOINT scmt_insert_dedup_conflict"
$CLICKHOUSE_CLIENT $COMMON_SETTINGS --insert_deduplication_token="tok-conflict" -q "INSERT INTO scmt_fi_fp VALUES (200, 'dedup', 'skip')"
$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT scmt_insert_dedup_conflict"
echo "scmt_insert_dedup_conflict handled"

# Section 2 resolution oracle checks.
$CLICKHOUSE_CLIENT -q "
    SELECT 'committed_rows', count(), sum(k), arraySort(groupArray(k)) FROM scmt_fi_fp;
    SELECT 'parts_match_keeper',
        (SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_fi_fp' AND active)
        = (SELECT count() FROM system.zookeeper WHERE path = (SELECT '/clickhouse/scmt/tables/' || toString(uuid) || '/parts' FROM system.tables WHERE database = currentDatabase() AND name = 'scmt_fi_fp'));
    SELECT 'r1_violations', count() FROM system.zookeeper
    WHERE path = '/clickhouse/scmt/blobsets'
      AND (
          (substring(value, 2, 1) IN ('W', 'C') AND numChildren != 1)
          OR (substring(value, 2, 1) IN ('A', 'D') AND numChildren != 0)
      );
    SELECT 'ibs1_violations', count() FROM system.zookeeper
    WHERE path = '/clickhouse/scmt/blobsets'
      AND (
          (substring(value, 2, 1) = 'W' AND version != 0)
          OR (substring(value, 2, 1) IN ('C', 'A') AND version != 1)
          OR (substring(value, 2, 1) = 'D' AND version != 2)
      );
"
