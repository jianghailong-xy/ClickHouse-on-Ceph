#!/usr/bin/env bash
# Tags: no-ordinary-database, no-fasttest, no-parallel
# no-ordinary-database: `SharedCatalogMergeTree` requires a table UUID.
# no-fasttest: needs Keeper and object storage.
# no-parallel: arms server-global failpoints (`scmt_insert_commit_lose_response`, `scmt_insert_commit_before_resolve`).
#
# P1.9 / P5.3: an `INSERT` whose `M-INSERT` commit applied, whose Keeper response was lost, and whose part was
# consumed by a merge or detached by `DETACH PART` before outcome resolution must report success with its rows
# present once (protocol section 3.6, step 4).

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

disk_name="${CLICKHOUSE_TEST_UNIQUE_NAME}_consumed"
disk_path="${CLICKHOUSE_DISKS_FILES%/}/${CLICKHOUSE_TEST_UNIQUE_NAME}_consumed_blobs/"
disk_definition="disk = disk(name = '${disk_name}', type = 'object_storage', object_storage_type = 'local_blob_storage', metadata_type = 'local', path = '${disk_path}')"
rm -rf "$disk_path"

cleanup()
{
    $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT scmt_insert_commit_lose_response" >/dev/null 2>&1 || true
    $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT scmt_insert_commit_before_resolve" >/dev/null 2>&1 || true
    wait
    $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS scmt_consumed SYNC" >/dev/null 2>&1 || true
    rm -rf "$disk_path"
}
trap cleanup EXIT

# Pinned settings:
# - `async_insert=0`, `max_insert_threads=1`, `optimize_on_insert=0`: one synchronous `InsertCommit` per `INSERT`.
# - `deduplicate_insert=backward_compatible_choice`: keeps `insert_deduplicate=1` active for the dedup case even under randomized settings.
# - `insert_keeper_fault_injection_probability=0`, `scmt_keeper_fault_injection_probability=0`: prevents random faults from consuming the `ONCE` failpoints early.
# - `insert_keeper_max_retries=5`: ensures iteration 1 enters outcome resolution and hits `scmt_insert_commit_before_resolve` even under randomized settings.
# - `mutations_sync=1`, `alter_sync=1`: synchronous `DETACH` and `ATTACH`.
SETTINGS="--async_insert=0 --max_insert_threads=1 --optimize_on_insert=0 --deduplicate_insert=backward_compatible_choice --insert_keeper_fault_injection_probability=0 --scmt_keeper_fault_injection_probability=0 --insert_keeper_max_retries=5 --mutations_sync=1 --alter_sync=1"

# `merges_executor = 'local'`: runs `OPTIMIZE` merges in-process on a single server even under randomized settings.
$CLICKHOUSE_CLIENT $SETTINGS -q "
    DROP TABLE IF EXISTS scmt_consumed SYNC;
    CREATE TABLE scmt_consumed (p UInt8, k UInt64)
    ENGINE = SharedCatalogMergeTree PARTITION BY p ORDER BY k
    SETTINGS ${disk_definition}, merges_executor = 'local';
    SYSTEM STOP MERGES scmt_consumed;
    INSERT INTO scmt_consumed VALUES (0, 1);
"

# 1. Merge consumes the committed part (with deduplication) before outcome resolution.
$CLICKHOUSE_CLIENT $SETTINGS -q "SYSTEM ENABLE FAILPOINT scmt_insert_commit_lose_response"
$CLICKHOUSE_CLIENT $SETTINGS -q "SYSTEM ENABLE FAILPOINT scmt_insert_commit_before_resolve"
$CLICKHOUSE_CLIENT $SETTINGS --insert_deduplicate=1 --insert_deduplication_token='p0-k2' -q "INSERT INTO scmt_consumed VALUES (0, 2)" &
ins_pid=$!
$CLICKHOUSE_CLIENT $SETTINGS -q "SYSTEM WAIT FAILPOINT scmt_insert_commit_before_resolve PAUSE"
$CLICKHOUSE_CLIENT $SETTINGS -q "
    SYSTEM SYNC REPLICA scmt_consumed;
    SYSTEM START MERGES scmt_consumed;
    OPTIMIZE TABLE scmt_consumed PARTITION 0 FINAL;
    SYSTEM STOP MERGES scmt_consumed;
    SELECT 'merge_while_paused', count(), min(level) > 0
    FROM system.parts
    WHERE database = currentDatabase() AND table = 'scmt_consumed' AND partition_id = '0' AND active;
"
$CLICKHOUSE_CLIENT $SETTINGS -q "SYSTEM NOTIFY FAILPOINT scmt_insert_commit_before_resolve"
if wait "$ins_pid"; then
    echo "merge_dedup_insert: ok"
else
    echo "merge_dedup_insert: FAILED"
fi
$CLICKHOUSE_CLIENT $SETTINGS -q "
    SELECT 'merge_dedup_rows', count(), sum(k), groupArray(k)
    FROM (SELECT k FROM scmt_consumed WHERE p = 0 ORDER BY k);
"

# 2. Merge consumes the committed part (without deduplication) before outcome resolution.
$CLICKHOUSE_CLIENT $SETTINGS -q "SYSTEM ENABLE FAILPOINT scmt_insert_commit_lose_response"
$CLICKHOUSE_CLIENT $SETTINGS -q "SYSTEM ENABLE FAILPOINT scmt_insert_commit_before_resolve"
$CLICKHOUSE_CLIENT $SETTINGS --insert_deduplicate=0 -q "INSERT INTO scmt_consumed VALUES (0, 3)" &
ins_pid=$!
$CLICKHOUSE_CLIENT $SETTINGS -q "SYSTEM WAIT FAILPOINT scmt_insert_commit_before_resolve PAUSE"
$CLICKHOUSE_CLIENT $SETTINGS -q "
    SYSTEM SYNC REPLICA scmt_consumed;
    SYSTEM START MERGES scmt_consumed;
    OPTIMIZE TABLE scmt_consumed PARTITION 0 FINAL;
    SYSTEM STOP MERGES scmt_consumed;
    SELECT 'merge_nodedup_while_paused', count(), min(level) >= 2
    FROM system.parts
    WHERE database = currentDatabase() AND table = 'scmt_consumed' AND partition_id = '0' AND active;
"
$CLICKHOUSE_CLIENT $SETTINGS -q "SYSTEM NOTIFY FAILPOINT scmt_insert_commit_before_resolve"
if wait "$ins_pid"; then
    echo "merge_nodedup_insert: ok"
else
    echo "merge_nodedup_insert: FAILED"
fi
$CLICKHOUSE_CLIENT $SETTINGS -q "
    SELECT 'merge_nodedup_rows', count(), sum(k), groupArray(k)
    FROM (SELECT k FROM scmt_consumed WHERE p = 0 ORDER BY k);
"

# 3. `DETACH PART` removes the committed part (without deduplication) before outcome resolution.
$CLICKHOUSE_CLIENT $SETTINGS -q "SYSTEM ENABLE FAILPOINT scmt_insert_commit_lose_response"
$CLICKHOUSE_CLIENT $SETTINGS -q "SYSTEM ENABLE FAILPOINT scmt_insert_commit_before_resolve"
$CLICKHOUSE_CLIENT $SETTINGS --insert_deduplicate=0 -q "INSERT INTO scmt_consumed VALUES (1, 10)" &
ins_pid=$!
$CLICKHOUSE_CLIENT $SETTINGS -q "SYSTEM WAIT FAILPOINT scmt_insert_commit_before_resolve PAUSE"
$CLICKHOUSE_CLIENT $SETTINGS -q "SYSTEM SYNC REPLICA scmt_consumed"
part_name=$($CLICKHOUSE_CLIENT $SETTINGS -q "SELECT name FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_consumed' AND partition_id = '1' AND active")
if [ -z "$part_name" ]; then
    echo "detach_while_paused: missing committed part"
else
    $CLICKHOUSE_CLIENT $SETTINGS -q "ALTER TABLE scmt_consumed DETACH PART '${part_name}'"
    $CLICKHOUSE_CLIENT $SETTINGS -q "
        SELECT 'detach_while_paused',
            (SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_consumed' AND partition_id = '1' AND active),
            (SELECT count() FROM system.detached_parts WHERE database = currentDatabase() AND table = 'scmt_consumed' AND partition_id = '1');
    "
fi
$CLICKHOUSE_CLIENT $SETTINGS -q "SYSTEM NOTIFY FAILPOINT scmt_insert_commit_before_resolve"
if wait "$ins_pid"; then
    echo "detach_insert: ok"
else
    echo "detach_insert: FAILED"
fi
$CLICKHOUSE_CLIENT $SETTINGS -q "
    SELECT 'detach_before_attach',
        (SELECT count() FROM scmt_consumed WHERE p = 1),
        (SELECT count() FROM system.detached_parts WHERE database = currentDatabase() AND table = 'scmt_consumed' AND partition_id = '1');
"
if [ -n "$part_name" ]; then
    $CLICKHOUSE_CLIENT $SETTINGS -q "ALTER TABLE scmt_consumed ATTACH PART '${part_name}'"
fi
$CLICKHOUSE_CLIENT $SETTINGS -q "
    SELECT 'detach_after_attach', count(), sum(k), groupArray(k)
    FROM (SELECT k FROM scmt_consumed WHERE p = 1 ORDER BY k);
"

# 4. `part_log` records all four committed parts under their committed names, and catalog invariants hold.
$CLICKHOUSE_CLIENT $SETTINGS -q "
    SYSTEM FLUSH LOGS part_log;
    SELECT 'part_log_new_parts', count(), countIf(part_name = '' OR part_name LIKE 'tmp_%')
    FROM system.part_log
    WHERE database = currentDatabase() AND table = 'scmt_consumed' AND event_type = 'NewPart' AND error = 0;
    SYSTEM CHECK SCMT CATALOG scmt_consumed;
"
