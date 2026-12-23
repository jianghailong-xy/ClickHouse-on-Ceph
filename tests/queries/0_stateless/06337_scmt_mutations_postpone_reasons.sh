#!/usr/bin/env bash
# Tags: no-ordinary-database, no-fasttest, no-parallel
# no-ordinary-database: `SharedCatalogMergeTree` requires a table UUID.
# no-fasttest: needs Keeper.
# no-parallel: arms the server-global failpoints `scmt_merge_after_claim` and `scmt_merge_executor_idle`.
#
# P6.1: `parts_postpone_reasons` of `system.mutations` says for every part of a pending mutation why it is not being
# mutated: from the assignment that has the part as a source, or, without one, from the merge scheduler. The history of
# finished and killed mutations comes from the catalog, so it is the same after the table is attached again.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

disk_name="${CLICKHOUSE_TEST_UNIQUE_NAME}_postpone"
disk_path="${CLICKHOUSE_DISKS_FILES%/}/${CLICKHOUSE_TEST_UNIQUE_NAME}_postpone_blobs/"
disk_definition="disk = disk(name = '${disk_name}', type = 'object_storage', object_storage_type = 'local_blob_storage', metadata_type = 'local', path = '${disk_path}')"
rm -rf "$disk_path"

function resume_after_claim()
{
    $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT scmt_merge_after_claim" >/dev/null 2>&1 || true
}

cleanup()
{
    resume_after_claim
    $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT scmt_merge_executor_idle" >/dev/null 2>&1 || true
    $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS scmt_postpone SYNC" >/dev/null 2>&1 || true
    rm -rf "$disk_path"
}
trap cleanup EXIT

SETTINGS="--async_insert=0 --max_insert_threads=1 --optimize_on_insert=0 --mutations_sync=0 --insert_keeper_fault_injection_probability=0 --scmt_keeper_fault_injection_probability=0"

function q()
{
    $CLICKHOUSE_CLIENT $SETTINGS -q "$1"
}

function wait_for()
{
    local query=$1 expected=$2 result=""
    for _ in $(seq 1 600); do
        result=$(q "$query")
        [ "$result" == "$expected" ] && echo "$result" && return
        sleep 0.1
    done
    echo "$result (expected: $expected)"
    exit 1
}

# The distinct reasons of the pending mutation number `$1` (from 1, in the order of the versions), with the number of
# parts to do and of reasons.
function reasons()
{
    echo "SELECT parts_to_do, length(mapKeys(parts_postpone_reasons)), arraySort(arrayDistinct(mapValues(parts_postpone_reasons))),
            hasAll(parts_to_do_names, mapKeys(parts_postpone_reasons))
        FROM system.mutations WHERE database = currentDatabase() AND table = 'scmt_postpone' AND NOT is_done
        ORDER BY toUInt64(extract(mutation_id, '[0-9]+')) LIMIT 1 OFFSET $(( $1 - 1 ))"
}
function wait_all_done()
{
    wait_for "SELECT countIf(NOT is_done) FROM system.mutations WHERE database = currentDatabase() AND table = 'scmt_postpone'" 0
}

# A failed mutation is not tried again while the test runs.
q "
    DROP TABLE IF EXISTS scmt_postpone SYNC;
    CREATE TABLE scmt_postpone (k UInt64, p UInt8, a UInt64) ENGINE = SharedCatalogMergeTree PARTITION BY p ORDER BY k
    SETTINGS ${disk_definition}, merges_executor = 'local', max_bytes_to_merge_at_max_space_in_pool = 0,
        merge_failure_backoff_initial_ms = 3600000, merge_failure_backoff_max_ms = 3600000;
" || exit 1
q "INSERT INTO scmt_postpone SELECT number, 1, 0 FROM numbers(10)"
q "INSERT INTO scmt_postpone SELECT number, 2, 0 FROM numbers(10)"

echo "-- 1. merges are stopped"
q "SYSTEM STOP MERGES scmt_postpone"
q "ALTER TABLE scmt_postpone UPDATE a = a + 1 WHERE 1"
wait_for "$(reasons 1)" "2	2	['Merges are stopped on the scheduler node']	1"

echo "-- 2. assigned, but no worker takes the assignment"
q "SYSTEM ENABLE FAILPOINT scmt_merge_executor_idle"
q "SYSTEM START MERGES scmt_postpone"
wait_for "$(reasons 1)" "2	2	['Assigned, but no worker claimed the assignment yet']	1"
q "SYSTEM DISABLE FAILPOINT scmt_merge_executor_idle"
wait_all_done

echo "-- 3. a part that is being mutated has no reason, except for a later mutation"
q "SYSTEM ENABLE FAILPOINT scmt_merge_after_claim"
q "ALTER TABLE scmt_postpone UPDATE a = a + 1 IN PARTITION 1 WHERE 1"
q "SYSTEM WAIT FAILPOINT scmt_merge_after_claim PAUSE"
q "ALTER TABLE scmt_postpone UPDATE a = a + 1 IN PARTITION 1 WHERE 1"
wait_for "$(reasons 1)" "1	0	[]	1"
wait_for "$(reasons 2)" "1	1	['Part is being mutated by an earlier mutation']	1"
resume_after_claim
wait_all_done

echo "-- 4. a part that is being merged"
q "INSERT INTO scmt_postpone SELECT number, 1, 0 FROM numbers(10)"
q "SYSTEM ENABLE FAILPOINT scmt_merge_after_claim"
q "OPTIMIZE TABLE scmt_postpone PARTITION 1 FINAL" &
optimize_pid=$!
q "SYSTEM WAIT FAILPOINT scmt_merge_after_claim PAUSE"
q "ALTER TABLE scmt_postpone UPDATE a = a + 1 IN PARTITION 1 WHERE 1"
wait_for "$(reasons 1)" "2	2	['Part is being merged']	1"
resume_after_claim
wait "$optimize_pid"
wait_all_done

echo "-- 5. a failed mutation waits for its next attempt"
q "ALTER TABLE scmt_postpone UPDATE a = throwIf(k = 3, 'scmt mutation failed') IN PARTITION 2 WHERE 1"
failing=$(q "SELECT mutation_id FROM system.mutations WHERE database = currentDatabase() AND table = 'scmt_postpone' AND NOT is_done")
wait_for "$(reasons 1)" "1	1	['Hit mutation backoff policy']	1"
q "KILL MUTATION WHERE database = currentDatabase() AND table = 'scmt_postpone' AND mutation_id = '${failing}'" | cut -f 1

echo "-- 6. the history is the same after DETACH and ATTACH"
history="SELECT is_done, is_killed, command, parts_to_do, length(parts_postpone_reasons), create_time > now() - INTERVAL 1 DAY, mutation_id
    FROM system.mutations WHERE database = currentDatabase() AND table = 'scmt_postpone' ORDER BY toUInt64(extract(mutation_id, '[0-9]+'))"
before=$(q "$history")
echo "$before" | cut -f 1-6
q "DETACH TABLE scmt_postpone SYNC"
q "ATTACH TABLE scmt_postpone"
after=$(q "$history")
[ "$before" == "$after" ] && echo "the same" || echo "different: $after"
q "SELECT p, count(), sum(a) FROM scmt_postpone GROUP BY p ORDER BY p"
q "SYSTEM CHECK SCMT CATALOG scmt_postpone"

# The mutation of step 3 was paused, so it took some milliseconds.
echo "-- 7. the mutations have their times in part_log"
q "SYSTEM FLUSH LOGS part_log"
q "SELECT count() > 0, max(ProfileEvents['MutationTotalMilliseconds']) > 0 FROM system.part_log
    WHERE database = currentDatabase() AND table = 'scmt_postpone' AND event_type = 'MutatePart' AND error = 0"
