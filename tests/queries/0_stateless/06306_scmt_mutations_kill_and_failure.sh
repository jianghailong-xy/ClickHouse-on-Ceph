#!/usr/bin/env bash
# Tags: no-ordinary-database, no-fasttest, no-parallel
# no-ordinary-database: `SharedCatalogMergeTree` requires a table UUID.
# no-fasttest: needs Keeper.
# no-parallel: arms the server-global failpoints `scmt_merge_after_claim` and `scmt_merge_executor_idle`.
#
# P2.6: failing mutations and `KILL MUTATION` (design section 9.1, protocol section 7.9). A mutation that fails is tried
# again until it is killed: `system.mutations` shows the failure, and a query that waits for the mutation throws it.
# `KILL MUTATION` commits `GROUP(KILL_MUTATION)`: the mutation is no longer pending, its assignments are cancelled, and a
# mutation that is being executed does not commit its result.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

disk_name="${CLICKHOUSE_TEST_UNIQUE_NAME}_kill"
disk_path="${CLICKHOUSE_DISKS_FILES%/}/${CLICKHOUSE_TEST_UNIQUE_NAME}_kill_blobs/"
disk_definition="disk = disk(name = '${disk_name}', type = 'object_storage', object_storage_type = 'local_blob_storage', metadata_type = 'local', path = '${disk_path}')"
out_file="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_mutation.out"
rm -rf "$disk_path" "$out_file"

cleanup()
{
    $CLICKHOUSE_CLIENT -q "SYSTEM NOTIFY FAILPOINT scmt_merge_after_claim" >/dev/null 2>&1 || true
    $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT scmt_merge_after_claim" >/dev/null 2>&1 || true
    $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT scmt_merge_executor_idle" >/dev/null 2>&1 || true
    $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS scmt_kill SYNC" >/dev/null 2>&1 || true
    rm -rf "$disk_path" "$out_file"
}
trap cleanup EXIT

# Single-part inserts, no random Keeper faults.
SETTINGS="--async_insert=0 --max_insert_threads=1 --optimize_on_insert=0 --insert_keeper_fault_injection_probability=0 --scmt_keeper_fault_injection_probability=0"

function q()
{
    $CLICKHOUSE_CLIENT $SETTINGS -q "$1"
}

function wait_for()
{
    local query=$1 expected=$2 result=""
    for _ in $(seq 1 600); do
        result=$(q "$query")
        [ "$result" == "$expected" ] && break
        sleep 0.1
    done
    echo "$result"
}

# The ID of the last mutation.
function last_mutation()
{
    q "SELECT mutation_id FROM system.mutations WHERE database = currentDatabase() AND table = 'scmt_kill' ORDER BY toUInt64(extract(mutation_id, '[0-9]+')) DESC LIMIT 1"
}

# Pin the backoff: the failing mutation is attempted several times while the test runs.
$CLICKHOUSE_CLIENT -q "
    DROP TABLE IF EXISTS scmt_kill SYNC;
    CREATE TABLE scmt_kill (k UInt64, p UInt8, a UInt64) ENGINE = SharedCatalogMergeTree PARTITION BY p ORDER BY k
    SETTINGS ${disk_definition}, merges_executor = 'local', max_merge_attempts = 2,
        merge_failure_backoff_initial_ms = 100, merge_failure_backoff_max_ms = 200;
" || exit 1
q "INSERT INTO scmt_kill SELECT number, 0, 0 FROM numbers(10)"
q "INSERT INTO scmt_kill SELECT number, 1, 0 FROM numbers(10)"

echo "-- 1. a failing mutation is shown in system.mutations, and a query that waits for it throws its error"
q "ALTER TABLE scmt_kill UPDATE a = throwIf(k = 3, 'scmt mutation failed') WHERE 1 SETTINGS mutations_sync = 1" 2>&1 | grep -o -m1 "UNFINISHED"
failing=$(last_mutation)
q "SELECT is_done, is_killed, parts_to_do, latest_failed_part != '', latest_fail_time > now() - 3600, latest_fail_reason LIKE '%scmt mutation failed%', latest_fail_error_code_name
    FROM system.mutations WHERE database = currentDatabase() AND table = 'scmt_kill' AND mutation_id = '${failing}'"
# Unlike a merge, it is attempted without a limit: more times than `max_merge_attempts`.
echo "attempted again: $(wait_for "SELECT max(attempts) > 2 FROM system.merge_assignments WHERE database = currentDatabase() AND table = 'scmt_kill'" 1)"
q "SELECT count(), sum(a) FROM scmt_kill"

echo "-- 2. KILL MUTATION: the assignments are cancelled, and the parts can be mutated again"
q "KILL MUTATION WHERE database = currentDatabase() AND table = 'scmt_kill' AND mutation_id = '${failing}'" | cut -f 1
echo "assignments: $(wait_for "SELECT count() FROM system.merge_assignments WHERE database = currentDatabase() AND table = 'scmt_kill'" 0)"
q "SELECT is_done, is_killed, parts_to_do FROM system.mutations WHERE database = currentDatabase() AND table = 'scmt_kill' AND mutation_id = '${failing}'"
q "ALTER TABLE scmt_kill UPDATE a = a + 1 WHERE 1 SETTINGS mutations_sync = 1"
q "SELECT count(), sum(a) FROM scmt_kill"
# A finished mutation cannot be killed.
q "KILL MUTATION WHERE database = currentDatabase() AND table = 'scmt_kill' AND mutation_id = '$(last_mutation)'" | cut -f 1

echo "-- 3. killing a mutation while it is executed: its result is not committed, and the waiting query throws"
q "SYSTEM ENABLE FAILPOINT scmt_merge_after_claim"
( q "ALTER TABLE scmt_kill UPDATE a = a + 1000 IN PARTITION 1 WHERE 1 SETTINGS mutations_sync = 1" > "$out_file" 2>&1 ) &
alter_pid=$!
q "SYSTEM WAIT FAILPOINT scmt_merge_after_claim PAUSE"
executed=$(last_mutation)
q "SELECT length(parts_in_progress_names), parts_to_do FROM system.mutations WHERE database = currentDatabase() AND table = 'scmt_kill' AND mutation_id = '${executed}'"
q "KILL MUTATION WHERE database = currentDatabase() AND table = 'scmt_kill' AND mutation_id = '${executed}'" | cut -f 1
q "SYSTEM NOTIFY FAILPOINT scmt_merge_after_claim"
wait "$alter_pid"
grep -o -m1 "was killed" "$out_file"
echo "assignments: $(wait_for "SELECT count() FROM system.merge_assignments WHERE database = currentDatabase() AND table = 'scmt_kill'" 0)"
q "SELECT p, count(), sum(a) FROM scmt_kill GROUP BY p ORDER BY p"
q "SELECT is_done, is_killed FROM system.mutations WHERE database = currentDatabase() AND table = 'scmt_kill' AND mutation_id = '${executed}'"

echo "-- 4. killing one of several pending mutations leaves the others"
q "SYSTEM ENABLE FAILPOINT scmt_merge_executor_idle"
q "ALTER TABLE scmt_kill UPDATE a = a + 10 WHERE 1 SETTINGS mutations_sync = 0"
q "ALTER TABLE scmt_kill UPDATE a = a * 100 WHERE 1 SETTINGS mutations_sync = 0"
middle=$(last_mutation)
q "ALTER TABLE scmt_kill UPDATE a = a + 1 WHERE 1 SETTINGS mutations_sync = 0"
last=$(last_mutation)
q "KILL MUTATION WHERE database = currentDatabase() AND table = 'scmt_kill' AND mutation_id = '${middle}'" | cut -f 1
q "SYSTEM DISABLE FAILPOINT scmt_merge_executor_idle"
echo "done: $(wait_for "SELECT is_done FROM system.mutations WHERE database = currentDatabase() AND table = 'scmt_kill' AND mutation_id = '${last}'" 1)"
q "SELECT p, count(), sum(a) FROM scmt_kill GROUP BY p ORDER BY p"

echo "-- 5. DROP PARTITION ends the mutations of its parts"
q "ALTER TABLE scmt_kill UPDATE a = throwIf(1, 'scmt mutation failed') IN PARTITION 1 WHERE 1 SETTINGS mutations_sync = 0"
failing=$(last_mutation)
q "ALTER TABLE scmt_kill DROP PARTITION 1"
echo "done: $(wait_for "SELECT is_done FROM system.mutations WHERE database = currentDatabase() AND table = 'scmt_kill' AND mutation_id = '${failing}'" 1)"
echo "assignments: $(wait_for "SELECT count() FROM system.merge_assignments WHERE database = currentDatabase() AND table = 'scmt_kill'" 0)"
q "SELECT count(), sum(a) FROM scmt_kill"

echo "-- 6. a mutation waits for an earlier mutation of the part that fails, and reports its failure until it is killed"
q "ALTER TABLE scmt_kill UPDATE a = throwIf(1, 'scmt mutation failed') WHERE 1 SETTINGS mutations_sync = 0"
failing=$(last_mutation)
wait_for "SELECT max(attempts) > 0 FROM system.merge_assignments WHERE database = currentDatabase() AND table = 'scmt_kill'" 1
q "ALTER TABLE scmt_kill UPDATE a = a + 1 WHERE 1 SETTINGS mutations_sync = 1" > "$out_file" 2>&1
waiting=$(last_mutation)
grep -o -m1 "UNFINISHED" "$out_file"
echo "names both: $(grep -c -m1 -F "execution of mutations '${failing}, ${waiting}'" "$out_file")"
q "SELECT is_done, latest_fail_reason LIKE '%scmt mutation failed%' FROM system.mutations WHERE database = currentDatabase() AND table = 'scmt_kill' AND mutation_id = '${waiting}'"
q "KILL MUTATION WHERE database = currentDatabase() AND table = 'scmt_kill' AND mutation_id = '${failing}'" | cut -f 1
# The failure of the killed mutation is not the one of this mutation.
q "ALTER TABLE scmt_kill UPDATE a = a * 2 WHERE 1 SETTINGS mutations_sync = 1"
q "SELECT count(), sum(a) FROM scmt_kill"

echo "-- 7. the same if both mutations are in one assignment"
# No mutation is selected, so that both are selected together.
q "SYSTEM STOP MERGES scmt_kill"
q "ALTER TABLE scmt_kill UPDATE a = throwIf(1, 'scmt mutation failed') WHERE 1 SETTINGS mutations_sync = 0"
failing=$(last_mutation)
q "ALTER TABLE scmt_kill UPDATE a = a + 1 WHERE 1 SETTINGS mutations_sync = 0"
waiting=$(last_mutation)
status="SELECT parts_in_progress_names, latest_fail_reason LIKE '%scmt mutation failed%' FROM system.mutations WHERE database = currentDatabase() AND table = 'scmt_kill' AND mutation_id = '${waiting}'"
q "SYSTEM START MERGES scmt_kill"
wait_for "SELECT max(attempts) > 0 FROM system.merge_assignments WHERE database = currentDatabase() AND table = 'scmt_kill'" 1
# No further attempt, so that the failure of the last one stays in the assignment after the kill.
q "SYSTEM ENABLE FAILPOINT scmt_merge_executor_idle"
wait_for "$status" "[]	1"
q "KILL MUTATION WHERE database = currentDatabase() AND table = 'scmt_kill' AND mutation_id = '${failing}'" | cut -f 1
q "$status"
q "SYSTEM DISABLE FAILPOINT scmt_merge_executor_idle"
q "ALTER TABLE scmt_kill UPDATE a = a * 2 WHERE 1 SETTINGS mutations_sync = 1"
q "SELECT count(), sum(a) FROM scmt_kill"

q "SYSTEM CHECK SCMT CATALOG scmt_kill"
