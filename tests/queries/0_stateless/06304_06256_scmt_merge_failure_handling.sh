#!/usr/bin/env bash
# Tags: no-ordinary-database, no-fasttest, no-parallel
# no-ordinary-database: `SharedCatalogMergeTree` requires a table UUID.
# no-fasttest: needs Keeper.
# no-parallel: arms the server-global failpoint `scmt_merge_execute_fail`.
#
# P2.4: failure handling and signals (design sections 5.13, 8.4, 8.5). A failed merge is released with exponential
# backoff, `system.merge_assignments` shows the last exception, the assignment is cancelled after `max_merge_attempts`,
# the partition is excluded until its parts change, and `MergeQueueDepth` and `MergeQueueBytes` track the queue.
#
# Every state is observed while nothing can change it, whatever the speed of the host. `scmt_fail_queued` waits an hour after
# the first failure, so its assignment stays queued while part 1 reads it. `scmt_fail` retries quickly and gets its attempt
# limit only after it failed twice, so its assignment cannot be cancelled before part 2 has seen it.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

disk_name="${CLICKHOUSE_TEST_UNIQUE_NAME}_fail"
disk_path="${CLICKHOUSE_DISKS_FILES%/}/${CLICKHOUSE_TEST_UNIQUE_NAME}_fail_blobs/"
disk_definition="disk = disk(name = '${disk_name}', type = 'object_storage', object_storage_type = 'local_blob_storage', metadata_type = 'local', path = '${disk_path}')"
rm -rf "$disk_path"

cleanup()
{
    $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT scmt_merge_execute_fail" >/dev/null 2>&1 || true
    $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS scmt_fail SYNC; DROP TABLE IF EXISTS scmt_fail_queued SYNC" >/dev/null 2>&1 || true
    rm -rf "$disk_path"
}
trap cleanup EXIT

# Pin the failure-handling settings: randomized MergeTree settings must not change the attempt limit or the backoff
# this test waits for. Single-part inserts, no random Keeper faults.
SETTINGS="--async_insert=0 --insert_deduplicate=1 --max_insert_threads=1 --optimize_on_insert=0 --insert_keeper_fault_injection_probability=0 --scmt_keeper_fault_injection_probability=0"

function q()
{
    $CLICKHOUSE_CLIENT $SETTINGS -q "$1"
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

function insert_six_parts()
{
    for k in 1 2 3 4 5 6; do
        q "INSERT INTO $1 VALUES (${k}, $2)"
    done
}

# `MergeQueueDepth` is a metric of the whole server. No other test runs at the same time (`no-parallel`), and the tables of
# this test never have a queue at the same time.
function merge_queue_depth()
{
    q "SELECT $1 FROM system.metrics WHERE metric = 'MergeQueueDepth'"
}

$CLICKHOUSE_CLIENT -q "
    DROP TABLE IF EXISTS scmt_fail SYNC;
    DROP TABLE IF EXISTS scmt_fail_queued SYNC;
    CREATE TABLE scmt_fail_queued (k UInt64, p UInt8) ENGINE = SharedCatalogMergeTree PARTITION BY p ORDER BY k
    SETTINGS ${disk_definition}, merges_executor = 'local',
        max_merge_attempts = 2,
        merge_failure_backoff_initial_ms = 3600000,
        merge_failure_backoff_max_ms = 3600000;
    CREATE TABLE scmt_fail (k UInt64, p UInt8) ENGINE = SharedCatalogMergeTree PARTITION BY p ORDER BY k
    SETTINGS ${disk_definition}, merges_executor = 'local',
        max_merge_attempts = 0,
        merge_failure_backoff_initial_ms = 200,
        merge_failure_backoff_max_ms = 400;
" || exit 1

echo "-- 1. a failed merge is released with backoff and shows in system.merge_assignments"
q "SYSTEM STOP MERGES scmt_fail_queued"
insert_six_parts scmt_fail_queued 1
q "SYSTEM ENABLE FAILPOINT scmt_merge_execute_fail"
q "SYSTEM START MERGES scmt_fail_queued"

echo "attempts at least 1: $(wait_for "q \"SELECT max(attempts) >= 1 FROM system.merge_assignments WHERE database = currentDatabase() AND table = 'scmt_fail_queued'\"" 1)"
q "SELECT last_exception LIKE '%Injected failure of a SharedCatalog merge%', attempts, not_before > now64(3) + INTERVAL 30 MINUTE FROM system.merge_assignments WHERE database = currentDatabase() AND table = 'scmt_fail_queued'"
echo "MergeQueueDepth while queued: $(merge_queue_depth 'value > 0')"
# The assignment waits for an hour, so the queue cannot change between the two reads.
echo "MergeQueueBytes while queued: $(q "SELECT value > 0, value = (SELECT sum(estimated_bytes) FROM system.merge_assignments WHERE database = currentDatabase() AND table = 'scmt_fail_queued') FROM system.metrics WHERE metric = 'MergeQueueBytes'")"

# The merge of partition 2 is assigned later than the one of partition 1, and an executor that ignored the backoff would take
# the earlier assignment first. So once partition 2 has failed, partition 1 was passed over because of its backoff.
q "SYSTEM STOP MERGES scmt_fail_queued"
insert_six_parts scmt_fail_queued 2
q "SYSTEM START MERGES scmt_fail_queued"
echo "partition 2 failed: $(wait_for "q \"SELECT max(attempts) >= 1 FROM system.merge_assignments WHERE database = currentDatabase() AND table = 'scmt_fail_queued' AND partition_id = '2'\"" 1)"
q "SELECT partition_id, max(attempts) FROM system.merge_assignments WHERE database = currentDatabase() AND table = 'scmt_fail_queued' GROUP BY partition_id ORDER BY partition_id"

q "DROP TABLE scmt_fail_queued SYNC"
echo "MergeQueueDepth after drop: $(merge_queue_depth value)"
echo "MergeQueueBytes after drop: $(q "SELECT value FROM system.metrics WHERE metric = 'MergeQueueBytes'")"

echo "-- 2. after max_merge_attempts the assignment is cancelled and the partition stays unmerged"
q "SYSTEM STOP MERGES scmt_fail"
insert_six_parts scmt_fail 1
q "SYSTEM START MERGES scmt_fail"
# Without a limit the assignment is retried after each backoff and stays in the queue.
echo "attempts at least 2: $(wait_for "q \"SELECT max(attempts) >= 2 FROM system.merge_assignments WHERE database = currentDatabase() AND table = 'scmt_fail'\"" 1)"
q "ALTER TABLE scmt_fail MODIFY SETTING max_merge_attempts = 2"
echo "queue empty: $(wait_for "q \"SELECT count() FROM system.merge_assignments WHERE database = currentDatabase() AND table = 'scmt_fail'\"" 0)"
q "SELECT count(), max(level) FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_fail' AND active AND partition = '1'"
q "SELECT count(), sum(k) FROM scmt_fail WHERE p = 1"
# The scheduler updates the metric at the end of the round that cancelled the assignment.
echo "MergeQueueDepth after cancel: $(wait_for 'merge_queue_depth value' 0)"

echo "-- 3. with the failpoint off the excluded partition stays unmerged"
q "SYSTEM DISABLE FAILPOINT scmt_merge_execute_fail"
still_unmerged=""
for _ in $(seq 1 50); do
    still_unmerged=$(q "SELECT count(), max(level), (SELECT count() FROM system.merge_assignments WHERE database = currentDatabase() AND table = 'scmt_fail') FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_fail' AND active AND partition = '1'")
    [ "$still_unmerged" == $'6\t0\t0' ] || break
    sleep 0.1
done
echo "still unmerged: ${still_unmerged}"

echo "-- 4. a new part lifts the exclusion; the merge commits"
q "INSERT INTO scmt_fail VALUES (7, 1)"
echo "merged: $(wait_for "q \"SELECT max(level) > 0 FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_fail' AND active AND partition = '1'\"" 1)"
q "SELECT count(), sum(k) FROM scmt_fail WHERE p = 1"
q "SYSTEM CHECK SCMT CATALOG scmt_fail"
