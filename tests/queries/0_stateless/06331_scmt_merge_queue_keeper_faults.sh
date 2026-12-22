#!/usr/bin/env bash
# Tags: no-ordinary-database, no-fasttest, no-parallel
# no-ordinary-database: `SharedCatalogMergeTree` requires a table UUID.
# no-fasttest: needs Keeper.
# no-parallel: arms the server-global failpoints of the writes of the merge queue.
#
# P2.9: the writes of the merge queue with an unknown outcome (protocol sections 3.6, 8.3, 11.5; fault-injection test plan,
# section 3.5). The failpoints `*_before` and `*_after` lose the connection before and after the `multi` is applied. The
# scheduler does not resolve `M-ASSIGN` and `M-CANCEL`: its next round reads the queue again, and must neither assign the
# parts of a queued merge twice nor leave a stale assignment behind. `M-CLAIM` is resolved by the owner in the assignment: the
# worker keeps a claim that was applied. `M-RELEASE` is not repeated by the merge: the self-cleanup of the process finds the
# claim that nobody uses, or finds it released. In all cases the merge commits once and the queue drains.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

disk_name="${CLICKHOUSE_TEST_UNIQUE_NAME}_mqf"
disk_path="${CLICKHOUSE_DISKS_FILES%/}/${CLICKHOUSE_TEST_UNIQUE_NAME}_mqf_blobs/"
disk_definition="disk = disk(name = '${disk_name}', type = 'object_storage', object_storage_type = 'local_blob_storage', metadata_type = 'local', path = '${disk_path}')"
rm -rf "$disk_path"

cleanup()
{
    for failpoint in scmt_m_assign_{before,after} scmt_m_claim_{before,after} scmt_m_release_{before,after} scmt_m_cancel_{before,after} scmt_merge_after_blob_write scmt_merge_executor_idle; do
        $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT ${failpoint}" >/dev/null 2>&1 || true
    done
    $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS scmt_mqf SYNC" >/dev/null 2>&1 || true
    rm -rf "$disk_path"
}
trap cleanup EXIT

SETTINGS="--async_insert=0 --max_insert_threads=1 --optimize_on_insert=0 --insert_keeper_fault_injection_probability=0 --scmt_keeper_fault_injection_probability=0"

function q()
{
    $CLICKHOUSE_CLIENT $SETTINGS -q "$1"
}

$CLICKHOUSE_CLIENT -q "
    DROP TABLE IF EXISTS scmt_mqf SYNC;
    CREATE TABLE scmt_mqf (k UInt64, p UInt8) ENGINE = SharedCatalogMergeTree PARTITION BY p ORDER BY k
    SETTINGS ${disk_definition}, merges_executor = 'local', merge_failure_backoff_initial_ms = 100, merge_failure_backoff_max_ms = 200;
" || exit 1
uuid=$(q "SELECT uuid FROM system.tables WHERE database = currentDatabase() AND name = 'scmt_mqf'")
root="/clickhouse/scmt/tables/${uuid}"

# The number of assignments of partition `$1` in the queue.
function queued()
{
    q "SELECT count() FROM system.zookeeper WHERE path = '${root}/merges/queue' AND extract(value, 'partition: ([^\n]*)') = '$1'"
}

# Field `$2` of the assignment of partition `$1`.
function field()
{
    q "SELECT extract(value, '(?m)^$2: ([^\n]*)') FROM system.zookeeper WHERE path = '${root}/merges/queue' AND extract(value, 'partition: ([^\n]*)') = '$1'"
}

function triggered()
{
    q "SELECT enabled = 0 FROM system.fail_points WHERE name = '$1'"
}

# Waits until the command `$1` prints `$2`, and prints its last output.
function wait_for()
{
    local result=""
    for _ in $(seq 1 600); do
        result=$(eval "$1")
        [ "$result" == "$2" ] && break
        sleep 0.1
    done
    echo "$result"
}

# Inserts six parts into partition `$1` (the merge selector does not merge fewer fresh small parts) while merges are stopped,
# so that the next round of the scheduler sees all of them.
function insert_parts()
{
    local tip
    q "SYSTEM STOP MERGES scmt_mqf; $(for i in 1 2 3 4 5 6; do echo "INSERT INTO scmt_mqf SELECT ${i}, $1;"; done)"
    tip=$(q "SELECT max(toUInt64(substring(name, 7))) FROM system.zookeeper WHERE path = '${root}/log'")
    $CLICKHOUSE_CLIENT $SETTINGS --scmt_min_catalog_version="$tip" -q "SELECT count() FROM scmt_mqf FORMAT Null"
}

# Waits until partition `$1` is merged, and prints its rows: a merge that was lost or committed twice would change them.
function merged()
{
    wait_for "q \"SELECT max(level) > 0 FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_mqf' AND active AND partition = '$1'\"" 1 >/dev/null
    echo "queue $(wait_for "queued $1" 0), rows $(q "SELECT count(), sum(k) FROM scmt_mqf WHERE p = $1" | tr '\t' ' '), merged $(q "SELECT max(level) > 0, sum(rows) FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_mqf' AND active AND partition = '$1'" | tr '\t' ' ')"
}

partition=0
echo "-- M-ASSIGN: the next round does not assign the parts of a queued merge again"
for failpoint in scmt_m_assign_before scmt_m_assign_after; do
    partition=$((partition + 1))
    q "SYSTEM ENABLE FAILPOINT scmt_merge_executor_idle"
    insert_parts $partition
    q "SYSTEM ENABLE FAILPOINT ${failpoint}"
    q "SYSTEM START MERGES scmt_mqf"
    echo "${failpoint}: triggered $(wait_for "triggered ${failpoint}" 1), assigned $(wait_for "queued $partition" 1)"
    # More rounds of the scheduler: the inserts into another partition wake it.
    q "$(for i in 1 2 3; do echo "INSERT INTO scmt_mqf SELECT ${i}, 100;"; done)"
    echo "still assigned: $(queued $partition), attempts $(field $partition attempts)"
    q "SYSTEM DISABLE FAILPOINT scmt_merge_executor_idle"
    merged $partition
done

echo "-- M-CLAIM: resolved by the owner in the assignment, no claim is given up"
for failpoint in scmt_m_claim_before scmt_m_claim_after; do
    partition=$((partition + 1))
    insert_parts $partition
    q "SYSTEM ENABLE FAILPOINT ${failpoint}"
    q "SYSTEM START MERGES scmt_mqf"
    echo "${failpoint}: triggered $(wait_for "triggered ${failpoint}" 1)"
    merged $partition
    # A claim that its worker did not recognize would be released by the self-cleanup, which abandons the blobset.
    echo "blobsets given up: $(q "SELECT countIf(state NOT IN ('writing', 'committed')) FROM system.scmt_blobsets WHERE table = '${uuid}' AND kind = 'merge'")"
done

echo "-- M-RELEASE: the claim of a failed merge is released once"
for failpoint in scmt_m_release_before scmt_m_release_after; do
    partition=$((partition + 1))
    q "SYSTEM ENABLE FAILPOINT scmt_merge_executor_idle"
    insert_parts $partition
    q "SYSTEM START MERGES scmt_mqf"
    echo "assigned $(wait_for "queued $partition" 1)"
    q "SYSTEM ENABLE FAILPOINT scmt_merge_after_blob_write"
    q "SYSTEM ENABLE FAILPOINT ${failpoint}"
    # `OPTIMIZE` executes the queued assignment, and its merge fails.
    q "OPTIMIZE TABLE scmt_mqf PARTITION ${partition} FINAL" 2>&1 | grep -o -m1 "ABORTED"
    echo "${failpoint}: triggered $(triggered ${failpoint}), owner $(wait_for "field $partition 'owner node'" none), attempts $(field $partition attempts)"
    q "SYSTEM DISABLE FAILPOINT scmt_merge_executor_idle"
    merged $partition
done

echo "-- M-CANCEL: the next round removes the assignment, or finds it removed"
for failpoint in scmt_m_cancel_before scmt_m_cancel_after; do
    partition=$((partition + 1))
    q "SYSTEM ENABLE FAILPOINT scmt_merge_executor_idle"
    insert_parts $partition
    q "SYSTEM START MERGES scmt_mqf"
    echo "assigned $(wait_for "queued $partition" 1)"
    q "SYSTEM ENABLE FAILPOINT ${failpoint}"
    q "ALTER TABLE scmt_mqf DROP PARTITION ${partition}"
    echo "${failpoint}: triggered $(wait_for "triggered ${failpoint}" 1), queue $(wait_for "queued $partition" 0)"
    # The partition is merged again after new inserts.
    insert_parts $partition
    q "SYSTEM DISABLE FAILPOINT scmt_merge_executor_idle"
    q "SYSTEM START MERGES scmt_mqf"
    merged $partition
done

echo "-- the merge blobsets of the failed attempts are abandoned, and the catalog is consistent"
q "SELECT countIf(state = 'writing') FROM system.scmt_blobsets WHERE table = '${uuid}' AND kind = 'merge'"
q "SYSTEM CHECK SCMT CATALOG scmt_mqf"
