#!/usr/bin/env bash
# Tags: no-ordinary-database, no-fasttest, no-parallel
# no-ordinary-database: `SharedCatalogMergeTree` requires a table UUID.
# no-fasttest: needs Keeper.
# no-parallel: arms server-global failpoints, stops the heartbeat of the server's catalog node, and runs GC rounds, which
# act on the catalogs of all tables of the server.
#
# P2.3: the heartbeat leases of merge claims (design sections 8.1, 8.3, 8.4; protocol sections 7.2, 8.4, 11.5). A claim
# (`M-CLAIM`) is the lease of its owner while the owner's node heartbeats in `R/nodes/<n>`. The scheduler reassigns
# (`M-REASSIGN`) a claim whose owner's heartbeat is older than the owner timeout (10 s in the test configuration) against
# the Keeper time of the last GC round (`R/gc/clock`), although the owner's node record and process are unchanged. The
# old owner may still run: its merge checks its lease while it executes and stops once the claim is no longer its own,
# and the assignment is claimed again and committed once. With `merges_executor = 'service'` a query node takes no part in
# the merges of the table: it is no scheduler candidate, and `OPTIMIZE` is refused.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

disk_name="${CLICKHOUSE_TEST_UNIQUE_NAME}_lease"
disk_path="${CLICKHOUSE_DISKS_FILES%/}/${CLICKHOUSE_TEST_UNIQUE_NAME}_lease_blobs/"
disk_definition="disk = disk(name = '${disk_name}', type = 'object_storage', object_storage_type = 'local_blob_storage', metadata_type = 'local', path = '${disk_path}')"
rm -rf "$disk_path"

cleanup()
{
    $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT scmt_node_heartbeat_skip" >/dev/null 2>&1 || true
    $CLICKHOUSE_CLIENT -q "SYSTEM NOTIFY FAILPOINT scmt_merge_after_claim" >/dev/null 2>&1 || true
    $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT scmt_merge_after_claim" >/dev/null 2>&1 || true
    $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS scmt_lease SYNC" >/dev/null 2>&1 || true
    $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS scmt_service SYNC" >/dev/null 2>&1 || true
    rm -rf "$disk_path"
}
trap cleanup EXIT

# Single-part inserts without retries of their own and without random Keeper faults: the test injects explicit failpoints.
SETTINGS="--async_insert=0 --insert_deduplicate=1 --max_insert_threads=1 --optimize_on_insert=0 --insert_keeper_fault_injection_probability=0 --scmt_keeper_fault_injection_probability=0"

function q()
{
    $CLICKHOUSE_CLIENT $SETTINGS -q "$1"
}

# A GC round covers every table under the shared root, including tables of other tests whose disks are gone: its errors
# about them are not this test's.
function gc()
{
    $CLICKHOUSE_CLIENT $SETTINGS --send_logs_level=fatal -q "SYSTEM SCMT GC" > /dev/null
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

# A server that restarted moments ago is not the GC leader until the Keeper session of its previous process expires.
for _ in $(seq 1 1200); do
    $CLICKHOUSE_CLIENT --send_logs_level=fatal -q "SYSTEM SCMT GC" > /dev/null 2>&1 && break
    sleep 0.1
done

$CLICKHOUSE_CLIENT -q "
    DROP TABLE IF EXISTS scmt_lease SYNC;
    CREATE TABLE scmt_lease (k UInt64, p UInt8) ENGINE = SharedCatalogMergeTree PARTITION BY p ORDER BY k
    SETTINGS ${disk_definition}, merges_executor = 'local';
" || exit 1

uuid=$(q "SELECT uuid FROM system.tables WHERE database = currentDatabase() AND name = 'scmt_lease'")
table_root="/clickhouse/scmt/tables/${uuid}"
queue="${table_root}/merges/queue"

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

function parts_of()
{
    q "SELECT count(), max(level) > 0 FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_lease' AND active AND partition = '$1'"
}

echo "-- 1. the local executor claims an assignment and its merge pauses after the claim"
q "SYSTEM ENABLE FAILPOINT scmt_merge_after_claim"
# Six parts: the merge selector does not merge fewer fresh small parts, as with `MergeTree`.
q "SYSTEM STOP MERGES scmt_lease"
for k in 1 2 3 4 5 6; do
    q "INSERT INTO scmt_lease VALUES (${k}, 1)"
done
q "SYSTEM START MERGES scmt_lease"
q "SYSTEM WAIT FAILPOINT scmt_merge_after_claim PAUSE"
a1=$(assignments_of 1)
echo "assignments of partition 1: $(echo "$a1" | grep -c .)"
owner=$(field "$a1" 'owner node')
blobset=$(field "$a1" 'blobset')
echo "claimed by this server: $([ "$(q "SELECT count() FROM system.zookeeper WHERE path = '/clickhouse/scmt/nodes' AND name = '${owner}'")" == "1" ] && echo 1 || echo 0), attempts $(field "$a1" attempts)"
process=$(field "$a1" 'owner process')
function blobset_state()
{
    local state
    state=$(q "SELECT substring(value, 2, 1) FROM system.zookeeper WHERE path = '/clickhouse/scmt/blobsets' AND name = '${blobset}'")
    echo "${state:-gone}"
}
echo "blobset of the claim: $(blobset_state)"
function node_record_names_owner()
{
    q "SELECT extract(value, 'process: ([^\n]*)') = '${process}' FROM system.zookeeper WHERE path = '/clickhouse/scmt/nodes' AND name = '${owner}'"
}
echo "the record of the owner names this process: $(node_record_names_owner)"

echo "-- 2. a live owner keeps its lease"
# A GC round moves the Keeper clock; then the scheduler runs rounds for the merge of partition 2 (its six inserts trigger
# them, and its merge is committed by the executor), and none of them reassigns the claim of partition 1.
gc
q "SYSTEM STOP MERGES scmt_lease"
for k in 11 12 13 14 15 16; do
    q "INSERT INTO scmt_lease VALUES (${k}, 2)"
done
q "SYSTEM START MERGES scmt_lease"
echo "partition 2 merged: $(wait_for "parts_of 2 | cut -f 2" 1)"
echo "owner unchanged: $([ "$(field "$a1" 'owner node')" == "$owner" ] && echo 1 || echo 0), attempts $(field "$a1" attempts)"

echo "-- 3. the heartbeat stops: in Keeper time the lease expires, and the scheduler reassigns the claim"
q "SYSTEM ENABLE FAILPOINT scmt_node_heartbeat_skip"
# The clock of a GC round is the Keeper time; wait until the node's last heartbeat is older than the owner timeout of
# 10 s against it (with a margin for the second resolution of `system.zookeeper`).
for _ in $(seq 1 120); do
    gc
    age=$(q "SELECT toUnixTimestamp((SELECT mtime FROM system.zookeeper WHERE path = '/clickhouse/scmt/gc' AND name = 'clock'))
        - toUnixTimestamp((SELECT mtime FROM system.zookeeper WHERE path = '/clickhouse/scmt/nodes' AND name = '${owner}'))")
    [ "$age" -ge 12 ] && break
    sleep 1
done
echo "heartbeat older than the timeout: $([ "$age" -ge 12 ] && echo 1 || echo 0)"
# The owner is dead for GC as well: the claim's blobset is abandoned (`M-GC-ABANDON`), and the same rounds may already
# have deleted its objects and removed its record.
state=$(blobset_state)
echo "blobset of the claim abandoned: $([[ "$state" == "A" || "$state" == "gone" ]] && echo 1 || echo "0 (state ${state})")"
# An applied insert triggers a scheduler round.
q "INSERT INTO scmt_lease VALUES (101, 9)"
echo "owner $(wait_for "field '$a1' 'owner node'" none), attempts $(field "$a1" attempts)"
# Dead by its heartbeat alone: the node record still names the same process.
echo "the record of the owner names this process: $(node_record_names_owner)"

echo "-- 4. the old owner resumes: its merge finds its lease lost and stops; the assignment is claimed again and committed once"
# The heartbeat is written every 5 s. Until the next one lands, the scheduler still treats this node as dead and
# reassigns a new claim of the same assignment. Wait until the node `mtime` moves, so the owner is back before the
# paused merge resumes.
heartbeat_mtime=$(q "SELECT mtime FROM system.zookeeper WHERE path = '/clickhouse/scmt/nodes' AND name = '${owner}'")
q "SYSTEM DISABLE FAILPOINT scmt_node_heartbeat_skip"
echo "heartbeat resumed: $(wait_for "q \"SELECT mtime FROM system.zookeeper WHERE path = '/clickhouse/scmt/nodes' AND name = '${owner}'\" | grep -c -v -x '${heartbeat_mtime}'" 1)"
q "SYSTEM NOTIFY FAILPOINT scmt_merge_after_claim"
echo "queue $(wait_for "assignments_of 1 | wc -l" 0), merged $(wait_for "parts_of 1 | cut -f 2" 1)"
parts_of 1
q "SELECT count(), sum(k) FROM scmt_lease WHERE p = 1"
q "SYSTEM FLUSH LOGS part_log"
q "SELECT 'merges of partition 1 in part_log: failed with a lost lease', countIf(error != 0 AND exception LIKE '%lost its lease on assignment ${a1}%'), 'committed', countIf(error = 0)
    FROM system.part_log WHERE database = currentDatabase() AND table = 'scmt_lease' AND event_type = 'MergeParts' AND partition_id = '1'"

echo "-- 5. R1, IBS1 and the catalog check"
q "
    SELECT count() FROM system.zookeeper WHERE path = '/clickhouse/scmt/blobsets'
        AND ((substring(value, 2, 1) IN ('W', 'C') AND numChildren != 1) OR (substring(value, 2, 1) IN ('A', 'D') AND numChildren != 0));
    SELECT count() FROM system.zookeeper WHERE path = '/clickhouse/scmt/blobsets'
        AND ((substring(value, 2, 1) = 'W' AND version != 0) OR (substring(value, 2, 1) IN ('C', 'A') AND version != 1)
            OR (substring(value, 2, 1) = 'D' AND version != 2));
"
q "SYSTEM CHECK SCMT CATALOG scmt_lease"
q "DROP TABLE scmt_lease SYNC"

echo "-- 6. merges_executor = 'service': a query node takes no part in the merges of the table"
$CLICKHOUSE_CLIENT -q "
    DROP TABLE IF EXISTS scmt_service SYNC;
    CREATE TABLE scmt_service (k UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k
    SETTINGS ${disk_definition}, merges_executor = 'service';
" || exit 1
for k in 1 2 3 4 5 6; do
    q "INSERT INTO scmt_service VALUES (${k})"
done
service_root="/clickhouse/scmt/tables/$(q "SELECT uuid FROM system.tables WHERE database = currentDatabase() AND name = 'scmt_service'")"
q "SELECT 'scheduler candidates', count() FROM system.zookeeper WHERE path = '${service_root}/leaders/scheduler'"
q "SELECT 'assignments', count() FROM system.zookeeper WHERE path = '${service_root}/merges/queue'"
q "SELECT count(), sum(k) FROM scmt_service"
q "OPTIMIZE TABLE scmt_service FINAL" 2>&1 | grep -o -m1 "NOT_A_LEADER"
$CLICKHOUSE_CLIENT -q "CREATE TABLE scmt_bad (k UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k SETTINGS ${disk_definition}, merges_executor = 'remote'" 2>&1 | grep -o -m1 "BAD_ARGUMENTS"
q "DROP TABLE scmt_service SYNC"
