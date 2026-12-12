#!/usr/bin/env bash
# Tags: no-ordinary-database, no-fasttest, no-parallel
# no-fasttest: needs Keeper.
# no-parallel: the failpoints act on every `M-INTENT` of the server, and the test finds its blobsets by listing the
# whole catalog.
#
# P1.9 follow-up: the owner's self-cleanup (protocol section 8.3). An `M-INTENT` that applied with its response lost
# leaves a `writing` blobset that its writer gave up on: the insert retries with a new blobset UUID. GC abandons only the
# attempts of dead owners (protocol section 8.8), so while the server lives only the self-cleanup ends the lost one:
# it runs after every unknown outcome of `M-INTENT` and abandons (`M-ABANDON-OWN`) every `writing` blobset of this
# process that the process does not track. An attempt is tracked from before its `M-INTENT` is sent, so a pass never
# abandons an attempt that is being created or used, which the failpoints pause.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

disk_name="${CLICKHOUSE_TEST_UNIQUE_NAME}_sc"
disk_path="${CLICKHOUSE_DISKS_FILES%/}/${CLICKHOUSE_TEST_UNIQUE_NAME}_sc_blobs/"
disk_definition="disk = disk(name = '${disk_name}', type = 'object_storage', object_storage_type = 'local_blob_storage', metadata_type = 'local', path = '${disk_path}')"
rm -rf "$disk_path"

# The insert must retry `M-INTENT` after the lost response; no other fault may interfere.
settings="--insert_keeper_fault_injection_probability=0 --scmt_keeper_fault_injection_probability=0 --insert_keeper_max_retries=20 --async_insert=0 --max_insert_threads=1"

function cleanup_failpoints()
{
    for failpoint in scmt_m_intent_after scmt_intent_after_multi scmt_insert_after_intent; do
        $CLICKHOUSE_CLIENT -q "SYSTEM NOTIFY FAILPOINT ${failpoint}" 2>/dev/null ||:
        $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT ${failpoint}" 2>/dev/null ||:
    done
}
trap cleanup_failpoints EXIT

$CLICKHOUSE_CLIENT -q "
    DROP TABLE IF EXISTS scmt_sc SYNC;
    CREATE TABLE scmt_sc (k UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k SETTINGS ${disk_definition};
" || exit 1

blobsets="/clickhouse/scmt/blobsets"
# The node record of this server (`R/nodes/<fqdn>-<tcp port>`, protocol section 11.1).
attempts=$($CLICKHOUSE_CLIENT -q "SELECT '/clickhouse/scmt/nodes/' || fqdn() || '-' || toString(tcpPort()) || '/attempts'")

function list_blobsets()
{
    $CLICKHOUSE_CLIENT -q "SELECT name FROM system.zookeeper WHERE path = '${blobsets}' ORDER BY name"
}

# The blobsets created since the listing `$1`.
function new_blobsets()
{
    comm -13 <(echo "$1") <(list_blobsets)
}

# The state of blobset `$1` (`-` once it is gone) and whether this server's attempt entry for it exists.
function attempt_state()
{
    local state entry
    state=$($CLICKHOUSE_CLIENT -q "SELECT substring(value, 2, 1) FROM system.zookeeper WHERE path = '${blobsets}' AND name = '$1'")
    entry=$($CLICKHOUSE_CLIENT -q "SELECT count() FROM system.zookeeper WHERE path = '${attempts}' AND name = '$1'")
    echo "${state:--} entry ${entry}"
}

function states_of()
{
    for blobset in $1; do
        attempt_state "$blobset"
    done | sort
}

echo "-- a lost M-INTENT: the insert retries with a new blobset; the self-cleanup that the unknown outcome triggers abandons the lost one"
before=$(list_blobsets)
$CLICKHOUSE_CLIENT -q "SYSTEM ENABLE FAILPOINT scmt_m_intent_after"
$CLICKHOUSE_CLIENT $settings -q "INSERT INTO scmt_sc SELECT number FROM numbers(10)"
$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT scmt_m_intent_after"
created=$(new_blobsets "$before")
echo "$created" | wc -l
# Bounded in wall-clock time by far less than the periodic interval (60 s): only the trigger after the unknown outcome
# ends it in time.
deadline=$((SECONDS + 20))
while [ "$SECONDS" -lt "$deadline" ]; do
    [ "$(states_of "$created" | grep -c '^W')" == "0" ] && break
    sleep 0.1
done
# The lost blobset is `abandoned` with its attempt entry (GC deletes both); the retried one is `committed`.
states_of "$created"
lost=$(for blobset in $created; do [ "$(attempt_state "$blobset")" == "A entry 1" ] && echo "$blobset"; done)
$CLICKHOUSE_CLIENT -q "SELECT position(value, 'self-cleanup: untracked by its owner') > 0 FROM system.zookeeper WHERE path = '${blobsets}' AND name = '${lost}'"
$CLICKHOUSE_CLIENT -q "SELECT count(), sum(k) FROM scmt_sc"

echo "-- an attempt whose M-INTENT applied but whose handle is not returned yet is never abandoned"
before=$(list_blobsets)
$CLICKHOUSE_CLIENT -q "SYSTEM ENABLE FAILPOINT scmt_intent_after_multi"
$CLICKHOUSE_CLIENT $settings -q "INSERT INTO scmt_sc SELECT 100 + number FROM numbers(10)" &
insert_pid=$!
$CLICKHOUSE_CLIENT -q "SYSTEM WAIT FAILPOINT scmt_intent_after_multi PAUSE"
creating=$(new_blobsets "$before")
attempt_state "$creating"
$CLICKHOUSE_CLIENT -q "SYSTEM SCMT SELF CLEANUP"
attempt_state "$creating"
$CLICKHOUSE_CLIENT -q "SYSTEM NOTIFY FAILPOINT scmt_intent_after_multi"
wait "$insert_pid"
attempt_state "$creating"

echo "-- an attempt used by a running insert (paused after M-INTENT) is never abandoned"
before=$(list_blobsets)
$CLICKHOUSE_CLIENT -q "SYSTEM ENABLE FAILPOINT scmt_insert_after_intent"
$CLICKHOUSE_CLIENT $settings -q "INSERT INTO scmt_sc SELECT 200 + number FROM numbers(10)" &
insert_pid=$!
$CLICKHOUSE_CLIENT -q "SYSTEM WAIT FAILPOINT scmt_insert_after_intent PAUSE"
running=$(new_blobsets "$before")
attempt_state "$running"
$CLICKHOUSE_CLIENT -q "SYSTEM SCMT SELF CLEANUP"
attempt_state "$running"
$CLICKHOUSE_CLIENT -q "SYSTEM NOTIFY FAILPOINT scmt_insert_after_intent"
wait "$insert_pid"
attempt_state "$running"
$CLICKHOUSE_CLIENT -q "SELECT count(), sum(k) FROM scmt_sc"

echo "-- GC deletes the abandoned blobset and its attempt entry while the owner is alive"
for _ in $(seq 1 1200); do
    $CLICKHOUSE_CLIENT --send_logs_level=fatal -q "SYSTEM SCMT GC" > /dev/null 2>&1 && break
    sleep 0.1
done
attempt_state "$lost"

echo "-- R1 and IBS1 hold for every blobset"
$CLICKHOUSE_CLIENT -q "
    SELECT count() FROM system.zookeeper WHERE path = '${blobsets}'
        AND ((substring(value, 2, 1) IN ('W', 'C') AND numChildren != 1) OR (substring(value, 2, 1) IN ('A', 'D') AND numChildren != 0));
    SELECT count() FROM system.zookeeper WHERE path = '${blobsets}'
        AND ((substring(value, 2, 1) = 'W' AND version != 0) OR (substring(value, 2, 1) IN ('C', 'A') AND version != 1)
            OR (substring(value, 2, 1) = 'D' AND version != 2));
"

$CLICKHOUSE_CLIENT -q "DROP TABLE scmt_sc SYNC"
rm -rf "$disk_path"
