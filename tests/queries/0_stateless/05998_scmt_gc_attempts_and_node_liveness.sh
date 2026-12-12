#!/usr/bin/env bash
# Tags: no-ordinary-database, no-fasttest, no-parallel
# no-fasttest: needs Keeper.
# no-parallel: a GC round acts on the catalogs of all tables of the server, and the test lists the whole catalog.
#
# P1.15 (with the `sh` coverage of the node registry of P1.11): GC step 3, abandoned attempts (design section 5.6;
# protocol sections 8.4, 8.8). The server is the GC leader; `clickhouse-local` processes with the same Keeper and object
# storage are other catalog nodes. A node registers in `R/nodes/<n>` at its start (`M-NODE-START`), with an incarnation
# that grows with every start, and heartbeats it. An insert that stops after `M-INTENT` leaves a `writing` blobset with
# an attempt entry. GC abandons it (`M-GC-ABANDON`) only when its owner is dead, judged in Keeper time: the node's
# incarnation differs (the node restarted), or its heartbeat (`mtime`) is older than `blobset_owner_timeout` (10 s in
# the test configuration) against the `mtime` of `R/gc/clock`. A live owner keeps its attempt. An abandoned blobset is
# deleted with its objects and its attempt entry, whether GC or its owner abandoned it.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# A server that restarted moments ago is not the GC leader until the Keeper session of its previous process expires and
# that process's candidate goes away.
for _ in $(seq 1 1200); do
    $CLICKHOUSE_CLIENT --send_logs_level=fatal -q "SYSTEM SCMT GC" > /dev/null 2>&1 && break
    sleep 0.1
done

disk_name="${CLICKHOUSE_TEST_UNIQUE_NAME}_att"
disk_path="${CLICKHOUSE_DISKS_FILES%/}/${CLICKHOUSE_TEST_UNIQUE_NAME}_att_blobs/"
disk_definition="disk = disk(name = '${disk_name}', type = 'object_storage', object_storage_type = 'local_blob_storage', metadata_type = 'local', path = '${disk_path}')"
nodes_dir="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_nodes"
rm -rf "$disk_path" "$nodes_dir"

settings="--insert_keeper_fault_injection_probability=0 --scmt_keeper_fault_injection_probability=0 --async_insert=0 --max_insert_threads=1"

$CLICKHOUSE_CLIENT -q "
    DROP TABLE IF EXISTS scmt_att SYNC;
    CREATE TABLE scmt_att (k UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k SETTINGS ${disk_definition};
"
$CLICKHOUSE_CLIENT $settings -q "INSERT INTO scmt_att SELECT number FROM numbers(10)"
uuid=$($CLICKHOUSE_CLIENT -q "SELECT uuid FROM system.tables WHERE database = currentDatabase() AND name = 'scmt_att'")
node_definition=$($CLICKHOUSE_CLIENT -q "SHOW CREATE TABLE scmt_att FORMAT TSVRaw" \
    | sed -e 's/^CREATE TABLE [^ (]*//' -e "s|disk = disk([^)]*)|${disk_definition}|")
keeper_host=$($CLICKHOUSE_CLIENT -q "SELECT host FROM system.zookeeper_connection WHERE name = 'default'")
keeper_port=$($CLICKHOUSE_CLIENT -q "SELECT port FROM system.zookeeper_connection WHERE name = 'default'")
# The test configuration enables Keeper authentication at random (`zookeeper_auth.xml`), and the catalog is then not
# readable without it: the Keeper clients of the test use the same identity whenever the server does. The probe runs
# without `CLICKHOUSE_KEEPER_IDENTITY`, which `clickhouse-test` exports from the server config and `keeper-client`
# uses: with it, the probe never fails, and the `clickhouse-local` nodes of the test would connect without identity.
keeper_identity=""
env -u CLICKHOUSE_KEEPER_IDENTITY ${CLICKHOUSE_BINARY} keeper-client --host "$keeper_host" --port "$keeper_port" -q "ls '/clickhouse/scmt'" 2>&1 | grep -q "Not authenticated" && keeper_identity="clickhouse:withauth"
keeper_client=(${CLICKHOUSE_BINARY} keeper-client --host "$keeper_host" --port "$keeper_port")
[ -n "$keeper_identity" ] && keeper_client+=(--identity "$keeper_identity")
identity_xml=""
[ -n "$keeper_identity" ] && identity_xml="<identity>${keeper_identity}</identity>"

# Prepares catalog node `$1` with no local state: `node_args` attach the table and run the queries `$2`.
function node_command()
{
    local id=$1 dir="${nodes_dir}/$1"
    mkdir -p "$dir"
    cat > "$dir/config.xml" <<EOF
<clickhouse>
    <zookeeper>
        <node>
            <host>${keeper_host}</host>
            <port>${keeper_port}</port>
        </node>
        ${identity_xml}
    </zookeeper>
    <shared_catalog>
        <node_id>${CLICKHOUSE_TEST_UNIQUE_NAME}-${id}</node_id>
    </shared_catalog>
    <custom_local_disks_base_directory>${CLICKHOUSE_DISKS_FILES}</custom_local_disks_base_directory>
</clickhouse>
EOF
    rm -rf "$dir/data"
    node_args=(local --config-file "$dir/config.xml" --path "$dir/data" -q "
        CREATE DATABASE d ENGINE = Atomic;
        ATTACH TABLE d.scmt_att UUID '${uuid}' ${node_definition};
        SET async_insert = 0, insert_keeper_fault_injection_probability = 0, scmt_keeper_fault_injection_probability = 0;
        $2")
}

function node()
{
    node_command "$1" "$2"
    ${CLICKHOUSE_BINARY} "${node_args[@]}"
}

nodes_path="/clickhouse/scmt/nodes"
node_pids=()
trap 'for pid in "${node_pids[@]}"; do kill -9 "$pid" 2>/dev/null; done' EXIT

function incarnation()
{
    $CLICKHOUSE_CLIENT -q "SELECT extract(value, 'incarnation: (\\\\d+)') FROM system.zookeeper WHERE path = '${nodes_path}' AND name = '${CLICKHOUSE_TEST_UNIQUE_NAME}-$1'"
}

function node_mtime()
{
    $CLICKHOUSE_CLIENT -q "SELECT toUnixTimestamp(mtime) FROM system.zookeeper WHERE path = '${nodes_path}' AND name = '${CLICKHOUSE_TEST_UNIQUE_NAME}-$1'"
}

# The blobset of the only attempt of node `$1`.
function attempt()
{
    $CLICKHOUSE_CLIENT -q "SELECT name FROM system.zookeeper WHERE path = '${nodes_path}/${CLICKHOUSE_TEST_UNIQUE_NAME}-$1/attempts'"
}

# The state of blobset `$1` (`-` once it is gone) and whether its attempt entry of node `$2` exists.
function attempt_state()
{
    local state entry
    state=$($CLICKHOUSE_CLIENT -q "SELECT substring(value, 2, 1) FROM system.zookeeper WHERE path = '/clickhouse/scmt/blobsets' AND name = '$1'")
    entry=$($CLICKHOUSE_CLIENT -q "SELECT count() FROM system.zookeeper WHERE path = '${nodes_path}/${CLICKHOUSE_TEST_UNIQUE_NAME}-$2/attempts' AND name = '$1'")
    echo "${state:--} entry ${entry}"
}

# Starts node `$1` in the background with an insert that pauses after `M-INTENT`, and waits for its attempt entry.
function node_with_paused_insert()
{
    # The process itself runs in the background, so that `kill -9` reaches it.
    node_command "$1" "SYSTEM ENABLE FAILPOINT scmt_insert_after_intent; INSERT INTO d.scmt_att SELECT 1000 + number FROM numbers(5);"
    ${CLICKHOUSE_BINARY} "${node_args[@]}" > /dev/null 2>&1 &
    paused_pid=$!
    node_pids+=("$paused_pid")
    for _ in $(seq 1 600); do
        [ -n "$(attempt "$1")" ] && break
        sleep 0.1
    done
}

function wait_until()
{
    local query=$1 expected=$2 result=""
    for _ in $(seq 1 600); do
        result=$(eval "$query")
        [ "$result" == "$expected" ] && break
        sleep 0.1
    done
    echo "$result"
}

function gc_until()
{
    local query=$1 expected=$2 result=""
    for _ in $(seq 1 300); do
        $CLICKHOUSE_CLIENT --send_logs_level=fatal -q "SYSTEM SCMT GC"
        result=$(eval "$query")
        [ "$result" == "$expected" ] && break
        sleep 0.2
    done
    echo "$result"
}

echo "-- every start of a node increments its incarnation"
node a "SELECT count() FROM d.scmt_att" > /dev/null
first=$(incarnation a)
node a "SELECT count() FROM d.scmt_att" > /dev/null
echo "$(( $(incarnation a) - first ))"

echo "-- a running node heartbeats its record; its attempt stays writing"
node_with_paused_insert live
live_pid=$paused_pid
live_attempt=$(attempt live)
mtime=$(node_mtime live)
wait_until '[ "$(node_mtime live)" -gt "$mtime" ] && echo advanced' "advanced"
attempt_state "$live_attempt" live

echo "-- a killed node: its attempt stays while its heartbeat is fresh"
node_with_paused_insert killed
killed_attempt=$(attempt killed)
kill -9 "$paused_pid"
wait "$paused_pid" 2>/dev/null
$CLICKHOUSE_CLIENT --send_logs_level=fatal -q "SYSTEM SCMT GC"
attempt_state "$killed_attempt" killed

echo "-- a restarted node: its attempt of the previous incarnation is abandoned at once and deleted"
node_with_paused_insert restarted
restarted_attempt=$(attempt restarted)
kill -9 "$paused_pid"
wait "$paused_pid" 2>/dev/null
node restarted "SELECT count() FROM d.scmt_att" > /dev/null
$CLICKHOUSE_CLIENT --send_logs_level=fatal -q "SYSTEM SCMT GC"
attempt_state "$restarted_attempt" restarted
# The killed node's attempt is younger than the timeout still.
attempt_state "$killed_attempt" killed

echo "-- the heartbeat of the killed node becomes older than blobset_owner_timeout in Keeper time: abandoned and deleted"
gc_until "attempt_state $killed_attempt killed" "- entry 0"
echo "-- the live node keeps its attempt, older than the timeout"
attempt_state "$live_attempt" live
kill -9 "$live_pid"
wait "$live_pid" 2>/dev/null
node live "SELECT count() FROM d.scmt_att" > /dev/null
$CLICKHOUSE_CLIENT --send_logs_level=fatal -q "SYSTEM SCMT GC"
attempt_state "$live_attempt" live

echo "-- an insert that fails after writing its objects abandons its blobset; GC deletes the objects"
blobsets_before=$($CLICKHOUSE_CLIENT -q "SELECT name FROM system.zookeeper WHERE path = '/clickhouse/scmt/blobsets' ORDER BY name")
$CLICKHOUSE_CLIENT -q "SYSTEM ENABLE FAILPOINT scmt_insert_after_manifest_write"
$CLICKHOUSE_CLIENT $settings -q "INSERT INTO scmt_att SELECT 2000 + number FROM numbers(5)" 2>&1 | grep -o -m1 "Injected failure after manifest write"
$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT scmt_insert_after_manifest_write"
failed_blobset=$(comm -13 <(echo "$blobsets_before") <($CLICKHOUSE_CLIENT -q "SELECT name FROM system.zookeeper WHERE path = '/clickhouse/scmt/blobsets' ORDER BY name"))
$CLICKHOUSE_CLIENT -q "SELECT substring(value, 2, 1) FROM system.zookeeper WHERE path = '/clickhouse/scmt/blobsets' AND name = '${failed_blobset}'"
find "$disk_path" -type f -path "*${failed_blobset}*" | wc -l | awk '{ print ($1 > 0) ? "objects" : "no objects" }'
$CLICKHOUSE_CLIENT --send_logs_level=fatal -q "SYSTEM SCMT GC"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.zookeeper WHERE path = '/clickhouse/scmt/blobsets' AND name = '${failed_blobset}'"
find "$disk_path" -type f -path "*${failed_blobset}*" | wc -l
$CLICKHOUSE_CLIENT -q "SELECT count(), sum(k) FROM scmt_att"

echo "-- R1 and IBS1 hold for every blobset"
$CLICKHOUSE_CLIENT -q "
    SELECT count() FROM system.zookeeper WHERE path = '/clickhouse/scmt/blobsets'
        AND ((substring(value, 2, 1) IN ('W', 'C') AND numChildren != 1) OR (substring(value, 2, 1) IN ('A', 'D') AND numChildren != 0));
    SELECT count() FROM system.zookeeper WHERE path = '/clickhouse/scmt/blobsets'
        AND ((substring(value, 2, 1) = 'W' AND version != 0) OR (substring(value, 2, 1) IN ('C', 'A') AND version != 1)
            OR (substring(value, 2, 1) = 'D' AND version != 2));
"

$CLICKHOUSE_CLIENT -q "DROP TABLE scmt_att SYNC"
rm -rf "$disk_path" "$nodes_dir"
