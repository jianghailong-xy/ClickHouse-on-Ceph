#!/usr/bin/env bash
# Tags: no-ordinary-database, no-fasttest, no-parallel
# no-fasttest: needs Keeper.
# no-parallel: a GC round acts on the catalogs of all tables of the server; the test also latches GC and removes the
# server's candidate of the GC leader election, which would stop the GC of other tests.
#
# P1.15: the GC leader and its fence (design sections 5.7, 5.16; protocol sections 8.1-8.3, 8.5) and the GC steps under
# failures (fault-injection test plan, section 3.3). The server wins the election under `R/leaders/gc`; another
# eligible node is not the leader, and a node that is not eligible does not run GC. While `R/gc/latch` exists no round
# deletes anything. A leader that lost its candidate while paused (a zombie) writes nothing: every GC `multi` leads with
# `GC-FENCE`. A failure at each step of a round, or an unknown outcome of each GC write, leaves a state the next round
# completes, and R1 and IBS1 hold throughout.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

disk_name="${CLICKHOUSE_TEST_UNIQUE_NAME}_fence"
disk_path="${CLICKHOUSE_DISKS_FILES%/}/${CLICKHOUSE_TEST_UNIQUE_NAME}_fence_blobs/"
disk_definition="disk = disk(name = '${disk_name}', type = 'object_storage', object_storage_type = 'local_blob_storage', metadata_type = 'local', path = '${disk_path}')"
node_dir="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_node"
gc_log="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_gc.log"
rm -rf "$disk_path" "$node_dir"

settings="--insert_keeper_fault_injection_probability=0 --scmt_keeper_fault_injection_probability=0 --async_insert=0 --max_insert_threads=1"
keeper_host=$($CLICKHOUSE_CLIENT -q "SELECT host FROM system.zookeeper_connection WHERE name = 'default'")
keeper_port=$($CLICKHOUSE_CLIENT -q "SELECT port FROM system.zookeeper_connection WHERE name = 'default'")
# The test configuration enables Keeper authentication at random (`zookeeper_auth.xml`), and the catalog is then not
# readable without it: the Keeper clients of the test use the same identity whenever the server does. The probe runs
# without `CLICKHOUSE_KEEPER_IDENTITY`, which `clickhouse-test` exports from the server config and `keeper-client`
# uses: with it, the probe never fails, and the `clickhouse-local` nodes of the test would connect without identity.
keeper_identity=""
env -u CLICKHOUSE_KEEPER_IDENTITY ${CLICKHOUSE_BINARY} keeper-client --host "$keeper_host" --port "$keeper_port" -q "ls '/clickhouse'" 2>&1 | grep -q "Not authenticated" && keeper_identity="clickhouse:withauth"
keeper_client=(${CLICKHOUSE_BINARY} keeper-client --host "$keeper_host" --port "$keeper_port")
[ -n "$keeper_identity" ] && keeper_client+=(--identity "$keeper_identity")
identity_xml=""
[ -n "$keeper_identity" ] && identity_xml="<identity>${keeper_identity}</identity>"
latch="/clickhouse/scmt/gc/latch"
candidates="/clickhouse/scmt/leaders/gc"

function cleanup()
{
    "${keeper_client[@]}" -q "rm '${latch}'" > /dev/null 2>&1 ||:
    $CLICKHOUSE_CLIENT -q "SYSTEM NOTIFY FAILPOINT scmt_gc_zombie_leader" 2>/dev/null ||:
    $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT scmt_gc_zombie_leader" 2>/dev/null ||:
    $CLICKHOUSE_CLIENT -q "SYSTEM NOTIFY FAILPOINT scmt_gc_between_deleting_and_object_delete" 2>/dev/null ||:
    $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT scmt_gc_between_deleting_and_object_delete" 2>/dev/null ||:
}
trap cleanup EXIT

$CLICKHOUSE_CLIENT -q "
    DROP TABLE IF EXISTS scmt_fence SYNC;
    CREATE TABLE scmt_fence (k UInt64, p UInt8) ENGINE = SharedCatalogMergeTree PARTITION BY p ORDER BY k SETTINGS ${disk_definition};
"
uuid=$($CLICKHOUSE_CLIENT -q "SELECT uuid FROM system.tables WHERE database = currentDatabase() AND name = 'scmt_fence'")
table_root="/clickhouse/scmt/tables/${uuid}"
part_records="SELECT count() FROM system.zookeeper WHERE path = '${table_root}/parts'"

function list_blobsets()
{
    $CLICKHOUSE_CLIENT -q "SELECT name FROM system.zookeeper WHERE path = '/clickhouse/scmt/blobsets' ORDER BY name"
}

# Inserts one part into partition `$1` and sets `partition_blobset` to its blobset.
function insert_partition()
{
    local before
    before=$(list_blobsets)
    $CLICKHOUSE_CLIENT $settings -q "INSERT INTO scmt_fence SELECT $1 * 100 + number, $1 FROM numbers(10)"
    partition_blobset=$(comm -13 <(echo "$before") <(list_blobsets))
}

# The state of the blobset (`-` once it is gone) and whether it has objects on the disk.
function blobset_state()
{
    local state files
    state=$($CLICKHOUSE_CLIENT -q "SELECT substring(value, 2, 1) FROM system.zookeeper WHERE path = '/clickhouse/scmt/blobsets' AND name = '$1'")
    files=$(find "$disk_path" -type f -path "*$1*" | wc -l)
    echo "${state:--}$([ "$files" -gt 0 ] && echo '+' || echo '0')"
}

function gc_until()
{
    local query=$1 expected=$2 result=""
    for _ in $(seq 1 300); do
        $CLICKHOUSE_CLIENT --send_logs_level=fatal -q "SYSTEM SCMT GC" > /dev/null 2>&1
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

# Runs `SYSTEM SCMT GC` on a `clickhouse-local` node with the same Keeper; `$1` is `gc_leader_eligible`.
function local_node_gc()
{
    mkdir -p "$node_dir"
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
        <node_id>${CLICKHOUSE_TEST_UNIQUE_NAME}-node</node_id>
        <gc_leader_eligible>$1</gc_leader_eligible>
    </shared_catalog>
</clickhouse>
EOF
    rm -rf "$node_dir/data"
    ${CLICKHOUSE_BINARY} local --config-file "$node_dir/config.xml" --path "$node_dir/data" -q "SYSTEM SCMT GC" 2>&1 | grep -o -m1 -E "NOT_A_LEADER|SUPPORT_IS_DISABLED"
}

for p in 0 1 2; do insert_partition "$p"; done

# A server that restarted moments ago is not the leader until the Keeper session of its previous process expires and
# that process's candidate goes away.
for _ in $(seq 1 1200); do
    $CLICKHOUSE_CLIENT --send_logs_level=fatal -q "SYSTEM SCMT GC" > /dev/null 2>&1 && break
    sleep 0.1
done

echo "-- the server is the GC leader; another eligible node is not, a node that is not eligible runs no GC"
$CLICKHOUSE_CLIENT --send_logs_level=fatal -q "SYSTEM SCMT GC"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.zookeeper WHERE path = '${candidates}'"
local_node_gc 1
local_node_gc 0
$CLICKHOUSE_CLIENT --send_logs_level=fatal -q "SYSTEM SCMT GC"

echo "-- R/gc/latch stops GC until an operator removes it"
insert_partition 3
latched_blobset=$partition_blobset
$CLICKHOUSE_CLIENT $settings -q "ALTER TABLE scmt_fence DROP PARTITION 3"
"${keeper_client[@]}" -q "create '${latch}' 'latch'"
# Rounds over several intervals of the reader position updates (1 s in the test configuration): without the latch
# one of them would advance the horizon past the drop and collect the partition.
for _ in $(seq 1 20); do
    $CLICKHOUSE_CLIENT --send_logs_level=fatal -q "SYSTEM SCMT GC"
    sleep 0.2
done
$CLICKHOUSE_CLIENT -q "$part_records"
blobset_state "$latched_blobset"
"${keeper_client[@]}" -q "rm '${latch}'"
gc_until "$CLICKHOUSE_CLIENT -q \"$part_records\"" "3"
blobset_state "$latched_blobset"

echo "-- a leader that lost its candidate while paused writes nothing; the next round collects"
insert_partition 4
zombie_blobset=$partition_blobset
$CLICKHOUSE_CLIENT $settings -q "ALTER TABLE scmt_fence DROP PARTITION 4"
$CLICKHOUSE_CLIENT -q "SYSTEM ENABLE FAILPOINT scmt_gc_zombie_leader"
$CLICKHOUSE_CLIENT --send_logs_level=fatal -q "SYSTEM SCMT GC" > "$gc_log" 2>&1 &
gc_job=$!
$CLICKHOUSE_CLIENT -q "SYSTEM WAIT FAILPOINT scmt_gc_zombie_leader PAUSE"
candidate=$($CLICKHOUSE_CLIENT -q "SELECT name FROM system.zookeeper WHERE path = '${candidates}'")
"${keeper_client[@]}" -q "rm '${candidates}/${candidate}'"
$CLICKHOUSE_CLIENT -q "SYSTEM NOTIFY FAILPOINT scmt_gc_zombie_leader"
$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT scmt_gc_zombie_leader"
wait "$gc_job"
grep -o -m1 "ABORTED" "$gc_log"
$CLICKHOUSE_CLIENT -q "$part_records"
blobset_state "$zombie_blobset"
gc_until "$CLICKHOUSE_CLIENT -q \"$part_records\"" "3"
blobset_state "$zombie_blobset"
# The server took part in the election again, under a new candidate.
$CLICKHOUSE_CLIENT -q "SELECT count(), name != '${candidate}' FROM system.zookeeper WHERE path = '${candidates}' GROUP BY name"

echo "-- GC pauses between deleting and the object deletes: the blobset is deleting and has no references"
insert_partition 5
paused_blobset=$partition_blobset
$CLICKHOUSE_CLIENT $settings -q "ALTER TABLE scmt_fence DROP PARTITION 5"
$CLICKHOUSE_CLIENT -q "SYSTEM ENABLE FAILPOINT scmt_gc_between_deleting_and_object_delete"
# The partition is collected once `gc_horizon` passes the drop, after the readers reported their positions: GC runs
# rounds until one pauses at the failpoint and, after it is resumed, deletes the blobset.
gc_until "blobset_state $paused_blobset" "-0" > /dev/null &
gc_job=$!
$CLICKHOUSE_CLIENT -q "SYSTEM WAIT FAILPOINT scmt_gc_between_deleting_and_object_delete PAUSE"
blobset_state "$paused_blobset"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.zookeeper WHERE path = '/clickhouse/scmt/blobsets/${paused_blobset}'"
$CLICKHOUSE_CLIENT -q "SYSTEM NOTIFY FAILPOINT scmt_gc_between_deleting_and_object_delete"
$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT scmt_gc_between_deleting_and_object_delete"
wait "$gc_job"
blobset_state "$paused_blobset"

echo "-- a failure at each step of a round, or an unknown outcome of each GC write: the next rounds complete"
p=10
for failpoint in \
    scmt_m_gc_generation_after scmt_m_gc_clock_after scmt_m_gc_pass_before scmt_m_gc_pass_after \
    scmt_gc_before_horizon_advance scmt_m_horizon_advance_after \
    scmt_m_gc_collect_part_before scmt_m_gc_collect_part_after scmt_m_gc_delete_after scmt_gc_after_n_object_deletes \
    scmt_gc_between_object_delete_and_remove_blobset scmt_m_gc_remove_blobset_after
do
    p=$((p + 1))
    insert_partition "$p"
    blobset=$partition_blobset
    $CLICKHOUSE_CLIENT $settings -q "ALTER TABLE scmt_fence DROP PARTITION ${p}"
    $CLICKHOUSE_CLIENT -q "SYSTEM ENABLE FAILPOINT ${failpoint}"
    # A one-shot failpoint disables itself when it fires, in the first round that reaches its step.
    fired=$(gc_until "$CLICKHOUSE_CLIENT -q \"SELECT count() = 0 FROM system.fail_points WHERE name = '${failpoint}' AND enabled\"" "1")
    $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT ${failpoint}"
    result=$(gc_until "echo \$($CLICKHOUSE_CLIENT -q \"$part_records\") \$(blobset_state $blobset)" "3 -0")
    echo "${failpoint}: fired ${fired}, records and blobset: ${result}"
done
invariants
$CLICKHOUSE_CLIENT -q "SELECT p, count(), sum(k) FROM scmt_fence GROUP BY p ORDER BY p"

$CLICKHOUSE_CLIENT -q "DROP TABLE scmt_fence SYNC"
rm -rf "$disk_path" "$node_dir"
