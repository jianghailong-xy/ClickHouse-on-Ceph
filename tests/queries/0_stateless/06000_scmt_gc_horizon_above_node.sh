#!/usr/bin/env bash
# Tags: no-ordinary-database, no-fasttest, no-parallel
# no-fasttest: needs Keeper.
# no-parallel: the pauseable failpoints stop the catalog log applier and the reader registration of every
# `SharedCatalogMergeTree` table of the server, and a GC round acts on the catalogs of all tables.
#
# P1.15 (with the serving gate of P1.13): GC moves `gc_horizon` of a table above the applied position of a node that
# has no reader node (its registration was lost, design section 5.9). The node must not serve below the horizon: when
# it registers again it pins at the horizon and serves no query (the retryable `SCMT_TABLE_NOT_SERVED`) until it
# applied the log up to it. The node lags because its applier is paused while `clickhouse-local`, another catalog
# node, commits an insert; GC applies the log itself and, with no reader left, advances the horizon past the insert.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# A server that restarted moments ago is not the GC leader until the Keeper session of its previous process expires and
# that process's candidate goes away.
for _ in $(seq 1 1200); do
    $CLICKHOUSE_CLIENT --send_logs_level=fatal -q "SYSTEM SCMT GC" > /dev/null 2>&1 && break
    sleep 0.1
done

registration_failpoint=scmt_node_start_before_snapshot_read
applier_failpoint=scmt_catalog_tailer_pause_background_apply

function cleanup()
{
    for failpoint in $registration_failpoint $applier_failpoint; do
        $CLICKHOUSE_CLIENT -q "SYSTEM NOTIFY FAILPOINT ${failpoint}" 2>/dev/null ||:
        $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT ${failpoint}" 2>/dev/null ||:
    done
}
trap cleanup EXIT

disk_name="${CLICKHOUSE_TEST_UNIQUE_NAME}_gate"
disk_path="${CLICKHOUSE_DISKS_FILES%/}/${CLICKHOUSE_TEST_UNIQUE_NAME}_gate_blobs/"
disk_definition="disk = disk(name = '${disk_name}', type = 'object_storage', object_storage_type = 'local_blob_storage', metadata_type = 'local', path = '${disk_path}')"
node_dir="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_node2"
rm -rf "$disk_path" "$node_dir"

$CLICKHOUSE_CLIENT -q "
    DROP TABLE IF EXISTS scmt_gate SYNC;
    CREATE TABLE scmt_gate (k UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k SETTINGS ${disk_definition};
    INSERT INTO scmt_gate SELECT number FROM numbers(10) SETTINGS insert_keeper_fault_injection_probability = 0, async_insert = 0;
"
uuid=$($CLICKHOUSE_CLIENT -q "SELECT uuid FROM system.tables WHERE database = currentDatabase() AND name = 'scmt_gate'")
table_root="/clickhouse/scmt/tables/${uuid}"
node2_definition=$($CLICKHOUSE_CLIENT -q "SHOW CREATE TABLE scmt_gate FORMAT TSVRaw" \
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
        <node_id>${CLICKHOUSE_TEST_UNIQUE_NAME}-node2</node_id>
    </shared_catalog>
    <custom_local_disks_base_directory>${CLICKHOUSE_DISKS_FILES}</custom_local_disks_base_directory>
</clickhouse>
EOF

function reader_ids()
{
    $CLICKHOUSE_CLIENT -q "SELECT name FROM system.zookeeper WHERE path = '${table_root}/readers'"
}

# The raw `gc_horizon` record: the horizon only moves forward, so a different record is a higher horizon.
function gc_horizon()
{
    $CLICKHOUSE_CLIENT -q "SELECT hex(value) FROM system.zookeeper WHERE path = '${table_root}' AND name = 'gc_horizon'"
}

function wait_query()
{
    local query=$1 expected=$2 result=""
    for _ in $(seq 1 600); do
        result=$($CLICKHOUSE_CLIENT -q "$query" 2>&1 | grep -o -m1 -E "SCMT_TABLE_NOT_SERVED|^[0-9]+$")
        [ "$result" == "$expected" ] && break
        sleep 0.1
    done
    echo "$result"
}

echo "-- the table is served"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM scmt_gate"
$CLICKHOUSE_CLIENT --send_logs_level=fatal -q "SYSTEM SCMT GC"
horizon_before=$(gc_horizon)

echo "-- the reader node vanishes and the registration waits; the applier of the server is paused"
$CLICKHOUSE_CLIENT -q "SYSTEM ENABLE FAILPOINT ${registration_failpoint}"
"${keeper_client[@]}" -q "rm '${table_root}/readers/$(reader_ids)'"
$CLICKHOUSE_CLIENT -q "SYSTEM WAIT FAILPOINT ${registration_failpoint} PAUSE"
# The applier stops at its next wake-up, which the commit of the other node causes.
$CLICKHOUSE_CLIENT -q "SYSTEM ENABLE FAILPOINT ${applier_failpoint}"

echo "-- another node commits; the server does not apply it"
${CLICKHOUSE_BINARY} local --config-file "$node_dir/config.xml" --path "$node_dir/data" -q "
    CREATE DATABASE d ENGINE = Atomic;
    ATTACH TABLE d.scmt_gate UUID '${uuid}' ${node2_definition};
    INSERT INTO d.scmt_gate SETTINGS async_insert = 0, insert_keeper_fault_injection_probability = 0 SELECT 100 + number FROM numbers(5);"
$CLICKHOUSE_CLIENT -q "SYSTEM WAIT FAILPOINT ${applier_failpoint} PAUSE"

echo "-- GC applies the log itself and advances gc_horizon past the insert: no reader pins the table"
$CLICKHOUSE_CLIENT --send_logs_level=fatal -q "SYSTEM SCMT GC"
horizon_after=$(gc_horizon)
[ "$horizon_after" != "$horizon_before" ] && echo "gc_horizon advanced" || echo "gc_horizon did not advance: ${horizon_before} -> ${horizon_after}"
reader_ids | wc -l

echo "-- the node registers again at the horizon, above its applied position: it serves no query"
$CLICKHOUSE_CLIENT -q "SYSTEM NOTIFY FAILPOINT ${registration_failpoint}"
$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT ${registration_failpoint}"
for _ in $(seq 1 600); do
    [ "$(reader_ids | wc -l)" == "1" ] && break
    sleep 0.1
done
reader_ids | wc -l
$CLICKHOUSE_CLIENT -q "SELECT count() FROM scmt_gate" 2>&1 | grep -o -m1 -E "SCMT_TABLE_NOT_SERVED|^[0-9]+$"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM scmt_gate" 2>&1 | grep -o -m1 -E "SCMT_TABLE_NOT_SERVED|^[0-9]+$"

echo "-- once the applier reaches the horizon, the node serves the state at it"
$CLICKHOUSE_CLIENT -q "SYSTEM NOTIFY FAILPOINT ${applier_failpoint}"
$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT ${applier_failpoint}"
wait_query "SELECT count() FROM scmt_gate" "15"

$CLICKHOUSE_CLIENT -q "DROP TABLE scmt_gate SYNC"
rm -rf "$disk_path" "$node_dir"
