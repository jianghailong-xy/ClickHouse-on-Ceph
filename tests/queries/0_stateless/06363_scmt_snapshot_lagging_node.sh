#!/usr/bin/env bash
# Tags: no-ordinary-database, no-fasttest, no-parallel
# no-ordinary-database: `SharedCatalogMergeTree` requires a table UUID.
# no-fasttest: needs Keeper.
# no-parallel: the pauseable failpoints stop the catalog log applier and the reader registration of every
# `SharedCatalogMergeTree` table of the server, and a GC round acts on the catalogs of all tables.
#
# P1.17: two nodes and a truncated log (design section 5.8). `clickhouse-local`, another catalog node, starts from the snapshot
# and commits. The server has lost its reader node and lags, so GC publishes a newer snapshot and truncates the log past the
# position of the server (protocol section 10.6), which loads the newer snapshot when it registers again, and converges.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

registration_failpoint=scmt_node_start_before_snapshot_read
applier_failpoint=scmt_catalog_tailer_pause_background_apply
snapshot_failpoint=scmt_gc_snapshot_every_commit

disk_name="${CLICKHOUSE_TEST_UNIQUE_NAME}_lag"
disk_path="${CLICKHOUSE_DISKS_FILES%/}/${CLICKHOUSE_TEST_UNIQUE_NAME}_lag_blobs/"
disk_definition="disk = disk(name = '${disk_name}', type = 'object_storage', object_storage_type = 'local_blob_storage', metadata_type = 'local', path = '${disk_path}')"
node_dir="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_node2"
rm -rf "$disk_path" "$node_dir"

function cleanup()
{
    for failpoint in $registration_failpoint $applier_failpoint $snapshot_failpoint; do
        $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT ${failpoint}" 2>/dev/null ||:
    done
    $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS scmt_lag SYNC" >/dev/null 2>&1 ||:
    rm -rf "$node_dir"
}
trap cleanup EXIT

$CLICKHOUSE_CLIENT -q "
    DROP TABLE IF EXISTS scmt_lag SYNC;
    CREATE TABLE scmt_lag (k UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k SETTINGS ${disk_definition}, max_bytes_to_merge_at_max_space_in_pool = 1;
    INSERT INTO scmt_lag SELECT number FROM numbers(10) SETTINGS insert_keeper_fault_injection_probability = 0, async_insert = 0;
"
uuid=$($CLICKHOUSE_CLIENT -q "SELECT uuid FROM system.tables WHERE database = currentDatabase() AND name = 'scmt_lag'")
table_root="/clickhouse/scmt/tables/${uuid}"
node2_definition=$($CLICKHOUSE_CLIENT -q "SHOW CREATE TABLE scmt_lag FORMAT TSVRaw" \
    | sed -e 's/^CREATE TABLE [^ (]*//' -e "s|disk = disk([^)]*)|${disk_definition}|")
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

# Rounds until the sequence numbers of the log entries are `$1`.
function gc_until_log_is()
{
    local entries=""
    for _ in $(seq 1 300); do
        $CLICKHOUSE_CLIENT --send_logs_level=fatal -q "SYSTEM SCMT GC" > /dev/null 2>&1
        entries=$($CLICKHOUSE_CLIENT -q "SELECT groupArray(toUInt64(extract(name, '[0-9]+'))) FROM (SELECT name FROM system.zookeeper WHERE path = '${table_root}/log' ORDER BY name)")
        [ "$entries" == "$1" ] && break
        sleep 0.1
    done
    echo "log entries: ${entries}"
}

# The metric is the maximum over the tables of the server, but no other test runs at the same time (`no-parallel`).
function catalog_lag()
{
    $CLICKHOUSE_CLIENT -q "SYSTEM RELOAD ASYNCHRONOUS METRICS"
    $CLICKHOUSE_CLIENT -q "SELECT value $1 FROM system.asynchronous_metrics WHERE metric = 'SharedCatalogMergeTreeMaxCatalogLagSeconds'"
}

catalog="SELECT status, applied_position, snapshot_position, truncated_below, lag FROM system.scmt_catalog WHERE database = currentDatabase() AND table = 'scmt_lag'"

$CLICKHOUSE_CLIENT -q "SYSTEM ENABLE FAILPOINT ${snapshot_failpoint}"
gc_until_log_is "[2]"

echo "-- the reader node of the server vanishes and the registration waits; the applier of the server is paused"
$CLICKHOUSE_CLIENT -q "SYSTEM ENABLE FAILPOINT ${registration_failpoint}"
"${keeper_client[@]}" -q "rm '${table_root}/readers/$(reader_ids)'"
$CLICKHOUSE_CLIENT -q "SYSTEM WAIT FAILPOINT ${registration_failpoint} PAUSE"
# The applier stops at its next wake-up, which the commit of the other node causes.
$CLICKHOUSE_CLIENT -q "SYSTEM ENABLE FAILPOINT ${applier_failpoint}"

echo "-- another node starts from the snapshot and commits; the server does not apply it"
${CLICKHOUSE_BINARY} local --config-file "$node_dir/config.xml" --path "$node_dir/data" -q "
    CREATE DATABASE d ENGINE = Atomic;
    ATTACH TABLE d.scmt_lag UUID '${uuid}' ${node2_definition};
    SELECT count(), sum(k) FROM d.scmt_lag;
    INSERT INTO d.scmt_lag SETTINGS async_insert = 0, insert_keeper_fault_injection_probability = 0 SELECT 100 + number FROM numbers(5);
    INSERT INTO d.scmt_lag SETTINGS async_insert = 0, insert_keeper_fault_injection_probability = 0 SELECT 200 + number FROM numbers(5);
    SELECT count(), sum(k) FROM d.scmt_lag;"
$CLICKHOUSE_CLIENT -q "SYSTEM WAIT FAILPOINT ${applier_failpoint} PAUSE"
$CLICKHOUSE_CLIENT -q "$catalog"
echo "lag metric: $(catalog_lag '> 0')"

echo "-- no reader holds the log: GC truncates it past the server"
gc_until_log_is "[6]"
$CLICKHOUSE_CLIENT -q "$catalog"

echo "-- the server loads the newer snapshot and converges"
$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT ${applier_failpoint}"
$CLICKHOUSE_CLIENT -q "SYSTEM NOTIFY FAILPOINT ${registration_failpoint}"
$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT ${registration_failpoint}"
for _ in $(seq 1 600); do
    result=$($CLICKHOUSE_CLIENT -q "SELECT count(), sum(k) FROM scmt_lag" 2>/dev/null) && break
    sleep 0.1
done
echo "$result"
$CLICKHOUSE_CLIENT -q "$catalog"
for _ in $(seq 1 600); do
    lag_is_zero=$(catalog_lag '= 0')
    [ "$lag_is_zero" == 1 ] && break
    sleep 0.1
done
echo "lag metric is zero: ${lag_is_zero}"
$CLICKHOUSE_CLIENT -q "INSERT INTO scmt_lag SETTINGS async_insert = 0, insert_keeper_fault_injection_probability = 0 SELECT 300"
$CLICKHOUSE_CLIENT -q "SELECT count(), sum(k) FROM scmt_lag"
