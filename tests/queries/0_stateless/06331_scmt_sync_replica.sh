#!/usr/bin/env bash
# Tags: no-ordinary-database, no-fasttest
# no-ordinary-database: `SharedCatalogMergeTree` requires a table UUID.
# no-fasttest: needs Keeper.
#
# `SYSTEM SYNC REPLICA` of a `SharedCatalogMergeTree` table: after it, the node sees everything that any node committed before.
# The second node of the table is a `clickhouse-local`, which does not apply the log of the catalog in the background.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# Both nodes must address the same objects, so the table uses a custom disk with an absolute path (see 05989).
disk_name="${CLICKHOUSE_TEST_UNIQUE_NAME}_sync"
disk_path="${CLICKHOUSE_DISKS_FILES%/}/${CLICKHOUSE_TEST_UNIQUE_NAME}_sync_blobs/"
disk_definition="disk = disk(name = '${disk_name}', type = 'object_storage', object_storage_type = 'local_blob_storage', metadata_type = 'local', path = '${disk_path}')"
node_dir="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_sync_node2"
rm -rf "$node_dir" "$disk_path"
mkdir -p "$node_dir"

cleanup()
{
    # Let the second node end if the test stopped in the middle.
    [ -p "$node_dir/resume" ] && timeout 1 bash -c "echo x > '$node_dir/resume'" 2>/dev/null
    wait
    $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS scmt_sync SYNC" >/dev/null 2>&1 || true
    rm -rf "$node_dir" "$disk_path"
}
trap cleanup EXIT

SETTINGS="--async_insert=0 --insert_keeper_fault_injection_probability=0 --scmt_keeper_fault_injection_probability=0 --alter_sync=1"

function q()
{
    $CLICKHOUSE_CLIENT $SETTINGS -q "$1"
}

q "DROP TABLE IF EXISTS scmt_sync SYNC"
q "CREATE TABLE scmt_sync (k UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k SETTINGS ${disk_definition}" || exit 1
uuid=$(q "SELECT uuid FROM system.tables WHERE database = currentDatabase() AND name = 'scmt_sync'")
q "INSERT INTO scmt_sync SELECT number FROM numbers(10)"

node2_definition=$(q "SHOW CREATE TABLE scmt_sync FORMAT TSVRaw" \
    | sed -e 's/^CREATE TABLE [^ (]*//' -e "s|disk = disk([^)]*)|${disk_definition}|")
keeper_host=$(q "SELECT host FROM system.zookeeper_connection WHERE name = 'default'")
keeper_port=$(q "SELECT port FROM system.zookeeper_connection WHERE name = 'default'")
# The identity of the Keeper client, if the server uses one (see 05989).
keeper_identity=""
env -u CLICKHOUSE_KEEPER_IDENTITY ${CLICKHOUSE_BINARY} keeper-client --host "$keeper_host" --port "$keeper_port" -q "ls '/clickhouse'" 2>&1 | grep -q "Not authenticated" && keeper_identity="clickhouse:withauth"
identity_xml=""
[ -n "$keeper_identity" ] && identity_xml="<identity>${keeper_identity}</identity>"
cat > "$node_dir/config.xml" <<XML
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
XML

mkfifo "$node_dir/resume"
${CLICKHOUSE_BINARY} local --config-file "$node_dir/config.xml" --path "$node_dir/data" -q "
    CREATE DATABASE d ENGINE = Atomic;
    ATTACH TABLE d.scmt_sync UUID '${uuid}' ${node2_definition};
    SYSTEM SYNC REPLICA d.scmt_sync;
    SELECT 'node 2', count() FROM d.scmt_sync;
    SYSTEM ENABLE FAILPOINT scmt_catalog_tailer_pause_background_apply;
    SYSTEM WAIT FAILPOINT scmt_catalog_tailer_pause_background_apply PAUSE;
    SELECT 'paused';
    SELECT * FROM file('$node_dir/resume', 'LineAsString', 'line String') FORMAT Null;
    SELECT 'behind', count() FROM d.scmt_sync;
    SYSTEM SYNC REPLICA d.scmt_sync;
    SELECT 'synced', count(), sum(v) FROM d.scmt_sync;
    SYSTEM DISABLE FAILPOINT scmt_catalog_tailer_pause_background_apply;" > "$node_dir/node2.out" 2>&1 &
node2_pid=$!
until grep -q paused "$node_dir/node2.out" || ! kill -0 "$node2_pid" 2>/dev/null; do sleep 0.1; done
q "INSERT INTO scmt_sync SELECT number FROM numbers(10, 5)"
q "ALTER TABLE scmt_sync ADD COLUMN v UInt8 DEFAULT 2"
kill -0 "$node2_pid" 2>/dev/null && echo x > "$node_dir/resume"
wait "$node2_pid"
cat "$node_dir/node2.out"

echo "-- every mode does the same, but there are no replicas to name"
for mode in STRICT PULL LIGHTWEIGHT; do
    q "SYSTEM SYNC REPLICA scmt_sync ${mode}" && echo "${mode}: OK"
done
q "SYSTEM SYNC REPLICA scmt_sync LIGHTWEIGHT FROM 'r1'" 2>&1 | grep -o -m1 'BAD_ARGUMENTS'
