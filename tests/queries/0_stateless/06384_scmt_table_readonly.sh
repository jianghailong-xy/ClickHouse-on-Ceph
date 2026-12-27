#!/usr/bin/env bash
# Tags: no-ordinary-database, no-fasttest
# no-ordinary-database: `SharedCatalogMergeTree` requires a table UUID.
# no-fasttest: needs Keeper.
#
# P5.7: `table_readonly` of a `SharedCatalogMergeTree` table. The setting is a part of the metadata in the catalog, so it makes the
# table read-only on every node, also on one that did not apply it yet. The second node of the table is a `clickhouse-local`,
# which does not apply the log of the catalog in the background.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# Both nodes must address the same objects, so the table uses a custom disk with an absolute path (see 05989).
disk_name="${CLICKHOUSE_TEST_UNIQUE_NAME}_readonly"
disk_path="${CLICKHOUSE_DISKS_FILES%/}/${CLICKHOUSE_TEST_UNIQUE_NAME}_readonly_blobs/"
disk_definition="disk = disk(name = '${disk_name}', type = 'object_storage', object_storage_type = 'local_blob_storage', metadata_type = 'local', path = '${disk_path}')"
node_dir="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_readonly_node2"
rm -rf "$node_dir" "$disk_path"
mkdir -p "$node_dir"

cleanup()
{
    # Let the second node end if the test stopped in the middle.
    [ -p "$node_dir/resume" ] && timeout 1 bash -c "echo x > '$node_dir/resume'" 2>/dev/null
    wait
    $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS scmt_readonly SYNC" >/dev/null 2>&1 || true
    rm -rf "$node_dir" "$disk_path"
}
trap cleanup EXIT

SETTINGS="--async_insert=0 --insert_keeper_fault_injection_probability=0 --scmt_keeper_fault_injection_probability=0 --alter_sync=1"

function q()
{
    $CLICKHOUSE_CLIENT $SETTINGS -q "$1"
}

q "DROP TABLE IF EXISTS scmt_readonly SYNC"
q "CREATE TABLE scmt_readonly (k UInt64) ENGINE = SharedCatalogMergeTree PARTITION BY k % 2 ORDER BY k SETTINGS ${disk_definition}" || exit 1
uuid=$(q "SELECT uuid FROM system.tables WHERE database = currentDatabase() AND name = 'scmt_readonly'")
q "INSERT INTO scmt_readonly SELECT number FROM numbers(10)"

node2_definition=$(q "SHOW CREATE TABLE scmt_readonly FORMAT TSVRaw" \
    | sed -e 's/^CREATE TABLE [^ (]*//' -e "s|disk = disk([^)]*)|${disk_definition}|")
keeper_host=$(q "SELECT host FROM system.zookeeper_connection WHERE name = 'default'")
keeper_port=$(q "SELECT port FROM system.zookeeper_connection WHERE name = 'default'")
# The identity of the Keeper client, if the server uses one (see 05989).
keeper_identity=""
env -u CLICKHOUSE_KEEPER_IDENTITY ${CLICKHOUSE_BINARY} keeper-client --host "$keeper_host" --port "$keeper_port" -q "ls '/clickhouse'" 2>&1 | grep -q "Not authenticated" && keeper_identity="clickhouse:withauth"
identity_xml=""
[ -n "$keeper_identity" ] && identity_xml="<identity>${keeper_identity}</identity>"
mkfifo "$node_dir/resume"

# The statement is the first one of the second node after an ALTER that it did not apply. Each statement needs a node of its own:
# the refused one before it has read the log. With the failpoint, the node does not apply in the background what comes after `ready`.
# The nodes have different identifiers, so none waits for the session of the one before.
function refused_on_second_node()
{
    q "ALTER TABLE scmt_readonly MODIFY SETTING table_readonly = 0"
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
        <node_id>${CLICKHOUSE_TEST_UNIQUE_NAME}-node2-${1// /-}</node_id>
    </shared_catalog>
    <custom_local_disks_base_directory>${CLICKHOUSE_DISKS_FILES}</custom_local_disks_base_directory>
</clickhouse>
XML
    cat > "$node_dir/node2.sql" <<SQL
CREATE DATABASE d ENGINE = Atomic;
ATTACH TABLE d.scmt_readonly UUID '${uuid}' ${node2_definition};
SYSTEM SYNC REPLICA d.scmt_readonly;
SYSTEM ENABLE FAILPOINT scmt_catalog_tailer_pause_background_apply;
SELECT 'ready';
SELECT * FROM file('$node_dir/resume', 'LineAsString', 'line String') FORMAT Null;
$2
SELECT 'rows', count() FROM d.scmt_readonly;
SYSTEM DISABLE FAILPOINT scmt_catalog_tailer_pause_background_apply;
SQL
    rm -rf "$node_dir/data"
    # A statement that is not refused waits for the application of its commit, which the failpoint stops: the test fails by the time limit.
    timeout -s KILL 60 ${CLICKHOUSE_BINARY} local --ignore-error --config-file "$node_dir/config.xml" --path "$node_dir/data" --async_insert=0 \
        --insert_keeper_fault_injection_probability=0 --scmt_keeper_fault_injection_probability=0 \
        --queries-file "$node_dir/node2.sql" > "$node_dir/node2.out" 2>&1 &
    local node2_pid=$!
    until grep -q ready "$node_dir/node2.out" || ! kill -0 "$node2_pid" 2>/dev/null; do sleep 0.1; done
    q "ALTER TABLE scmt_readonly MODIFY SETTING table_readonly = 1"
    kill -0 "$node2_pid" 2>/dev/null && echo x > "$node_dir/resume"
    wait "$node2_pid"
    echo "$1: $(grep -o -m1 -E "$3" "$node_dir/node2.out" | head -1 | sed 's/.*/refused/'), $(grep '^rows' "$node_dir/node2.out")"
}

echo "-- refused on a node that did not apply the ALTER, and nothing changed"
refused_on_second_node "truncate" "TRUNCATE TABLE d.scmt_readonly;" TABLE_IS_PERMANENTLY_READ_ONLY
refused_on_second_node "drop partition" "ALTER TABLE d.scmt_readonly DROP PARTITION 0;" TABLE_IS_PERMANENTLY_READ_ONLY
refused_on_second_node "mutation" "ALTER TABLE d.scmt_readonly DELETE WHERE k = 1 SETTINGS mutations_sync = 0;" TABLE_IS_PERMANENTLY_READ_ONLY
# The insert checks only what the node applied. Its commit compares the layout version, which the ALTER changed.
refused_on_second_node "insert" "INSERT INTO d.scmt_readonly VALUES (1000);" "ABORTED|TABLE_IS_PERMANENTLY_READ_ONLY"

function refused()
{
    echo "$1: $(q "$2" 2>&1 | grep -o -m1 'TABLE_IS_PERMANENTLY_READ_ONLY')"
}

function statements()
{
    refused "insert" "INSERT INTO scmt_readonly VALUES (100)"
    refused "async insert" "INSERT INTO scmt_readonly SETTINGS async_insert = 1, wait_for_async_insert = 0 VALUES (100)"
    refused "mutation" "ALTER TABLE scmt_readonly DELETE WHERE k = 1"
    refused "lightweight delete" "DELETE FROM scmt_readonly WHERE k = 1"
    refused "optimize" "OPTIMIZE TABLE scmt_readonly FINAL"
    refused "truncate" "TRUNCATE TABLE scmt_readonly"
    refused "drop partition" "ALTER TABLE scmt_readonly DROP PARTITION 0"
    refused "detach partition" "ALTER TABLE scmt_readonly DETACH PARTITION 0"
    refused "attach partition" "ALTER TABLE scmt_readonly ATTACH PARTITION 0"
    refused "attach partition from" "ALTER TABLE scmt_readonly ATTACH PARTITION 0 FROM scmt_readonly"
    refused "drop detached" "ALTER TABLE scmt_readonly DROP DETACHED PARTITION ALL SETTINGS allow_drop_detached = 1"
    refused "add column" "ALTER TABLE scmt_readonly ADD COLUMN v UInt8"
    refused "comment and setting" "ALTER TABLE scmt_readonly MODIFY COMMENT 'c', MODIFY SETTING table_readonly = 0"
}

echo "-- refused"
statements
echo "-- refused after the table is attached again"
q "DETACH TABLE scmt_readonly"
q "ATTACH TABLE scmt_readonly"
statements

echo "-- nothing changed"
q "SELECT count(), sum(k) FROM scmt_readonly"

echo "-- writable again"
q "ALTER TABLE scmt_readonly MODIFY SETTING table_readonly = 0"
q "INSERT INTO scmt_readonly VALUES (100)"
q "ALTER TABLE scmt_readonly DELETE WHERE k = 1 SETTINGS mutations_sync = 2"
q "OPTIMIZE TABLE scmt_readonly FINAL"
q "SELECT count(), sum(k) FROM scmt_readonly"
