#!/usr/bin/env bash
# Tags: no-fasttest, no-parallel, no-replicated-database
# no-fasttest: needs Keeper.
# no-parallel: the style check requires it for every `SYSTEM DROP`; this one removes a replica of the test's own database.
# no-replicated-database: creates `Replicated` databases by itself.
#
# P1.19: the last replica of a `Replicated` database is removed while the database is detached, and the database is
# attached again (design section 5.12, protocol section 11.4); `test_scmt_replicated_database` does it with a stopped
# server. Another database keeps the catalog of the table live, on another node, a `clickhouse-local`. The table of the
# removed database must not register it as an owner of the catalog again: nothing would remove this owner, and the
# catalog would never be dropped.

# The errors of tables that are not served are expected, also in the logs that the server sends.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

db="${CLICKHOUSE_DATABASE}_db"
zk_root="/test/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}"
disk_name="${CLICKHOUSE_TEST_UNIQUE_NAME}_removed"
disk_path="${CLICKHOUSE_DISKS_FILES%/}/${CLICKHOUSE_TEST_UNIQUE_NAME}_removed_blobs/"
disk_definition="disk = disk(name = '${disk_name}', type = 'object_storage', object_storage_type = 'local_blob_storage', metadata_type = 'local', path = '${disk_path}')"
node_dir="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_node"
rm -rf "$disk_path" "$node_dir"

settings="--insert_keeper_fault_injection_probability=0 --scmt_keeper_fault_injection_probability=0 --async_insert=0"
ddl="$settings --distributed_ddl_output_mode=none --database_replicated_allow_explicit_uuid=1"

keeper_host=$($CLICKHOUSE_CLIENT -q "SELECT host FROM system.zookeeper_connection WHERE name = 'default'")
keeper_port=$($CLICKHOUSE_CLIENT -q "SELECT port FROM system.zookeeper_connection WHERE name = 'default'")
# With Keeper authentication (`zookeeper_auth.xml`, enabled at random) the catalog is not readable without the identity.
identity_xml=""
env -u CLICKHOUSE_KEEPER_IDENTITY ${CLICKHOUSE_BINARY} keeper-client --host "$keeper_host" --port "$keeper_port" -q "ls '/clickhouse'" 2>&1 \
    | grep -q "Not authenticated" && identity_xml="<identity>clickhouse:withauth</identity>"
mkdir -p "$node_dir"
cat > "$node_dir/config.xml" <<XML
<clickhouse>
    <zookeeper>
        <node><host>${keeper_host}</host><port>${keeper_port}</port></node>
        <sessions_path>${zk_root}/sessions</sessions_path>
        ${identity_xml}
    </zookeeper>
    <custom_local_disks_base_directory>${CLICKHOUSE_DISKS_FILES%/}/</custom_local_disks_base_directory>
    <shared_catalog><node_id>${CLICKHOUSE_TEST_UNIQUE_NAME}-node</node_id></shared_catalog>
</clickhouse>
XML

# Runs queries on the other node: it starts for them, and stops after them.
function other_node() # queries
{
    # shellcheck disable=SC2086
    ${CLICKHOUSE_BINARY} local --config-file "$node_dir/config.xml" --path "$node_dir/data" $ddl --send_logs_level=fatal -q "$1" 2>&1
}

function drop_replica() # path
{
    $CLICKHOUSE_CLIENT -q "SYSTEM DROP DATABASE REPLICA 'r1' FROM SHARD 's1' FROM ZKPATH '$zk_root/$1'"
}

# The kinds of the owners of a catalog, and its drop state.
function catalog_state() # what, UUID
{
    $CLICKHOUSE_CLIENT -q "
        SELECT
            '$1',
            (SELECT arraySort(groupArray(extract(name, '^[a-z]+'))) FROM system.zookeeper WHERE path = '/clickhouse/scmt/tables/$2/attachments'),
            (SELECT if(countIf(hex(substring(value, 2, 1)) != '00') = 0, 'live', 'dropped')
             FROM system.zookeeper WHERE path = '/clickhouse/scmt/tables/$2' AND name = 'dropped')"
}

# A query makes the attempt to activate the table itself, or gets the error of the last one.
function select_error() # output of the query
{
    grep -o -m1 "SCMT_TABLE_NOT_SERVED\|^[0-9]*$" <<< "$1"
    grep -o -m1 "The database of the table is not attached to catalog" <<< "$1"
}

t_uuid=$(other_node "
    CREATE DATABASE keep ENGINE = Atomic;
    CREATE TABLE keep.t (k UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k SETTINGS $disk_definition;
    INSERT INTO keep.t SELECT number FROM numbers(5);
    SELECT uuid FROM system.tables WHERE database = 'keep' AND name = 't'")

echo "-- the database is detached when its replica is removed, and attached again"
$CLICKHOUSE_CLIENT -q "CREATE DATABASE ${db}_1 ENGINE = Replicated('$zk_root/one', 's1', 'r1')"
$CLICKHOUSE_CLIENT $ddl -q "CREATE TABLE ${db}_1.t UUID '$t_uuid' ENGINE = SharedCatalogMergeTree"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM ${db}_1.t"
catalog_state "attached" "$t_uuid"
$CLICKHOUSE_CLIENT -q "DETACH DATABASE ${db}_1"
drop_replica one
catalog_state "replica removed" "$t_uuid"
$CLICKHOUSE_CLIENT -q "ATTACH DATABASE ${db}_1"
select_error "$($CLICKHOUSE_CLIENT -q "SELECT count() FROM ${db}_1.t" 2>&1)"
catalog_state "attached again" "$t_uuid"

echo "-- the database is restored, and its tables serve again"
$CLICKHOUSE_CLIENT -q "SYSTEM RESTORE DATABASE REPLICA ${db}_1"
catalog_state "restored" "$t_uuid"
for _ in $(seq 1 300)
do
    $CLICKHOUSE_CLIENT -q "SELECT count() FROM ${db}_1.t" 2>/dev/null && break
    sleep 0.1
done

echo "-- the replica of the database is removed while the table is active, as after the loss of the Keeper session"
$CLICKHOUSE_KEEPER_CLIENT -q "rm '$zk_root/one/replicas/s1|r1/active'" > /dev/null
# The server refuses to remove the replica of its own database.
other_node "SYSTEM DROP DATABASE REPLICA 'r1' FROM SHARD 's1' FROM ZKPATH '$zk_root/one'"
catalog_state "replica removed" "$t_uuid"
$CLICKHOUSE_CLIENT $settings -q "INSERT INTO ${db}_1.t SELECT number + 100 FROM numbers(3)"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM ${db}_1.t"
catalog_state "active table" "$t_uuid"
$CLICKHOUSE_CLIENT -q "SYSTEM RESTORE DATABASE REPLICA ${db}_1"
catalog_state "restored" "$t_uuid"
$CLICKHOUSE_CLIENT -q "DETACH DATABASE ${db}_1"
drop_replica one
$CLICKHOUSE_CLIENT -q "ATTACH DATABASE ${db}_1"
$CLICKHOUSE_CLIENT -q "DROP DATABASE ${db}_1 SYNC"
catalog_state "database dropped" "$t_uuid"

echo "-- the other database drops its table"
other_node "SELECT count() FROM keep.t; DROP TABLE keep.t SYNC"
catalog_state "dropped by the last owner" "$t_uuid"

rm -rf "$disk_path" "$node_dir"
