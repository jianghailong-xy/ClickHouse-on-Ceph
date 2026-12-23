#!/usr/bin/env bash
# Tags: no-fasttest, no-parallel, no-replicated-database
# no-fasttest: needs Keeper.
# no-parallel: the pause failpoints are global, and any drop of a `Replicated` database takes them.
# no-replicated-database: creates `Replicated` databases by itself.
#
# P1.19: several cleanups after the last replica of one `Replicated` database (design section 5.12, protocol section
# 11.4). A slow cleanup is paused, a fast one finishes, and a new database is created at the same Keeper path: the slow
# cleanup must act only on the database that it saw dropped. The catalog of the table `t` stays live throughout, because
# a database of another node, a `clickhouse-local` that is stopped meanwhile, has it attached.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

db="${CLICKHOUSE_DATABASE}_db"
zk_path="/test/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}/cleanups"
disk_name="${CLICKHOUSE_TEST_UNIQUE_NAME}_cleanups"
disk_path="${CLICKHOUSE_DISKS_FILES%/}/${CLICKHOUSE_TEST_UNIQUE_NAME}_cleanups_blobs/"
disk_definition="disk = disk(name = '${disk_name}', type = 'object_storage', object_storage_type = 'local_blob_storage', metadata_type = 'local', path = '${disk_path}')"
slow_log="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_slow.log"
node_dir="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_node"
rm -rf "$disk_path" "$node_dir"

settings="--insert_keeper_fault_injection_probability=0 --scmt_keeper_fault_injection_probability=0 --async_insert=0"
ddl="$settings --distributed_ddl_output_mode=none --database_replicated_allow_explicit_uuid=1"

function cleanup_failpoints()
{
    for failpoint in database_replicated_pause_tombstone_cleanup database_replicated_drop_pause_before_removing_replica database_replicated_drop_after_replicas_tombstone
    do
        $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT $failpoint" 2>/dev/null ||:
    done
}
trap cleanup_failpoints EXIT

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
        <sessions_path>/test/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}/sessions</sessions_path>
        ${identity_xml}
    </zookeeper>
    <custom_local_disks_base_directory>${CLICKHOUSE_DISKS_FILES%/}/</custom_local_disks_base_directory>
    <shared_catalog><node_id>${CLICKHOUSE_TEST_UNIQUE_NAME}-node</node_id></shared_catalog>
</clickhouse>
XML

function other_node()
{
    ${CLICKHOUSE_BINARY} local --config-file "$node_dir/config.xml" --path "$node_dir/data" $settings -q "$1"
}

function create_database() # name
{
    $CLICKHOUSE_CLIENT $ddl -q "CREATE DATABASE $1 ENGINE = Replicated('$zk_path', 's1', 'r1')"
}

function create_table() # database, table
{
    $CLICKHOUSE_CLIENT $ddl -q "CREATE TABLE $1.$2 (k UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k SETTINGS $disk_definition"
    $CLICKHOUSE_CLIENT $settings -q "INSERT INTO $1.$2 SELECT number FROM numbers(5)"
}

function table_uuid() # database, table
{
    $CLICKHOUSE_CLIENT -q "SELECT uuid FROM system.tables WHERE database = '$1' AND name = '$2'"
}

function drop_replica()
{
    $CLICKHOUSE_CLIENT -q "SYSTEM DROP DATABASE REPLICA 'r1' FROM SHARD 's1' FROM ZKPATH '$zk_path'"
}

# The kinds of the owners of a catalog, and its drop state.
function catalog_state() # name, UUID
{
    $CLICKHOUSE_CLIENT -q "
        SELECT
            '$1',
            (SELECT arraySort(groupArray(extract(name, '^[a-z]+'))) FROM system.zookeeper WHERE path = '/clickhouse/scmt/tables/$2/attachments'),
            (SELECT if(countIf(hex(substring(value, 2, 1)) != '00') = 0, 'live', 'dropped')
             FROM system.zookeeper WHERE path = '/clickhouse/scmt/tables/$2' AND name = 'dropped')"
}

# The mark of the database, and how many replicas and tables it has in Keeper.
function database_state()
{
    $CLICKHOUSE_CLIENT -q "
        SELECT
            (SELECT any(value) FROM system.zookeeper WHERE path = '$(dirname "$zk_path")' AND name = 'cleanups'),
            (SELECT sum(numChildren) FROM system.zookeeper WHERE path = '$zk_path' AND name = 'replicas'),
            (SELECT sum(numChildren) FROM system.zookeeper WHERE path = '$zk_path' AND name = 'metadata')"
}

# Starts the command in the background, and returns when it waits at the failpoint.
function start_slow() # failpoint, command
{
    $CLICKHOUSE_CLIENT -q "SYSTEM ENABLE FAILPOINT $1"
    "${@:2}" > "$slow_log" 2>&1 &
    slow_pid=$!
    timeout 30 $CLICKHOUSE_CLIENT -q "SYSTEM WAIT FAILPOINT $1 PAUSE" || echo "the command did not reach the failpoint"
}

function finish_slow() # failpoint
{
    $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT $1"
    wait "$slow_pid"
    echo "slow cleanup: exit code $?"
    grep -o -m1 "DB::Exception.*" "$slow_log"
}

# Attaches `t`. The server releases the UUID in the background after the previous database was dropped.
function attach_t() # database
{
    for _ in $(seq 1 300)
    do
        [ "$($CLICKHOUSE_CLIENT -q "SELECT count() FROM system.dropped_tables WHERE uuid = '$t_uuid'")" = 0 ] && break
        sleep 0.1
    done
    $CLICKHOUSE_CLIENT $ddl --send_logs_level=error -q "CREATE TABLE $1.t UUID '$t_uuid' ENGINE = SharedCatalogMergeTree"
}

t_uuid=$(other_node "
    CREATE DATABASE keep ENGINE = Atomic;
    CREATE TABLE keep.t (k UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k SETTINGS $disk_definition;
    INSERT INTO keep.t SELECT number FROM numbers(5);
    SELECT uuid FROM system.tables WHERE database = 'keep' AND name = 't'")
[ -n "$t_uuid" ] || exit 1

echo "-- two cleanups of one tombstone, and a new database in between"
create_database "${db}_1"
attach_t "${db}_1"
catalog_state t "$t_uuid"
start_slow database_replicated_pause_tombstone_cleanup $CLICKHOUSE_CLIENT -q "DROP DATABASE ${db}_1 SYNC"
echo "tombstone: $(database_state)"
drop_replica
echo "after the fast cleanup: $(database_state)"
catalog_state t "$t_uuid"

create_database "${db}_2"
attach_t "${db}_2"
create_table "${db}_2" own
own_uuid=$(table_uuid "${db}_2" own)
finish_slow database_replicated_pause_tombstone_cleanup
echo "new database: $(database_state)"
catalog_state t "$t_uuid"
catalog_state own "$own_uuid"
$CLICKHOUSE_CLIENT $settings -q "INSERT INTO ${db}_2.t SELECT number + 100 FROM numbers(3)"
$CLICKHOUSE_CLIENT -q "SELECT (SELECT count() FROM ${db}_2.t), (SELECT count() FROM ${db}_2.own)"
create_table "${db}_2" later
$CLICKHOUSE_CLIENT -q "SHOW TABLES FROM ${db}_2"

echo "-- the new database is dropped too, and its cleanup failed: the slow cleanup leaves its tombstone, which is cleaned later"
start_slow database_replicated_pause_tombstone_cleanup $CLICKHOUSE_CLIENT -q "DROP DATABASE ${db}_2 SYNC"
drop_replica
catalog_state own "$own_uuid"
create_database "${db}_3"
create_table "${db}_3" own
own_uuid=$(table_uuid "${db}_3" own)
$CLICKHOUSE_CLIENT -q "SYSTEM ENABLE FAILPOINT database_replicated_drop_after_replicas_tombstone"
$CLICKHOUSE_CLIENT -q "DROP DATABASE ${db}_3 SYNC" 2>&1 | grep -o -m1 "Injecting failure after removing the last replica set"
finish_slow database_replicated_pause_tombstone_cleanup
# The database is still here after the failure. Without it, this server can clean up as another one would.
$CLICKHOUSE_CLIENT -q "DETACH DATABASE ${db}_3"
echo "second tombstone: $(database_state)"
catalog_state t "$t_uuid"
catalog_state own "$own_uuid"
drop_replica
echo "after the repeated cleanup: $(database_state)"
catalog_state t "$t_uuid"
catalog_state own "$own_uuid"

echo "-- a DROP DATABASE that has not removed its replica yet, when another node removes it and creates a new database"
create_database "${db}_4"
start_slow database_replicated_drop_pause_before_removing_replica $CLICKHOUSE_CLIENT -q "DROP DATABASE ${db}_4 SYNC"
drop_replica
create_database "${db}_5"
create_table "${db}_5" own
own_uuid=$(table_uuid "${db}_5" own)
finish_slow database_replicated_drop_pause_before_removing_replica
echo "new database: $(database_state)"
catalog_state own "$own_uuid"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM ${db}_5.own"

echo "-- the other node kept the catalog of its table"
$CLICKHOUSE_CLIENT -q "DROP DATABASE ${db}_5 SYNC"
catalog_state own "$own_uuid"
other_node "SELECT count(), sum(k) FROM keep.t; DROP TABLE keep.t SYNC"
catalog_state t "$t_uuid"

$CLICKHOUSE_CLIENT --send_logs_level=error -q "ATTACH DATABASE ${db}_3"
$CLICKHOUSE_CLIENT --send_logs_level=error -q "DROP DATABASE ${db}_3 SYNC"
rm -rf "$disk_path" "$node_dir" "$slow_log"
