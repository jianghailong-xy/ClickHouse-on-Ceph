#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: needs Keeper.
#
# P1.19: `SharedCatalogMergeTree` tables in a `Replicated` database (design section 5.12). The catalog keeps the
# definition of a table, and the database stores a stub of it, in Keeper and on disk, which never changes:
#  - `SHOW CREATE TABLE`, `system.tables` and `system.columns` show the definition;
#  - the database loads the table, and its loading dependencies, from the stub and the node's metadata cache, without
#    reading the catalog;
#  - a `CREATE` without columns attaches a table to the catalog of its UUID, with the definition of the catalog;
#  - `TRUNCATE` is not replicated through the DDL log: the shared catalog is truncated once;
#  - `DROP TABLE`, through the DDL log, removes the database's attachment and marks the catalog dropped when no other
#    attachment remains; `DROP DATABASE` leaves the catalog live while another database has it attached.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

db="${CLICKHOUSE_DATABASE}_scmt"
db_2="${CLICKHOUSE_DATABASE}_scmt_2"
zk_path="/test/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}/scmt"
zk_path_2="/test/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}/scmt_2"

disk_name="${CLICKHOUSE_TEST_UNIQUE_NAME}_scmt"
disk_path="${CLICKHOUSE_DISKS_FILES%/}/${CLICKHOUSE_TEST_UNIQUE_NAME}_scmt_blobs/"
disk_definition="disk = disk(name = '${disk_name}', type = 'object_storage', object_storage_type = 'local_blob_storage', metadata_type = 'local', path = '${disk_path}')"
rm -rf "$disk_path"

# A DDL query of a `Replicated` database prints the status of the replicas unless told not to. The table engine has its
# data in the shared catalog, never on one replica, so it is allowed where only replicated engines are.
ddl="--distributed_ddl_output_mode=none --database_replicated_allow_explicit_uuid=1"
create_table="$ddl --database_replicated_allow_only_replicated_engine=1"
# A `CREATE` without columns names the catalog by the UUID of the table: the server warns about every explicit UUID in a
# `Replicated` database.
create_by_uuid="$create_table --send_logs_level=error"
insert="--insert_keeper_fault_injection_probability=0 --scmt_keeper_fault_injection_probability=0 --async_insert=0 --max_insert_threads=1"

uuid=""
function normalize()
{
    sed -e "s/${uuid}/<uuid>/g" -e "s/${db_2}/<db_2>/g" -e "s/${db}/<db>/g" -e "s|disk = disk([^)]*)|disk = disk(...)|"
}

function stored_statement() # the path of the database in Keeper, the name of the table
{
    $CLICKHOUSE_CLIENT -q "SELECT value FROM system.zookeeper WHERE path = '$1/metadata' AND name = '$2' FORMAT RawBLOB" | normalize
}

# `live` 00, `dropped` 01, `purging` 02, and the DDL entry; nothing when there is no `T/dropped`.
function drop_record()
{
    $CLICKHOUSE_CLIENT -q "
        SELECT hex(substring(value, 2, 1)), extract(value, 'query-[0-9]+')
        FROM system.zookeeper WHERE path = '/clickhouse/scmt/tables/$1' AND name = 'dropped'"
}

# The node read the definition of the table from the catalog, not from its metadata cache.
function definition_reads_from_catalog()
{
    $CLICKHOUSE_CLIENT -q "SYSTEM FLUSH LOGS text_log"
    $CLICKHOUSE_CLIENT -q "
        SELECT count() FROM system.text_log
        WHERE event_date >= yesterday() AND logger_name = 'SharedCatalog' AND message LIKE '%$1%reading it from the catalog%'"
}

$CLICKHOUSE_CLIENT $ddl -q "CREATE DATABASE ${db} ENGINE = Replicated('${zk_path}', 's1', 'r1')"

echo "-- the database stores a stub of the table; SHOW CREATE TABLE, system.tables and system.columns show its definition"
$CLICKHOUSE_CLIENT $create_table -q "
    CREATE TABLE ${db}.t (k UInt64, v String DEFAULT 'x' COMMENT 'a value') ENGINE = SharedCatalogMergeTree ORDER BY k
    SETTINGS ${disk_definition} COMMENT 'a table of the shared catalog'"
uuid=$($CLICKHOUSE_CLIENT -q "SELECT uuid FROM system.tables WHERE database = '${db}' AND name = 't'")
stored_statement "$zk_path" t
$CLICKHOUSE_CLIENT --show_table_uuid_in_table_create_query_if_not_nil=0 -q "SHOW CREATE TABLE ${db}.t FORMAT TSVRaw" | normalize
$CLICKHOUSE_CLIENT -q "SELECT create_table_query LIKE '%ORDER BY k%', comment FROM system.tables WHERE database = '${db}' AND name = 't'"
$CLICKHOUSE_CLIENT -q "SELECT name, type, default_expression, comment FROM system.columns WHERE database = '${db}' AND table = 't' ORDER BY position"
$CLICKHOUSE_CLIENT $insert -q "INSERT INTO ${db}.t (k) SELECT number FROM numbers(10)"
$CLICKHOUSE_CLIENT -q "SELECT count(), sum(k), any(v) FROM ${db}.t"

echo "-- the database loads the tables from their stubs and the metadata cache, with the dependencies of their definitions"
$CLICKHOUSE_CLIENT $ddl -q "
    CREATE DICTIONARY ${db}.d (k UInt64, v String) PRIMARY KEY k
    SOURCE(CLICKHOUSE(QUERY 'SELECT number AS k, toString(number * 10) AS v FROM numbers(100)')) LIFETIME(0) LAYOUT(FLAT())"
$CLICKHOUSE_CLIENT $create_table -q "
    CREATE TABLE ${db}.t_dict (k UInt64, v String DEFAULT dictGet('${db}.d', 'v', k)) ENGINE = SharedCatalogMergeTree ORDER BY k
    SETTINGS ${disk_definition}"
uuid_dict=$($CLICKHOUSE_CLIENT -q "SELECT uuid FROM system.tables WHERE database = '${db}' AND name = 't_dict'")
stored_statement "$zk_path" t_dict | sed "s/${uuid_dict}/<uuid_dict>/"
$CLICKHOUSE_CLIENT $insert -q "INSERT INTO ${db}.t_dict (k) VALUES (1), (2)"
$CLICKHOUSE_CLIENT -q "DETACH DATABASE ${db}"
$CLICKHOUSE_CLIENT -q "ATTACH DATABASE ${db}"
$CLICKHOUSE_CLIENT -q "SELECT loading_dependencies_database, loading_dependencies_table FROM system.tables WHERE database = '${db}' AND name = 't_dict'" | normalize
$CLICKHOUSE_CLIENT -q "SELECT name, type, default_expression FROM system.columns WHERE database = '${db}' AND table = 't_dict' ORDER BY position" | normalize
$CLICKHOUSE_CLIENT -q "SELECT count(), sum(k), any(v) FROM ${db}.t"
$CLICKHOUSE_CLIENT -q "SELECT k, v FROM ${db}.t_dict ORDER BY k"
definition_reads_from_catalog "$uuid"

echo "-- TRUNCATE is not replicated through the DDL log: the replica that runs it truncates the shared catalog once"
entries_before=$($CLICKHOUSE_CLIENT -q "SELECT count() FROM system.zookeeper WHERE path = '${zk_path}/log'")
$CLICKHOUSE_CLIENT $ddl -q "TRUNCATE TABLE ${db}.t_dict"
entries_after=$($CLICKHOUSE_CLIENT -q "SELECT count() FROM system.zookeeper WHERE path = '${zk_path}/log'")
echo "DDL entries: $((entries_after - entries_before))"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM ${db}.t_dict"

echo "-- DROP TABLE marks the catalog dropped, tagged with its DDL entry"
$CLICKHOUSE_CLIENT $ddl -q "DROP TABLE ${db}.t_dict SYNC"
last_entry=$($CLICKHOUSE_CLIENT -q "SELECT max(name) FROM system.zookeeper WHERE path = '${zk_path}/log'")
drop_record "$uuid_dict" | sed "s/${last_entry}/<the entry of the DROP>/"

echo "-- a CREATE without columns attaches the table to the catalog of its UUID, with the definition of the catalog"
$CLICKHOUSE_CLIENT $ddl -q "CREATE DATABASE ${db_2} ENGINE = Replicated('${zk_path_2}', 's1', 'r1')"
$CLICKHOUSE_CLIENT $create_by_uuid -q "CREATE TABLE ${db_2}.t_2 UUID '${uuid}' ENGINE = SharedCatalogMergeTree"

echo "-- DROP DATABASE of the last replica keeps the catalog live while another database has it attached"
$CLICKHOUSE_CLIENT $ddl -q "DROP DATABASE ${db} SYNC"
echo "dropped: [$(drop_record "$uuid")]"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.zookeeper WHERE path = '/clickhouse/scmt/tables' AND name = '${uuid}'"

definition_reads_from_catalog "$uuid"
stored_statement "$zk_path_2" t_2
$CLICKHOUSE_CLIENT --show_table_uuid_in_table_create_query_if_not_nil=0 -q "SHOW CREATE TABLE ${db_2}.t_2 FORMAT TSVRaw" | normalize
$CLICKHOUSE_CLIENT -q "SELECT count(), sum(k), any(v) FROM ${db_2}.t_2"
$CLICKHOUSE_CLIENT $insert -q "INSERT INTO ${db_2}.t_2 (k) VALUES (100)"
$CLICKHOUSE_CLIENT -q "SELECT count(), sum(k) FROM ${db_2}.t_2"
echo "-- without a catalog of the UUID, it fails"
$CLICKHOUSE_CLIENT $create_by_uuid -q "CREATE TABLE ${db_2}.t_3 UUID '$($CLICKHOUSE_CLIENT -q "SELECT generateUUIDv4()")' ENGINE = SharedCatalogMergeTree" 2>&1 \
    | grep -o -m1 "UNKNOWN_TABLE"

$CLICKHOUSE_CLIENT $ddl -q "DROP TABLE ${db_2}.t_2 SYNC"
drop_record "$uuid" | cut -f1
$CLICKHOUSE_CLIENT $ddl -q "DROP DATABASE ${db_2} SYNC"
