#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: needs Keeper.
#
# The owner of a `SharedCatalogMergeTree` table in its catalog moves along with the table to another database also if
# the table is not loaded yet (`lazy_load_tables = 1`), and loading the table later does not bring the old owner back.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The stress profile runs the server-side AST fuzzer for every query type, see 06321_lazy_table_rename_with_ttl_subquery.
CLICKHOUSE_CLIENT="${CLICKHOUSE_CLIENT} --ast_fuzzer_any_query 0"

a="${CLICKHOUSE_DATABASE}_a"
b="${CLICKHOUSE_DATABASE}_b"
disk_path="${CLICKHOUSE_DISKS_FILES%/}/${CLICKHOUSE_TEST_UNIQUE_NAME}_attachments/"
definition="disk = disk(name = '${CLICKHOUSE_TEST_UNIQUE_NAME}_disk', type = 'object_storage', object_storage_type = 'local_blob_storage', metadata_type = 'local', path = '${disk_path}')"
rm -rf "$disk_path"

$CLICKHOUSE_CLIENT -q "
    CREATE DATABASE $a ENGINE = Atomic SETTINGS lazy_load_tables = 1;
    CREATE DATABASE $b ENGINE = Atomic SETTINGS lazy_load_tables = 1;
    CREATE TABLE $a.src (id UInt64) ENGINE = MergeTree ORDER BY tuple();
    CREATE TABLE $a.plain (k UInt64) ENGINE = MergeTree ORDER BY tuple();"

function create()
{
    $CLICKHOUSE_CLIENT -q "
        CREATE TABLE $1 (k UInt64, d Date) ENGINE = SharedCatalogMergeTree ORDER BY k
        TTL d + INTERVAL 1 DAY DELETE WHERE k IN (SELECT id FROM $a.src) SETTINGS $definition;
        INSERT INTO $1 SELECT number, '2100-01-01' FROM numbers($2)"
    $CLICKHOUSE_CLIENT -q "SELECT uuid FROM system.tables WHERE database || '.' || name = '$1'"
}

# After a database is attached again, its tables are stand-ins that are not loaded.
function unload()
{
    $CLICKHOUSE_CLIENT -q "DETACH DATABASE $a; DETACH DATABASE $b; ATTACH DATABASE $a; ATTACH DATABASE $b"
    $CLICKHOUSE_CLIENT -q "SELECT 'not loaded', countIf(engine = 'TableProxy'), 'of', count() FROM system.tables WHERE database IN ('$a', '$b')"
}

# The databases that own the catalog of the table: of the catalog with the UUID $2.
function owners()
{
    $CLICKHOUSE_CLIENT -q "
        SELECT '$1', 'owners', arraySort(groupArray(replaceOne(d.name, '${CLICKHOUSE_DATABASE}_', '')))
        FROM system.zookeeper AS z LEFT JOIN system.databases AS d ON z.name = 'database%3A' || replaceAll(toString(d.uuid), '-', '%2D')
        WHERE z.path = '/clickhouse/scmt/tables/$2/attachments'"
}

function drop_record()
{
    $CLICKHOUSE_CLIENT -q "
        SELECT '$1', 'drop state', hex(substring(value, 2, 1)) FROM system.zookeeper
        WHERE path = '/clickhouse/scmt/tables/$2' AND name = 'dropped'"
}

x=$(create "$a.x" 1)
y=$(create "$b.y" 2)

echo "-- RENAME TABLE in one database"
unload
$CLICKHOUSE_CLIENT -q "RENAME TABLE $a.x TO $a.x1"
owners x "$x"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM $a.x1"

echo "-- RENAME TABLE to another database"
unload
$CLICKHOUSE_CLIENT -q "RENAME TABLE $a.x1 TO $b.x2"
owners x "$x"
unload
$CLICKHOUSE_CLIENT -q "SELECT count() FROM $b.x2"
owners x "$x"

echo "-- EXCHANGE TABLES of two databases, with a table of another engine"
unload
$CLICKHOUSE_CLIENT -q "EXCHANGE TABLES $b.x2 AND $a.plain"
owners x "$x"
$CLICKHOUSE_CLIENT -q "SELECT (SELECT count() FROM $a.plain), (SELECT count() FROM $b.x2)"

echo "-- EXCHANGE TABLES of two databases"
unload
$CLICKHOUSE_CLIENT -q "EXCHANGE TABLES $a.plain AND $b.y"
owners x "$x"
owners y "$y"
$CLICKHOUSE_CLIENT -q "SELECT (SELECT count() FROM $a.plain), (SELECT count() FROM $b.y)"

echo "-- a failed EXCHANGE TABLES restores the owner of the first table"
# The owner of the second table, which is `x` now, cannot move: it is not registered. The tables are loaded, so nothing
# registers it again.
b_uuid=$($CLICKHOUSE_CLIENT -q "SELECT replaceAll(toString(uuid), '-', '%2D') FROM system.databases WHERE name = '$b'")
$CLICKHOUSE_KEEPER_CLIENT -q "rm '/clickhouse/scmt/tables/$x/attachments/database%3A$b_uuid'"
$CLICKHOUSE_CLIENT -q "EXCHANGE TABLES $a.plain AND $b.y" 2>&1 | grep -o -m1 "the source owner is not registered"
owners y "$y"
$CLICKHOUSE_CLIENT -q "SELECT (SELECT count() FROM $a.plain), (SELECT count() FROM $b.y)"

echo "-- a refused RENAME TABLE leaves the owner"
unload
$CLICKHOUSE_CLIENT -q "RENAME TABLE $a.plain TO $b.y" 2>&1 | grep -o -m1 "TABLE_ALREADY_EXISTS"
owners y "$y"

echo "-- ON CLUSTER is refused with the name of the engine"
unload
$CLICKHOUSE_CLIENT -q "DELETE FROM $b.y ON CLUSTER test_shard_localhost WHERE k = 0" 2>&1 | grep -o -m1 "with the engine [A-Za-z]*"

echo "-- DROP TABLE of the only owner drops the catalog"
unload
$CLICKHOUSE_CLIENT -q "DROP TABLE $a.plain SYNC; DROP TABLE $b.y SYNC"
drop_record x "$x"
drop_record y "$y"

$CLICKHOUSE_CLIENT -q "DROP DATABASE $b; DROP DATABASE $a"
rm -rf "$disk_path"
