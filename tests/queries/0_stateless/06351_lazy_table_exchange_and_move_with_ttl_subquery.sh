#!/usr/bin/env bash
# Tags: no-replicated-database
# no-replicated-database: the test creates its own databases, a `Replicated` one has no `lazy_load_tables`.
#
# `EXCHANGE TABLES` and `RENAME TABLE` to another database of lazy tables that are not loaded yet
# (`lazy_load_tables = 1`) must not load them while `DatabaseAtomic::renameTable` holds the mutexes of the databases:
# loading a table with a subquery in its `TTL` resolves another table of the database, which needs the mutex again.
# See also 06321_lazy_table_rename_with_ttl_subquery.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The stress profile runs the server-side AST fuzzer for every query type, see 06321_lazy_table_rename_with_ttl_subquery.
CLICKHOUSE_CLIENT="${CLICKHOUSE_CLIENT} --ast_fuzzer_any_query 0"

a="${CLICKHOUSE_DATABASE}_lazy_a"
b="${CLICKHOUSE_DATABASE}_lazy_b"

$CLICKHOUSE_CLIENT -q "
    CREATE DATABASE $a ENGINE = Atomic SETTINGS lazy_load_tables = 1;
    CREATE DATABASE $b ENGINE = Atomic SETTINGS lazy_load_tables = 1;
    CREATE TABLE $a.src (id UInt64) ENGINE = MergeTree ORDER BY tuple();"
for db in "$a" "$b"
do
    $CLICKHOUSE_CLIENT -q "
        CREATE TABLE $db.t1 (x UInt64, d Date) ENGINE = MergeTree ORDER BY tuple() TTL d + INTERVAL 1 DAY DELETE WHERE x IN (SELECT id FROM $a.src);
        CREATE TABLE $db.t2 (x UInt64, d Date) ENGINE = MergeTree ORDER BY tuple() TTL d + INTERVAL 1 DAY DELETE WHERE x IN (SELECT id FROM $a.src);
        CREATE TABLE $db.other (x UInt64) ENGINE = MergeTree ORDER BY tuple();
        INSERT INTO $db.t1 VALUES (1, '2100-01-01');
        INSERT INTO $db.t2 VALUES (2, '2100-01-01');"
done

# After a database is attached again, its tables are stand-ins that are not loaded.
function unload()
{
    $CLICKHOUSE_CLIENT --send_logs_level=error -q "DETACH DATABASE $a; DETACH DATABASE $b; ATTACH DATABASE $a; ATTACH DATABASE $b"
    $CLICKHOUSE_CLIENT -q "SELECT 'not loaded', countIf(engine = 'TableProxy'), 'of', count() FROM system.tables WHERE database IN ('$a', '$b')"
}

# The table `other` takes no part in the query, so it stays not loaded.
function show()
{
    $CLICKHOUSE_CLIENT -q "SELECT 'other', engine FROM system.tables WHERE database IN ('$a', '$b') AND name = 'other'"
    for table in "$@"
    do
        $CLICKHOUSE_CLIENT -q "SELECT '${table/${CLICKHOUSE_DATABASE}_/}', groupArray(x) FROM $table"
    done
}

echo "-- EXCHANGE TABLES in one database"
unload
$CLICKHOUSE_CLIENT -q "EXCHANGE TABLES $a.t1 AND $a.t2"
show "$a.t1" "$a.t2"

echo "-- EXCHANGE TABLES of two databases"
unload
$CLICKHOUSE_CLIENT -q "EXCHANGE TABLES $a.t1 AND $b.t1"
show "$a.t1" "$b.t1"

echo "-- RENAME TABLE to another database"
unload
$CLICKHOUSE_CLIENT -q "RENAME TABLE $a.t2 TO $b.t3"
show "$b.t3"

echo "-- RENAME TABLE to another database, in the other order of the databases"
unload
$CLICKHOUSE_CLIENT -q "RENAME TABLE $b.t3 TO $a.t4"
show "$a.t4"

echo "-- a table that cannot be loaded is renamed: only the optional symlink to its data needs it to be loaded"
$CLICKHOUSE_CLIENT -q "DETACH TABLE $a.src PERMANENTLY SETTINGS check_table_dependencies = 0, check_referential_table_dependencies = 0"
unload
$CLICKHOUSE_CLIENT --send_logs_level=fatal -q "RENAME TABLE $a.t4 TO $b.t5"
$CLICKHOUSE_CLIENT -q "SELECT x FROM $b.t5" 2>&1 | grep -o -m1 "UNKNOWN_TABLE"
$CLICKHOUSE_CLIENT -q "ATTACH TABLE $a.src"
show "$b.t5"

# A table that is not loaded is loaded to be dropped, so `src` is dropped last.
$CLICKHOUSE_CLIENT -q "DROP DATABASE $b; DROP TABLE $a.t1; DROP DATABASE $a"
