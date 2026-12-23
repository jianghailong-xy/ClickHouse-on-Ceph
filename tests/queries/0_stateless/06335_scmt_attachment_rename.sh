#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: needs Keeper.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

a="${CLICKHOUSE_DATABASE}_a"
b="${CLICKHOUSE_DATABASE}_b"
disk_path="${CLICKHOUSE_DISKS_FILES%/}/${CLICKHOUSE_TEST_UNIQUE_NAME}_attachments/"
definition="disk = disk(name = '${CLICKHOUSE_TEST_UNIQUE_NAME}_disk', type = 'object_storage', object_storage_type = 'local_blob_storage', metadata_type = 'local', path = '${disk_path}')"
rm -rf "$disk_path"

$CLICKHOUSE_CLIENT -q "CREATE DATABASE $a ENGINE = Atomic"
$CLICKHOUSE_CLIENT -q "CREATE DATABASE $b ENGINE = Atomic"
a_db_uuid=$($CLICKHOUSE_CLIENT -q "SELECT uuid FROM system.databases WHERE name = '$a'")
b_db_uuid=$($CLICKHOUSE_CLIENT -q "SELECT uuid FROM system.databases WHERE name = '$b'")
a_db_uuid=${a_db_uuid//-/%2D}
b_db_uuid=${b_db_uuid//-/%2D}
$CLICKHOUSE_CLIENT -q "CREATE TABLE $a.t (k UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k SETTINGS $definition"
$CLICKHOUSE_CLIENT -q "INSERT INTO $a.t SELECT number FROM numbers(10)"
uuid=$($CLICKHOUSE_CLIENT -q "SELECT uuid FROM system.tables WHERE database = '$a' AND name = 't'")

function owner_count()
{
    $CLICKHOUSE_CLIENT -q "
        SELECT count() FROM system.zookeeper
        WHERE path = '/clickhouse/scmt/tables/$1/attachments' AND name = concat('database%3A', '$2')"
}

function drop_record()
{
    $CLICKHOUSE_CLIENT -q "
        SELECT hex(substring(value, 2, 1)) FROM system.zookeeper
        WHERE path = '/clickhouse/scmt/tables/$1' AND name = 'dropped'"
}

$CLICKHOUSE_CLIENT -q "RENAME TABLE $a.t TO $b.t"
echo "rename destination owner: $(owner_count "$uuid" "$b_db_uuid")"
echo "rename source owner: $(owner_count "$uuid" "$a_db_uuid")"
$CLICKHOUSE_CLIENT -q "DROP TABLE $b.t SYNC"
echo "rename drop state: $(drop_record "$uuid")"

$CLICKHOUSE_CLIENT -q "CREATE TABLE $a.x (k UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k SETTINGS $definition"
$CLICKHOUSE_CLIENT -q "CREATE TABLE $b.y (k UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k SETTINGS $definition"
x_uuid=$($CLICKHOUSE_CLIENT -q "SELECT uuid FROM system.tables WHERE database = '$a' AND name = 'x'")
y_uuid=$($CLICKHOUSE_CLIENT -q "SELECT uuid FROM system.tables WHERE database = '$b' AND name = 'y'")
$CLICKHOUSE_CLIENT -q "EXCHANGE TABLES $a.x AND $b.y"
echo "exchange first destination owner: $(owner_count "$x_uuid" "$b_db_uuid")"
echo "exchange first source owner: $(owner_count "$x_uuid" "$a_db_uuid")"
echo "exchange second destination owner: $(owner_count "$y_uuid" "$a_db_uuid")"
echo "exchange second source owner: $(owner_count "$y_uuid" "$b_db_uuid")"
$CLICKHOUSE_CLIENT -q "DROP TABLE $b.y SYNC"
$CLICKHOUSE_CLIENT -q "DROP TABLE $a.x SYNC"
echo "exchange first drop state: $(drop_record "$x_uuid")"
echo "exchange second drop state: $(drop_record "$y_uuid")"

echo "-- a UUID without a catalog is still refused"
$CLICKHOUSE_CLIENT --send_logs_level=error -q "CREATE TABLE $a.no_catalog UUID '$($CLICKHOUSE_CLIENT -q 'SELECT generateUUIDv4()')' ENGINE = SharedCatalogMergeTree" 2>&1 \
    | grep -o -m1 "UNKNOWN_TABLE"
