#!/usr/bin/env bash
# Tags: no-fasttest, no-parallel, no-replicated-database
# no-fasttest: needs Keeper.
# no-parallel: the failpoint is global, and any query that creates a table takes it.
# no-replicated-database: creates `Atomic` databases by itself.
#
# P1.19: a `CREATE TABLE` registers the database as an owner of the catalog of a `SharedCatalogMergeTree` table, and fails
# before the database has the table. `DROP DATABASE` finds the catalog and removes the owner (design section 5.12, protocol
# section 11.4).

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

db="${CLICKHOUSE_DATABASE}_db"
disk_name="${CLICKHOUSE_TEST_UNIQUE_NAME}_disk"
disk_path="${CLICKHOUSE_DISKS_FILES%/}/${CLICKHOUSE_TEST_UNIQUE_NAME}_blobs/"
disk_definition="disk = disk(name = '${disk_name}', type = 'object_storage', object_storage_type = 'local_blob_storage', metadata_type = 'local', path = '${disk_path}')"
rm -rf "$disk_path"

function cleanup_failpoint()
{
    $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT database_atomic_fail_before_table_commit" 2>/dev/null ||:
}
trap cleanup_failpoint EXIT

settings="--insert_keeper_fault_injection_probability=0 --scmt_keeper_fault_injection_probability=0 --async_insert=0"

function run() # query, more arguments
{
    $CLICKHOUSE_CLIENT $settings "${@:2}" -q "$1"
}

function new_uuid()
{
    run "SELECT generateUUIDv4()"
}

function create_table() # UUID
{
    run "CREATE TABLE ${db}.t UUID '$1' (k UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k SETTINGS $disk_definition"
}

# How many owners a catalog has, and its drop state.
function catalog_state() # what, UUID
{
    run "
        SELECT
            '$1',
            (SELECT count() FROM system.zookeeper WHERE path = '/clickhouse/scmt/tables/$2/attachments') || ' owners',
            (SELECT if(countIf(hex(substring(value, 2, 1)) != '00') = 0, 'live', 'dropped')
             FROM system.zookeeper WHERE path = '/clickhouse/scmt/tables/$2' AND name = 'dropped')"
}

function create_fails() # UUID
{
    run "SYSTEM ENABLE FAILPOINT database_atomic_fail_before_table_commit"
    create_table "$1" 2>&1 | grep -o -m1 "Injecting [a-z ]*"
}

echo "-- CREATE TABLE fails, and another one with the same name does not"
failed_uuid=$(new_uuid)
uuid=$(new_uuid)
run "CREATE DATABASE ${db} ENGINE = Atomic"
create_fails "$failed_uuid"
run "SELECT 'tables', count() FROM system.tables WHERE database = '${db}'"
catalog_state "failed" "$failed_uuid"
create_table "$uuid"
run "INSERT INTO ${db}.t SELECT number FROM numbers(5)"

echo "-- the database is renamed and attached again: it still knows the catalog"
run "RENAME DATABASE ${db} TO ${db}_renamed"
run "DETACH DATABASE ${db}_renamed"
run "ATTACH DATABASE ${db}_renamed"
run "SELECT count() FROM ${db}_renamed.t"
run "DROP DATABASE ${db}_renamed SYNC"
catalog_state "failed" "$failed_uuid"
catalog_state "created" "$uuid"

rm -rf "$disk_path"
