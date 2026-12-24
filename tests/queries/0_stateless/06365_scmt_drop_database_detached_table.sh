#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database
# no-fasttest: needs Keeper.
# no-replicated-database: creates `Atomic` databases by itself.
#
# P1.19: `DROP DATABASE` of a database without a DDL log removes the database from the owners of the catalogs of
# detached `SharedCatalogMergeTree` tables (design section 5.12, protocol section 11.4).

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

db="${CLICKHOUSE_DATABASE}_db"
disk_name="${CLICKHOUSE_TEST_UNIQUE_NAME}_disk"
disk_path="${CLICKHOUSE_DISKS_FILES%/}/${CLICKHOUSE_TEST_UNIQUE_NAME}_blobs/"
disk_definition="disk = disk(name = '${disk_name}', type = 'object_storage', object_storage_type = 'local_blob_storage', metadata_type = 'local', path = '${disk_path}')"
rm -rf "$disk_path"

settings="--insert_keeper_fault_injection_probability=0 --scmt_keeper_fault_injection_probability=0 --async_insert=0"

function run() # query, more arguments
{
    $CLICKHOUSE_CLIENT $settings "${@:2}" -q "$1"
}

function new_uuid()
{
    run "SELECT generateUUIDv4()"
}

function create_table() # database, UUID
{
    run "CREATE TABLE ${db}_$1.t UUID '$2' (k UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k SETTINGS $disk_definition"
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

echo "-- a table is detached permanently, and the database is dropped"
uuid=$(new_uuid)
run "CREATE DATABASE ${db}_permanently ENGINE = Atomic"
create_table permanently "$uuid"
run "INSERT INTO ${db}_permanently.t SELECT number FROM numbers(5)"
run "DETACH TABLE ${db}_permanently.t PERMANENTLY"
catalog_state "detached" "$uuid"
run "DETACH DATABASE ${db}_permanently"
run "ATTACH DATABASE ${db}_permanently"
run "ATTACH TABLE ${db}_permanently.t"
run "SELECT count() FROM ${db}_permanently.t"
run "DETACH TABLE ${db}_permanently.t PERMANENTLY"
run "DROP DATABASE ${db}_permanently SYNC"
catalog_state "database dropped" "$uuid"

echo "-- the table is detached, not permanently"
uuid=$(new_uuid)
run "CREATE DATABASE ${db}_detached ENGINE = Atomic"
create_table detached "$uuid"
run "DETACH TABLE ${db}_detached.t"
run "DROP DATABASE ${db}_detached SYNC"
catalog_state "database dropped" "$uuid"

echo "-- Keeper is not available: the database stays with its table, and can be dropped later"
uuid=$(new_uuid)
run "CREATE DATABASE ${db}_keeper ENGINE = Atomic"
create_table keeper "$uuid"
run "INSERT INTO ${db}_keeper.t SELECT number FROM numbers(7)"
run "DETACH TABLE ${db}_keeper.t PERMANENTLY"
$CLICKHOUSE_CLIENT --insert_keeper_max_retries=0 --scmt_keeper_fault_injection_probability=1 -q "DROP DATABASE ${db}_keeper SYNC" 2>&1 \
    | grep -o -m1 "KEEPER_EXCEPTION" || { echo "The database was dropped"; exit 0; }
catalog_state "drop failed" "$uuid"
run "ATTACH TABLE ${db}_keeper.t"
run "SELECT count() FROM ${db}_keeper.t"
run "DETACH TABLE ${db}_keeper.t PERMANENTLY"
run "DROP DATABASE ${db}_keeper SYNC"
catalog_state "database dropped" "$uuid"

rm -rf "$disk_path"
