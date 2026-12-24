#!/usr/bin/env bash
# Tags: no-fasttest, no-parallel, no-replicated-database
# no-fasttest: needs Keeper.
# no-parallel: the failpoints are global, and any initial query of a `Replicated` database takes them.
# no-replicated-database: creates `Replicated` databases by itself.
#
# P1.19: a `Replicated` database owns the catalogs of `SharedCatalogMergeTree` tables that it has no stub of in Keeper: a
# table detached `PERMANENTLY`, a table whose query failed after it registered the owner, and a table replaced by
# `CREATE OR REPLACE` (design section 5.12, protocol section 11.4). They are recorded in `catalogs_without_stub`, and the
# cleanup after the last replica removes the owner from these catalogs too, and marks them dropped.

# The warnings about explicit UUIDs in a `Replicated` database are expected.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

db="${CLICKHOUSE_DATABASE}_db"
zk_root="/test/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}"
disk_name="${CLICKHOUSE_TEST_UNIQUE_NAME}_owners"
disk_path="${CLICKHOUSE_DISKS_FILES%/}/${CLICKHOUSE_TEST_UNIQUE_NAME}_owners_blobs/"
disk_definition="disk = disk(name = '${disk_name}', type = 'object_storage', object_storage_type = 'local_blob_storage', metadata_type = 'local', path = '${disk_path}')"
rm -rf "$disk_path"

settings="--insert_keeper_fault_injection_probability=0 --scmt_keeper_fault_injection_probability=0 --async_insert=0"
ddl="$settings --distributed_ddl_output_mode=none --database_replicated_allow_explicit_uuid=1"

function cleanup_failpoints()
{
    for failpoint in database_replicated_fail_before_metadata_commit database_replicated_lose_answer_of_metadata_commit
    do
        $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT $failpoint" 2>/dev/null ||:
    done
}
trap cleanup_failpoints EXIT

function create_database() # name
{
    $CLICKHOUSE_CLIENT $ddl -q "CREATE DATABASE ${db}_$1 ENGINE = Replicated('$zk_root/$1', 's1', 'r1')"
}

function new_uuid()
{
    $CLICKHOUSE_CLIENT -q "SELECT generateUUIDv4()"
}

function create_table() # query kind, database, UUID
{
    $CLICKHOUSE_CLIENT $ddl -q "$1 TABLE ${db}_$2.t UUID '$3' (k UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k SETTINGS $disk_definition"
}

function insert() # database, rows
{
    $CLICKHOUSE_CLIENT $settings -q "INSERT INTO ${db}_$1.t SELECT number FROM numbers($2)"
}

# Runs a query that fails at the failpoint.
function fails_at() # failpoint, command
{
    $CLICKHOUSE_CLIENT -q "SYSTEM ENABLE FAILPOINT $1"
    "${@:2}" 2>&1 | grep -o -m1 "Injecting [a-z ]*"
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

# How many tables the database has in Keeper, and the catalogs that it recorded because it has no table for them.
function database_state() # database
{
    $CLICKHOUSE_CLIENT -q "
        SELECT
            'tables', (SELECT sum(numChildren) FROM system.zookeeper WHERE path = '$zk_root/$1' AND name = 'metadata'),
            'records', (SELECT arraySort(groupArray(value)) FROM system.zookeeper WHERE path IN (
                SELECT '$zk_root/$1/' || name FROM system.zookeeper WHERE path = '$zk_root/$1' AND name = 'catalogs_without_stub'))"
}

echo "-- a table is detached permanently, and the database is dropped"
uuid=$(new_uuid)
create_database detached
create_table CREATE detached "$uuid"
insert detached 5
database_state detached
$CLICKHOUSE_CLIENT $ddl -q "DETACH TABLE ${db}_detached.t PERMANENTLY"
database_state detached
catalog_state "detached" "$uuid"
$CLICKHOUSE_CLIENT $ddl -q "ATTACH TABLE ${db}_detached.t"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM ${db}_detached.t"
database_state detached
$CLICKHOUSE_CLIENT $ddl -q "DETACH TABLE ${db}_detached.t PERMANENTLY"
$CLICKHOUSE_CLIENT $ddl -q "DROP DATABASE ${db}_detached SYNC"
catalog_state "database dropped" "$uuid"

echo "-- the same, and the last replica is removed while the database is detached"
uuid=$(new_uuid)
create_database removed
create_table CREATE removed "$uuid"
$CLICKHOUSE_CLIENT $ddl -q "DETACH TABLE ${db}_removed.t PERMANENTLY"
$CLICKHOUSE_CLIENT -q "DETACH DATABASE ${db}_removed"
$CLICKHOUSE_CLIENT -q "SYSTEM DROP DATABASE REPLICA 'r1' FROM SHARD 's1' FROM ZKPATH '$zk_root/removed'"
catalog_state "replica removed" "$uuid"
$CLICKHOUSE_CLIENT -q "ATTACH DATABASE ${db}_removed"
$CLICKHOUSE_CLIENT $ddl -q "DROP DATABASE ${db}_removed SYNC"

echo "-- CREATE TABLE registers the owner, and fails before it commits the table to the database"
uuid=$(new_uuid)
create_database failed
fails_at database_replicated_fail_before_metadata_commit create_table CREATE failed "$uuid"
database_state failed
catalog_state "CREATE failed" "$uuid"
$CLICKHOUSE_CLIENT $ddl -q "DROP DATABASE ${db}_failed SYNC"
catalog_state "database dropped" "$uuid"

echo "-- ATTACH TABLE of a table that is detached permanently fails"
uuid=$(new_uuid)
create_database attach
create_table CREATE attach "$uuid"
insert attach 5
$CLICKHOUSE_CLIENT $ddl -q "DETACH TABLE ${db}_attach.t PERMANENTLY"
fails_at database_replicated_fail_before_metadata_commit $CLICKHOUSE_CLIENT $ddl -q "ATTACH TABLE ${db}_attach.t"
database_state attach
$CLICKHOUSE_CLIENT $ddl -q "DROP DATABASE ${db}_attach SYNC"
catalog_state "database dropped" "$uuid"

echo "-- CREATE OR REPLACE leaves no record of the table that it replaced and dropped"
old_uuid=$(new_uuid)
uuid=$(new_uuid)
create_database replace
create_table CREATE replace "$old_uuid"
insert replace 5
create_table "CREATE OR REPLACE" replace "$uuid"
insert replace 7
database_state replace
catalog_state "replaced" "$old_uuid"
catalog_state "new" "$uuid"

echo "-- CREATE OR REPLACE fails before the commit: the database keeps the old table"
failed_uuid=$(new_uuid)
fails_at database_replicated_fail_before_metadata_commit create_table "CREATE OR REPLACE" replace "$failed_uuid"
database_state replace
$CLICKHOUSE_CLIENT -q "SELECT count() FROM ${db}_replace.t"
catalog_state "failed" "$failed_uuid"

echo "-- the answer to the commit of CREATE OR REPLACE is lost: the database has the new table, and its catalog stays live"
new_uuid=$(new_uuid)
fails_at database_replicated_lose_answer_of_metadata_commit create_table "CREATE OR REPLACE" replace "$new_uuid"
database_state replace
catalog_state "replaced" "$uuid"
catalog_state "new" "$new_uuid"
$CLICKHOUSE_CLIENT $ddl -q "DROP DATABASE ${db}_replace SYNC"
for u in "$uuid" "$failed_uuid" "$new_uuid"
do
    catalog_state "database dropped" "$u"
done

rm -rf "$disk_path"
