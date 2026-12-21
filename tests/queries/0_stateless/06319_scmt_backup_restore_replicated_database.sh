#!/usr/bin/env bash
# Tags: no-ordinary-database, no-fasttest
# no-ordinary-database: `SharedCatalogMergeTree` requires a table UUID.
# no-fasttest: needs Keeper.
#
# P5.5: `BACKUP` and `RESTORE` of a `SharedCatalogMergeTree` table of a `Replicated` database (design sections 5.12, 5.14).
#  - The database stores only a stub of the definition; the backup has the full statement, from the catalog.
#  - `RESTORE` creates a new table: in a `Replicated` database, which stores a stub of it again, and in an `Atomic` one. The
#    catalog of the source is never attached: the new table has a new UUID, so a new catalog.
#  - `BACKUP ON CLUSTER` and `RESTORE ON CLUSTER`: one host writes the data of the shared table, and one host restores it.

# `BACKUP` to a disk of the type `local_blob_storage` warns that `fsync_backup_files` has no effect on it.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=error
CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

db="${CLICKHOUSE_DATABASE}_repl"
restored="${CLICKHOUSE_DATABASE}_restored"
atomic="${CLICKHOUSE_DATABASE}_atomic"
zk_path="/test/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}/scmt_backup"
disk_name="${CLICKHOUSE_TEST_UNIQUE_NAME}_scmt"
disk_path="${CLICKHOUSE_DISKS_FILES%/}/${CLICKHOUSE_TEST_UNIQUE_NAME}_scmt_blobs/"
disk_definition="disk = disk(name = '${disk_name}', type = 'object_storage', object_storage_type = 'local_blob_storage', metadata_type = 'local', path = '${disk_path}')"
rm -rf "$disk_path"

SETTINGS="--distributed_ddl_output_mode=none --async_insert=0 --max_insert_threads=1 --insert_keeper_fault_injection_probability=0 --scmt_keeper_fault_injection_probability=0 --mutations_sync=2 --alter_sync=2"

function q()
{
    $CLICKHOUSE_CLIENT $SETTINGS -q "$1"
}

function backup_name()
{
    echo "Disk('backups_local_blob_storage', '${CLICKHOUSE_TEST_UNIQUE_NAME}_$1')"
}

function definition() # database
{
    q "SELECT create_table_query FROM system.tables WHERE database = '$1' AND name = 't' FORMAT TSVRaw" \
        | sed -e "s/$1/<db>/g" -e "s|disk = disk([^)]*)|disk = disk(...)|" -e "s/, index_granularity = [0-9]*//"
}

function uuid() # database
{
    q "SELECT uuid FROM system.tables WHERE database = '$1' AND name = 't'"
}

function stub() # path of the database in Keeper
{
    q "SELECT value LIKE '%SharedCatalogMergeTree%', value LIKE '%\`v\`%', value LIKE '%a comment%' FROM system.zookeeper WHERE path = '$1/metadata' AND name = 't'"
}

function contents() # database
{
    q "SELECT count(), sum(k), groupBitXor(cityHash64(*)) FROM $1.t"
}

q "CREATE DATABASE ${db} ENGINE = Replicated('${zk_path}/source', 's1', 'r1')"
q "CREATE TABLE ${db}.t (k UInt64) ENGINE = SharedCatalogMergeTree PARTITION BY k % 2 ORDER BY k SETTINGS ${disk_definition}"
q "INSERT INTO ${db}.t SELECT number FROM numbers(100)"
# The stub does not have what an `ALTER` changes, so only the catalog has the statement that the backup needs.
q "ALTER TABLE ${db}.t ADD COLUMN v String DEFAULT toString(k + 1), MODIFY COMMENT 'a comment'"
q "INSERT INTO ${db}.t (k) SELECT number FROM numbers(100, 100)"
q "ALTER TABLE ${db}.t UPDATE v = 'updated' WHERE k % 10 = 0"
source_definition=$(definition "$db")
source_contents=$(contents "$db")
# Without the settings that `clickhouse-test` adds at random; the comparisons below include them.
echo "$source_definition" | sed -e "s/disk = disk(\.\.\.), .* COMMENT/disk = disk(...) COMMENT/"
echo "$source_contents"
echo "the stub in the database: $(stub "${zk_path}/source")"

echo "-- the backup has the full definition"
q "BACKUP DATABASE ${db} TO $(backup_name db)" | cut -f2
q "BACKUP TABLE ${db}.t TO $(backup_name table)" | cut -f2

echo "-- RESTORE to a new Replicated database: a stub, a new UUID, a new catalog"
q "CREATE DATABASE ${restored} ENGINE = Replicated('${zk_path}/restored', 's1', 'r1')"
q "RESTORE TABLE ${db}.t AS ${restored}.t FROM $(backup_name db)" | cut -f2
[ "$(definition "$restored")" == "$source_definition" ] && echo "the same definition"
[ "$(contents "$restored")" == "$source_contents" ] && echo "the same rows"
echo "the stub in the database: $(stub "${zk_path}/restored")"
[ "$(uuid "$restored")" != "$(uuid "$db")" ] && echo "a new UUID"
q "SELECT count() FROM system.zookeeper WHERE path = '/clickhouse/scmt/tables' AND name IN ('$(uuid "$db")', '$(uuid "$restored")')"

echo "-- the tables are independent"
q "ALTER TABLE ${restored}.t DROP COLUMN v"
q "INSERT INTO ${restored}.t SELECT number FROM numbers(5)"
q "SELECT count() FROM ${restored}.t"
[ "$(definition "$db")" == "$source_definition" ] && [ "$(contents "$db")" == "$source_contents" ] && echo "the source did not change"
q "SYSTEM CHECK SCMT CATALOG ${restored}.t"

echo "-- the restored database loads its table again"
q "DETACH DATABASE ${restored}"
q "ATTACH DATABASE ${restored}"
q "SELECT count() FROM ${restored}.t"

echo "-- RESTORE to an Atomic database"
q "CREATE DATABASE ${atomic} ENGINE = Atomic"
q "RESTORE TABLE ${db}.t AS ${atomic}.t FROM $(backup_name table)" | cut -f2
[ "$(definition "$atomic")" == "$source_definition" ] && echo "the same definition"
[ "$(contents "$atomic")" == "$source_contents" ] && echo "the same rows"
[ "$(uuid "$atomic")" != "$(uuid "$db")" ] && echo "a new UUID"
q "SYSTEM CHECK SCMT CATALOG ${atomic}.t"

echo "-- ... and from there to a Replicated one, with ON CLUSTER"
q "BACKUP TABLE ${atomic}.t ON CLUSTER test_shard_localhost TO $(backup_name cluster)" | cut -f2
q "DROP TABLE ${restored}.t SYNC"
q "RESTORE TABLE ${atomic}.t AS ${restored}.t ON CLUSTER test_shard_localhost FROM $(backup_name cluster)" | cut -f2
[ "$(definition "$restored")" == "$source_definition" ] && echo "the same definition"
[ "$(contents "$restored")" == "$source_contents" ] && echo "the same rows"
echo "the stub in the database: $(stub "${zk_path}/restored")"

echo "-- the source database is dropped and restored as a whole"
q "DROP DATABASE ${db} SYNC"
q "RESTORE DATABASE ${db} FROM $(backup_name db)" | cut -f2
q "SELECT engine FROM system.databases WHERE name = '${db}'"
[ "$(definition "$db")" == "$source_definition" ] && echo "the same definition"
[ "$(contents "$db")" == "$source_contents" ] && echo "the same rows"
echo "the stub in the database: $(stub "${zk_path}/source")"
q "SYSTEM CHECK SCMT CATALOG ${db}.t"

for database in "$db" "$restored" "$atomic"; do
    q "DROP DATABASE ${database} SYNC"
done
rm -rf "$disk_path" "${CLICKHOUSE_DISKS_FILES%/}/backups_local_blob_storage/${CLICKHOUSE_TEST_UNIQUE_NAME}"_*
