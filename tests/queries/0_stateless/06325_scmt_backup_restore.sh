#!/usr/bin/env bash
# Tags: no-ordinary-database, no-fasttest
# no-ordinary-database: `SharedCatalogMergeTree` requires a table UUID.
# no-fasttest: needs Keeper.
#
# P5.5: a copying `BACKUP` of a `SharedCatalogMergeTree` table and `RESTORE` from it (design section 5.14, protocol sections
# 9.2 to 9.4), with a destination on a `local_blob_storage` disk: no S3 service is involved.
#  - The backup has the files of the parts in the layout of any `MergeTree` table, so either engine can restore it.
#  - A restored table is a new table: it has a new UUID and a new catalog, and shares nothing with the source.

# `BACKUP` to a disk of the type `local_blob_storage` warns that `fsync_backup_files` has no effect on it.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=error
CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

disk_name="${CLICKHOUSE_TEST_UNIQUE_NAME}_scmt"
disk_path="${CLICKHOUSE_DISKS_FILES%/}/${CLICKHOUSE_TEST_UNIQUE_NAME}_scmt_blobs/"
disk_definition="disk = disk(name = '${disk_name}', type = 'object_storage', object_storage_type = 'local_blob_storage', metadata_type = 'local', path = '${disk_path}')"
rm -rf "$disk_path"

# One part per insert, and no random Keeper faults: `06322` has them.
SETTINGS="--async_insert=0 --max_insert_threads=1 --optimize_on_insert=0 --insert_keeper_fault_injection_probability=0 --scmt_keeper_fault_injection_probability=0 --mutations_sync=2 --lightweight_deletes_sync=2 --lightweight_delete_mode=alter_update --optimize_throw_if_noop=1"

function q()
{
    $CLICKHOUSE_CLIENT $SETTINGS -q "$1"
}

function backup_name()
{
    echo "Disk('backups_local_blob_storage', '${CLICKHOUSE_TEST_UNIQUE_NAME}_$1')"
}

function contents() # table
{
    q "SELECT count(), sum(k), sum(p), sum(cityHash64(s)), groupBitXor(cityHash64(*)) FROM $1"
}

function parts() # table
{
    q "SELECT partition_id, count(), sum(rows) FROM system.parts WHERE database = currentDatabase() AND table = '$1' AND active GROUP BY partition_id ORDER BY partition_id" | tr '\n\t' ', '; echo
}

function uuid() # table
{
    q "SELECT uuid FROM system.tables WHERE database = currentDatabase() AND name = '$1'"
}

function operations() # table
{
    q "SELECT count() FROM system.zookeeper WHERE path = '/clickhouse/scmt/tables/$(uuid "$1")/ops'"
}

# `max_parts_per_commit = 2`: the references of a backup and the commits of a restore take several batches.
q "CREATE TABLE src (k UInt64, p UInt8, s String, INDEX i s TYPE bloom_filter, PROJECTION pr (SELECT p, sum(k), count() GROUP BY p))
   ENGINE = SharedCatalogMergeTree PARTITION BY p ORDER BY k
   SETTINGS ${disk_definition}, max_parts_per_commit = 2, merge_selector_algorithm = 'Simple', max_bytes_to_merge_at_max_space_in_pool = 1,
       lightweight_mutation_projection_mode = 'rebuild',
       min_bytes_for_wide_part = 10000, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0"
for p in 0 1 2; do
    q "INSERT INTO src SELECT number, ${p}, repeat(toString(number), 3) FROM numbers(10)"
    q "INSERT INTO src SELECT number, ${p}, repeat(toString(number), 30) FROM numbers(1000, 1000)"
done
# The parts of a mutation refer to files of the parts before it, in other blobsets.
q "ALTER TABLE src UPDATE s = 'updated' WHERE k % 100 = 0"
q "DELETE FROM src WHERE k = 1001"
before=$(contents src)
echo "$before"
parts src

echo "-- BACKUP, and the source changes after it"
q "BACKUP TABLE src TO $(backup_name full)" | cut -f2
q "INSERT INTO src SELECT number, 0, 'later' FROM numbers(5)"
q "ALTER TABLE src DROP PARTITION 1"
q "OPTIMIZE TABLE src PARTITION 2 FINAL"
echo "operations left: $(operations src)"

echo "-- RESTORE to another table"
q "RESTORE TABLE src AS dst FROM $(backup_name full)" | cut -f2
[ "$(contents dst)" == "$before" ] && echo "the same rows"
parts dst
[ "$(uuid src)" != "$(uuid dst)" ] && echo "a new UUID"
q "SELECT count() FROM system.zookeeper WHERE path = '/clickhouse/scmt/tables' AND name IN ('$(uuid src)', '$(uuid dst)')"
echo "operations left: $(operations dst)"
q "SELECT p, sum(k), count() FROM dst GROUP BY p ORDER BY p SETTINGS force_optimize_projection = 1, optimize_use_projections = 1, enable_analyzer = 1, parallel_replicas_local_plan = 1, enable_parallel_replicas = 0" 2>&1 | head -5
q "SELECT count() FROM dst WHERE s = 'updated'"
q "SYSTEM CHECK SCMT CATALOG dst"

echo "-- the restored table is a normal one, also after it is loaded again"
q "DETACH TABLE dst SYNC"
q "ATTACH TABLE dst"
[ "$(contents dst)" == "$before" ] && echo "the same rows"
q "INSERT INTO dst SELECT number, 0, 'new' FROM numbers(5)"
q "ALTER TABLE dst UPDATE s = 'again' WHERE k = 5"
q "OPTIMIZE TABLE dst FINAL"
q "SELECT count(), countIf(s = 'again'), countIf(s = 'new') FROM dst"
parts dst
q "SYSTEM CHECK SCMT CATALOG dst"

echo "-- a table with data is refused, unless the query allows it"
q "RESTORE TABLE src AS dst FROM $(backup_name full)" 2>&1 | grep -o -m1 "CANNOT_RESTORE_TABLE"
q "RESTORE TABLE src AS dst FROM $(backup_name full) SETTINGS allow_non_empty_tables = 1" | cut -f2
q "SELECT count() FROM dst"
q "SYSTEM CHECK SCMT CATALOG dst"
q "DROP TABLE dst SYNC"

echo "-- partitions"
q "RESTORE TABLE src AS dst PARTITIONS '1' FROM $(backup_name full)" | cut -f2
parts dst
q "DROP TABLE dst SYNC"
q "BACKUP TABLE src PARTITIONS '2' TO $(backup_name partition)" | cut -f2
q "RESTORE TABLE src AS dst FROM $(backup_name partition)" | cut -f2
parts dst
q "DROP TABLE dst SYNC"

echo "-- an incremental backup writes only the files that changed"
q "BACKUP TABLE src TO $(backup_name increment) SETTINGS base_backup = $(backup_name full)" | cut -f2
# Compared with a full backup of the same data by the number of files: the sizes include the metadata of the backup.
q "BACKUP TABLE src TO $(backup_name full_again)" | cut -f2
q "SELECT max(num_files) = min(num_files), argMin(name, num_entries) LIKE '%_increment%', max(num_entries) > min(num_entries)
   FROM system.backups WHERE name LIKE '%${CLICKHOUSE_TEST_UNIQUE_NAME}_increment%' OR name LIKE '%${CLICKHOUSE_TEST_UNIQUE_NAME}_full_again%'"
now=$(contents src)
q "RESTORE TABLE src AS dst FROM $(backup_name increment)" | cut -f2
[ "$(contents dst)" == "$now" ] && echo "the same rows"
q "DROP TABLE dst SYNC"

echo "-- only the definition"
q "RESTORE TABLE src AS dst FROM $(backup_name full) SETTINGS structure_only = 1" | cut -f2
q "SELECT count() FROM dst"
echo "-- ... and the data into the empty table"
q "RESTORE TABLE src AS dst FROM $(backup_name full)" | cut -f2
[ "$(contents dst)" == "$before" ] && echo "the same rows"
q "DROP TABLE dst SYNC"

echo "-- the source is dropped, and restored under its own name"
q "DROP TABLE src SYNC"
q "RESTORE TABLE src FROM $(backup_name full)" | cut -f2
[ "$(contents src)" == "$before" ] && echo "the same rows"
q "SYSTEM CHECK SCMT CATALOG src"

echo "-- between SharedCatalogMergeTree and MergeTree, in both directions"
columns="(k UInt64, p UInt8, s String, INDEX i s TYPE bloom_filter, PROJECTION pr (SELECT p, sum(k), count() GROUP BY p))"
q "CREATE TABLE plain ${columns} ENGINE = MergeTree PARTITION BY p ORDER BY k"
q "RESTORE TABLE src AS plain FROM $(backup_name full) SETTINGS allow_different_table_def = 1" | cut -f2
[ "$(contents plain)" == "$before" ] && echo "the same rows"
q "BACKUP TABLE plain TO $(backup_name plain)" | cut -f2
q "CREATE TABLE dst ${columns} ENGINE = SharedCatalogMergeTree PARTITION BY p ORDER BY k SETTINGS ${disk_definition}"
q "RESTORE TABLE plain AS dst FROM $(backup_name plain) SETTINGS allow_different_table_def = 1" | cut -f2
[ "$(contents dst)" == "$before" ] && echo "the same rows"
q "SYSTEM CHECK SCMT CATALOG dst"

echo "-- a database with the engine Backup reads the backup"
# Its tables are `MergeTree` ones, also when the suite forbids tables whose engine was not replaced.
$CLICKHOUSE_CLIENT $SETTINGS --scmt_forbid_non_replaced_merge_tree=1 -q "CREATE DATABASE ${CLICKHOUSE_DATABASE}_attached ENGINE = Backup('${CLICKHOUSE_DATABASE}', $(backup_name full))"
q "SELECT engine FROM system.tables WHERE database = '${CLICKHOUSE_DATABASE}_attached' AND name = 'src'"
[ "$(contents "${CLICKHOUSE_DATABASE}_attached.src")" == "$before" ] && echo "the same rows"
q "DROP DATABASE ${CLICKHOUSE_DATABASE}_attached"

echo "-- a table with another partition key is refused, and nothing of it is committed"
q "CREATE TABLE other (k UInt64, p UInt8, s String) ENGINE = SharedCatalogMergeTree PARTITION BY k ORDER BY k SETTINGS ${disk_definition}"
q "RESTORE TABLE plain AS other FROM $(backup_name plain) SETTINGS allow_different_table_def = 1" 2>&1 | grep -o -m1 -E "RESTORED|\([A-Z_]+\) \(version"
q "SELECT count() FROM other"
q "SYSTEM CHECK SCMT CATALOG other"

echo "-- an empty table"
q "TRUNCATE TABLE src"
q "BACKUP TABLE src TO $(backup_name empty)" | cut -f2
q "RESTORE TABLE src AS empty FROM $(backup_name empty)" | cut -f2
q "SELECT count() FROM empty"

for table in src dst plain other empty; do
    q "DROP TABLE ${table} SYNC"
done
rm -rf "$disk_path" "${CLICKHOUSE_DISKS_FILES%/}/backups_local_blob_storage/${CLICKHOUSE_TEST_UNIQUE_NAME}"_*
