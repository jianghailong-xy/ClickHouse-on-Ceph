#!/usr/bin/env bash
# Tags: no-ordinary-database, no-fasttest, no-parallel
# no-ordinary-database: `SharedCatalogMergeTree` requires a table UUID.
# no-fasttest: needs Keeper.
# no-parallel: a GC round acts on the catalogs of all tables of the server.
#
# P5.5: an in-place backup of a `SharedCatalogMergeTree` table (`shared_catalog_in_place`; design section 5.14, protocol section
# 9.7). It copies no data: it refers to the blobsets of the parts, which GC keeps until `SYSTEM DROP SCMT BACKUP`, also when the
# table is dropped. `RESTORE` writes new manifests that refer to the same objects.

# `BACKUP` to a disk of the type `local_blob_storage` warns that `fsync_backup_files` has no effect on it.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=error
CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# A server that restarted moments ago is not the GC leader until the Keeper session of its previous process expires and
# that process's candidate goes away.
for _ in $(seq 1 1200); do
    $CLICKHOUSE_CLIENT --send_logs_level=fatal -q "SYSTEM SCMT GC" > /dev/null 2>&1 && break
    sleep 0.1
done

disk_name="${CLICKHOUSE_TEST_UNIQUE_NAME}_scmt"
disk_path="${CLICKHOUSE_DISKS_FILES%/}/${CLICKHOUSE_TEST_UNIQUE_NAME}_scmt_blobs/"
disk_definition="disk = disk(name = '${disk_name}', type = 'object_storage', object_storage_type = 'local_blob_storage', metadata_type = 'local', path = '${disk_path}')"
backup_id="${CLICKHOUSE_TEST_UNIQUE_NAME}_id"
backup="Disk('backups_local_blob_storage', '${CLICKHOUSE_TEST_UNIQUE_NAME}_in_place')"
user="user_${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "$disk_path"

cleanup()
{
    $CLICKHOUSE_CLIENT -q "SYSTEM DROP SCMT BACKUP '${backup_id}'" >/dev/null 2>&1 || true
    for table in t t2 other_disk; do
        $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS ${table} SYNC" >/dev/null 2>&1 || true
    done
    $CLICKHOUSE_CLIENT -q "DROP USER IF EXISTS ${user}" >/dev/null 2>&1 || true
    rm -rf "$disk_path" "${CLICKHOUSE_DISKS_FILES%/}/backups_local_blob_storage/${CLICKHOUSE_TEST_UNIQUE_NAME}"_*
}
trap cleanup EXIT

SETTINGS="--async_insert=0 --max_insert_threads=1 --optimize_on_insert=0 --insert_keeper_fault_injection_probability=0 --scmt_keeper_fault_injection_probability=0 --mutations_sync=2"

function q()
{
    $CLICKHOUSE_CLIENT $SETTINGS -q "$1"
}

function contents() # table
{
    q "SELECT count(), sum(k), sum(a), groupBitXor(cityHash64(*)) FROM $1"
}

# The size of the objects of the disk in 100 KB: the data column of the table is about 1 MB, and nothing else is as large.
function objects_size()
{
    echo $(( $(find "$disk_path" -type f -printf '%s\n' | awk '{ s += $1 } END { print s + 0 }') / 100000 ))
}

# GC rounds until the condition holds: a reader may hold the positions back for a moment.
function gc_until() # condition
{
    for _ in $(seq 1 200); do
        $CLICKHOUSE_CLIENT --send_logs_level=fatal -q "SYSTEM SCMT GC"
        eval "$1" && { echo "yes"; return; }
        sleep 0.1
    done
    echo "FAIL: not after 200 rounds: $1"
}

function table_exists_in_keeper() # table UUID
{
    [ "$(q "SELECT count() FROM system.zookeeper WHERE path = '/clickhouse/scmt/tables' AND name = '$1'")" != 0 ]
}

# Wide parts with one file per column, so that the mutation refers to the files of its source.
q "CREATE TABLE t (k UInt64, p UInt8, a UInt64, s String CODEC(NONE)) ENGINE = SharedCatalogMergeTree PARTITION BY p ORDER BY k
   SETTINGS ${disk_definition}, max_parts_per_commit = 2, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0"
for p in 0 1 2; do
    q "INSERT INTO t SELECT number, ${p}, number, randomPrintableASCII(1000) FROM numbers(400)"
done
q "ALTER TABLE t UPDATE a = a + 1 WHERE p = 1"
before=$(contents t)
uuid=$(q "SELECT uuid FROM system.tables WHERE database = currentDatabase() AND name = 't'")
size=$(objects_size)
echo "the table has at least 1.2 MB: $((size >= 12))"

echo "-- the backup has no data"
q "BACKUP TABLE t TO ${backup} SETTINGS shared_catalog_in_place = 1, id = '${backup_id}'" | cut -f2
q "SELECT num_files, total_size < 10000 FROM system.backups WHERE id = '${backup_id}'"
q "SELECT countIf(value LIKE '%${backup_id}%') FROM system.zookeeper WHERE path = '/clickhouse/scmt/backups'"

echo "-- GC keeps the data after the table is dropped"
q "DROP TABLE t SYNC"
gc_until "! table_exists_in_keeper $uuid"
$CLICKHOUSE_CLIENT --send_logs_level=fatal -q "SYSTEM SCMT GC"
echo "the objects are there: $(( $(objects_size) >= 12 ))"

echo "-- RESTORE writes no data either"
q "RESTORE TABLE t FROM ${backup}" | cut -f2
q "RESTORE TABLE t AS t2 PARTITIONS '1', '2' FROM ${backup}" | cut -f2
[ "$(contents t)" == "$before" ] && echo "the same rows"
q "SELECT p, count(), sum(a) FROM t2 GROUP BY p ORDER BY p"
echo "less than 400 KB more objects: $(( $(objects_size) < size + 4 ))"
[ "$(q "SELECT uuid FROM system.tables WHERE database = currentDatabase() AND name = 't'")" != "$uuid" ] && echo "a new UUID"
q "SYSTEM CHECK SCMT CATALOG t"
q "SYSTEM CHECK SCMT CATALOG t2"

echo "-- the restored table does not change the backup"
q "ALTER TABLE t UPDATE a = 0 WHERE 1"
q "ALTER TABLE t DROP PARTITION 0"
q "OPTIMIZE TABLE t FINAL"
q "SELECT count(), sum(a) FROM t"
q "DROP TABLE t SYNC"
$CLICKHOUSE_CLIENT --send_logs_level=fatal -q "SYSTEM SCMT GC"
q "RESTORE TABLE t FROM ${backup}" | cut -f2
[ "$(contents t)" == "$before" ] && echo "the same rows"

echo "-- another disk is refused"
q "CREATE TABLE other_disk (k UInt64, p UInt8, a UInt64, s String CODEC(NONE)) ENGINE = SharedCatalogMergeTree PARTITION BY p ORDER BY k SETTINGS disk = 'local_disk_2'"
q "RESTORE TABLE t AS other_disk FROM ${backup} SETTINGS allow_different_table_def = 1" 2>&1 | grep -o -m1 "it can be restored only on the same disk"

echo "-- a database with the engine Backup would show an empty table"
q "CREATE DATABASE ${CLICKHOUSE_DATABASE}_attached ENGINE = Backup('${CLICKHOUSE_DATABASE}', ${backup})" 2>&1 | grep -o -m1 "does not have its data: restore the table with .RESTORE."
q "DROP DATABASE IF EXISTS ${CLICKHOUSE_DATABASE}_attached"

echo "-- SYSTEM DROP SCMT BACKUP: needs a grant, and names an existing backup"
q "CREATE USER ${user}"
$CLICKHOUSE_CLIENT --user "$user" -q "SYSTEM DROP SCMT BACKUP '${backup_id}'" 2>&1 | grep -o -m1 "necessary to have the grant SYSTEM UNFREEZE"
q "SYSTEM DROP SCMT BACKUP '${backup_id}_unknown'" 2>&1 | grep -o -m1 "BACKUP_NOT_FOUND"
q "SELECT formatQuery('system drop scmt backup \'an id\'')"
q "SYSTEM DROP SCMT BACKUP '${backup_id}'"
q "SYSTEM DROP SCMT BACKUP '${backup_id}'" 2>&1 | grep -o -m1 "BACKUP_NOT_FOUND"
q "RESTORE TABLE t AS t3 FROM ${backup}" 2>&1 | grep -o -m1 "BACKUP_NOT_FOUND"
q "DROP TABLE IF EXISTS t3 SYNC"

echo "-- the tables that were restored from it keep what they refer to"
for _ in 1 2 3; do $CLICKHOUSE_CLIENT --send_logs_level=fatal -q "SYSTEM SCMT GC"; done
q "DETACH TABLE t SYNC"
q "ATTACH TABLE t"
[ "$(contents t)" == "$before" ] && echo "the same rows"
q "SYSTEM CHECK SCMT CATALOG t"

echo "-- GC deletes the data when nothing refers to it"
q "DROP TABLE t SYNC"
q "DROP TABLE t2 SYNC"
gc_until '[ "$(objects_size)" == 0 ]'
