#!/usr/bin/env bash
# Tags: no-ordinary-database, no-fasttest
# no-fasttest: needs Keeper and the `local_disk_2` object storage disk of the full test configuration.
#
# P4.2: a part of another table or of a backup is taken only if it stores the columns of the sharding key. The value of a column that a part does
# not store is computed by every read, and an `ALTER` can change it, so the row could get another bucket. After `MATERIALIZE COLUMN` in the
# table that the part comes from the statement works, and the rows are in the same buckets as the rows that the table wrote itself.

# `BACKUP` to a disk of the type `local_blob_storage` warns that `fsync_backup_files` has no effect on it.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=error
CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

function q()
{
    $CLICKHOUSE_CLIENT --mutations_sync=2 --alter_sync=2 --max_insert_threads=1 -q "$1"
}

function error_of()
{
    q "$1" 2>&1 | grep -m1 -F 'DB::Exception: Received from' | grep -o -E "Part [^ ]+ does not store column .*, which is in the sharding key \([^)]*\)|\([A-Z_]+\)$" \
        | sed -E 's/Part [^ ]+ /Part /' | sort -u
}

cleanup()
{
    rm -rf "${CLICKHOUSE_DISKS_FILES%/}/backups_local_blob_storage/${CLICKHOUSE_TEST_UNIQUE_NAME}"_*
}
trap cleanup EXIT

columns="id UInt64, p UInt8, url String"
site="site String MATERIALIZED lower(url)"

# The rows of the table by the half of the buckets in which they are; `buckets` is right if each row is in one half only.
function halves()
{
    q "SELECT p, count(), uniqExact(id), sum(half), countIf(half != bitShiftRight(sipHash64(site), 63)) FROM
    (
        SELECT id, p, site, 0 AS half FROM $1 SETTINGS scmt_read_buckets = {'$1': '0-127'}
        UNION ALL SELECT id, p, site, 1 AS half FROM $1 SETTINGS scmt_read_buckets = {'$1': '128-255'}
    ) GROUP BY p ORDER BY p"
}

# Partition 0 has a part without the column, and partition 1 a part with it.
function make_source()
{
    q "
        DROP TABLE IF EXISTS $1 SYNC;
        CREATE TABLE $1 ($columns) ENGINE = SharedCatalogMergeTree PARTITION BY p ORDER BY id SETTINGS disk = 'local_disk_2';
        INSERT INTO $1 SELECT number, 0, concat('Host', number % 100) FROM numbers(1000);
        ALTER TABLE $1 ADD COLUMN $site;
        INSERT INTO $1 (id, p, url) SELECT number, 1, concat('Host', number % 100) FROM numbers(1000);
    "
}

echo "-- from a table without the key"
make_source src
q "CREATE TABLE dst ($columns, $site) ENGINE = SharedCatalogMergeTree PARTITION BY p ORDER BY id SETTINGS sharding_key = 'site', disk = 'local_disk_2'"
for statement in "dst ATTACH PARTITION 0 FROM src" "dst REPLACE PARTITION 0 FROM src" "src MOVE PARTITION 0 TO TABLE dst"; do
    echo "$statement: $(error_of "ALTER TABLE $statement" | tr '\n' ' ')"
done
q "SELECT count() FROM dst"
q "ALTER TABLE dst ATTACH PARTITION 1 FROM src"
q "ALTER TABLE src MATERIALIZE COLUMN site"
q "ALTER TABLE dst ATTACH PARTITION 0 FROM src"
halves dst
q "ALTER TABLE dst REPLACE PARTITION 0 FROM src"
q "ALTER TABLE dst DROP PARTITION 1"
q "ALTER TABLE src MOVE PARTITION 1 TO TABLE dst"
halves dst

echo "-- from a table with the same sharding key: its parts store the column"
q "
    CREATE TABLE same_key AS dst;
    ALTER TABLE same_key ATTACH PARTITION 0 FROM dst;
"
halves same_key
q "ALTER TABLE same_key DETACH PARTITION 0"
q "SELECT count() FROM same_key"
q "ALTER TABLE same_key ATTACH PARTITION 0"
halves same_key

echo "-- a type of the column that has other hashes"
q "CREATE TABLE other_type (id UInt64, p UInt8, k UInt32) ENGINE = SharedCatalogMergeTree PARTITION BY p ORDER BY id SETTINGS disk = 'local_disk_2'"
q "CREATE TABLE with_key (id UInt64, p UInt8, k UInt64) ENGINE = SharedCatalogMergeTree PARTITION BY p ORDER BY id SETTINGS sharding_key = 'k', disk = 'local_disk_2'"
q "INSERT INTO other_type SELECT number, 0, number FROM numbers(10)"
error_of "ALTER TABLE with_key ATTACH PARTITION 0 FROM other_type"

echo "-- from a backup"
backup="Disk('backups_local_blob_storage', '${CLICKHOUSE_TEST_UNIQUE_NAME}_"
make_source src
q "BACKUP TABLE src TO ${backup}without') FORMAT Null"
q "ALTER TABLE src MATERIALIZE COLUMN site"
q "BACKUP TABLE src TO ${backup}with') FORMAT Null"
q "
    DROP TABLE dst SYNC;
    CREATE TABLE dst ($columns, $site) ENGINE = SharedCatalogMergeTree PARTITION BY p ORDER BY id SETTINGS sharding_key = 'site', disk = 'local_disk_2';
"
error_of "RESTORE TABLE src AS dst FROM ${backup}without') SETTINGS allow_different_table_def = 1 FORMAT Null"
q "SELECT count() FROM dst"
q "RESTORE TABLE src AS dst FROM ${backup}with') SETTINGS allow_different_table_def = 1 FORMAT Null"
halves dst

echo "-- a backup of a table with the key has the key"
q "BACKUP TABLE dst TO ${backup}divided') FORMAT Null"
q "DROP TABLE dst SYNC"
q "RESTORE TABLE dst FROM ${backup}divided') FORMAT Null"
halves dst
q "SELECT DISTINCT sharding_key FROM system.bucket_map WHERE database = currentDatabase() AND table = 'dst'"

for table in src dst same_key other_type with_key; do
    q "DROP TABLE $table SYNC"
done
