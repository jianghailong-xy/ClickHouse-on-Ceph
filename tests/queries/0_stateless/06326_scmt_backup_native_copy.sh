#!/usr/bin/env bash
# Tags: no-ordinary-database, no-fasttest
# no-ordinary-database: `SharedCatalogMergeTree` requires a table UUID.
# no-fasttest: needs Keeper and S3.
#
# P5.5 follow-up: a copying `BACKUP` of a `SharedCatalogMergeTree` table on `s3_disk` to `s3_conn`, which is on the same S3
# service, copies the objects of the parts on the side of the storage (`S3CopyObject`), and `RESTORE` copies them into new
# objects of the restored table the same way (design section 5.14). With `allow_s3_native_copy = 0` both read and write the
# data through the server. The restored rows are those of the source in every case.

# The S3 server occasionally answers a request with a transient 500 error, which the client retries, but the log line would
# still reach stderr.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal
CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# One part per insert, so that the source has several parts with object files of their own.
SETTINGS="--async_insert=0 --max_insert_threads=1 --optimize_on_insert=0"

function q()
{
    $CLICKHOUSE_CLIENT $SETTINGS -q "$1"
}

function contents() # table
{
    q "SELECT count(), sum(k), sum(cityHash64(s)), groupBitXor(cityHash64(*)) FROM $1"
}

# With a database disk of the type `s3_plain_rewritable`, `RESTORE` copies the two metadata files of the table with `CopyObject`
# also without native copies of data, as in `02801_backup_native_copy`.
use_s3_plain_rewritable_as_db_disk=$(q "SELECT count() FROM system.disks WHERE name = 'disk_db_remote' AND type = 'ObjectStorage' AND object_storage_type = 'S3' AND metadata_type = 'PlainRewritable'")
[ "$use_s3_plain_rewritable_as_db_disk" = 1 ] && metadata_copies=2 || metadata_copies=0

function copies() # query id, copies that are not data: whether the query made server-side copies of data
{
    q "SYSTEM FLUSH LOGS query_log"
    q "SELECT ProfileEvents['S3CopyObject'] > ${2:-0} FROM system.query_log
        WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND query_id = '$1'"
}

q "CREATE TABLE src (k UInt64, s String) ENGINE = SharedCatalogMergeTree ORDER BY k
    SETTINGS disk = 's3_disk', min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0"
q "INSERT INTO src SELECT number, randomString(100) FROM numbers(1000)"
q "INSERT INTO src SELECT number + 1000, toString(number) FROM numbers(500)"
expected=$(contents src)

prefix="backups/${CLICKHOUSE_DATABASE}_${CLICKHOUSE_TEST_UNIQUE_NAME}"
for native in 1 0; do
    backup="S3(s3_conn, '$prefix/native_$native')"
    backup_id="${CLICKHOUSE_TEST_UNIQUE_NAME}_backup_$native"
    restore_id="${CLICKHOUSE_TEST_UNIQUE_NAME}_restore_$native"
    $CLICKHOUSE_CLIENT $SETTINGS --query_id "$backup_id" -q "BACKUP TABLE src TO $backup SETTINGS allow_s3_native_copy = $native" | cut -f2
    $CLICKHOUSE_CLIENT $SETTINGS --query_id "$restore_id" \
        -q "RESTORE TABLE src AS restored_$native FROM $backup SETTINGS allow_s3_native_copy = $native" | cut -f2
    echo "allow_s3_native_copy = $native: backup copies $(copies "$backup_id"), restore copies $(copies "$restore_id" "$metadata_copies")"
    echo "engine: $(q "SELECT engine FROM system.tables WHERE database = currentDatabase() AND name = 'restored_$native'")"
    [ "$(contents "restored_$native")" = "$expected" ] && echo "same rows" || echo "different rows: $(contents "restored_$native") instead of $expected"
done

# The source is untouched, and its data is still readable after the backups released their references.
[ "$(contents src)" = "$expected" ] && echo "source unchanged" || echo "source changed"

q "DROP TABLE src SYNC"
q "DROP TABLE restored_1 SYNC"
q "DROP TABLE restored_0 SYNC"
