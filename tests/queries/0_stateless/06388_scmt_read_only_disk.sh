#!/usr/bin/env bash
# Tags: no-ordinary-database, no-fasttest, no-parallel
# no-ordinary-database: `SharedCatalogMergeTree` requires a table UUID.
# no-fasttest: needs Keeper.
# no-parallel: a GC round acts on the catalogs of all tables of the server, so it waits for what other tests dropped.
#
# P5.7: a table cannot be created on a read-only disk. It could store nothing, and GC could not record the generation of its rounds
# there, which ended every round, so that nothing of any other table was collected.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

path="${CLICKHOUSE_DISKS_FILES%/}/${CLICKHOUSE_TEST_UNIQUE_NAME}/"

function create()
{
    $CLICKHOUSE_CLIENT -q "CREATE TABLE $1 (k UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k SETTINGS disk = disk(
        name = '$1_${CLICKHOUSE_TEST_UNIQUE_NAME}', type = object_storage, object_storage_type = local_blob_storage, readonly = $2, path = '${path}')" 2>&1
}

create scmt_writer false
$CLICKHOUSE_CLIENT -q "INSERT INTO scmt_writer SELECT number FROM numbers(10)"
create scmt_reader true | grep -o -m1 'needs a writable disk'
$CLICKHOUSE_CLIENT -q "EXISTS TABLE scmt_reader"
$CLICKHOUSE_CLIENT --send_logs_level=fatal -q "SYSTEM SCMT GC" && echo "GC runs"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM scmt_writer; DROP TABLE scmt_writer SYNC"
rm -rf "$path"
