#!/usr/bin/env bash
# Tags: no-ordinary-database, no-fasttest, no-parallel
# no-ordinary-database: `SharedCatalogMergeTree` requires a table UUID.
# no-fasttest: needs Keeper.
# no-parallel: arms server-global failpoints, and closes the Keeper session of the server.
#
# P1.10: a flush of asynchronous inserts of which some are duplicates, with an unknown outcome or a late copy of its commit
# (protocol sections 3.6, 7.1), and without the commit record (section 8.11): nobody is acknowledged before the record of the blobset
# with its rows exists, also not who sent a duplicate.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./06394_scmt_async_insert.lib
. "$CUR_DIR"/06394_scmt_async_insert.lib

disk_path="${CLICKHOUSE_DISKS_FILES%/}/${CLICKHOUSE_TEST_UNIQUE_NAME}_blobs/"
flush_log="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_late.log"

function cleanup()
{
    $CLICKHOUSE_CLIENT -q "SYSTEM NOTIFY FAILPOINT scmt_m_insert_late" 2>/dev/null ||:
    for failpoint in scmt_m_insert_late scmt_insert_commit_lose_response scmt_insert_commit_before_multi scmt_commit_record_write_error; do
        $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT ${failpoint}" 2>/dev/null ||:
    done
    rm -f "$flush_log"
}
trap cleanup EXIT

rm -rf "$disk_path"
$CLICKHOUSE_CLIENT -q "
    DROP TABLE IF EXISTS async_faults SYNC;
    CREATE TABLE async_faults (k UInt64, v String) ENGINE = SharedCatalogMergeTree ORDER BY k
    SETTINGS disk = disk(name = '${CLICKHOUSE_TEST_UNIQUE_NAME}', type = 'object_storage', object_storage_type = 'local_blob_storage', metadata_type = 'local', path = '${disk_path}');
    SYSTEM STOP MERGES async_faults"
uuid=$($CLICKHOUSE_CLIENT -q "SELECT uuid FROM system.tables WHERE database = currentDatabase() AND name = 'async_faults'")
root="/clickhouse/scmt/tables/${uuid}"

function show()
{
    echo "$1: $($CLICKHOUSE_CLIENT -q "SELECT arrayStringConcat(arraySort(groupArray(k || v)), ' ') FROM async_faults")"
}

function count_records()
{
    find "$disk_path" -type f -path "*/commits/*" | wc -l
}

$CLICKHOUSE_CLIENT "${sync_settings[@]}" -q "INSERT INTO async_faults VALUES (1, 'a')"

echo "-- the response of the commit without the duplicate is lost, or its request"
$CLICKHOUSE_CLIENT -q "SYSTEM ENABLE FAILPOINT scmt_insert_commit_lose_response"
flush async_faults "(1, 'a')" "(2, 'b')"
show "lost response"
$CLICKHOUSE_CLIENT -q "SYSTEM ENABLE FAILPOINT scmt_insert_commit_before_multi"
flush async_faults "(2, 'b')" "(3, 'c')"
show "lost request"

echo "-- Keeper holds back the commit, the session is lost, and the flush commits in a new session"
session=$($CLICKHOUSE_CLIENT -q "SELECT client_id FROM system.zookeeper_connection WHERE name = 'default'")
$CLICKHOUSE_CLIENT -q "SYSTEM ENABLE FAILPOINT scmt_m_insert_late"
flush async_faults "(4, 'd')" "(5, 'e')" > "$flush_log" &
flush_job=$!
$CLICKHOUSE_CLIENT -q "SYSTEM WAIT FAILPOINT scmt_m_insert_late PAUSE"
$CLICKHOUSE_CLIENT -q "SYSTEM RECONNECT ZOOKEEPER"
wait $flush_job
cat "$flush_log"
$CLICKHOUSE_CLIENT -q "SYSTEM NOTIFY FAILPOINT scmt_m_insert_late"
for _ in $(seq 1 600); do
    [ "$($CLICKHOUSE_CLIENT -q "SELECT countIf(ephemeralOwner = ${session}) FROM system.zookeeper WHERE path = '${root}/readers'")" == "0" ] && break
    sleep 0.1
done
show "late copy"

echo "-- the record of the first commit is not written: the client of (6, 'f') is not acknowledged"
records=$(count_records)
$CLICKHOUSE_CLIENT -q "SYSTEM ENABLE FAILPOINT scmt_commit_record_write_error"
$CLICKHOUSE_CLIENT "${sync_settings[@]}" -q "INSERT INTO async_faults VALUES (6, 'f')" 2>&1 | grep -o -m1 "UNKNOWN_STATUS_OF_INSERT"
echo "records +$(($(count_records) - records))"
echo "-- a flush repeats it, but no record is written: nobody is acknowledged, although the rows are there"
$CLICKHOUSE_CLIENT -q "SYSTEM ENABLE FAILPOINT scmt_commit_record_write_error"
flush async_faults "(6, 'f')" "(7, 'g')"
show "without a record"
echo "-- the next one writes the records of both blobsets that it repeats, and its own"
flush async_faults "(6, 'f')" "(7, 'g')" "(8, 'h')"
echo "records +$(($(count_records) - records))"
show "with a record"

$CLICKHOUSE_CLIENT -q "SYSTEM CHECK SCMT CATALOG async_faults; DROP TABLE async_faults SYNC"
