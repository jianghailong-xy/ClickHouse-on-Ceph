#!/usr/bin/env bash
# Tags: no-ordinary-database, no-fasttest, no-parallel
# no-ordinary-database: `SharedCatalogMergeTree` requires a table UUID.
# no-fasttest: needs Keeper.
# no-parallel: arms server-global failpoints that pause every commit of an insert, whichever table it is on.
#
# A layout-changing `ALTER` is committed between the write of the parts of a flush of asynchronous inserts and their commit (design
# sections 5.5, 5.11; protocol section 7.1). The queue repeats the flush from its buffer with the new structure, a bounded number of
# times, and only if nothing of it was committed.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./06394_scmt_async_insert.lib
. "$CUR_DIR"/06394_scmt_async_insert.lib

flush_log="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_flush.log"
before_commit=scmt_insert_pause_before_commit
before_resolve=scmt_insert_commit_before_resolve

function cleanup()
{
    for failpoint in $before_commit $before_resolve scmt_insert_commit_lose_response scmt_insert_commit_before_multi; do
        $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT ${failpoint}" 2>/dev/null ||:
    done
    wait
    rm -f "$flush_log"
}
trap cleanup EXIT

function q()
{
    $CLICKHOUSE_CLIENT --alter_sync=1 --mutations_sync=1 -q "$1"
}

# `flush_with <failpoint> <statement> ... -- <table> <values> ...`: `flush`, and each time it pauses at the failpoint, the next statement is
# executed before it goes on. After the last one it does not pause any more. An empty statement does nothing.
function flush_with()
{
    local failpoint=$1 statements=() flush_job i
    shift
    while [ "$1" != "--" ]; do statements+=("$1"); shift; done
    shift
    q "SYSTEM ENABLE FAILPOINT ${failpoint}"
    flush "$@" > "$flush_log" &
    flush_job=$!
    for i in "${!statements[@]}"; do
        # The time limit is for a flush that ends before it pauses again.
        timeout 60 $CLICKHOUSE_CLIENT -q "SYSTEM WAIT FAILPOINT ${failpoint} PAUSE" || { echo "the flush did not pause for statement $((i + 1))"; break; }
        [ -n "${statements[$i]}" ] && q "${statements[$i]}"
        [ "$((i + 1))" -lt "${#statements[@]}" ] && q "SYSTEM NOTIFY FAILPOINT ${failpoint}"
    done
    q "SYSTEM DISABLE FAILPOINT ${failpoint}"
    wait $flush_job
    cat "$flush_log"
}

function show()
{
    q "SELECT '$1', arraySort(groupArray(tuple(*))) FROM $1"
}

q "
    DROP TABLE IF EXISTS flush_alter SYNC;
    CREATE TABLE flush_alter (k UInt64, n UInt32) ENGINE = SharedCatalogMergeTree PARTITION BY k % 2 ORDER BY k SETTINGS disk = 'local_disk_2'"
$CLICKHOUSE_CLIENT "${sync_settings[@]}" -q "INSERT INTO flush_alter VALUES (1, 1)"

echo "-- a new column; the first sub-insert is a duplicate, and the third repeats the second"
flush_with $before_commit "ALTER TABLE flush_alter ADD COLUMN d UInt64 DEFAULT k * 10" -- flush_alter "(1, 1)" "(2, 2), (3, 2)" "(2, 2), (3, 2)" "(4, 3)"
show flush_alter

echo "-- only duplicates: nothing to commit, so the ALTER does not refuse anything"
flush flush_alter "(5, 4, 50)" "(6, 4, 60)"
flush_with $before_commit "ALTER TABLE flush_alter MODIFY COLUMN d UInt32" -- flush_alter "(5, 4, 50)" "(6, 4, 60)"
show flush_alter

# `UInt64` and not `Int32`, which has the same bytes as `UInt32` and so the same hash.
echo "-- the type of a column in the hashes changes twice: the duplicate of a row from before the ALTERs is still found"
$CLICKHOUSE_CLIENT "${sync_settings[@]}" -q "INSERT INTO flush_alter VALUES (8, 6, 80)"
flush_with $before_commit "ALTER TABLE flush_alter MODIFY COLUMN n String" "ALTER TABLE flush_alter MODIFY COLUMN n UInt64" -- flush_alter "(8, 6, 80)" "(9, 6, 90)"
show flush_alter

echo "-- nobody waits for the flush"
async_settings=("${async_settings[@]/wait_for_async_insert=1/wait_for_async_insert=0}")
flush_with $before_commit "ALTER TABLE flush_alter ADD COLUMN e UInt8" -- flush_alter "(10, 7, 0)" "(11, 7, 0)"
async_settings=("${async_settings[@]/wait_for_async_insert=0/wait_for_async_insert=1}")
q "SELECT k, n, d, e FROM flush_alter WHERE n = 7 ORDER BY k"

echo "-- the flush meets an ALTER in each of its attempts"
flush_with $before_commit "ALTER TABLE flush_alter MODIFY COLUMN e UInt16" "ALTER TABLE flush_alter MODIFY COLUMN e UInt32" \
    "ALTER TABLE flush_alter MODIFY COLUMN e UInt64" "ALTER TABLE flush_alter MODIFY COLUMN e Int64" "ALTER TABLE flush_alter MODIFY COLUMN e Int32" \
    -- flush_alter "(12, 8, 0, 0)" "(13, 8, 0, 0)"
q "SELECT count() FROM flush_alter WHERE n = 8"
echo "-- in all attempts but the last one, and nothing is left of the flush that failed"
flush_with $before_commit "ALTER TABLE flush_alter MODIFY COLUMN e UInt8" "ALTER TABLE flush_alter MODIFY COLUMN e UInt16" \
    "ALTER TABLE flush_alter MODIFY COLUMN e UInt32" "ALTER TABLE flush_alter MODIFY COLUMN e UInt64" \
    -- flush_alter "(12, 8, 0, 0)" "(13, 8, 0, 0)"
q "SELECT k, n, d, e FROM flush_alter WHERE n = 8 ORDER BY k"

echo "-- a column of the inserts is dropped: the error is that of an insert after the ALTER"
flush_with $before_commit "ALTER TABLE flush_alter DROP COLUMN e" -- flush_alter "(14, 9, 0, 0)"
q "SELECT count() FROM flush_alter WHERE n = 9"

no_deduplication=("${async_settings[@]/deduplicate_insert=enable/deduplicate_insert=disable}")
async_settings=("${no_deduplication[@]}")
echo "-- without deduplication, the request of the commit is lost, then an ALTER: not committed, and repeated"
q "SYSTEM ENABLE FAILPOINT scmt_insert_commit_before_multi"
flush_with $before_resolve "ALTER TABLE flush_alter ADD COLUMN y1 UInt8" -- flush_alter "(15, 10, 0)" "(15, 10, 0)"
echo "-- the response is lost: committed before the ALTER, and not repeated"
q "SYSTEM ENABLE FAILPOINT scmt_insert_commit_lose_response"
flush_with $before_resolve "ALTER TABLE flush_alter ADD COLUMN y2 UInt8" -- flush_alter "(16, 10, 0, 0)" "(16, 10, 0, 0)"
q "SELECT k, count() FROM flush_alter WHERE n = 10 GROUP BY k ORDER BY k"

echo "-- a block with two commits: the first one is in the table, so the flush is not repeated"
q "
    DROP TABLE IF EXISTS flush_alter_two_commits SYNC;
    CREATE TABLE flush_alter_two_commits (k UInt64) ENGINE = SharedCatalogMergeTree PARTITION BY k % 2 ORDER BY k
    SETTINGS disk = 'local_disk_2', max_parts_per_commit = 1"
flush_with $before_commit "" "ALTER TABLE flush_alter_two_commits ADD COLUMN d UInt8" -- flush_alter_two_commits "(1), (2)" "(3), (4)"
q "SELECT count(), uniqExact(k % 2) FROM flush_alter_two_commits"

echo "-- a materialized view gets the rows of a repeated flush once"
q "
    DROP TABLE IF EXISTS flush_alter_mv SYNC;
    DROP TABLE IF EXISTS flush_alter_src SYNC;
    DROP TABLE IF EXISTS flush_alter_dst SYNC;
    CREATE TABLE flush_alter_src (k UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k SETTINGS disk = 'local_disk_2';
    CREATE TABLE flush_alter_dst (k UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k SETTINGS disk = 'local_disk_2';
    CREATE MATERIALIZED VIEW flush_alter_mv TO flush_alter_dst AS SELECT k FROM flush_alter_src"
flush_with $before_commit "ALTER TABLE flush_alter_src ADD COLUMN d UInt8" -- flush_alter_src "(1)" "(2)"
show flush_alter_src
show flush_alter_dst
echo "-- an ALTER of the target of the view: the source table has the rows already, so the flush is not repeated"
flush_with $before_commit "" "ALTER TABLE flush_alter_dst ADD COLUMN d UInt8" -- flush_alter_src "(3, 0)" "(4, 0)"
show flush_alter_src
show flush_alter_dst

echo "-- the flushes in the query log, and how often they were repeated"
q "SYSTEM FLUSH LOGS query_log"
q "
    SELECT type, errorCodeToName(exception_code), ProfileEvents['AsyncInsertFlushRepeated'], ProfileEvents['AsyncInsertRows']
    FROM system.query_log
    WHERE event_date >= yesterday() AND has(databases, currentDatabase()) AND query_kind = 'AsyncInsertFlush' AND type != 'QueryStart'
    ORDER BY event_time_microseconds"

echo "-- no attempt is left without an end"
q "
    SYSTEM CHECK SCMT CATALOG flush_alter;
    SYSTEM CHECK SCMT CATALOG flush_alter_two_commits;
    SYSTEM CHECK SCMT CATALOG flush_alter_src;
    SYSTEM CHECK SCMT CATALOG flush_alter_dst;
    DROP TABLE flush_alter SYNC;
    DROP TABLE flush_alter_two_commits SYNC;
    DROP TABLE flush_alter_mv SYNC;
    DROP TABLE flush_alter_src SYNC;
    DROP TABLE flush_alter_dst SYNC"
