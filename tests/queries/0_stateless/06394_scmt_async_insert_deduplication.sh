#!/usr/bin/env bash
# Tags: no-ordinary-database, no-fasttest
# no-ordinary-database: `SharedCatalogMergeTree` requires a table UUID.
# no-fasttest: needs Keeper.
#
# P1.10: deduplication of asynchronous inserts (design section 5.11; protocol section 7.1). A flush of several sub-inserts commits one
# deduplication node per sub-insert and partition. If some of them are duplicates, they are filtered out, and the part is written again.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./06394_scmt_async_insert.lib
. "$CUR_DIR"/06394_scmt_async_insert.lib

$CLICKHOUSE_CLIENT -q "
    DROP TABLE IF EXISTS async_dedup SYNC;
    CREATE TABLE async_dedup (k UInt64, v String) ENGINE = SharedCatalogMergeTree PARTITION BY k % 2 ORDER BY k SETTINGS disk = 'local_disk_2';
    SYSTEM STOP MERGES async_dedup"
uuid=$($CLICKHOUSE_CLIENT -q "SELECT uuid FROM system.tables WHERE database = currentDatabase() AND name = 'async_dedup'")
root="/clickhouse/scmt/tables/${uuid}"

function show()
{
    echo "$1: $($CLICKHOUSE_CLIENT -q "SELECT arrayStringConcat(arraySort(groupArray(k || v)), ' ') FROM async_dedup")"
    echo "    hashes in partitions 0, 1: $($CLICKHOUSE_CLIENT -q "SELECT numChildren FROM system.zookeeper WHERE path = '${root}/dedup' ORDER BY name" | xargs)," \
        "parts: $($CLICKHOUSE_CLIENT -q "SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'async_dedup' AND active")"
}

flush async_dedup "(0, 'a'), (1, 'a')" "(2, 'b')" "(3, 'c')"
show "three sub-inserts in two partitions"

flush async_dedup "(0, 'a'), (1, 'a')" "(2, 'b')" "(3, 'c')"
show "all of them again"

flush async_dedup "(4, 'd')" "(2, 'b')" "(0, 'a'), (1, 'a')" "(6, 'e'), (7, 'e')"
show "two new ones and two duplicates"

flush async_dedup "(8, 'f'), (9, 'f')" "(8, 'f'), (9, 'f')" "(1, 'g')"
show "the same sub-insert twice in one flush"

flush async_dedup "(0, 'a'), (3, 'h')"
show "new in one partition, but the hash is of the whole sub-insert"

$CLICKHOUSE_CLIENT "${sync_settings[@]}" -q "INSERT INTO async_dedup VALUES (4, 'd')"
$CLICKHOUSE_CLIENT "${sync_settings[@]}" -q "INSERT INTO async_dedup VALUES (10, 'i')"
flush async_dedup "(10, 'i')" "(12, 'j')"
show "synchronous and asynchronous inserts have the same hashes"

$CLICKHOUSE_CLIENT -q "ALTER TABLE async_dedup DROP PARTITION 0"
flush async_dedup "(2, 'b')" "(3, 'c')"
show "a dropped partition has no hashes"

echo "-- a materialized view is filtered as well"
$CLICKHOUSE_CLIENT -q "
    DROP TABLE IF EXISTS async_dedup_src SYNC;
    DROP TABLE IF EXISTS async_dedup_dst SYNC;
    DROP VIEW IF EXISTS async_dedup_mv SYNC;
    CREATE TABLE async_dedup_src (k UInt64, v String) ENGINE = SharedCatalogMergeTree ORDER BY k SETTINGS disk = 'local_disk_2';
    CREATE TABLE async_dedup_dst (v String, c UInt64) ENGINE = SharedCatalogMergeTree ORDER BY v SETTINGS disk = 'local_disk_2';
    CREATE MATERIALIZED VIEW async_dedup_mv TO async_dedup_dst AS SELECT v, count() AS c FROM async_dedup_src GROUP BY v"
async_settings+=(--deduplicate_blocks_in_dependent_materialized_views=1)
flush async_dedup_src "(1, 'x'), (2, 'x')" "(3, 'y')"
flush async_dedup_src "(4, 'z')" "(1, 'x'), (2, 'x')"
$CLICKHOUSE_CLIENT -q "
    SELECT 'source', arraySort(groupArray((k, v))) FROM async_dedup_src;
    SELECT 'view', arraySort(groupArray((v, c))) FROM (SELECT v, sum(c) AS c FROM async_dedup_dst GROUP BY v)"

echo "-- an insert-time merge leaves nothing of the sub-inserts that are not duplicates"
$CLICKHOUSE_CLIENT -q "
    DROP TABLE IF EXISTS async_dedup_collapsing SYNC;
    CREATE TABLE async_dedup_collapsing (k UInt64, sign Int8) ENGINE = SharedCatalogCollapsingMergeTree(sign) ORDER BY k SETTINGS disk = 'local_disk_2'"
async_settings+=(--optimize_on_insert=1)
flush async_dedup_collapsing "(1, 1)"
flush async_dedup_collapsing "(1, 1)" "(2, 1), (2, -1)"
$CLICKHOUSE_CLIENT -q "SELECT k, sign FROM async_dedup_collapsing"

echo "-- the events of the flushes, and the parts in the part log"
$CLICKHOUSE_CLIENT -q "SYSTEM FLUSH LOGS query_log, part_log"
$CLICKHOUSE_CLIENT -q "
    SELECT ProfileEvents['AsyncInsertRows'] AS rows, ProfileEvents['DuplicatedAsyncInserts'], ProfileEvents['SelfDuplicatedAsyncInserts']
    FROM system.query_log
    WHERE event_date >= yesterday() AND has(databases, currentDatabase()) AND has(tables, currentDatabase() || '.async_dedup')
        AND type = 'QueryFinish' AND query_kind = 'AsyncInsertFlush'
    ORDER BY event_time_microseconds;
    SELECT error = 0 ? 'committed' : errorCodeToName(error), rows, length(deduplication_block_ids)
    FROM system.part_log
    WHERE event_date >= yesterday() AND database = currentDatabase() AND table = 'async_dedup' AND event_type = 'NewPart'
    ORDER BY ALL"

echo "-- no attempt is left without an end"
$CLICKHOUSE_CLIENT -q "
    SYSTEM CHECK SCMT CATALOG async_dedup;
    DROP TABLE async_dedup; DROP TABLE async_dedup_mv; DROP TABLE async_dedup_src; DROP TABLE async_dedup_dst; DROP TABLE async_dedup_collapsing"
