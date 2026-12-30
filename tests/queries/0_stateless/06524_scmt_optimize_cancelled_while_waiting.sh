#!/usr/bin/env bash
# Tags: no-ordinary-database, no-fasttest, no-parallel
# no-ordinary-database: `SharedCatalogMergeTree` requires a table UUID.
# no-fasttest: needs Keeper.
# no-parallel: arms a server-global failpoint that pauses the next merge of this engine.
#
# `OPTIMIZE ... FINAL` that waits for another merge of the partition ends when it is cancelled, and not only when that merge ends
# (`05816_optimize_final_cancelled_stops_partition_merges` has the merges of several partitions).

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

out="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.out"
failpoint=scmt_merge_after_claim

function cleanup()
{
    $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT ${failpoint}" 2>/dev/null ||:
    wait
    rm -f "$out"
}
trap cleanup EXIT

function q()
{
    $CLICKHOUSE_CLIENT --async_insert=0 --deduplicate_insert=disable --insert_keeper_fault_injection_probability=0 --scmt_keeper_fault_injection_probability=0 -q "$1"
}

# Background merges take no part of this size, so only `OPTIMIZE` merges.
q "
    DROP TABLE IF EXISTS waiting SYNC;
    CREATE TABLE waiting (id UInt64) ENGINE = SharedCatalogMergeTree ORDER BY id
    SETTINGS disk = 'local_disk_2', merges_executor = 'local', max_bytes_to_merge_at_max_space_in_pool = 1;
    INSERT INTO waiting VALUES (1);
    INSERT INTO waiting VALUES (2);
    SYSTEM ENABLE FAILPOINT ${failpoint}"
q "OPTIMIZE TABLE waiting FINAL" &
holder=$!
timeout 60 $CLICKHOUSE_CLIENT -q "SYSTEM WAIT FAILPOINT ${failpoint} PAUSE" || echo "the first OPTIMIZE did not pause"

query_id="${CLICKHOUSE_TEST_UNIQUE_NAME}_$RANDOM"
$CLICKHOUSE_CLIENT --query_id "$query_id" -q "OPTIMIZE TABLE waiting FINAL" > "$out" 2>&1 &
waiting=$!
for _ in {1..600}; do
    [ "$(q "
        SYSTEM FLUSH LOGS text_log;
        SELECT count() > 0 FROM system.text_log
        WHERE event_date >= yesterday() AND event_time >= now() - 600 AND query_id = '$query_id' AND message LIKE 'Waiting for the merges of partition%'")" = 1 ] && break
    sleep 0.1
done

q "KILL QUERY WHERE query_id = '$query_id' ASYNC FORMAT Null"
for _ in {1..300}; do
    kill -0 $waiting 2>/dev/null || break
    sleep 0.1
done
kill -0 $waiting 2>/dev/null && echo "the cancelled OPTIMIZE still waits"
q "SELECT 'merges that still run', count() FROM system.merges WHERE database = currentDatabase()"

q "SYSTEM DISABLE FAILPOINT ${failpoint}"
wait $waiting
grep -o -m1 'QUERY_WAS_CANCELLED' "$out" || cat "$out"
wait $holder
q "SELECT 'parts', count() FROM system.parts WHERE database = currentDatabase() AND table = 'waiting' AND active"
q "DROP TABLE waiting SYNC"
