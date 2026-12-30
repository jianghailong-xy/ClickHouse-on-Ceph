#!/usr/bin/env bash
# Tags: no-ordinary-database, no-fasttest, no-parallel
# no-ordinary-database: `SharedCatalogMergeTree` requires a table UUID.
# no-fasttest: needs Keeper.
# no-parallel: arms server-global failpoints that pause every `OPTIMIZE` and every merge of this engine.
#
# The columns or the projections of a table change while `OPTIMIZE ... DEDUPLICATE` runs. The query resolved its columns and checked the
# projections before the change, so it must not merge after it: with the old columns it removes rows that differ in a new one, and
# in the mode `ignore` a new projection keeps the rows that were removed (as `06252` for `MergeTree`; design section 9.2).

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

out="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.out"
# The columns of `DEDUPLICATE BY` are resolved, and the table did not start yet.
before_table=optimize_query_pause_before_storage_call
# The table read its metadata, and did not take the state that it assigns the merge from yet.
before_state=scmt_optimize_pause_before_state
after_claim=scmt_merge_after_claim

function cleanup()
{
    for failpoint in $before_table $before_state $after_claim; do
        $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT ${failpoint}" 2>/dev/null ||:
    done
    wait
    rm -f "$out"
}
trap cleanup EXIT

# Single-part inserts that are not deduplicated, and no random Keeper faults, which would fail an `OPTIMIZE` for another reason.
SETTINGS=(--async_insert=0 --deduplicate_insert=disable --max_insert_threads=1 --optimize_on_insert=0 --enable_parallel_replicas=0
    --insert_keeper_fault_injection_probability=0 --scmt_keeper_fault_injection_probability=0)

function q()
{
    $CLICKHOUSE_CLIENT "${SETTINGS[@]}" -q "$1"
}

# Background merges take no part of this size, so only `OPTIMIZE` merges.
function create_table()
{
    q "
        DROP TABLE IF EXISTS $1 SYNC;
        CREATE TABLE $1 (id UInt64, d String) ENGINE = SharedCatalogMergeTree ORDER BY id
        SETTINGS disk = 'local_disk_2', merges_executor = 'local', max_bytes_to_merge_at_max_space_in_pool = 1 $2"
}

# `optimize_meets <failpoint> <table> <arguments> <settings> <statement> ...`: runs `OPTIMIZE`, executes the statements while it is
# paused at the failpoint, and prints how it ended.
function optimize_meets()
{
    local failpoint=$1 table=$2 arguments=$3 settings=$4 statement
    shift 4
    q "SYSTEM ENABLE FAILPOINT ${failpoint}"
    q "OPTIMIZE TABLE ${table} FINAL ${arguments} SETTINGS optimize_throw_if_noop = 1, ${settings}" > "$out" 2>&1 &
    local optimize=$!
    timeout 60 $CLICKHOUSE_CLIENT -q "SYSTEM WAIT FAILPOINT ${failpoint} PAUSE" || echo "OPTIMIZE did not pause"
    for statement in "$@"; do q "$statement"; done
    q "SYSTEM DISABLE FAILPOINT ${failpoint}"
    wait $optimize && echo "OPTIMIZE merged"
    grep -o -m1 'The table columns or projections changed.*(CANNOT_ASSIGN_OPTIMIZE)\|SUPPORT_IS_DISABLED' "$out" || cat "$out"
}

for snapshot in 0 1; do
    echo "-- a column is added after the resolution of the columns, enable_shared_storage_snapshot_in_query = ${snapshot}"
    create_table dedup_column
    q "INSERT INTO dedup_column VALUES (1, 'a')"
    optimize_meets $before_table dedup_column "DEDUPLICATE BY *" "enable_shared_storage_snapshot_in_query = ${snapshot}" \
        "ALTER TABLE dedup_column ADD COLUMN x UInt64" "INSERT INTO dedup_column VALUES (1, 'a', 42)"
    q "SELECT * FROM dedup_column ORDER BY ALL"
done

echo "-- a column is added after the table read its metadata"
create_table dedup_state
q "INSERT INTO dedup_state VALUES (1, 'a')"
optimize_meets $before_state dedup_state "DEDUPLICATE BY *" "enable_shared_storage_snapshot_in_query = 1" \
    "ALTER TABLE dedup_state ADD COLUMN x UInt64" "INSERT INTO dedup_state VALUES (1, 'a', 42)"
q "SELECT * FROM dedup_state ORDER BY ALL"
# The merge was not left in the queue, where the background would execute it with the old columns.
q "SELECT count() FROM system.merge_assignments WHERE database = currentDatabase() AND table = 'dedup_state'"

echo "-- a column is added while the query waits for another merge"
create_table dedup_wait
q "INSERT INTO dedup_wait VALUES (1, 'a')"
q "INSERT INTO dedup_wait VALUES (2, 'b')"
q "SYSTEM ENABLE FAILPOINT ${after_claim}"
q "OPTIMIZE TABLE dedup_wait FINAL" > /dev/null 2>&1 &
holder=$!
timeout 60 $CLICKHOUSE_CLIENT -q "SYSTEM WAIT FAILPOINT ${after_claim} PAUSE" || echo "the first OPTIMIZE did not pause"
query_id="${CLICKHOUSE_TEST_UNIQUE_NAME}_wait_$RANDOM"
$CLICKHOUSE_CLIENT "${SETTINGS[@]}" --query_id "$query_id" --optimize_throw_if_noop=1 -q "OPTIMIZE TABLE dedup_wait FINAL DEDUPLICATE BY *" > "$out" 2>&1 &
waiting=$!
for _ in {1..600}; do
    [ "$(q "
        SYSTEM FLUSH LOGS text_log;
        SELECT count() > 0 FROM system.text_log
        WHERE event_date >= yesterday() AND event_time >= now() - 600 AND query_id = '$query_id' AND message LIKE 'Waiting for the merges of partition%'")" = 1 ] && break
    sleep 0.1
done
q "ALTER TABLE dedup_wait ADD COLUMN x UInt64"
q "INSERT INTO dedup_wait VALUES (1, 'a', 42)"
q "SYSTEM DISABLE FAILPOINT ${after_claim}"
wait $holder
wait $waiting && echo "OPTIMIZE merged"
grep -o -m1 'The table columns or projections changed.*(CANNOT_ASSIGN_OPTIMIZE)' "$out" || cat "$out"
q "SELECT * FROM dedup_wait ORDER BY ALL"

echo "-- a projection is added: the table and the projection have the same rows"
create_table dedup_projection ", deduplicate_merge_projection_mode = 'ignore'"
optimize_meets $before_table dedup_projection "DEDUPLICATE" "enable_shared_storage_snapshot_in_query = 1" \
    "ALTER TABLE dedup_projection ADD PROJECTION agg (SELECT id, count() GROUP BY id)" \
    "INSERT INTO dedup_projection VALUES (1, 'a')" "INSERT INTO dedup_projection VALUES (1, 'a')"
q "SELECT id, count() FROM dedup_projection GROUP BY id SETTINGS optimize_use_projections = 0"
q "SELECT id, count() FROM dedup_projection GROUP BY id SETTINGS optimize_use_projections = 1, force_optimize_projection = 1"

echo "-- the mode of the projections becomes one that does not allow it"
create_table dedup_mode ", deduplicate_merge_projection_mode = 'rebuild'"
q "ALTER TABLE dedup_mode ADD PROJECTION agg (SELECT id, count() GROUP BY id)"
q "INSERT INTO dedup_mode VALUES (1, 'a')"
q "INSERT INTO dedup_mode VALUES (1, 'a')"
optimize_meets $before_state dedup_mode "DEDUPLICATE" "enable_shared_storage_snapshot_in_query = 1" \
    "ALTER TABLE dedup_mode MODIFY SETTING deduplicate_merge_projection_mode = 'ignore'"
q "SELECT id, count() FROM dedup_mode GROUP BY id SETTINGS optimize_use_projections = 0"
q "SELECT id, count() FROM dedup_mode GROUP BY id SETTINGS optimize_use_projections = 1, force_optimize_projection = 1"

echo "-- nothing changes, or only a comment"
create_table dedup_same
q "INSERT INTO dedup_same VALUES (1, 'a')"
optimize_meets $before_table dedup_same "DEDUPLICATE BY *" "enable_shared_storage_snapshot_in_query = 1" \
    "INSERT INTO dedup_same VALUES (1, 'a')" "ALTER TABLE dedup_same MODIFY COMMENT 'c'"
q "SELECT * FROM dedup_same ORDER BY ALL"

q "DROP TABLE dedup_column SYNC; DROP TABLE dedup_state SYNC; DROP TABLE dedup_wait SYNC; DROP TABLE dedup_projection SYNC; DROP TABLE dedup_mode SYNC; DROP TABLE dedup_same SYNC"
