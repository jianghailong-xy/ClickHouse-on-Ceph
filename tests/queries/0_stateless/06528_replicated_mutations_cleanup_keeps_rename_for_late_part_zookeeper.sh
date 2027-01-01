#!/usr/bin/env bash
# Tags: zookeeper

# The entry of a finished `RENAME COLUMN` is not removed while there is a part it has to be applied to on the fly.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

FIFO="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.fifo"
rm -f "$FIFO" && mkfifo "$FIFO"
trap 'rm -f "$FIFO"' EXIT

# Runs the queries $2 when an `INSERT` into `t` has committed the row $1 and waits for the rows $3.
# With $4, also waits until only the mutations with commands like $4 are left.
# The `INSERT` makes a part of each row.
function overlap()
{
    $CLICKHOUSE_CLIENT --async_insert 0 --input_format_parallel_parsing 0 --max_insert_block_size 1 \
        --min_insert_block_size_rows 1 --min_insert_block_size_bytes 0 -q "INSERT INTO t FORMAT TSV" < "$FIFO" &
    local pid=$!
    # Not 3: `shell_config.sh` uses it for the trace (`clickhouse-test --trace`).
    exec 4> "$FIFO"
    echo -e "$1" >&4
    while clickhouse_test_time_left && [[ $($CLICKHOUSE_CLIENT -q "SELECT count() FROM t") == 0 ]]; do sleep 0.1; done

    $CLICKHOUSE_CLIENT --alter_sync 2 --mutations_sync 2 -q "$2"
    [[ -n "$4" ]] && wait_for_cleanup "$4"

    echo -e "$3" >&4
    exec 4>&-
    wait $pid
}

CREATE="
    CREATE TABLE t (p UInt8, a UInt64, v UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t', '1') PARTITION BY p ORDER BY tuple()
    SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, finished_mutations_to_keep = 0, cleanup_delay_period = 1, max_cleanup_delay_period = 1,
        cleanup_delay_period_random_add = 0, cleanup_thread_preferred_points_per_iteration = 0"

# Waits until only the mutations with commands like $1 are left.
function wait_for_cleanup()
{
    while clickhouse_test_time_left
    do
        [[ $($CLICKHOUSE_CLIENT -q "SELECT count() FROM system.mutations WHERE database = currentDatabase() AND table = 't' AND command NOT LIKE '$1'") == 0 ]] && return
        sleep 0.2
    done
}

# The cleanup starts after the `INSERT`, otherwise it can remove the first entry while there is no part that needs it.
$CLICKHOUSE_CLIENT -q "${CREATE/_to_keep = 0/_to_keep = 100}"
overlap "1\t10\t0" "ALTER TABLE t RENAME COLUMN a TO b; ALTER TABLE t RENAME COLUMN b TO c" "1\t11\t0\n2\t12\t0"
$CLICKHOUSE_CLIENT -q "ALTER TABLE t MODIFY SETTING finished_mutations_to_keep = 0"
# It changes no rows, so the parts keep their columns.
$CLICKHOUSE_CLIENT --mutations_sync 2 -q "ALTER TABLE t DELETE WHERE v = 100"
wait_for_cleanup '%RENAME COLUMN%'
$CLICKHOUSE_CLIENT -q "
    SELECT * FROM t ORDER BY ALL;
    SELECT command FROM system.mutations WHERE database = currentDatabase() AND table = 't' ORDER BY mutation_id;
"

# The entries are removed when the parts are rewritten.
$CLICKHOUSE_CLIENT --mutations_sync 2 -q "ALTER TABLE t UPDATE v = 1 WHERE 1"
wait_for_cleanup 'nothing'
$CLICKHOUSE_CLIENT -q "
    SELECT * FROM t ORDER BY ALL;
    SELECT count() FROM system.mutations WHERE database = currentDatabase() AND table = 't';
    DROP TABLE t SYNC;
"

# The entry was removed before the `INSERT` commits its second part.
$CLICKHOUSE_CLIENT -q "$CREATE"
overlap "1\t10\t0" "ALTER TABLE t RENAME COLUMN a TO b" "2\t12\t0" "nothing" 2>&1 | grep -o -m1 "ABORTED"
$CLICKHOUSE_CLIENT -q "SELECT * FROM t ORDER BY ALL; DROP TABLE t SYNC"

# A replica that does not know the late part yet does not remove the entry either.
$CLICKHOUSE_CLIENT -q "
    ${CREATE/_to_keep = 0/_to_keep = 100};
    CREATE TABLE lagging (p UInt8, a UInt64, v UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t', '2') PARTITION BY p ORDER BY tuple()
    SETTINGS finished_mutations_to_keep = 100, cleanup_delay_period = 1, max_cleanup_delay_period = 1,
        cleanup_delay_period_random_add = 0, cleanup_thread_preferred_points_per_iteration = 0;
"
overlap "1\t10\t0" "
    ALTER TABLE t RENAME COLUMN a TO b;
    SYSTEM SYNC REPLICA lagging;
    SYSTEM STOP PULLING REPLICATION LOG lagging;
" "2\t12\t0"
$CLICKHOUSE_CLIENT -q "ALTER TABLE lagging MODIFY SETTING finished_mutations_to_keep = 0"
# Several rounds of the cleanup. Nothing shows that it has run, because it must not remove anything.
sleep 3
$CLICKHOUSE_CLIENT -q "
    SYSTEM START PULLING REPLICATION LOG lagging;
    SYSTEM SYNC REPLICA lagging;
    SELECT * FROM t ORDER BY ALL;
    SELECT * FROM lagging ORDER BY ALL;
    DROP TABLE t SYNC;
    DROP TABLE lagging SYNC;
"
