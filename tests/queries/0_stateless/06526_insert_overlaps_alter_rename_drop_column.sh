#!/usr/bin/env bash
# Tags: no-ordinary-database
# no-ordinary-database: for `UNIQUE KEY`.

# An `INSERT` that started before a `RENAME COLUMN` or `DROP COLUMN` commits parts after it.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

FIFO="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.fifo"
rm -f "$FIFO" && mkfifo "$FIFO"
trap 'rm -f "$FIFO"' EXIT

# Runs the queries $2 when an `INSERT` into `t` has committed the row $1 and waits for the rows $3.
# The `INSERT` makes a part of each row. The other arguments are its settings.
function overlap()
{
    $CLICKHOUSE_CLIENT --async_insert 0 --input_format_parallel_parsing 0 --max_insert_block_size 1 \
        --min_insert_block_size_rows 1 --min_insert_block_size_bytes 0 -q "INSERT INTO t FORMAT TSV" "${@:4}" < "$FIFO" &
    local pid=$!
    # Not 3: `shell_config.sh` uses it for the trace (`clickhouse-test --trace`).
    exec 4> "$FIFO"
    echo -e "$1" >&4
    while clickhouse_test_time_left && [[ $($CLICKHOUSE_CLIENT -q "SELECT count() FROM t") == 0 ]]; do sleep 0.1; done

    $CLICKHOUSE_CLIENT --alter_sync 2 --mutations_sync 2 -q "$2"

    echo -e "$3" >&4
    exec 4>&-
    wait $pid
}

function check()
{
    $CLICKHOUSE_CLIENT --alter_sync 2 --mutations_sync 2 -q "
        SELECT '$1', * FROM t ORDER BY ALL;
        ALTER TABLE t UPDATE v = v + 1 WHERE 1;
        SELECT '$1, mutated', * FROM t ORDER BY ALL;
        DETACH TABLE t;
        ATTACH TABLE t;
        OPTIMIZE TABLE t FINAL;
        SELECT '$1, attached and merged', * FROM t ORDER BY ALL;
        DROP TABLE t SYNC;
    "
}

ENGINE="MergeTree"

# The second partition is created after the `ALTER`.
for min_bytes_for_wide_part in 0 1000000000
do
    SETTINGS="PARTITION BY p ORDER BY tuple() SETTINGS min_bytes_for_wide_part = $min_bytes_for_wide_part, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0"

    $CLICKHOUSE_CLIENT -q "CREATE TABLE t (p UInt8, a UInt64, v UInt64) ENGINE = $ENGINE $SETTINGS"
    overlap "1\t10\t0" "ALTER TABLE t RENAME COLUMN a TO e" "1\t11\t0\n2\t12\t0"
    check "rename"

    $CLICKHOUSE_CLIENT -q "CREATE TABLE t (p UInt8, a UInt64, v UInt64) ENGINE = $ENGINE $SETTINGS"
    overlap "1\t10\t0" "ALTER TABLE t DROP COLUMN a; ALTER TABLE t ADD COLUMN a UInt64 DEFAULT 7" "1\t11\t0\n2\t12\t0"
    check "drop and add"

    # The rename is a mutation of the parts that still have the dropped column.
    $CLICKHOUSE_CLIENT -q "CREATE TABLE t (p UInt8, a UInt64, v UInt64) ENGINE = $ENGINE $SETTINGS"
    overlap "1\t10\t0" "ALTER TABLE t DROP COLUMN a; ALTER TABLE t ADD COLUMN a UInt64 DEFAULT 7" "1\t11\t0\n2\t12\t0"
    $CLICKHOUSE_CLIENT --alter_sync 2 --mutations_sync 2 -q "ALTER TABLE t RENAME COLUMN a TO e"
    check "drop, add and rename"

    # The name of the renamed column is reused by a column that is dropped later.
    $CLICKHOUSE_CLIENT -q "CREATE TABLE t (p UInt8, a String, v UInt64) ENGINE = $ENGINE $SETTINGS"
    overlap "1\t10\t0" "
        ALTER TABLE t RENAME COLUMN a TO b;
        ALTER TABLE t ADD COLUMN a UInt8 DEFAULT 1;
        ALTER TABLE t DROP COLUMN a;
        ALTER TABLE t RENAME COLUMN b TO c;
        ALTER TABLE t ADD COLUMN a UInt8 DEFAULT 2;
        ALTER TABLE t MODIFY COLUMN c UInt32" "1\t11\t0\n2\t12\t0"
    check "chain"

    $CLICKHOUSE_CLIENT -q "CREATE TABLE t (p UInt8, n Nested(a UInt8, b String), v UInt64) ENGINE = $ENGINE $SETTINGS"
    overlap "1\t[1]\t['x']\t0" "
        ALTER TABLE t RENAME COLUMN n.a TO n.c;
        ALTER TABLE t DROP COLUMN n.b;
        ALTER TABLE t ADD COLUMN n.b Array(String)" "1\t[2]\t['y']\t0\n2\t[3,4]\t['z','z']\t0"
    check "nested"
done

# Another `INSERT` with the same token has inserted the second block meanwhile.
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE t (p UInt8, a UInt64, v UInt64) ENGINE = MergeTree PARTITION BY p ORDER BY tuple() SETTINGS non_replicated_deduplication_window = 100;
"
overlap "1\t10\t0" "
    ALTER TABLE t RENAME COLUMN a TO e;
    INSERT INTO t SELECT 1, number + 10, 0 FROM numbers(2)
    SETTINGS insert_deduplication_token = 'x', max_block_size = 1, max_threads = 1, max_insert_threads = 1, min_insert_block_size_rows = 1, min_insert_block_size_bytes = 0
" "1\t11\t0\n1\t12\t0" --insert_deduplication_token x
check "deduplication"

$CLICKHOUSE_CLIENT --allow_experimental_unique_key 1 -q "CREATE TABLE t (p UInt8, a UInt64, v UInt64) ENGINE = MergeTree ORDER BY p UNIQUE KEY p"
overlap "1\t10\t0" "ALTER TABLE t RENAME COLUMN a TO e" "1\t11\t0\n2\t12\t0"
$CLICKHOUSE_CLIENT -q "
    SELECT 'unique key', * FROM t ORDER BY ALL;
    OPTIMIZE TABLE t FINAL;
    SELECT 'unique key, merged', * FROM t ORDER BY ALL;
    DROP TABLE t SYNC;
"
