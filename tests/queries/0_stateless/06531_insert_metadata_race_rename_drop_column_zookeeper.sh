#!/usr/bin/env bash
# Tags: zookeeper, no-parallel, no-fasttest
# no-parallel: pauses every `INSERT` without a list of columns on a server-wide failpoint.
# no-fasttest: tests that run alone are kept out of the fast test.

# A `RENAME COLUMN` or `DROP COLUMN` is published after an `INSERT` has made the header of its data and before it makes the sinks.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

FP=insert_pause_before_building_sinks
trap '$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT $FP" 2>/dev/null' EXIT

# By default, a query reads the metadata of a table once, but the flush of asynchronous inserts does not.
function insert()
{
    case $1 in
        select) $CLICKHOUSE_CLIENT --async_insert 0 --enable_shared_storage_snapshot_in_query 0 -q "INSERT INTO t SELECT 1, 1000" ;;
        data) $CLICKHOUSE_CLIENT --async_insert 0 --enable_shared_storage_snapshot_in_query 0 -q "INSERT INTO t FORMAT TSV" <<< $'1\t1000' ;;
        async) $CLICKHOUSE_CLIENT -q "SYSTEM FLUSH ASYNC INSERT QUEUE t" ;;
    esac
}

for engine in "MergeTree" "ReplicatedMergeTree('/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/t', '1')"
do
    for kind in select data async
    do
        for alter in "RENAME COLUMN a TO e" "DROP COLUMN a, ADD COLUMN a UInt64 DEFAULT 7"
        do
            $CLICKHOUSE_CLIENT -q "
                DROP TABLE IF EXISTS t SYNC;
                CREATE TABLE t (k UInt64, a UInt64) ENGINE = $engine ORDER BY k;
            "
            # The data waits in the queue until the flush below.
            [ $kind = async ] && ${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&async_insert=1&wait_for_async_insert=0&async_insert_use_adaptive_busy_timeout=0&async_insert_busy_timeout_max_ms=600000" \
                --data-binary $'INSERT INTO t FORMAT TSV 1\t1000'

            $CLICKHOUSE_CLIENT -q "SYSTEM ENABLE FAILPOINT $FP"
            insert $kind &
            pid=$!
            $CLICKHOUSE_CLIENT -q "SYSTEM WAIT FAILPOINT $FP PAUSE"
            $CLICKHOUSE_CLIENT --alter_sync 2 --mutations_sync 2 -q "ALTER TABLE t ${alter/, /; ALTER TABLE t }"
            $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT $FP"
            wait $pid

            $CLICKHOUSE_CLIENT --mutations_sync 2 -q "
                SELECT '${engine%%(*}', '$kind', '${alter%% *}', * FROM t;
                ALTER TABLE t DELETE WHERE k = 0;
                SELECT 'mutated' AS step, * FROM t FORMAT TSVWithNames;
                DROP TABLE t SYNC;
            "
        done
    done
done
