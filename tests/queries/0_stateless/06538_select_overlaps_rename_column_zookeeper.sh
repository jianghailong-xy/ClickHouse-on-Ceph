#!/usr/bin/env bash
# Tags: zookeeper

# A query takes the metadata of the table, then a column is renamed, then the query takes the mutations and the parts.
# It has to read the column under the old name. The same in a merge loses the values, see `04238_alter_rename_column_merge_race`.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

function check()
{
    local table=$1 engine=$2 min_bytes_for_wide_part=$3
    local query_id="$CLICKHOUSE_DATABASE-$table"

    $CLICKHOUSE_CLIENT -q "
        CREATE TABLE $table (k UInt8, a UInt64) ENGINE = $engine ORDER BY k
        SETTINGS min_bytes_for_wide_part = $min_bytes_for_wide_part, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0;
        INSERT INTO $table VALUES (1, 1000);
        SYSTEM STOP MERGES $table;
    "
    $CLICKHOUSE_CLIENT --query_id "$query_id" --merge_tree_storage_snapshot_sleep_ms 5000 -q "SELECT '$table: during', a FROM $table" &
    local query_pid=$!
    # The query takes the metadata right after it starts, and then sleeps.
    while kill -0 $query_pid 2>/dev/null && clickhouse_test_time_left && [[ $($CLICKHOUSE_CLIENT -q "SELECT count() FROM system.processes WHERE query_id = '$query_id' AND elapsed > 1") == 0 ]]; do sleep 0.1; done
    $CLICKHOUSE_CLIENT --alter_sync 0 --mutations_sync 0 -q "ALTER TABLE $table RENAME COLUMN a TO b"
    wait $query_pid

    while clickhouse_test_time_left && [[ $($CLICKHOUSE_CLIENT -q "SELECT count() FROM system.columns WHERE database = currentDatabase() AND table = '$table' AND name = 'b'") == 0 ]]; do sleep 0.1; done
    $CLICKHOUSE_CLIENT -q "SELECT '$table: after', b FROM $table; DROP TABLE $table SYNC"
}

for type in wide compact
do
    [[ $type == wide ]] && bytes=0 || bytes=1000000000
    check "mt_$type" "MergeTree" $bytes &
    check "rmt_$type" "ReplicatedMergeTree('/clickhouse/tables/$CLICKHOUSE_DATABASE/rmt_$type', '1')" $bytes &
done | LC_ALL=C sort
