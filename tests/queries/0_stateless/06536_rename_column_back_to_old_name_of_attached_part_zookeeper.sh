#!/usr/bin/env bash
# Tags: zookeeper

# A column of an attached part is renamed back to the name it has in the part,
# after another column was renamed away from the name it had in between.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# $1 is the name of the table, $2 are the renames before the part is attached, $3 is the rename after it,
# $4 are the names of the columns that the part stores as `a`, `b` and `c`.
function check()
{
    local table=$1 renames=$2 last_rename=$3 columns=$4
    local name="$table: $renames, then $last_rename"

    $CLICKHOUSE_CLIENT --alter_sync 2 --mutations_sync 2 -q "
        CREATE TABLE $table (id UInt8, a UInt64, b UInt64, c UInt64)
        ENGINE = ReplicatedMergeTree('/clickhouse/tables/$CLICKHOUSE_DATABASE/$table', '1') ORDER BY id
        SETTINGS min_bytes_for_wide_part = $min_bytes_for_wide_part, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0;
        INSERT INTO $table VALUES (1, 1000, 2000, 3000);
        ALTER TABLE $table DETACH PARTITION ID 'all';
        $(for rename in $renames; do echo "ALTER TABLE $table RENAME COLUMN ${rename%:*} TO ${rename#*:};"; done)
        ALTER TABLE $table ATTACH PARTITION ID 'all';
        SYSTEM STOP MERGES $table;
        ALTER TABLE $table RENAME COLUMN ${last_rename%:*} TO ${last_rename#*:} SETTINGS alter_sync = 0, mutations_sync = 0;
    "
    # The metadata of a replicated table is changed in the background.
    while clickhouse_test_time_left && [[ $($CLICKHOUSE_CLIENT -q "SELECT count() FROM system.columns WHERE database = currentDatabase() AND table = '$table' AND name = '${last_rename#*:}'") == 0 ]]; do sleep 0.1; done

    $CLICKHOUSE_CLIENT -q "
        SELECT '$name: on the fly', $columns FROM $table;
        SYSTEM START MERGES $table;
    "
    # Not `mutations_sync`, because it waits forever for a mutation that fails again and again.
    local unfinished
    for _ in {1..300}
    do
        unfinished=$($CLICKHOUSE_CLIENT -q "SELECT count() FROM system.mutations WHERE database = currentDatabase() AND table = '$table' AND NOT is_done")
        [[ $unfinished == 0 ]] && break
        sleep 0.1
    done
    echo "$name: unfinished mutations	$unfinished"
    # `OPTIMIZE` would wait for it too.
    [[ $unfinished != 0 ]] && $CLICKHOUSE_CLIENT -q "KILL MUTATION WHERE database = currentDatabase() AND table = '$table' FORMAT Null"

    $CLICKHOUSE_CLIENT -q "
        SELECT '$name: columns of the part', arraySort(groupArray(column)) FROM system.parts_columns
            WHERE database = currentDatabase() AND table = '$table' AND active AND NOT startsWith(column, '_');
        SELECT '$name: mutated', $columns FROM $table;
        OPTIMIZE TABLE $table FINAL;
        SELECT '$name: merged', $columns FROM $table;
        DROP TABLE $table SYNC;
    "
}

for min_bytes_for_wide_part in 0 1000000000
do
    [[ $min_bytes_for_wide_part == 0 ]] && type=wide || type=compact
    check "${type}_back" "b:d a:b" "b:a" "a, d, c" &
    check "${type}_rotated" "b:d a:b c:a" "b:c" "c, d, a" &
done | LC_ALL=C sort
