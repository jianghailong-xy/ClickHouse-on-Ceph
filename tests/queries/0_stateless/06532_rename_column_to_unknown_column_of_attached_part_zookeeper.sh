#!/usr/bin/env bash
# Tags: zookeeper

# An attached part stores a column that the table does not have, and another column is renamed to its name.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# $1 is the name of the table, the rest are its columns.
function create()
{
    local engine=$engine_name
    [[ $engine == Replicated* ]] && engine+="('/clickhouse/tables/$CLICKHOUSE_DATABASE/$1', '1')"
    $CLICKHOUSE_CLIENT -q "CREATE TABLE $1 (${*:2}) ENGINE = $engine ORDER BY k
        SETTINGS min_bytes_for_wide_part = $min_bytes_for_wide_part, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0"
}

function detached_path()
{
    $CLICKHOUSE_CLIENT -q "SELECT data_paths[1] || 'detached' FROM system.tables WHERE database = currentDatabase() AND name = '$1'"
}

for engine_name in MergeTree ReplicatedMergeTree
do
    for min_bytes_for_wide_part in 0 1000000000
    do
        for case in never_had dropped renamed_and_dropped
        do
            other=c
            [[ $case == renamed_and_dropped ]] && other=b
            create src "k UInt8, a UInt16, $other UInt16"
            if [[ $case == never_had ]]
            then
                create dst "k UInt8, a UInt16"
            else
                create dst "k UInt8, a UInt16, $other UInt16"
                [[ $case == renamed_and_dropped ]] && $CLICKHOUSE_CLIENT --alter_sync 2 --mutations_sync 2 -q "ALTER TABLE dst RENAME COLUMN b TO c"
                $CLICKHOUSE_CLIENT --alter_sync 2 --mutations_sync 2 -q "ALTER TABLE dst DROP COLUMN c"
            fi

            $CLICKHOUSE_CLIENT -q "INSERT INTO src VALUES (1, 1000, 3000); ALTER TABLE src DETACH PARTITION ID 'all'"
            from=$(detached_path src)
            cp -r "${from:?}"/all_* "$(detached_path dst)/"
            $CLICKHOUSE_CLIENT --alter_sync 2 --mutations_sync 2 -q "
                ALTER TABLE dst ATTACH PARTITION ID 'all';
                SYSTEM STOP MERGES dst;
                ALTER TABLE dst RENAME COLUMN a TO c SETTINGS alter_sync = 0, mutations_sync = 0;
            "
            # The metadata of a replicated table is changed in the background.
            while clickhouse_test_time_left && [[ $($CLICKHOUSE_CLIENT -q "SELECT count() FROM system.columns WHERE database = currentDatabase() AND table = 'dst' AND name = 'c'") == 0 ]]; do sleep 0.1; done

            name="$engine_name, wide part from $min_bytes_for_wide_part bytes, $case"
            $CLICKHOUSE_CLIENT --alter_sync 2 --mutations_sync 2 -q "
                SELECT '$name: on the fly', * FROM dst;
                SYSTEM START MERGES dst;
                ALTER TABLE dst DELETE WHERE k = 0;
                SELECT '$name: mutated', * FROM dst;
                SELECT DISTINCT is_done FROM system.mutations WHERE database = currentDatabase() AND table = 'dst';
                SELECT groupArray(column) FROM (SELECT column FROM system.parts_columns WHERE database = currentDatabase() AND table = 'dst' AND active AND NOT startsWith(column, '_') ORDER BY column);
                OPTIMIZE TABLE dst FINAL;
                SELECT '$name: merged', * FROM dst;
                DROP TABLE src SYNC;
                DROP TABLE dst SYNC;
            "
        done
    done
done
