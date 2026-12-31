#!/usr/bin/env bash
# Tags: zookeeper

# The metadata version of a part in `detached` may belong to another table, so it does not tell which `RENAME COLUMN` and
# `DROP COLUMN` of this table are applied to the part.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

function query()
{
    $CLICKHOUSE_CLIENT --alter_sync 2 --mutations_sync 2 -q "$1"
}

# $1 is the name of the table, $2 is its last column.
function create()
{
    query "CREATE TABLE $1 (p UInt8, k UInt8, v UInt8, $2) ENGINE = ReplicatedMergeTree('/clickhouse/tables/$CLICKHOUSE_DATABASE/$1', '1')
        PARTITION BY p ORDER BY k
        SETTINGS min_bytes_for_wide_part = $min_bytes_for_wide_part, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0"
}

# Moves the partition 1 of `src` to `dst`.
function attach()
{
    if [[ $how == fetch ]]
    then
        query "ALTER TABLE dst FETCH PARTITION 1 FROM '/clickhouse/tables/$CLICKHOUSE_DATABASE/src'"
    else
        query "ALTER TABLE src DETACH PARTITION 1"
        local from to
        from=$(query "SELECT data_paths[1] FROM system.tables WHERE database = currentDatabase() AND name = 'src'")detached
        to=$(query "SELECT data_paths[1] FROM system.tables WHERE database = currentDatabase() AND name = 'dst'")detached
        # Older servers do not write the table that the metadata version belongs to.
        [[ $how == copy_of_older_server ]] && for part in "${from:?}"/1_*
        do
            head -n 1 "$part/metadata_version.txt" > "$part/version" && mv "$part/version" "$part/metadata_version.txt"
        done
        cp -r "${from:?}"/1_* "$to/"
    fi
    query "ALTER TABLE dst ATTACH PARTITION 1"
}

# $1 is the name of the case, $2 is the column to read.
function check()
{
    local name="$how, wide part from $min_bytes_for_wide_part bytes, $1"
    query "
        SELECT '$name: attached', groupArray((k, $2)) FROM (SELECT k, $2 FROM dst WHERE p = 1 ORDER BY k);
        ALTER TABLE dst UPDATE v = v + 1 WHERE 1;
        SELECT '$name: mutated', groupArray((k, v, $2)) FROM (SELECT k, v, $2 FROM dst WHERE p = 1 ORDER BY k);
        OPTIMIZE TABLE dst PARTITION 1 FINAL;
        SELECT '$name: merged', groupArray((k, v, $2)) FROM (SELECT k, v, $2 FROM dst WHERE p = 1 ORDER BY k);
        DROP TABLE dst SYNC;
        DROP TABLE IF EXISTS src SYNC;"
}

for min_bytes_for_wide_part in 0 1000000000
do
    for how in fetch copy copy_of_older_server
    do
        # `dst` has the partition or gets it with the attached part.
        for partition in 0 1
        do
            create src "e UInt16"
            create dst "a UInt16"
            query "INSERT INTO src VALUES (1, 1, 0, 1001); INSERT INTO dst VALUES ($partition, 9, 0, 1009); ALTER TABLE dst RENAME COLUMN a TO e"
            attach
            check "renamed in dst, partition $partition" e

            create src "a UInt16"
            create dst "a UInt16"
            query "INSERT INTO src VALUES (1, 1, 0, 1001); INSERT INTO dst VALUES ($partition, 9, 0, 1009);
                ALTER TABLE dst DROP COLUMN a; ALTER TABLE dst ADD COLUMN a UInt16 DEFAULT 7"
            attach
            # For a part of an older server it is not known if its column is the one that was dropped, so the values are not returned
            # at first, but a mutation of a wide part must not remove them.
            check "dropped and added in dst, partition $partition" a
        done

        # The version is higher than the version of `dst`.
        create src "a UInt16"
        create dst "a UInt16"
        query "ALTER TABLE src ADD COLUMN x UInt8; ALTER TABLE src DROP COLUMN x; ALTER TABLE src ADD COLUMN x UInt8; ALTER TABLE src DROP COLUMN x;
            INSERT INTO src VALUES (1, 1, 0, 1001)"
        attach
        query "ALTER TABLE dst RENAME COLUMN a TO e"
        check "altered in src, then renamed in dst" e

        # The part has the first and the last name of the column that was renamed twice.
        create src "a UInt16, d UInt16"
        create dst "a UInt16"
        query "INSERT INTO src VALUES (1, 1, 0, 1001, 4001); INSERT INTO dst VALUES (1, 9, 0, 1009);
            ALTER TABLE dst RENAME COLUMN a TO c; ALTER TABLE dst ADD COLUMN a UInt16 DEFAULT 7; ALTER TABLE dst RENAME COLUMN c TO d"
        attach
        check "renamed twice in dst" "a, d"

        # The column with the name of the column of the part was renamed and dropped, and added again.
        create src "a UInt16"
        create dst "a UInt16"
        query "INSERT INTO src VALUES (1, 1, 0, 1001); INSERT INTO dst VALUES (1, 9, 0, 1009);
            ALTER TABLE dst RENAME COLUMN a TO c; ALTER TABLE dst ADD COLUMN a UInt16 DEFAULT 7; ALTER TABLE dst DROP COLUMN c"
        attach
        check "renamed, added and dropped in dst" a

        # A column that the part does not have was renamed to the name of the column of the part and back.
        create src "c UInt16"
        create dst "a UInt16"
        query "INSERT INTO src VALUES (1, 1, 0, 1001); INSERT INTO dst VALUES (1, 9, 0, 1009);
            ALTER TABLE dst RENAME COLUMN a TO c; ALTER TABLE dst RENAME COLUMN c TO a; ALTER TABLE dst ADD COLUMN c UInt16 DEFAULT 7"
        attach
        check "renamed there and back in dst" "a, c"
    done

    # A part of the same table.
    how=detach
    create dst "a UInt16"
    query "INSERT INTO dst VALUES (1, 1, 0, 1001); ALTER TABLE dst DETACH PARTITION 1; ALTER TABLE dst RENAME COLUMN a TO e; ALTER TABLE dst ATTACH PARTITION 1"
    check "renamed" e

    create dst "a UInt16"
    query "INSERT INTO dst VALUES (1, 1, 0, 1001); ALTER TABLE dst DETACH PARTITION 1;
        ALTER TABLE dst DROP COLUMN a; ALTER TABLE dst ADD COLUMN a UInt16 DEFAULT 7; ALTER TABLE dst ATTACH PARTITION 1"
    check "dropped and added" a

    # The second rename is about a newer column.
    create dst "a UInt16"
    query "INSERT INTO dst VALUES (1, 1, 0, 1001); ALTER TABLE dst DETACH PARTITION 1; ALTER TABLE dst RENAME COLUMN a TO c;
        ALTER TABLE dst ADD COLUMN a UInt16 DEFAULT 7; ALTER TABLE dst RENAME COLUMN a TO d; ALTER TABLE dst DROP COLUMN d; ALTER TABLE dst ATTACH PARTITION 1"
    check "renamed, added and renamed" c
done
