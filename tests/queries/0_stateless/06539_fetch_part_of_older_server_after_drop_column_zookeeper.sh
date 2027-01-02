#!/usr/bin/env bash
# Tags: zookeeper

# FETCH PARTITION / PART from a table whose parts have no table id in `metadata_version.txt`
# (written by an older server) records the source table id from Keeper, so attaching into
# a table that had DROP COLUMN and ADD COLUMN of the same name returns the part's values
# at once, after a mutation, and after OPTIMIZE FINAL, for both wide and compact parts.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

function query()
{
    $CLICKHOUSE_CLIENT --alter_sync 2 --mutations_sync 2 -q "$1"
}

function create()
{
    query "CREATE TABLE $1 (p UInt8, k UInt8, v UInt8, a UInt16) ENGINE = ReplicatedMergeTree('/clickhouse/tables/$CLICKHOUSE_DATABASE/$1', '1')
        PARTITION BY p ORDER BY k
        SETTINGS min_bytes_for_wide_part = $min_bytes_for_wide_part, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0"
}

function strip_table_id_from_src()
{
    query "ALTER TABLE src DETACH PARTITION 1"
    local detached
    detached=$(query "SELECT data_paths[1] FROM system.tables WHERE database = currentDatabase() AND name = 'src'")detached
    for part in "${detached:?}"/1_*
    do
        head -n 1 "$part/metadata_version.txt" > "$part/version" && mv "$part/version" "$part/metadata_version.txt"
    done
    query "ALTER TABLE src ATTACH PARTITION 1"
}

function check()
{
    local name="$how, wide part from $min_bytes_for_wide_part bytes"
    query "
        SELECT '$name: attached', groupArray((k, a)) FROM (SELECT k, a FROM dst WHERE p = 1 ORDER BY k);
        ALTER TABLE dst UPDATE v = v + 1 WHERE 1;
        SELECT '$name: mutated', groupArray((k, v, a)) FROM (SELECT k, v, a FROM dst WHERE p = 1 ORDER BY k);
        OPTIMIZE TABLE dst PARTITION 1 FINAL;
        SELECT '$name: merged', groupArray((k, v, a)) FROM (SELECT k, v, a FROM dst WHERE p = 1 ORDER BY k);
        DROP TABLE dst SYNC;
        DROP TABLE src SYNC;"
}

for min_bytes_for_wide_part in 0 1000000000
do
    for how in fetch_partition fetch_part
    do
        create src
        create dst
        query "INSERT INTO src VALUES (1, 1, 0, 1001)"
        strip_table_id_from_src

        query "INSERT INTO dst VALUES (1, 9, 0, 1009);
            ALTER TABLE dst DROP COLUMN a;
            ALTER TABLE dst ADD COLUMN a UInt16 DEFAULT 7"

        if [[ $how == fetch_partition ]]
        then
            query "ALTER TABLE dst FETCH PARTITION 1 FROM '/clickhouse/tables/$CLICKHOUSE_DATABASE/src'"
        else
            part_name=$(query "SELECT name FROM system.parts WHERE database = currentDatabase() AND table = 'src' AND active")
            query "ALTER TABLE dst FETCH PART '$part_name' FROM '/clickhouse/tables/$CLICKHOUSE_DATABASE/src'"
        fi

        query "ALTER TABLE dst ATTACH PARTITION 1"
        check
    done
done
