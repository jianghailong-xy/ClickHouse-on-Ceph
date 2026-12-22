#!/usr/bin/env bash
# Tags: no-ordinary-database, no-fasttest
# no-ordinary-database: `SharedCatalogMergeTree` requires a table UUID.
# no-fasttest: needs Keeper and `local_disk_2`.

# `RENAME COLUMN` waits for the pending mutations: executed with the new metadata, a mutation would write the part without the
# column, which has the old name in the part, and its data would be lost. An `ALTER` waits for a pending `RENAME COLUMN`: the
# new name could be used for another column, and the mutation would never succeed.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Starts an `ALTER` in the background and lets the mutations run once it is executed.
function alter_with_pending_mutation()
{
    local table=$1 query=$2 query_id="${CLICKHOUSE_DATABASE}_$1"
    $CLICKHOUSE_CLIENT --query_id "$query_id" --alter_sync 0 -q "$query" &
    while [ "$($CLICKHOUSE_CLIENT -q "SELECT count() FROM system.processes WHERE query_id = '$query_id'")" = 0 ] && kill -0 $! 2>/dev/null
    do
        sleep 0.1
    done
    $CLICKHOUSE_CLIENT -q "SYSTEM START MERGES $table"
    wait
}

function wait_for_mutations()
{
    for _ in {1..600}
    do
        [ "$($CLICKHOUSE_CLIENT -q "SELECT count() FROM system.mutations WHERE database = currentDatabase() AND table = '$1' AND NOT is_done")" = 0 ] && return
        sleep 0.1
    done
    $CLICKHOUSE_CLIENT -q "SELECT 'not done', command, latest_fail_reason FROM system.mutations WHERE database = currentDatabase() AND table = '$1' AND NOT is_done"
}

for table in t_update_rename t_rename_drop
do
    $CLICKHOUSE_CLIENT -q "
        DROP TABLE IF EXISTS $table SYNC;
        CREATE TABLE $table (id UInt64, a String, c UInt64) ENGINE = SharedCatalogMergeTree ORDER BY id SETTINGS disk = 'local_disk_2';
        INSERT INTO $table VALUES (1, 'hello', 10), (2, 'world', 20);
        SYSTEM STOP MERGES $table;"
done

echo '--- a rename after an update of another column'
$CLICKHOUSE_CLIENT --mutations_sync 0 -q "ALTER TABLE t_update_rename UPDATE c = c + 1 WHERE id = 1"
alter_with_pending_mutation t_update_rename "ALTER TABLE t_update_rename RENAME COLUMN a TO b"
wait_for_mutations t_update_rename
$CLICKHOUSE_CLIENT -q "SELECT id, b, c FROM t_update_rename ORDER BY id"

echo '--- the new name is used again after a rename'
$CLICKHOUSE_CLIENT --alter_sync 0 -q "ALTER TABLE t_rename_drop RENAME COLUMN a TO b"
alter_with_pending_mutation t_rename_drop "ALTER TABLE t_rename_drop DROP COLUMN b"
$CLICKHOUSE_CLIENT --alter_sync 0 -q "ALTER TABLE t_rename_drop ADD COLUMN b UInt64"
wait_for_mutations t_rename_drop
$CLICKHOUSE_CLIENT -q "SELECT id, b, c FROM t_rename_drop ORDER BY id"

$CLICKHOUSE_CLIENT -q "DROP TABLE t_update_rename SYNC; DROP TABLE t_rename_drop SYNC"
