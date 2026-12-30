#!/usr/bin/env bash
# Tags: no-ordinary-database, no-fasttest
# no-ordinary-database: `SharedCatalogMergeTree` requires a table UUID.
# no-fasttest: needs Keeper.
#
# A mutation whose part is removed stops inside a long step, here the build of a set that takes minutes, and not only before its next
# step (design section 8.3). `05355_mutation_in_set_build_and_wait_observe_cancellation` has `KILL MUTATION` and `REPLACE PARTITION`.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

tables=(drop_partition drop_part drop_all)
statements=("DROP PARTITION ID 'all'" "" "DROP PARTITION ALL")

function q()
{
    $CLICKHOUSE_CLIENT --async_insert=0 --alter_update_mode=heavy --insert_keeper_fault_injection_probability=0 --scmt_keeper_fault_injection_probability=0 -q "$1"
}

# 10 million rows with a sleep of one second for each block. Every row is filtered out, so the set gets no block either.
subquery="SELECT a.number FROM numbers(2000) AS a, numbers(5000) AS b WHERE a.number + b.number + sleep(1) = 1000000"
for table in "${tables[@]}"; do
    q "
        DROP TABLE IF EXISTS $table SYNC;
        CREATE TABLE $table (id UInt64, v UInt8) ENGINE = SharedCatalogMergeTree ORDER BY id
        SETTINGS disk = 'local_disk_2', merges_executor = 'local', number_of_free_entries_in_pool_to_execute_mutation = 0;
        INSERT INTO $table VALUES (0, 0), (1, 0);
        ALTER TABLE $table UPDATE v = (id IN ($subquery)) WHERE 1 SETTINGS mutations_sync = 0"
done

# `wait_for <seconds> <result> <query>`
function wait_for()
{
    local deadline=$((SECONDS + $1))
    while [ $SECONDS -lt $deadline ]; do
        [ "$(q "$3")" = "$2" ] && return 0
        sleep 0.2
    done
    return 1
}

running="FROM system.merges WHERE database = currentDatabase()"
# The sources of the subquery are read once the pipeline runs.
wait_for 60 "${#tables[@]}" "SELECT count() $running AND rows_read > 0" || echo "a mutation did not start"

statements[1]="DROP PART '$(q "SELECT name FROM system.parts WHERE database = currentDatabase() AND table = 'drop_part' AND active")'"
for i in "${!tables[@]}"; do
    q "ALTER TABLE ${tables[$i]} ${statements[$i]}"
done
wait_for 30 0 "SELECT count() $running" || q "SELECT 'still running', table $running ORDER BY table"

for table in "${tables[@]}"; do
    q "SELECT '$table', count() FROM $table"
    q "DROP TABLE $table SYNC"
done
