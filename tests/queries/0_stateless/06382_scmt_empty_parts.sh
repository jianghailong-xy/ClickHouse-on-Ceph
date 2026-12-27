#!/usr/bin/env bash
# Tags: no-ordinary-database, no-fasttest
# no-ordinary-database: `SharedCatalogMergeTree` requires a table UUID.
# no-fasttest: needs Keeper and the `local_disk_2` object storage disk of the full test configuration.
#
# P5.7: a part that lost all its rows is dropped by the scheduler once it is older than `empty_parts_lifetime`, unless
# `remove_empty_parts` is off. A part with rows is never dropped.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

SETTINGS="--async_insert=0 --max_insert_threads=1 --mutations_sync=2 --insert_keeper_fault_injection_probability=0 --scmt_keeper_fault_injection_probability=0"

function q()
{
    $CLICKHOUSE_CLIENT $SETTINGS -q "$1"
}

function parts()
{
    q "SELECT partition, rows FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_empty' AND active ORDER BY partition"
}

q "DROP TABLE IF EXISTS scmt_empty SYNC"
q "CREATE TABLE scmt_empty (p UInt8, k UInt64) ENGINE = SharedCatalogMergeTree PARTITION BY p ORDER BY k
    SETTINGS disk = 'local_disk_2', merges_executor = 'local', max_bytes_to_merge_at_max_space_in_pool = 1,
        remove_empty_parts = 0, empty_parts_lifetime = 0, merge_selecting_sleep_ms = 100, max_merge_selecting_sleep_ms = 500"
q "INSERT INTO scmt_empty SELECT number % 3, number FROM numbers(30)"
q "ALTER TABLE scmt_empty DELETE WHERE p < 2"

# A mutation is executed by the same scheduler in later rounds, so each of them had its chance to drop the empty parts.
echo "-- kept with 'remove_empty_parts' = 0"
q "ALTER TABLE scmt_empty DELETE WHERE p = 2 AND k = 2"
parts

echo "-- kept while they are young"
q "ALTER TABLE scmt_empty MODIFY SETTING remove_empty_parts = 1, empty_parts_lifetime = 100000"
q "ALTER TABLE scmt_empty DELETE WHERE p = 2 AND k = 5"
parts

echo "-- dropped"
q "ALTER TABLE scmt_empty MODIFY SETTING empty_parts_lifetime = 0"
for _ in {1..600}; do
    [ "$(parts | wc -l)" -eq 1 ] && break
    sleep 0.1
done
parts
q "SYSTEM FLUSH LOGS part_log"
q "SELECT event_type, partition_id, count(), sum(rows) FROM system.part_log
    WHERE database = currentDatabase() AND table = 'scmt_empty' AND event_type IN ('RemovePart', 'MergeParts') AND error = 0
        AND partition_id IN ('0', '1') AND rows = 0
    GROUP BY event_type, partition_id ORDER BY ALL"

echo "-- the table works"
q "INSERT INTO scmt_empty VALUES (0, 100)"
q "SELECT p, count() FROM scmt_empty GROUP BY p ORDER BY p"
q "DROP TABLE scmt_empty SYNC"
