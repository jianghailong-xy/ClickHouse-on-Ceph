#!/usr/bin/env bash
# Tags: no-ordinary-database, no-fasttest, no-parallel
# no-fasttest: needs Keeper and the `local_disk_2` object storage disk of the full test configuration.
# no-parallel: arms a server-global failpoint.
#
# P6.1: `DROP PARTITION` removes every part that the partition has at the position of the drop, also a part that was
# committed after the statement took its view of the table. The node performed the operation, so it writes the `RemovePart`
# event of that part too: from its catalog record, because the statement has no loaded part for it.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

SETTINGS="--async_insert=0 --max_insert_threads=1 --optimize_on_insert=0 --enable_lightweight_update=1 --insert_keeper_fault_injection_probability=0 --scmt_keeper_fault_injection_probability=0"

function q()
{
    $CLICKHOUSE_CLIENT $SETTINGS -q "$1"
}

cleanup()
{
    $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT scmt_drop_after_basis" >/dev/null 2>&1 || true
    $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS scmt_unseen SYNC" >/dev/null 2>&1 || true
}
trap cleanup EXIT

# No merge, so the parts that the drop removes are the parts of the inserts.
q "
    DROP TABLE IF EXISTS scmt_unseen SYNC;
    CREATE TABLE scmt_unseen (k UInt64, d Date, v UInt64) ENGINE = SharedCatalogMergeTree PARTITION BY toYYYYMM(d) ORDER BY k
    SETTINGS disk = 'local_disk_2', max_bytes_to_merge_at_max_space_in_pool = 0,
        enable_block_number_column = 1, enable_block_offset_column = 1;
" || exit 1
q "INSERT INTO scmt_unseen SELECT number, '2026-11-23', 0 FROM numbers(10)"
q "INSERT INTO scmt_unseen SELECT number, '2026-12-23', 0 FROM numbers(5)"

q "SYSTEM ENABLE FAILPOINT scmt_drop_after_basis"
q "ALTER TABLE scmt_unseen DROP PARTITION 202611" &
drop_pid=$!
q "SYSTEM WAIT FAILPOINT scmt_drop_after_basis PAUSE"
q "INSERT INTO scmt_unseen SELECT number, '2026-11-23', 0 FROM numbers(20)"
# A patch part, with one row for each of the two parts.
q "UPDATE scmt_unseen SET v = 1 WHERE k = 1 AND d = '2026-11-23'"
q "SYSTEM NOTIFY FAILPOINT scmt_drop_after_basis"
wait "$drop_pid"

q "SELECT toYYYYMM(d), count() FROM scmt_unseen GROUP BY ALL ORDER BY ALL"
q "SYSTEM FLUSH LOGS part_log"
q "
    SELECT event_type, replaceRegexpOne(partition, '^patch-[0-9a-f]+-', 'patch-') AS event_partition, partition_id = partition, rows, size_in_bytes > 0,
        error, table = 'scmt_unseen', part_name LIKE concat(partition_id, '\\\\_%'),
        if(part_type = 'Unknown', 'from the catalog record', 'from the part')
    FROM system.part_log
    WHERE table_uuid = (SELECT uuid FROM system.tables WHERE database = currentDatabase() AND name = 'scmt_unseen') AND event_type = 'RemovePart'
    ORDER BY event_partition, rows"
# The same names and partitions as the parts were inserted with.
q "
    SELECT replaceRegexpOne(partition, '^patch-[0-9a-f]+-', 'patch-'), count(), uniqExact(part_name), countIf(inserted = 1 AND removed = 1) FROM
    (
        SELECT partition, part_name, countIf(event_type = 'NewPart') AS inserted, countIf(event_type = 'RemovePart') AS removed
        FROM system.part_log
        WHERE table_uuid = (SELECT uuid FROM system.tables WHERE database = currentDatabase() AND name = 'scmt_unseen')
        GROUP BY partition, part_name
    )
    GROUP BY ALL ORDER BY ALL"
