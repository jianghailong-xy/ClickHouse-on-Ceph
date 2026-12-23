#!/usr/bin/env bash
# Tags: no-ordinary-database, no-fasttest
# no-ordinary-database: `SharedCatalogMergeTree` requires a table UUID.
# no-fasttest: needs Keeper and the `local_disk_2` object storage disk of the full test configuration.
#
# P5.8: `CHECK TABLE` of `SharedCatalogMergeTree` on healthy data: the whole table, a partition, a part, and
# `CHECK ALL TABLES`; wide and compact parts, projections, patch parts, and the parts of a bucket the node does not serve.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

user="user_${CLICKHOUSE_TEST_UNIQUE_NAME}"
SETTINGS="--async_insert=0 --max_insert_threads=1 --insert_keeper_fault_injection_probability=0 --scmt_keeper_fault_injection_probability=0 --enable_lightweight_update=1 --apply_patch_parts=1"

function q()
{
    $CLICKHOUSE_CLIENT $SETTINGS -q "$1"
}

# The names of the parts that the check returned, those that passed.
function checked()
{
    q "$1 SETTINGS check_query_single_value_result = 0" | awk -F'\t' '$2 == 1 && $3 == "" {print $1; next} {print "unexpected: " $0}' | sort
}

function active_parts()
{
    q "SELECT name FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_check' AND active AND $1" | sort
}

function same()
{
    [ "$1" == "$2" ] && echo "$(echo "$1" | grep -c .) parts, all passed" || { echo "different:"; echo "$1"; echo "---"; echo "$2"; }
}

# No merge is selected in the background (the limit is below the size of any two parts), so the set of parts does not change.
q "
    DROP TABLE IF EXISTS scmt_check SYNC;
    CREATE TABLE scmt_check (p UInt8, k UInt64, s String, j JSON, PROJECTION agg (SELECT k % 10, count() GROUP BY k % 10), PROJECTION norm (SELECT k, s ORDER BY s))
    ENGINE = SharedCatalogMergeTree PARTITION BY p ORDER BY k
    SETTINGS disk = 'local_disk_2', bucket_count = 2, min_rows_for_wide_part = 1000, min_bytes_for_wide_part = 0, max_bytes_to_merge_at_max_space_in_pool = 1,
        enable_block_number_column = 1, enable_block_offset_column = 1;
"

echo "-- an empty table"
q "CHECK TABLE scmt_check SETTINGS check_query_single_value_result = 1"
checked "CHECK TABLE scmt_check"

# Compact and wide parts in two partitions.
q "INSERT INTO scmt_check SELECT 1, number, toString(number), '{\"a\" : 1}' FROM numbers(100)"
q "INSERT INTO scmt_check SELECT 1, number, toString(number), '{\"b\" : \"x\"}' FROM numbers(5000)"
q "INSERT INTO scmt_check SELECT 2, number, toString(number), '{\"c\" : [1, 2]}' FROM numbers(3000)"
q "SELECT partition, part_type, count() FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_check' AND active GROUP BY ALL ORDER BY ALL"

echo "-- the whole table, a partition, a partition ID, a part"
q "CHECK TABLE scmt_check SETTINGS check_query_single_value_result = 1"
same "$(checked "CHECK TABLE scmt_check")" "$(active_parts 1)"
same "$(checked "CHECK TABLE scmt_check PARTITION 1")" "$(active_parts "partition = '1'")"
same "$(checked "CHECK TABLE scmt_check PARTITION ID '2'")" "$(active_parts "partition = '2'")"
part=$(active_parts "partition = '2'")
same "$(checked "CHECK TABLE scmt_check PART '${part}'")" "$part"
q "CHECK TABLE scmt_check PARTITION 3 SETTINGS check_query_single_value_result = 1"
q "CHECK TABLE scmt_check PART '2_100000_100000_0'" 2>&1 | grep -o -m1 "NO_SUCH_DATA_PART"

echo "-- patch parts are checked with the partition they update"
q "UPDATE scmt_check SET s = 'updated' WHERE p = 1 AND k < 10"
patches=$(active_parts "startsWith(name, 'patch-')")
echo "patch parts: $([ -n "$patches" ] && echo yes || echo no)"
same "$(checked "CHECK TABLE scmt_check")" "$(active_parts 1)" | sed 's/^[0-9]* /N /'
same "$(checked "CHECK TABLE scmt_check PARTITION 1" | grep '^patch-')" "$patches" | sed 's/^[0-9]* /N /'
checked "CHECK TABLE scmt_check PARTITION 2" | grep -c '^patch-'

echo "-- after a mutation and a merge"
q "ALTER TABLE scmt_check DELETE WHERE k % 7 = 0 SETTINGS mutations_sync = 2"
q "OPTIMIZE TABLE scmt_check PARTITION 1 FINAL"
q "CHECK TABLE scmt_check SETTINGS check_query_single_value_result = 1"
same "$(checked "CHECK TABLE scmt_check")" "$(active_parts 1)" | sed 's/^[0-9]* /N /'
q "CHECK TABLE scmt_check SETTINGS check_query_single_value_result = 1, check_query_verify_projection_deleted_rows = 1"

echo "-- CHECK ALL TABLES"
q "DROP USER IF EXISTS ${user}; CREATE USER ${user}; GRANT SHOW DATABASES ON *.* TO ${user}; GRANT CHECK ON ${CLICKHOUSE_DATABASE}.* TO ${user};"
$CLICKHOUSE_CLIENT --user "$user" -q "CHECK ALL TABLES SETTINGS check_query_single_value_result = 0" \
    | awk -F'\t' '{print $2, $4, $5}' | sort -u
q "DROP USER ${user}"

echo "-- a bucket of another node: its parts are not in the working set, and are checked"
all_parts=$(active_parts 1)
# The map of `05995_scmt_lazy_state_per_served_bucket`: bucket 0, which has all parts, is on a shard of another node.
q "INSERT INTO system.zookeeper (name, path, value)
    SELECT 'bucket_map', concat('/clickhouse/scmt/tables/', toString(uuid)),
        concat(char(1), 'M', char(2), repeat(char(0), 16), char(2), char(3), 'all', char(0), char(6), 'remote', char(1), char(10), 'p45-remote',
            char(2), char(1), char(0))
    FROM system.tables WHERE database = currentDatabase() AND name = 'scmt_check'"
q "DETACH TABLE scmt_check SYNC"
q "ATTACH TABLE scmt_check"
active_parts 1 | wc -l
same "$(checked "CHECK TABLE scmt_check")" "$all_parts" | sed 's/^[0-9]* /N /'

q "DROP TABLE scmt_check SYNC"
