#!/usr/bin/env bash
# Tags: rados, no-fasttest
# rados: needs the Ceph cluster of the optional `rados` configuration, see `06510_scmt_rados_table.sh`.
#
# P3.5: a query of one small column reads that column of a compact part, and not the whole file `data.bin`. A read from RADOS is an operation of
# its own, so nothing is gained by reading through the other columns, and the buffer is not larger than what is read without a seek.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./06367_scmt_local_catalog.lib
. "$CUR_DIR"/06367_scmt_local_catalog.lib
# shellcheck source=./scmt_rados_node.lib
. "$CUR_DIR"/scmt_rados_node.lib
trap drop_rados_catalog EXIT

rados_config ""

# 8 granules of 1000 rows. In each of them the small columns have 8 KB, with 200 KB of another column after each.
node "CREATE DATABASE d ENGINE = Atomic;
    CREATE TABLE d.t (k UInt64, a UInt64, s1 String, b UInt64, s2 String) ENGINE = SharedCatalogMergeTree ORDER BY k
        SETTINGS ${disk_definition}, min_bytes_for_wide_part = 1000000000, min_rows_for_wide_part = 0, min_level_for_wide_part = 0,
            index_granularity = 1000, index_granularity_bytes = 0, auto_statistics_types = '', compress_per_column_in_compact_parts = 1;
    INSERT INTO d.t SELECT number, sipHash64(number), randomString(200), sipHash64(number, 1), randomString(200) FROM numbers(8000)
        SETTINGS max_block_size = 8000, min_insert_block_size_rows = 8000, min_insert_block_size_bytes = 0"

# `$1`: a list of columns. The bytes that the query reads from RADOS, in units of the 64 KB of one small column.
function read_columns()
{
    node "$load_table
        CREATE TEMPORARY TABLE before AS SELECT value FROM system.events WHERE event = 'RadosReadBytes';
        SELECT $1 FROM d.t FORMAT Null SETTINGS max_threads = 1, merge_tree_read_split_ranges_into_intersecting_and_non_intersecting_injection_probability = 0,
            remote_filesystem_read_method = '$2', use_uncompressed_cache = 0, use_columns_cache = 0;
        SELECT '$1, $2:', multiIf(bytes < 64000, 'nothing', bytes <= 64000 * $3 * 1.5, 'only the columns', toString(bytes))
        FROM (SELECT value - (SELECT value FROM before) AS bytes FROM system.events WHERE event = 'RadosReadBytes')"
}

for method in threadpool read; do
    read_columns "a" "$method" 1
    read_columns "a, b" "$method" 2
done
