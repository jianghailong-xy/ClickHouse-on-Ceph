#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: needs Keeper.
#
# P3.5: a part of a `SharedCatalogMergeTree` table has few objects, however many columns it has: the statistics of all columns are in one
# object, and the small files of the part are in its manifest (design section 5.3). An insert, a merge and a mutation write it so, and the
# statistics are read back from it.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

disk_path="${CLICKHOUSE_DISKS_FILES%/}/${CLICKHOUSE_TEST_UNIQUE_NAME}/"
disk_definition="disk = disk(name = '${CLICKHOUSE_TEST_UNIQUE_NAME}', type = 'object_storage', object_storage_type = 'local_blob_storage', metadata_type = 'local', path = '${disk_path}')"

# The objects of the newest part: a manifest is written last, and its key names the blobset.
function objects_of_newest_part()
{
    local manifest blobset
    manifest=$(find "$disk_path" -type f -path '*/manifests/*' -not -name '.tmp_*' -printf '%T@ %p\n' | sort -n | tail -n1 | cut -d' ' -f2-)
    blobset=$(basename "$(dirname "$manifest")")
    find "$disk_path" -type f -path "*$blobset*" -not -path '*/meta/*' | wc -l
}

# The estimates of a loaded part come from its files only after the table was loaded again.
function check()
{
    echo "$1: $(objects_of_newest_part) objects"
    $CLICKHOUSE_CLIENT -q "
        DETACH TABLE t SYNC;
        ATTACH TABLE t;
        SELECT column, statistics, estimates.min, estimates.max, estimates.cardinality FROM system.parts_columns
        WHERE database = currentDatabase() AND table = 't' AND active AND column IN ('k', 'c1', 'c20', 's') ORDER BY name, column;
        SELECT count(), sum(c1), sum(c20) FROM t"
}

columns=$(for i in $(seq 1 20); do echo -n ", c$i UInt64 DEFAULT k + $i"; done)
# No merge is selected in the background. The statistics, the number of files of a part, and the types of the parts are pinned.
$CLICKHOUSE_CLIENT --async_insert=0 --max_insert_threads=1 -q "
    DROP TABLE IF EXISTS t SYNC;
    CREATE TABLE t (k UInt64${columns}, s String DEFAULT toString(k)) ENGINE = SharedCatalogMergeTree ORDER BY k
        SETTINGS ${disk_definition}, auto_statistics_types = 'basic, uniq_v2', max_bytes_to_merge_at_max_space_in_pool = 1, merges_executor = 'local',
            min_bytes_for_wide_part = 1000000000, min_rows_for_wide_part = 0, min_level_for_wide_part = 0, write_marks_for_substreams_in_compact_parts = 1;
    INSERT INTO t (k) SELECT number FROM numbers(10)"
# The data, the marks, the primary index, and the statistics.
check "insert"

$CLICKHOUSE_CLIENT --async_insert=0 --max_insert_threads=1 -q "
    INSERT INTO t (k) SELECT number FROM numbers(10, 10);
    OPTIMIZE TABLE t FINAL"
check "merge"

$CLICKHOUSE_CLIENT -q "ALTER TABLE t UPDATE c1 = 100 WHERE 1 SETTINGS mutations_sync = 1"
check "mutation of a compact part"

# The mutation writes the files of one column and the statistics, and reuses everything else.
$CLICKHOUSE_CLIENT -q "
    ALTER TABLE t MODIFY SETTING min_bytes_for_wide_part = 0;
    OPTIMIZE TABLE t FINAL;
    ALTER TABLE t UPDATE c20 = 7 WHERE 1 SETTINGS mutations_sync = 1"
check "mutation of a wide part"

$CLICKHOUSE_CLIENT -q "
    CHECK TABLE t SETTINGS check_query_single_value_result = 1;
    DROP TABLE t SYNC"
