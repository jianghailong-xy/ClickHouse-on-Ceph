#!/usr/bin/env bash
# Tags: no-ordinary-database, no-fasttest
# no-ordinary-database: `SharedCatalogMergeTree` requires a table UUID.
# no-fasttest: needs Keeper and `local_disk_2`.
#
# The commands of a mutation are ordered: in `RENAME COLUMN a TO b, DROP COLUMN b, RENAME COLUMN c TO b` the drop removes the
# column that the part stores as `a`, and `b` is then `c`. The mutation of a wide part linked the files of both columns to
# the files of `b`, and never finished. The other `ALTER`s remove a column and use its name again in the same way.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# One part, no random Keeper faults, and an `ALTER` returns after its mutation or throws its failure.
# The real `MergeTree` is wanted also where the test runner replaces it.
SETTINGS="--async_insert=0 --max_insert_threads=1 --insert_keeper_fault_injection_probability=0 --scmt_keeper_fault_injection_probability=0"
SETTINGS="$SETTINGS --alter_sync=1 --mutations_sync=1 --scmt_forbid_non_replaced_merge_tree=0"

function test_table()
{
    local engine=$1 part_type=$2 table=$3 disk=$4 wide=$5
    echo "$engine, $part_type"

    # `c` is mostly zeros, so its serialization is sparse: a new part that takes its files must know that.
    # Values are compared together with `k`, which tells whether they are still in the right rows.
    $CLICKHOUSE_CLIENT $SETTINGS -m -q "
    DROP TABLE IF EXISTS $table SYNC;
    CREATE TABLE $table (k UInt64, a UInt64, c UInt64, x UInt64, n Nested(a UInt64, c UInt64, d UInt64), s String STATISTICS(uniq), t String STATISTICS(uniq))
    ENGINE = $engine ORDER BY k
    SETTINGS $disk min_rows_for_wide_part = $wide, min_bytes_for_wide_part = $wide, min_bytes_for_full_part_storage = 0,
        ratio_of_defaults_for_sparse_serialization = 0.5, auto_statistics_types = '';
    INSERT INTO $table SELECT number, number + 100, if(number % 100 = 5, number + 5000, 0), number + 1, [number + 1], [number + 2], [number + 3], 's', 't' || number
    FROM numbers(1000);

    SELECT 'part', part_type, rows FROM system.parts WHERE database = currentDatabase() AND table = '$table' AND active;

    ALTER TABLE $table RENAME COLUMN a TO b, DROP COLUMN b, RENAME COLUMN c TO b;
    SELECT 'renamed over a dropped target', count(), sum(b), countIf(b = if(k % 100 = 5, k + 5000, 0)) FROM $table;

    ALTER TABLE $table ADD COLUMN a UInt64 MATERIALIZED k + 100;
    ALTER TABLE $table MATERIALIZE COLUMN a;
    ALTER TABLE $table DROP COLUMN a, RENAME COLUMN b TO a;
    SELECT 'renamed over a dropped column', count(), sum(a), countIf(a = if(k % 100 = 5, k + 5000, 0)) FROM $table;

    ALTER TABLE $table RENAME COLUMN n.a TO n.b, DROP COLUMN n.b, RENAME COLUMN n.c TO n.b;
    SELECT 'nested', count(), countIf(n.b = [k + 2] AND n.d = [k + 3]) FROM $table;

    ALTER TABLE $table RENAME COLUMN s TO u, DROP COLUMN u, RENAME COLUMN t TO u;
    SELECT 'with statistics', count(), countIf(u = 't' || k) FROM $table;

    ALTER TABLE $table RENAME COLUMN u TO v, DROP COLUMN v, ADD COLUMN v String DEFAULT 'new';
    SELECT 'added again', count(), countIf(v = 'new') FROM $table;

    ALTER TABLE $table DROP COLUMN x, ADD COLUMN x UInt64 DEFAULT 7, RENAME COLUMN x TO y;
    SELECT 'added again and renamed', count(), countIf(y = 7) FROM $table;

    ALTER TABLE $table RENAME COLUMN a TO b, CLEAR COLUMN b;
    SELECT 'cleared after a rename', count(), countIf(b = 0) FROM $table;

    -- Without the virtual columns, which randomized settings add.
    SELECT 'columns that the table does not have', count() FROM system.parts_columns
    WHERE database = currentDatabase() AND table = '$table' AND active AND NOT startsWith(column, '_')
        AND column NOT IN (SELECT name FROM system.columns WHERE database = currentDatabase() AND table = '$table');
    SELECT 'unfinished mutations', count() FROM system.mutations WHERE database = currentDatabase() AND table = '$table' AND NOT is_done;
    DROP TABLE $table SYNC;
    "
}

prefix="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
test_table MergeTree Wide mt_wide "" 0 > "${prefix}_1" 2>&1 &
test_table MergeTree Compact mt_compact "" 1000000000 > "${prefix}_2" 2>&1 &
test_table SharedCatalogMergeTree Wide scmt_wide "disk = 'local_disk_2'," 0 > "${prefix}_3" 2>&1 &
test_table SharedCatalogMergeTree Compact scmt_compact "disk = 'local_disk_2'," 1000000000 > "${prefix}_4" 2>&1 &
wait
cat "${prefix}"_{1,2,3,4}
rm "${prefix}"_{1,2,3,4}
