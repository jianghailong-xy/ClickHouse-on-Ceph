#!/usr/bin/env bash

# Parts whose block numbers and mutation versions do not fit into 32 bits.
# Block numbers cannot be chosen from SQL, so the parts are renamed on disk between two runs of `clickhouse-local`.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

WORKING_DIR="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "${WORKING_DIR}"
mkdir -p "${WORKING_DIR}"

function run_local()
{
    ${CLICKHOUSE_LOCAL} --path "${WORKING_DIR}" --multiquery --query "$1"
}

SHOW_PARTS="SELECT name, min_block_number, max_block_number, level, data_version FROM system.parts
    WHERE database = currentDatabase() AND table = 't' AND active AND NOT startsWith(name, 'patch') ORDER BY name;"
# The hash in the partition ID of a patch part depends on the set of columns in the patch.
SHOW_PATCH_PARTS="SELECT replaceRegexpOne(name, '^patch-[0-9a-f]+-', 'patch-<hash>-'), min_block_number, max_block_number, data_version
    FROM system.parts WHERE database = currentDatabase() AND table = 't' AND active AND startsWith(name, 'patch') ORDER BY name;"
SHOW_ROWS="SELECT k, v, _block_number FROM t ORDER BY k;"

# `max_bytes_to_merge_at_max_space_in_pool` disables background merges; `OPTIMIZE ... FINAL` ignores it.
run_local "
CREATE TABLE t (k UInt64, v String) ENGINE = MergeTree ORDER BY k
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1, max_bytes_to_merge_at_max_space_in_pool = 1;
INSERT INTO t VALUES (1, 'a');
INSERT INTO t VALUES (2, 'b');
INSERT INTO t VALUES (3, 'c');
"

DATA_PATH=$(run_local "SELECT data_paths[1] FROM system.tables WHERE database = currentDatabase() AND name = 't'")

# Above 2^32; a mutation version above 2^32; block numbers close to the maximum of `Int64`.
mv "${DATA_PATH}/all_1_1_0" "${DATA_PATH}/all_5000000000_5000000000_0"
mv "${DATA_PATH}/all_2_2_0" "${DATA_PATH}/all_5000000002_5000000002_0_6000000000"
mv "${DATA_PATH}/all_3_3_0" "${DATA_PATH}/all_9000000000000000000_9000000000000000000_0"

echo "-- loaded"
run_local "$SHOW_PARTS $SHOW_ROWS
SELECT k FROM t WHERE _block_number = 9000000000000000000;"

# The next numbers are allocated above the largest one found in the parts.
echo "-- insert, mutation, lightweight update"
run_local "
INSERT INTO t VALUES (4, 'd');
ALTER TABLE t UPDATE v = upper(v) WHERE 1 SETTINGS mutations_sync = 2;
UPDATE t SET v = 'patched' WHERE k IN (2, 4);
$SHOW_PARTS $SHOW_PATCH_PARTS $SHOW_ROWS
SELECT mutation_id, block_numbers.number, is_done FROM system.mutations WHERE database = currentDatabase() AND table = 't';
"

echo "-- merge"
run_local "
OPTIMIZE TABLE t FINAL SETTINGS optimize_throw_if_noop = 1;
$SHOW_PARTS $SHOW_ROWS
"

echo "-- reload, detach, attach"
PART=$(run_local "SELECT name FROM system.parts WHERE database = currentDatabase() AND table = 't' AND active AND NOT startsWith(name, 'patch')")
run_local "
$SHOW_ROWS
ALTER TABLE t DETACH PART '${PART}';
SELECT name, min_block_number, max_block_number, level FROM system.detached_parts WHERE database = currentDatabase() AND table = 't';
SELECT count() FROM t;
ALTER TABLE t ATTACH PART '${PART}';
$SHOW_PARTS $SHOW_ROWS
"

echo "-- drop partition"
run_local "
ALTER TABLE t DROP PARTITION tuple();
SELECT count() FROM t;
"

rm -rf "${WORKING_DIR}"
