#!/usr/bin/env bash
# Tags: no-ordinary-database, no-fasttest
# no-ordinary-database: `SharedCatalogMergeTree` requires a table UUID.
# no-fasttest: needs Keeper and `local_disk_2`.
#
# Commands of one `ALTER` run in order. A type change must not remove the files of another column being renamed, and a
# `DROP` or `CLEAR` of a newly added column must not remove the data of an older column whose former name it reuses.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -euo pipefail

SETTINGS="--async_insert=0 --max_insert_threads=1 --insert_keeper_fault_injection_probability=0 --scmt_keeper_fault_injection_probability=0"
SETTINGS="$SETTINGS --alter_sync=1 --mutations_sync=2 --scmt_forbid_non_replaced_merge_tree=0"
PREFIX="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"

function test_alter()
{
    local engine=$1 part_type=$2 case_name=$3 commands=$4
    local short_engine=mt threshold=1000000000 disk=""
    if [ "$engine" = SharedCatalogMergeTree ]; then
        short_engine=scmt
        disk="disk = 'local_disk_2',"
    fi
    if [ "$part_type" = Wide ]; then
        threshold=0
    fi

    local table="${short_engine}_${part_type}_${case_name}"
    local combined="${table}_combined"
    local sequential="${table}_sequential"
    local combined_commands=${commands//|/, }
    local old_ifs=$IFS

    $CLICKHOUSE_CLIENT $SETTINGS -m -q "
        DROP TABLE IF EXISTS $combined SYNC;
        DROP TABLE IF EXISTS $sequential SYNC;
        CREATE TABLE $combined (k UInt64, a UInt64, b UInt64, c UInt64)
        ENGINE = $engine ORDER BY k
        SETTINGS $disk min_bytes_for_wide_part = $threshold, min_rows_for_wide_part = $threshold, min_bytes_for_full_part_storage = 0;
        CREATE TABLE $sequential (k UInt64, a UInt64, b UInt64, c UInt64)
        ENGINE = $engine ORDER BY k
        SETTINGS $disk min_bytes_for_wide_part = $threshold, min_rows_for_wide_part = $threshold, min_bytes_for_full_part_storage = 0;
        INSERT INTO $combined SELECT number, number + 100, number + 2000, if(number % 10 = 5, number + 50000, 0) FROM numbers(100);
        INSERT INTO $sequential SELECT number, number + 100, number + 2000, if(number % 10 = 5, number + 50000, 0) FROM numbers(100);
    "

    $CLICKHOUSE_CLIENT $SETTINGS -q "ALTER TABLE $combined $combined_commands"
    IFS='|' read -ra separate_commands <<< "$commands"
    IFS=$old_ifs
    for command in "${separate_commands[@]}"; do
        $CLICKHOUSE_CLIENT $SETTINGS -q "ALTER TABLE $sequential $command"
    done

    # Capture read errors as output too: `diff` is the assertion on the unfixed binary.
    $CLICKHOUSE_CLIENT -q "SELECT * FROM $sequential ORDER BY k" > "${PREFIX}_expected" 2>&1 || true
    $CLICKHOUSE_CLIENT -q "SELECT * FROM $combined ORDER BY k" > "${PREFIX}_actual" 2>&1 || true
    diff -u "${PREFIX}_expected" "${PREFIX}_actual"

    $CLICKHOUSE_CLIENT -m -q "
        DETACH TABLE $combined SYNC;
        DETACH TABLE $sequential SYNC;
        ATTACH TABLE $combined;
        ATTACH TABLE $sequential;
    "

    $CLICKHOUSE_CLIENT -q "SELECT * FROM $sequential ORDER BY k" > "${PREFIX}_expected" 2>&1 || true
    $CLICKHOUSE_CLIENT -q "SELECT * FROM $combined ORDER BY k" > "${PREFIX}_actual" 2>&1 || true
    diff -u "${PREFIX}_expected" "${PREFIX}_actual"

    $CLICKHOUSE_CLIENT -m -q "DROP TABLE $combined SYNC; DROP TABLE $sequential SYNC"
    rm -f "${PREFIX}_expected" "${PREFIX}_actual"
    echo "OK $engine $part_type $case_name"
}

for engine in MergeTree SharedCatalogMergeTree; do
    for part_type in Wide Compact; do
        test_alter "$engine" "$part_type" modify_and_rename \
            'MODIFY COLUMN c String|RENAME COLUMN b TO f'
        test_alter "$engine" "$part_type" add_modify_rename \
            'ADD COLUMN f UInt64 DEFAULT 7|MODIFY COLUMN a String|RENAME COLUMN c TO d'
        test_alter "$engine" "$part_type" two_renames_and_modify \
            'RENAME COLUMN b TO d|MODIFY COLUMN a String|RENAME COLUMN c TO b'
        test_alter "$engine" "$part_type" rename_add_drop_rename \
            'RENAME COLUMN a TO e|ADD COLUMN a UInt64 DEFAULT 7|DROP COLUMN a|RENAME COLUMN b TO a'
        test_alter "$engine" "$part_type" rename_add_drop \
            'ADD COLUMN f UInt64 DEFAULT 7|RENAME COLUMN c TO d|ADD COLUMN c UInt64 DEFAULT 7|DROP COLUMN c'
        test_alter "$engine" "$part_type" drop_rename_add_clear \
            'DROP COLUMN a|RENAME COLUMN c TO e|ADD COLUMN c UInt64 DEFAULT 7|CLEAR COLUMN c'
        test_alter "$engine" "$part_type" rename_add_clear \
            'DROP COLUMN c|CLEAR COLUMN a|RENAME COLUMN b TO d|ADD COLUMN b UInt64 DEFAULT 7|CLEAR COLUMN b'
    done
done
