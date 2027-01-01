#!/usr/bin/env bash
# Tags: zookeeper, no-replicated-database
# Tag no-replicated-database: FREEZE and local FETCH PARTITION are replica-local operations not supported on DatabaseReplicated.

# Verify that BACKUP/RESTORE preserve values (and do not resurrect dropped or cleared columns) when parts
# still carry unapplied on-the-fly RENAME COLUMN, DROP COLUMN, or CLEAR COLUMN metadata mutations, and that
# FREEZE and cross-table FETCH PARTITION / FETCH PART refuse such parts with SUPPORT_IS_DISABLED instead of
# silently losing data.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

BKP_PREFIX="${CLICKHOUSE_TEST_UNIQUE_NAME}_$($CLICKHOUSE_CLIENT -q "SELECT hex(reinterpretAsString(generateUUIDv4()))")"
FIFO="${CLICKHOUSE_TMP}/${BKP_PREFIX}.fifo"
rm -f "$FIFO" && mkfifo "$FIFO"

cleanup()
{
    rm -f "$FIFO"
    $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS s SYNC; DROP TABLE IF EXISTS d SYNC; DROP TABLE IF EXISTS d1 SYNC; DROP TABLE IF EXISTS d2 SYNC; DROP TABLE IF EXISTS mt_ren; DROP TABLE IF EXISTS mt_ren_d; DROP TABLE IF EXISTS mt_drop; DROP TABLE IF EXISTS mt_drop_d; DROP TABLE IF EXISTS mt_clr; DROP TABLE IF EXISTS mt_clr_d;" >/dev/null 2>&1 || true
}
trap cleanup EXIT

# Pin only settings that randomized-settings runs would otherwise perturb:
# - alter_sync=2 / mutations_sync=2 keep setup DDL deterministic across steps.
# - async_insert=0 ensures each INSERT immediately produces the expected part.
# - apply_mutations_on_fly=1 is required so the source table reads renamed/dropped/cleared columns on the fly.
# - force_primary_key=0 / force_index_by_date=0 allow verification full-table SELECTs.
# - optimize_throw_if_noop=0 allows OPTIMIZE FINAL remediation checks regardless of randomization.
COMMON_CLIENT_OPTS=(
    --async_insert 0
    --apply_mutations_on_fly 1
    --force_primary_key 0
    --force_index_by_date 0
    --optimize_throw_if_noop 0
)

function query()
{
    $CLICKHOUSE_CLIENT "${COMMON_CLIENT_OPTS[@]}" --alter_sync 2 --mutations_sync 2 -q "$1"
}

function query_async_alter()
{
    $CLICKHOUSE_CLIENT "${COMMON_CLIENT_OPTS[@]}" --alter_sync 0 --mutations_sync 0 -q "$1"
}

function query_expect_error()
{
    $CLICKHOUSE_CLIENT "${COMMON_CLIENT_OPTS[@]}" --alter_sync 2 --mutations_sync 2 -q "$1" 2>&1 | grep -o -m1 "$2"
}

function new_uuid()
{
    $CLICKHOUSE_CLIENT -q "SELECT generateUUIDv4()"
}

function backup_and_restore()
{
    local src="$1"
    local dst="$2"
    local bkp_name="$3"
    query "BACKUP TABLE ${src} TO Disk('backups', '${bkp_name}') FORMAT Null"
    query "RESTORE TABLE ${src} AS ${dst} FROM Disk('backups', '${bkp_name}') FORMAT Null"
}

# Commits a row before ALTER ($2), runs ALTER while the INSERT stream stays open, stops merges, then commits rows ($3).
# Uses alter_sync=2 and mutations_sync=2 so the pre-ALTER part finishes mutating before merges are stopped,
# while late parts committed after ALTER stay unrewritten on disk.
function overlap_insert_with_alter()
{
    local first_row="$1"
    local alter_sql="$2"
    local later_rows="$3"
    $CLICKHOUSE_CLIENT "${COMMON_CLIENT_OPTS[@]}" --input_format_parallel_parsing 0 --max_insert_block_size 1 \
        --min_insert_block_size_rows 1 --min_insert_block_size_bytes 0 -q "INSERT INTO s FORMAT TSV" < "$FIFO" &
    local pid=$!
    # Not 3: `shell_config.sh` uses it for the trace (`clickhouse-test --trace`).
    exec 4> "$FIFO"
    echo -e "$first_row" >&4
    while clickhouse_test_time_left && [[ $(query "SELECT count() FROM s") == 0 ]]; do sleep 0.1; done

    $CLICKHOUSE_CLIENT "${COMMON_CLIENT_OPTS[@]}" --alter_sync 2 --mutations_sync 2 -q "$alter_sql"
    query "SYSTEM STOP MERGES s"

    echo -e "$later_rows" >&4
    exec 4>&-
    wait "$pid"
}

function drop_all_tables()
{
    query "DROP TABLE IF EXISTS s SYNC; DROP TABLE IF EXISTS d SYNC; DROP TABLE IF EXISTS d1 SYNC; DROP TABLE IF EXISTS d2 SYNC; DROP TABLE IF EXISTS mt_ren; DROP TABLE IF EXISTS mt_ren_d; DROP TABLE IF EXISTS mt_drop; DROP TABLE IF EXISTS mt_drop_d; DROP TABLE IF EXISTS mt_clr; DROP TABLE IF EXISTS mt_clr_d;"
}

for fmt in wide compact packed
do
    case "$fmt" in
        wide)
            FMT_SETTINGS="min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_level_for_wide_part = 0, min_bytes_for_full_part_storage = 0, min_rows_for_full_part_storage = 0, min_level_for_full_part_storage = 0"
            ;;
        compact)
            FMT_SETTINGS="min_bytes_for_wide_part = 1000000000, min_rows_for_wide_part = 1000000000, min_bytes_for_full_part_storage = 0, min_rows_for_full_part_storage = 0, min_level_for_full_part_storage = 0"
            ;;
        packed)
            FMT_SETTINGS="min_bytes_for_wide_part = 1000000000, min_rows_for_wide_part = 1000000000, min_bytes_for_full_part_storage = 1000000000, min_rows_for_full_part_storage = 1000000000, min_level_for_full_part_storage = 1000"
            ;;
    esac

    drop_all_tables
    RMT="ReplicatedMergeTree('/clickhouse/tables/{database}/{uuid}', 'r1')"
    RMT_D="ReplicatedMergeTree('/clickhouse/tables/{database}/{uuid}', 'r1')"

    # 1. Exact reproduction: DETACH -> RENAME -> ATTACH -> BACKUP/RESTORE + incremental base_backup.
    query "
        CREATE TABLE s UUID '$(new_uuid)' (p UInt8, k UInt64, b UInt64, a UInt64) ENGINE = ${RMT} PARTITION BY p ORDER BY k SETTINGS ${FMT_SETTINGS};
        INSERT INTO s VALUES (1, 1, 5, 1001), (1, 2, 5, 1002);
        ALTER TABLE s DETACH PARTITION 1;
        ALTER TABLE s RENAME COLUMN a TO e;
        ALTER TABLE s ATTACH PARTITION 1;
        SYSTEM STOP MERGES s;
        SELECT '${fmt} 1 src', k, e FROM s ORDER BY k;
    "
    backup_and_restore s d1 "${BKP_PREFIX}_${fmt}_1_base"
    query "SELECT '${fmt} 1 full_restore', k, e FROM d1 ORDER BY k"
    query "INSERT INTO s VALUES (1, 3, 5, 1003)"
    query "BACKUP TABLE s TO Disk('backups', '${BKP_PREFIX}_${fmt}_1_inc') SETTINGS base_backup = Disk('backups', '${BKP_PREFIX}_${fmt}_1_base') FORMAT Null"
    query "RESTORE TABLE s AS d2 FROM Disk('backups', '${BKP_PREFIX}_${fmt}_1_inc') FORMAT Null"
    query "SELECT '${fmt} 1 inc_restore', k, e FROM d2 ORDER BY k"

    # 10 & 11. FREEZE and cross-table FETCH PARTITION / FETCH PART refusal, sibling cleanup, same-table FETCH, and OPTIMIZE recovery.
    query_expect_error "ALTER TABLE s FREEZE WITH NAME '${BKP_PREFIX}_${fmt}_frz_all'" "SUPPORT_IS_DISABLED"
    query_expect_error "ALTER TABLE s FREEZE PARTITION 1 WITH NAME '${BKP_PREFIX}_${fmt}_frz_p1'" "SUPPORT_IS_DISABLED"
    query "SELECT '${fmt} 10 frozen_after_refusal', countIf(is_frozen) FROM system.parts WHERE database = currentDatabase() AND table = 's' AND active"

    query "CREATE TABLE d UUID '$(new_uuid)' (p UInt8, k UInt64, b UInt64, e UInt64) ENGINE = ${RMT_D} PARTITION BY p ORDER BY k SETTINGS ${FMT_SETTINGS}"
    src_zk_path=$(query "SELECT zookeeper_path FROM system.replicas WHERE database = currentDatabase() AND table = 's'")
    query_expect_error "ALTER TABLE d FETCH PARTITION 1 FROM '${src_zk_path}'" "SUPPORT_IS_DISABLED"
    query "SELECT '${fmt} 11 dst_detached_after_partition_refusal', count() FROM system.detached_parts WHERE database = currentDatabase() AND table = 'd'"
    pre_part=$(query "SELECT name FROM system.parts_columns WHERE database = currentDatabase() AND table = 's' AND active AND column = 'a' LIMIT 1")
    query_expect_error "ALTER TABLE d FETCH PART '${pre_part}' FROM '${src_zk_path}'" "SUPPORT_IS_DISABLED"
    query "SELECT '${fmt} 11 dst_detached_after_part_refusal', count() FROM system.detached_parts WHERE database = currentDatabase() AND table = 'd'"

    query "ALTER TABLE s FETCH PARTITION 1 FROM '${src_zk_path}'"
    query "SELECT '${fmt} 11 same_table_fetch_ok', count() > 0 FROM system.detached_parts WHERE database = currentDatabase() AND table = 's'"
    query "ALTER TABLE s DROP DETACHED PARTITION 1 SETTINGS allow_drop_detached = 1"

    query "
        SYSTEM START MERGES s;
        OPTIMIZE TABLE s PARTITION ID '1' FINAL;
        ALTER TABLE s FREEZE PARTITION 1 WITH NAME '${BKP_PREFIX}_${fmt}_frz_ok';
        SELECT '${fmt} 10 frozen_after_optimize', countIf(is_frozen) > 0 FROM system.parts WHERE database = currentDatabase() AND table = 's' AND active;
        ALTER TABLE s UNFREEZE PARTITION 1 WITH NAME '${BKP_PREFIX}_${fmt}_frz_ok';
        DROP TABLE d SYNC;
        CREATE TABLE d UUID '$(new_uuid)' (p UInt8, k UInt64, b UInt64, e UInt64) ENGINE = ${RMT_D} PARTITION BY p ORDER BY k SETTINGS ${FMT_SETTINGS};
        ALTER TABLE d FETCH PARTITION 1 FROM '${src_zk_path}';
        ALTER TABLE d ATTACH PARTITION 1;
        SELECT '${fmt} 11 fetch_after_optimize', k, e FROM d ORDER BY k;
    "

    # 2. Concurrent INSERT overlapping RENAME COLUMN.
    drop_all_tables
    query "
        CREATE TABLE s UUID '$(new_uuid)' (p UInt8, a UInt64, v UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/{uuid}', 'r1') PARTITION BY p ORDER BY tuple() SETTINGS ${FMT_SETTINGS};
    "
    overlap_insert_with_alter "1\t10\t0" "ALTER TABLE s RENAME COLUMN a TO e" "1\t11\t0\n2\t12\t0"
    backup_and_restore s d "${BKP_PREFIX}_${fmt}_2_ovl"
    query "SELECT '${fmt} 2 overlap_restore', p, e FROM d ORDER BY p, e"

    # 3. DROP COLUMN + ADD COLUMN (and DROP alone followed by ADD COLUMN after RESTORE).
    drop_all_tables
    query "
        CREATE TABLE s UUID '$(new_uuid)' (p UInt8, k UInt64, a UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/{uuid}', 'r1') PARTITION BY p ORDER BY k SETTINGS ${FMT_SETTINGS};
        INSERT INTO s VALUES (1, 1, 1001), (1, 2, 1002);
        ALTER TABLE s DETACH PARTITION 1;
        ALTER TABLE s DROP COLUMN a;
        ALTER TABLE s ADD COLUMN a UInt64 DEFAULT 77;
        ALTER TABLE s ATTACH PARTITION 1;
        SYSTEM STOP MERGES s;
    "
    backup_and_restore s d "${BKP_PREFIX}_${fmt}_3_drop_add"
    query "SELECT '${fmt} 3 drop_add', k, a FROM d ORDER BY k"

    drop_all_tables
    query "
        CREATE TABLE s UUID '$(new_uuid)' (p UInt8, k UInt64, a UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/{uuid}', 'r1') PARTITION BY p ORDER BY k SETTINGS ${FMT_SETTINGS};
        INSERT INTO s VALUES (1, 1, 1001), (1, 2, 1002);
        ALTER TABLE s DETACH PARTITION 1;
        ALTER TABLE s DROP COLUMN a;
        ALTER TABLE s ATTACH PARTITION 1;
        SYSTEM STOP MERGES s;
    "
    backup_and_restore s d "${BKP_PREFIX}_${fmt}_3_drop_only"
    query "
        ALTER TABLE d ADD COLUMN a UInt64 DEFAULT 77;
        SELECT '${fmt} 3 drop_then_add_after_restore', k, a FROM d ORDER BY k;
    "

    # 4. DROP b + RENAME a TO b.
    drop_all_tables
    query "
        CREATE TABLE s UUID '$(new_uuid)' (p UInt8, k UInt64, b UInt64, a UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/{uuid}', 'r1') PARTITION BY p ORDER BY k SETTINGS ${FMT_SETTINGS};
        INSERT INTO s VALUES (1, 1, 5, 1001), (1, 2, 5, 1002);
        ALTER TABLE s DETACH PARTITION 1;
        ALTER TABLE s DROP COLUMN b;
        ALTER TABLE s RENAME COLUMN a TO b;
        ALTER TABLE s ATTACH PARTITION 1;
        SYSTEM STOP MERGES s;
    "
    backup_and_restore s d "${BKP_PREFIX}_${fmt}_4_swap"
    query "SELECT '${fmt} 4 drop_b_rename_a_to_b', k, b FROM d ORDER BY k"

    # 5. Chained renames (a -> c -> e), column swap (a <-> b), and reuse of renamed column name.
    drop_all_tables
    query "
        CREATE TABLE s UUID '$(new_uuid)' (p UInt8, k UInt64, a UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/{uuid}', 'r1') PARTITION BY p ORDER BY k SETTINGS ${FMT_SETTINGS};
        INSERT INTO s VALUES (1, 1, 1001), (1, 2, 1002);
        ALTER TABLE s DETACH PARTITION 1;
        ALTER TABLE s RENAME COLUMN a TO c;
        ALTER TABLE s RENAME COLUMN c TO e;
        ALTER TABLE s ATTACH PARTITION 1;
        SYSTEM STOP MERGES s;
    "
    backup_and_restore s d "${BKP_PREFIX}_${fmt}_5_chain"
    query "SELECT '${fmt} 5 chain_rename', k, e FROM d ORDER BY k"

    drop_all_tables
    query "
        CREATE TABLE s UUID '$(new_uuid)' (p UInt8, k UInt64, a UInt64, b UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/{uuid}', 'r1') PARTITION BY p ORDER BY k SETTINGS ${FMT_SETTINGS};
        INSERT INTO s VALUES (1, 1, 1001, 2002), (1, 2, 1003, 2004);
        ALTER TABLE s DETACH PARTITION 1;
        ALTER TABLE s RENAME COLUMN a TO tmp;
        ALTER TABLE s RENAME COLUMN b TO a;
        ALTER TABLE s RENAME COLUMN tmp TO b;
        ALTER TABLE s ATTACH PARTITION 1;
        SYSTEM STOP MERGES s;
    "
    backup_and_restore s d "${BKP_PREFIX}_${fmt}_5_swap"
    query "SELECT '${fmt} 5 swap_rename', k, a, b FROM d ORDER BY k"

    drop_all_tables
    query "
        CREATE TABLE s UUID '$(new_uuid)' (p UInt8, k UInt64, a UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/{uuid}', 'r1') PARTITION BY p ORDER BY k SETTINGS ${FMT_SETTINGS};
        INSERT INTO s VALUES (1, 1, 1001), (1, 2, 1002);
        ALTER TABLE s DETACH PARTITION 1;
        ALTER TABLE s RENAME COLUMN a TO c;
        ALTER TABLE s ADD COLUMN a UInt64 DEFAULT 7;
        ALTER TABLE s ATTACH PARTITION 1;
        SYSTEM STOP MERGES s;
    "
    query_async_alter "ALTER TABLE s RENAME COLUMN a TO e"
    query_async_alter "ALTER TABLE s ADD COLUMN a UInt64 DEFAULT 8"
    backup_and_restore s d "${BKP_PREFIX}_${fmt}_5_reuse"
    query "SELECT '${fmt} 5 reuse_renamed_name', k, a, c, e FROM d ORDER BY k"

    # 6. DROP + ADD Nested with share_nested_offsets = 1.
    drop_all_tables
    query "
        CREATE TABLE s UUID '$(new_uuid)' (p UInt8, k UInt64, n Nested(x UInt64)) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/{uuid}', 'r1') PARTITION BY p ORDER BY k SETTINGS share_nested_offsets = 1, ${FMT_SETTINGS};
        INSERT INTO s VALUES (1, 1, [11, 12]), (1, 2, [21]);
        ALTER TABLE s DETACH PARTITION 1;
        ALTER TABLE s DROP COLUMN n;
        ALTER TABLE s ADD COLUMN n Nested(x UInt64);
        ALTER TABLE s ATTACH PARTITION 1;
        SYSTEM STOP MERGES s;
    "
    backup_and_restore s d "${BKP_PREFIX}_${fmt}_6_nested"
    query "SELECT '${fmt} 6 nested_drop_add', k, n.x FROM d ORDER BY k"

    # 7. skip_empty_columns_on_insert marker invalidated by DROP + ADD.
    drop_all_tables
    query "
        CREATE TABLE s UUID '$(new_uuid)' (p UInt8, k UInt64, a UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/{uuid}', 'r1') PARTITION BY p ORDER BY k SETTINGS skip_empty_columns_on_insert = 1, serialization_info_version = 'with_missing_columns', ratio_of_defaults_for_sparse_serialization = 1.0, ${FMT_SETTINGS};
        INSERT INTO s VALUES (1, 1, 0), (1, 2, 0);
        ALTER TABLE s DETACH PARTITION 1;
        ALTER TABLE s DROP COLUMN a;
        ALTER TABLE s ADD COLUMN a UInt64 DEFAULT 999;
        ALTER TABLE s ATTACH PARTITION 1;
        SYSTEM STOP MERGES s;
        SELECT '${fmt} 7 marker_files', countIf(column = 'a') FROM system.parts_columns WHERE database = currentDatabase() AND table = 's' AND active;
    "
    backup_and_restore s d "${BKP_PREFIX}_${fmt}_7_marker"
    query "SELECT '${fmt} 7 marker_drop_add', k, a FROM d ORDER BY k"

    # 8a. All non-key stored columns dropped (key column survives).
    drop_all_tables
    query "
        CREATE TABLE s UUID '$(new_uuid)' (k UInt64, a UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/{uuid}', 'r1') ORDER BY k SETTINGS ${FMT_SETTINGS};
        INSERT INTO s VALUES (1, 1001), (2, 1002);
        ALTER TABLE s DETACH PARTITION ID 'all';
        ALTER TABLE s ADD COLUMN b UInt64 DEFAULT 42;
        ALTER TABLE s DROP COLUMN a;
        ALTER TABLE s ATTACH PARTITION ID 'all';
        SYSTEM STOP MERGES s;
    "
    backup_and_restore s d "${BKP_PREFIX}_${fmt}_8_non_key_dropped"
    query "
        SELECT '${fmt} 8 non_key_dropped', count(), sum(k), sum(b) FROM d;
        ALTER TABLE d ADD COLUMN a UInt64 DEFAULT 7;
        SELECT '${fmt} 8 non_key_readd', sum(a) FROM d;
    "

    # 8b. Every stored column of an ORDER BY tuple() part dropped and re-added:
    # Randomized enable_block_number_column=1 keeps `_block_number` stored on disk, so pin 0 here to test the
    # zero-surviving-stored-columns case where RESTORE fails closed with NO_SUCH_COLUMN_IN_TABLE until OPTIMIZE TABLE s FINAL.
    drop_all_tables
    query "
        CREATE TABLE s UUID '$(new_uuid)' (a UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/{uuid}', 'r1') ORDER BY tuple() SETTINGS ${FMT_SETTINGS}, enable_block_number_column = 0, enable_block_offset_column = 0;
        INSERT INTO s VALUES (1001), (1002);
        ALTER TABLE s DETACH PARTITION ID 'all';
        ALTER TABLE s ADD COLUMN tmp UInt8;
        ALTER TABLE s DROP COLUMN a;
        ALTER TABLE s ADD COLUMN a UInt64 DEFAULT 42, DROP COLUMN tmp;
        ALTER TABLE s ATTACH PARTITION ID 'all';
        SYSTEM STOP MERGES s;
    "
    query "BACKUP TABLE s TO Disk('backups', '${BKP_PREFIX}_${fmt}_8_all_dropped') FORMAT Null"
    if [[ "$fmt" == "wide" ]]; then
        query_expect_error "RESTORE TABLE s AS d FROM Disk('backups', '${BKP_PREFIX}_${fmt}_8_all_dropped') FORMAT Null" "NO_SUCH_COLUMN_IN_TABLE"
        query "
            DROP TABLE IF EXISTS d SYNC;
            SYSTEM START MERGES s;
            OPTIMIZE TABLE s FINAL;
        "
        backup_and_restore s d "${BKP_PREFIX}_${fmt}_8_all_dropped_opt"
        query "SELECT '${fmt} 8 all_dropped_after_optimize', count(), sum(a) FROM d"
    else
        # Compact and Packed parts rewrite all destination columns via REWRITE_PARTS directly into data.bin.
        query "RESTORE TABLE s AS d FROM Disk('backups', '${BKP_PREFIX}_${fmt}_8_all_dropped') FORMAT Null; SELECT '${fmt} 8 all_dropped_direct', count(), sum(a) FROM d"
    fi

    # 8c. When `_block_number` is stored on disk (enable_block_number_column = 1), dropping all user columns still
    # leaves `_block_number` in the part, so RESTORE materializes defaults directly without OPTIMIZE.
    drop_all_tables
    query "
        CREATE TABLE s UUID '$(new_uuid)' (a UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/{uuid}', 'r1') ORDER BY tuple() SETTINGS ${FMT_SETTINGS}, enable_block_number_column = 1;
        INSERT INTO s VALUES (1001), (1002);
        ALTER TABLE s DETACH PARTITION ID 'all';
        ALTER TABLE s ADD COLUMN tmp UInt8;
        ALTER TABLE s DROP COLUMN a;
        ALTER TABLE s ADD COLUMN a UInt64 DEFAULT 42, DROP COLUMN tmp;
        ALTER TABLE s ATTACH PARTITION ID 'all';
        SYSTEM STOP MERGES s;
    "
    backup_and_restore s d "${BKP_PREFIX}_${fmt}_8_all_dropped_blk"
    query "SELECT '${fmt} 8 all_dropped_with_block_num', count(), sum(a) FROM d"

    # 9. Plain MergeTree pending RENAME, DROP+ADD, and CLEAR COLUMN IN PARTITION 1.
    drop_all_tables
    query "
        CREATE TABLE mt_ren (p UInt8, k UInt64, a UInt64) ENGINE = MergeTree PARTITION BY p ORDER BY k SETTINGS ${FMT_SETTINGS};
        INSERT INTO mt_ren VALUES (1, 1, 1001), (1, 2, 1002);
        SYSTEM STOP MERGES mt_ren;
    "
    query_async_alter "ALTER TABLE mt_ren RENAME COLUMN a TO e"
    query_expect_error "ALTER TABLE mt_ren FREEZE WITH NAME '${BKP_PREFIX}_${fmt}_frz_mt'" "SUPPORT_IS_DISABLED"
    query "SELECT '${fmt} 9 mt_frozen_after_refusal', countIf(is_frozen) FROM system.parts WHERE database = currentDatabase() AND table = 'mt_ren' AND active"
    backup_and_restore mt_ren mt_ren_d "${BKP_PREFIX}_${fmt}_9_mt_ren"
    query "SELECT '${fmt} 9 mt_rename', k, e FROM mt_ren_d ORDER BY k"

    query "
        CREATE TABLE mt_drop (p UInt8, k UInt64, a UInt64) ENGINE = MergeTree PARTITION BY p ORDER BY k SETTINGS ${FMT_SETTINGS};
        INSERT INTO mt_drop VALUES (1, 1, 1001), (1, 2, 1002);
        SYSTEM STOP MERGES mt_drop;
    "
    query_async_alter "ALTER TABLE mt_drop DROP COLUMN a"
    query_async_alter "ALTER TABLE mt_drop ADD COLUMN a UInt64 DEFAULT 77"
    backup_and_restore mt_drop mt_drop_d "${BKP_PREFIX}_${fmt}_9_mt_drop"
    query "SELECT '${fmt} 9 mt_drop_add', k, a FROM mt_drop_d ORDER BY k"

    query "
        CREATE TABLE mt_clr (p UInt8, k UInt64, a UInt64) ENGINE = MergeTree PARTITION BY p ORDER BY k SETTINGS ${FMT_SETTINGS};
        INSERT INTO mt_clr VALUES (1, 1, 1001), (2, 2, 2001);
        SYSTEM STOP MERGES mt_clr;
    "
    query_async_alter "ALTER TABLE mt_clr CLEAR COLUMN a IN PARTITION 1"
    backup_and_restore mt_clr mt_clr_d "${BKP_PREFIX}_${fmt}_9_mt_clr"
    query "SELECT '${fmt} 9 mt_clear', p, k, a FROM mt_clr_d ORDER BY p, k"
done

drop_all_tables
