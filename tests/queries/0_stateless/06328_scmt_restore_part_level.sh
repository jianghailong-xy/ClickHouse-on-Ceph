#!/usr/bin/env bash
# Tags: no-ordinary-database, no-fasttest, no-parallel
# no-ordinary-database: `SharedCatalogMergeTree` requires a table UUID.
# no-fasttest: needs Keeper.
# no-parallel: the style check requires it of every test with `SYSTEM DROP` (here `SYSTEM DROP SCMT BACKUP`).
#
# `FINAL` treats a part with a non-zero level as already collapsed. `RESTORE` into a `SharedCatalogMergeTree` table keeps the level
# of a merged part only if the definition of the table was checked to be the same as in the backup; with
# `allow_different_table_def` the rows of the part may be duplicates for the new sorting key, so the level is reset. The rollup
# rules of `Graphite` come from the server config, so its level is always reset. Both kinds of backups: copying and in-place.

# `BACKUP` to a disk of the type `local_blob_storage` warns that `fsync_backup_files` has no effect on it.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=error
CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

disk_name="${CLICKHOUSE_TEST_UNIQUE_NAME}_scmt"
disk_path="${CLICKHOUSE_DISKS_FILES%/}/${CLICKHOUSE_TEST_UNIQUE_NAME}_scmt_blobs/"
disk_definition="disk = disk(name = '${disk_name}', type = 'object_storage', object_storage_type = 'local_blob_storage', metadata_type = 'local', path = '${disk_path}')"
rm -rf "$disk_path"

cleanup()
{
    for table in src same different graphite graphite_same; do
        $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS ${table} SYNC" >/dev/null 2>&1 || true
    done
    for table in src graphite; do
        $CLICKHOUSE_CLIENT -q "SYSTEM DROP SCMT BACKUP '${CLICKHOUSE_TEST_UNIQUE_NAME}_${table}'" >/dev/null 2>&1 || true
    done
    rm -rf "$disk_path" "${CLICKHOUSE_DISKS_FILES%/}/backups_local_blob_storage/${CLICKHOUSE_TEST_UNIQUE_NAME}"_*
}
trap cleanup EXIT

# No random Keeper faults: `06322` has them.
SETTINGS="--async_insert=0 --insert_keeper_fault_injection_probability=0 --scmt_keeper_fault_injection_probability=0"

function q()
{
    $CLICKHOUSE_CLIENT $SETTINGS -q "$1"
}

function backup_name() # table, kind
{
    echo "Disk('backups_local_blob_storage', '${CLICKHOUSE_TEST_UNIQUE_NAME}_$1_$2')"
}

function backup() # table
{
    q "BACKUP TABLE $1 TO $(backup_name "$1" copy) FORMAT Null"
    q "BACKUP TABLE $1 TO $(backup_name "$1" in_place) SETTINGS shared_catalog_in_place = 1, id = '${CLICKHOUSE_TEST_UNIQUE_NAME}_$1' FORMAT Null"
}

function levels() # table
{
    q "SELECT count(), max(level) FROM system.parts WHERE database = currentDatabase() AND table = '$1' AND active"
}

# With this setting, `FINAL` of a partition with one part of a non-zero level reads it without collapsing.
function final() # table
{
    q "SELECT count() FROM $1 FINAL SETTINGS do_not_merge_across_partitions_select_final = 1"
}

q "CREATE TABLE src (k UInt64, g UInt64, v UInt64) ENGINE = SharedCatalogReplacingMergeTree(v) PRIMARY KEY k ORDER BY (k, g) SETTINGS ${disk_definition}"
q "INSERT INTO src VALUES (1, 1, 1), (2, 1, 1)"
q "INSERT INTO src VALUES (1, 2, 2), (2, 1, 2)"
q "OPTIMIZE TABLE src FINAL"
src_levels=$(levels src)
echo "one merged part: $([[ "$src_levels" =~ ^1$'\t'[1-9] ]] && echo yes || echo "$src_levels"), FINAL: $(final src)"
backup src

q "CREATE TABLE graphite (Path String, Time DateTime('UTC'), Value Float64, Version UInt32) ENGINE = SharedCatalogGraphiteMergeTree('graphite_rollup') ORDER BY (Path, Time) SETTINGS ${disk_definition}"
q "INSERT INTO graphite VALUES ('sum_1', '2026-01-01 00:00:00', 1, 1)"
q "INSERT INTO graphite VALUES ('sum_1', '2026-01-01 00:00:30', 2, 1)"
q "OPTIMIZE TABLE graphite FINAL"
echo "a merged part of Graphite: $([[ "$(levels graphite)" =~ ^1$'\t'[1-9] ]] && echo yes || levels graphite)"
backup graphite

for kind in copy in_place; do
    echo "-- ${kind}: the same definition"
    q "RESTORE TABLE src AS same FROM $(backup_name src $kind) FORMAT Null"
    [ "$(levels same)" == "$src_levels" ] && echo "the same level" || levels same
    echo "FINAL: $(final same)"
    q "DROP TABLE same SYNC"

    echo "-- ${kind}: another sorting key"
    q "CREATE TABLE different (k UInt64, g UInt64, v UInt64) ENGINE = SharedCatalogReplacingMergeTree(v) ORDER BY k SETTINGS ${disk_definition}"
    q "RESTORE TABLE src AS different FROM $(backup_name src $kind) SETTINGS allow_different_table_def = 1 FORMAT Null"
    levels different
    echo "rows: $(q "SELECT count() FROM different"), FINAL: $(final different)"
    # The level is that of the catalog record, so it is the same when the table is loaded again.
    q "DETACH TABLE different SYNC"
    q "ATTACH TABLE different"
    levels different
    echo "FINAL: $(final different)"
    q "OPTIMIZE TABLE different FINAL"
    q "SELECT * FROM different ORDER BY ALL"
    q "SYSTEM CHECK SCMT CATALOG different"
    q "DROP TABLE different SYNC"

    echo "-- ${kind}: Graphite, the same definition"
    q "RESTORE TABLE graphite AS graphite_same FROM $(backup_name graphite $kind) FORMAT Null"
    levels graphite_same
    q "DROP TABLE graphite_same SYNC"
done
