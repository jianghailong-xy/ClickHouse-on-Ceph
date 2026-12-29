#!/usr/bin/env bash
# Tags: no-ordinary-database, no-fasttest, no-parallel
# no-ordinary-database: `SharedCatalogMergeTree` requires a table UUID.
# no-fasttest: needs Keeper.
# no-parallel: arms the server-global failpoints of the catalog writes.
#
# P5.4: the final commit of `MOVE PARTITION TO TABLE` (`M-OP-COMMIT-MOVE`, protocol section 9.9) changes both tables once, also with an
# unknown outcome or a late copy, and the rows are in exactly one of the tables whatever else was written before the commit.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

disk_name="${CLICKHOUSE_TEST_UNIQUE_NAME}_move"
disk_path="${CLICKHOUSE_DISKS_FILES%/}/${CLICKHOUSE_TEST_UNIQUE_NAME}_move_blobs/"
disk_definition="disk = disk(name = '${disk_name}', type = 'object_storage', object_storage_type = 'local_blob_storage', metadata_type = 'local', path = '${disk_path}')"
rm -rf "$disk_path"

cleanup()
{
    for failpoint in scmt_m_op_commit_move_{before,after,late} scmt_restore_attach_after_manifest_write scmt_op_before_final_commit scmt_attach_from_another_cluster; do
        $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT ${failpoint}" >/dev/null 2>&1 || true
    done
    wait
    $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS src SYNC; DROP TABLE IF EXISTS dst SYNC; DROP TABLE IF EXISTS dst2 SYNC" >/dev/null 2>&1 || true
    rm -rf "$disk_path"
}
trap cleanup EXIT

SETTINGS="--async_insert=0 --max_insert_threads=1 --optimize_on_insert=0 --insert_keeper_fault_injection_probability=0 --scmt_keeper_fault_injection_probability=0 --insert_deduplicate=0 --alter_sync=1 --mutations_sync=1 --alter_partition_verbose_result=0 --enable_lightweight_update=1 --apply_patch_parts=1"

function q()
{
    $CLICKHOUSE_CLIENT $SETTINGS -q "$1"
}

# A statement that failed before the failpoint never pauses at it.
function wait_pause()
{
    timeout 60 $CLICKHOUSE_CLIENT -q "SYSTEM WAIT FAILPOINT $1 PAUSE" && return
    echo "$1 is not reached"
    exit 1
}

# The number of rows and the sum of the keys.
function contents()
{
    echo "src $(q "SELECT count(), sum(k) FROM src" | tr '\t' ' '), dst $(q "SELECT count(), sum(k) FROM dst" | tr '\t' ' ')"
}

function log_entries()
{
    q "SELECT count() FROM system.zookeeper WHERE path = '$1/log'"
}

function root_of()
{
    echo "/clickhouse/scmt/tables/$(q "SELECT uuid FROM system.tables WHERE database = currentDatabase() AND name = '$1'")"
}

q "CREATE TABLE src (k UInt64, p UInt8, v UInt64 DEFAULT 0) ENGINE = SharedCatalogMergeTree PARTITION BY p ORDER BY k
   SETTINGS ${disk_definition}, merges_executor = 'local', max_bytes_to_merge_at_max_space_in_pool = 1,
       enable_block_number_column = 1, enable_block_offset_column = 1"
q "CREATE TABLE dst AS src"
q "CREATE TABLE dst2 AS src"
src_root=$(root_of src)
dst_root=$(root_of dst)

# Two parts of ten rows in the source, an empty target.
function refill()
{
    q "TRUNCATE TABLE src; TRUNCATE TABLE dst; TRUNCATE TABLE dst2;
       INSERT INTO src (k, p) SELECT number, 0 FROM numbers(10);
       INSERT INTO src (k, p) SELECT 10 + number, 0 FROM numbers(10)"
}

echo "-- M-OP-COMMIT-MOVE"
# The commit adds a header to the log of the source, and a header and two parts to the log of the target.
for failpoint in scmt_m_op_commit_move_{before,after,late} scmt_restore_attach_after_manifest_write; do
    refill
    src_before=$(log_entries "$src_root")
    dst_before=$(log_entries "$dst_root")
    q "SYSTEM ENABLE FAILPOINT ${failpoint}"
    q "ALTER TABLE src MOVE PARTITION 0 TO TABLE dst" 2>&1 | grep -o -m1 -E "Injected failure after [a-z -]*"
    echo "${failpoint}: triggered $(q "SELECT enabled = 0 FROM system.fail_points WHERE name = '${failpoint}'")," \
        "log entries +$(($(log_entries "$src_root") - src_before)) +$(($(log_entries "$dst_root") - dst_before)), $(contents)"
done

# Runs a move, and the statements `$2` before its final commit.
function with_conflict()
{
    refill
    echo "-- $1"
    q "SYSTEM ENABLE FAILPOINT scmt_op_before_final_commit"
    q "ALTER TABLE src MOVE PARTITION 0 TO TABLE dst" 2>&1 | grep -o -m1 -E "ABORTED|SUPPORT_IS_DISABLED" &
    wait_pause scmt_op_before_final_commit
    q "$2"
    q "SYSTEM DISABLE FAILPOINT scmt_op_before_final_commit"
    wait
    contents
}

with_conflict "an insert stays in the source" "INSERT INTO src (k, p) SELECT 100, 0"
with_conflict "a merge: its result is moved" "OPTIMIZE TABLE src PARTITION 0 FINAL"
q "SELECT 'level', max(level), 'parts', count() FROM system.parts WHERE database = currentDatabase() AND table = 'dst' AND active"
with_conflict "a merge with a later insert is moved whole" "INSERT INTO src (k, p) SELECT 100, 0; OPTIMIZE TABLE src PARTITION 0 FINAL"
with_conflict "a finished mutation is moved" "ALTER TABLE src DELETE WHERE k < 5"
with_conflict "a pending mutation does not follow the parts" "SYSTEM STOP MERGES src; ALTER TABLE src DELETE WHERE k < 5 SETTINGS mutations_sync = 0"
q "SYSTEM START MERGES src"
with_conflict "DROP PARTITION: nothing is left to move" "ALTER TABLE src DROP PARTITION 0"
with_conflict "TRUNCATE: nothing is left to move" "TRUNCATE TABLE src"
with_conflict "DROP PARTITION and a new insert, which stays" "ALTER TABLE src DROP PARTITION 0; INSERT INTO src (k, p) SELECT 100, 0"
with_conflict "a lightweight update that is not applied: the move is refused" "UPDATE src SET v = 1 WHERE k = 7"
q "SELECT 'updated rows', (SELECT sum(v) FROM src), (SELECT sum(v) FROM dst)"
with_conflict "a lightweight update that a merge applied is moved" "UPDATE src SET v = 1 WHERE k = 7; OPTIMIZE TABLE src PARTITION 0 FINAL"
q "SELECT 'updated rows', (SELECT sum(v) FROM src), (SELECT sum(v) FROM dst)"
with_conflict "the parts are detached and attached again: they are new parts" "ALTER TABLE src DETACH PARTITION 0; ALTER TABLE src ATTACH PARTITION 0"
with_conflict "the parts are attached from the source to another table: both tables have them" "ALTER TABLE dst2 ATTACH PARTITION 0 FROM src"
q "SELECT 'dst2', count() FROM dst2"
with_conflict "the parts are moved to another table: they are not moved again" "ALTER TABLE src MOVE PARTITION 0 TO TABLE dst2"
q "SELECT 'dst2', count() FROM dst2"
with_conflict "a new layout of the source, which has no effect on the parts yet" "ALTER TABLE src ADD COLUMN c UInt8"
q "ALTER TABLE src DROP COLUMN c"
with_conflict "a new layout of the source, and the parts change" "ALTER TABLE src ADD COLUMN c UInt8; OPTIMIZE TABLE src PARTITION 0 FINAL"
q "ALTER TABLE src DROP COLUMN c"
with_conflict "a range drop of the target: the commit is sent again on a new basis" "ALTER TABLE dst DROP PARTITION 0"
with_conflict "a new layout of the target" "ALTER TABLE dst ADD COLUMN c UInt8"
q "ALTER TABLE dst DROP COLUMN c"

echo "-- a type change of both tables that is not applied to the parts of the source yet"
refill
q "SYSTEM STOP MERGES src; ALTER TABLE src MODIFY COLUMN v UInt32 SETTINGS alter_sync = 0; ALTER TABLE dst MODIFY COLUMN v UInt32"
q "ALTER TABLE src MOVE PARTITION 0 TO TABLE dst" 2>&1 | grep -o -m1 "SUPPORT_IS_DISABLED"
contents
q "SYSTEM START MERGES src; TRUNCATE TABLE src; ALTER TABLE dst2 MODIFY COLUMN v UInt32"

echo "-- tables on different Keeper clusters"
refill
q "SYSTEM ENABLE FAILPOINT scmt_attach_from_another_cluster"
q "ALTER TABLE src MOVE PARTITION 0 TO TABLE dst" 2>&1 | grep -o -m1 "SUPPORT_IS_DISABLED"
q "SYSTEM DISABLE FAILPOINT scmt_attach_from_another_cluster"
contents

echo "-- after a restart"
q "ALTER TABLE src MOVE PARTITION 0 TO TABLE dst"
for table in src dst dst2; do
    q "DETACH TABLE ${table} SYNC"
    q "ATTACH TABLE ${table}"
    q "SYSTEM CHECK SCMT CATALOG ${table}"
done
contents
q "CHECK TABLE dst SETTINGS check_query_single_value_result = 1"
