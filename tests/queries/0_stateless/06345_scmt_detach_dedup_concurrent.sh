#!/usr/bin/env bash
# Tags: no-ordinary-database, no-fasttest, no-parallel
# no-ordinary-database: `SharedCatalogMergeTree` requires a table UUID.
# no-fasttest: needs Keeper.
# no-parallel: arms server-global failpoints.
#
# P5.3: commits of others between the basis of a `DETACH` or `ATTACH` and its `multi` (protocol sections 7.4, 7.6, 11.6): an insert, a
# merge, a drop, a lightweight update, and an `ALTER` that converts the data. An insert that is not detached keeps its deduplication
# hash; those of the detached parts are cleared.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

disk_name="${CLICKHOUSE_TEST_UNIQUE_NAME}_detach"
disk_path="${CLICKHOUSE_DISKS_FILES%/}/${CLICKHOUSE_TEST_UNIQUE_NAME}_detach_blobs/"
disk_definition="disk = disk(name = '${disk_name}', type = 'object_storage', object_storage_type = 'local_blob_storage', metadata_type = 'local', path = '${disk_path}')"
rm -rf "$disk_path"
result_file="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_result"

function cleanup()
{
    for failpoint in scmt_detach_after_basis; do
        $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT ${failpoint}" >/dev/null 2>&1 || true
    done
    wait
    $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS scmt_detach SYNC" >/dev/null 2>&1 || true
    rm -rf "$disk_path" "$result_file"
}
trap cleanup EXIT

SETTINGS="--async_insert=0 --max_insert_threads=1 --optimize_on_insert=0 --insert_deduplicate=1 --deduplicate_insert=backward_compatible_choice --insert_keeper_fault_injection_probability=0 --scmt_keeper_fault_injection_probability=0 --enable_lightweight_update=1 --mutations_sync=1 --alter_sync=1 --allow_drop_detached=1"

function q()
{
    $CLICKHOUSE_CLIENT $SETTINGS -q "$1"
}

function detached()
{
    q "SELECT count() FROM system.detached_parts WHERE database = currentDatabase() AND table = 'scmt_detach'"
}

function create_table()
{
    q "DROP TABLE IF EXISTS scmt_detach SYNC"
    q "CREATE TABLE scmt_detach (k UInt64, a UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k
       SETTINGS ${disk_definition}, merges_executor = 'local', max_bytes_to_merge_at_max_space_in_pool = 1,
           enable_block_number_column = 1, enable_block_offset_column = 1"
}

# Runs the query `$1`, and `$2` after it took its basis. Prints the error of `$1`, if any.
function between_basis_and_commit()
{
    q "SYSTEM ENABLE FAILPOINT scmt_detach_after_basis"
    q "$1" > "$result_file" 2>&1 &
    local pid=$!
    q "SYSTEM WAIT FAILPOINT scmt_detach_after_basis PAUSE"
    q "$2"
    q "SYSTEM DISABLE FAILPOINT scmt_detach_after_basis"
    wait "$pid"
    grep -o -m1 -E "\([A-Z_]+\)" "$result_file" | tail -n 1
}

function rows()
{
    q "SELECT count(), sum(k), sum(toUInt64(a)) FROM scmt_detach" | tr '\t' ' '
}

echo "-- an insert after the basis is not detached, and a retry of it is deduplicated"
create_table
q "INSERT INTO scmt_detach VALUES (1, 1)"
q "INSERT INTO scmt_detach VALUES (2, 2)"
between_basis_and_commit "ALTER TABLE scmt_detach DETACH PARTITION tuple()" "INSERT INTO scmt_detach VALUES (3, 3)"
echo "rows $(rows), detached $(detached)"
q "INSERT INTO scmt_detach VALUES (3, 3)"
echo "after the retry of the new insert: rows $(rows)"
q "INSERT INTO scmt_detach VALUES (1, 1)"
echo "after the insert of detached data: rows $(rows)"

echo "-- a merge and an insert after the basis: DETACH PARTITION detaches the result of the merge only, DETACH PART fails"
create_table
q "INSERT INTO scmt_detach VALUES (1, 1)"
q "INSERT INTO scmt_detach VALUES (2, 2)"
between_basis_and_commit "ALTER TABLE scmt_detach DETACH PARTITION tuple()" "OPTIMIZE TABLE scmt_detach FINAL; INSERT INTO scmt_detach VALUES (3, 3)"
echo "rows $(rows), detached $(detached)"
q "ALTER TABLE scmt_detach ATTACH PARTITION tuple()"
echo "rows $(rows)"
q "INSERT INTO scmt_detach VALUES (4, 4)"
part=$(q "SELECT name FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_detach' AND active ORDER BY min_block_number LIMIT 1")
between_basis_and_commit "ALTER TABLE scmt_detach DETACH PART '${part}'" "OPTIMIZE TABLE scmt_detach FINAL"
echo "rows $(rows), detached $(detached)"

echo "-- a lightweight update after the basis: the fence of the patch parts stops the detach"
between_basis_and_commit "ALTER TABLE scmt_detach DETACH PARTITION tuple()" "UPDATE scmt_detach SET a = a + 10 WHERE k = 1"
echo "rows $(rows), detached $(detached)"

echo "-- a drop after the basis: nothing is detached"
# A new table: a `DETACH` of the old one is refused before the failpoint, because of the lightweight update.
create_table
q "INSERT INTO scmt_detach VALUES (1, 1)"
between_basis_and_commit "ALTER TABLE scmt_detach DETACH PARTITION tuple()" "TRUNCATE TABLE scmt_detach"
echo "rows $(rows), detached $(detached)"

echo "-- two commands on the same detached part: one of them fails"
create_table
q "INSERT INTO scmt_detach VALUES (1, 1)"
q "ALTER TABLE scmt_detach DETACH PARTITION tuple()"
part=$(q "SELECT name FROM system.detached_parts WHERE database = currentDatabase() AND table = 'scmt_detach'")
between_basis_and_commit "ALTER TABLE scmt_detach ATTACH PART '${part}'" "ALTER TABLE scmt_detach DROP DETACHED PARTITION ALL"
echo "rows $(rows), detached $(detached)"

echo "-- an ALTER that converts the data after the basis: the attach is refused"
create_table
q "INSERT INTO scmt_detach VALUES (1, 1)"
q "ALTER TABLE scmt_detach DETACH PARTITION tuple()"
between_basis_and_commit "ALTER TABLE scmt_detach ATTACH PARTITION tuple()" "ALTER TABLE scmt_detach MODIFY COLUMN a String"
echo "rows $(rows), detached $(detached)"
q "SYSTEM CHECK SCMT CATALOG scmt_detach"
