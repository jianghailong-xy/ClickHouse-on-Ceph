#!/usr/bin/env bash
# Tags: no-ordinary-database, no-fasttest, no-parallel
# no-ordinary-database: `SharedCatalogMergeTree` requires a table UUID.
# no-fasttest: needs Keeper.
# no-parallel: arms a server-global failpoint that pauses the next lightweight update, whichever table it is on.
#
# P2.8: a lightweight update is computed at a catalog position `P` and committed only if nothing it depends on was committed
# after `P` (design section 9.3, protocol section 7.11): a mutation, a range drop and another update of the same partitions
# make it compute again, and an insert, a merge and an update of another partition do not. The update reads at `P`: rows
# inserted after `P` are not updated. `a = a + 1` and `a = a * 10` do
# not commute, so a lost or misplaced change shows in the values.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

disk_name="${CLICKHOUSE_TEST_UNIQUE_NAME}_lwc"
disk_path="${CLICKHOUSE_DISKS_FILES%/}/${CLICKHOUSE_TEST_UNIQUE_NAME}_lwc_blobs/"
disk_definition="disk = disk(name = '${disk_name}', type = 'object_storage', object_storage_type = 'local_blob_storage', metadata_type = 'local', path = '${disk_path}')"
rm -rf "$disk_path"

# Before the update reads, and after it computed and wrote the patch parts.
before_read="scmt_patch_after_basis"
before_commit="scmt_patch_between_p_and_q"
cleanup()
{
    $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT ${before_read}" >/dev/null 2>&1 || true
    $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT ${before_commit}" >/dev/null 2>&1 || true
    wait
    $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS scmt_lwc SYNC" >/dev/null 2>&1 || true
    rm -rf "$disk_path"
}
trap cleanup EXIT

SETTINGS="--async_insert=0 --max_insert_threads=1 --optimize_on_insert=0 --insert_keeper_fault_injection_probability=0 --scmt_keeper_fault_injection_probability=0 --enable_lightweight_update=1 --alter_update_mode=heavy --mutations_sync=0 --apply_patch_parts=1 --apply_mutations_on_fly=1 --optimize_throw_if_noop=0"

function q()
{
    $CLICKHOUSE_CLIENT $SETTINGS -q "$1"
}

function create_table()
{
    q "DROP TABLE IF EXISTS scmt_lwc SYNC"
    q "CREATE TABLE scmt_lwc (k UInt64, p UInt8, a UInt64) ENGINE = SharedCatalogMergeTree PARTITION BY p ORDER BY k
       SETTINGS ${disk_definition}, enable_block_number_column = 1, enable_block_offset_column = 1"
    q "INSERT INTO scmt_lwc SELECT number, 0, 1 FROM numbers(10)"
    q "INSERT INTO scmt_lwc SELECT number, 1, 1 FROM numbers(10)"
}

# Commits the query `$2` between `P` and `Q` of `UPDATE a = a + 1 $3`, at the failpoint `$4`.
function commit_in_between()
{
    echo "-- $1"
    create_table
    local failpoint="${4:-$before_commit}"
    local query_id="${CLICKHOUSE_TEST_UNIQUE_NAME}_${RANDOM}_${RANDOM}"
    q "SYSTEM ENABLE FAILPOINT ${failpoint}"
    $CLICKHOUSE_CLIENT $SETTINGS --query_id "$query_id" -q "UPDATE scmt_lwc SET a = a + 1 $3" &
    q "SYSTEM WAIT FAILPOINT ${failpoint} PAUSE"
    q "$2"
    q "SYSTEM NOTIFY FAILPOINT ${failpoint}"
    wait
    q "SELECT p, a, count() FROM scmt_lwc GROUP BY p, a ORDER BY p, a"
    q "SYSTEM FLUSH LOGS query_log"
    q "SELECT 'conflicts', ProfileEvents['SharedCatalogLightweightUpdateConflicts'] FROM system.query_log
       WHERE current_database = currentDatabase() AND event_date >= yesterday() AND query_id = '${query_id}' AND type = 'QueryFinish'"
    q "SYSTEM CHECK SCMT CATALOG scmt_lwc"
}

commit_in_between "a mutation" "ALTER TABLE scmt_lwc UPDATE a = a * 10 WHERE 1" "WHERE 1"
commit_in_between "a mutation of another partition" "ALTER TABLE scmt_lwc UPDATE a = a * 10 IN PARTITION 1 WHERE 1" "WHERE p = 0"
commit_in_between "an update of one of the partitions" "UPDATE scmt_lwc SET a = a * 10 WHERE p = 1" "WHERE 1"
commit_in_between "an update of other rows of the partition" "UPDATE scmt_lwc SET a = a * 10 WHERE p = 0 AND k < 5" "WHERE p = 0 AND k >= 5"
commit_in_between "DROP PARTITION of one of the partitions" "ALTER TABLE scmt_lwc DROP PARTITION 1" "WHERE 1"
commit_in_between "TRUNCATE" "TRUNCATE TABLE scmt_lwc" "WHERE 1"
commit_in_between "an update of another partition does not conflict" "UPDATE scmt_lwc SET a = a * 10 WHERE p = 1" "WHERE p = 0"
commit_in_between "DROP PARTITION of another partition does not conflict" "ALTER TABLE scmt_lwc DROP PARTITION 1" "WHERE p = 0"
commit_in_between "an insert and a merge do not conflict" "
    INSERT INTO scmt_lwc SELECT number, 0, 5 FROM numbers(10);
    OPTIMIZE TABLE scmt_lwc PARTITION 0 FINAL;
" "WHERE 1"
q "SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_lwc' AND active AND partition_id = '0'"

# The merged part has the rows of both inserts and the data version of the first one, which is below the version of the update:
# the patch part is applied to it, and must not have the rows of the second insert.
commit_in_between "rows inserted after P are not updated" "
    INSERT INTO scmt_lwc SELECT number, 0, 5 FROM numbers(10);
    OPTIMIZE TABLE scmt_lwc PARTITION 0 FINAL;
" "WHERE p = 0" "$before_read"
commit_in_between "a subquery does not see rows inserted after P" "INSERT INTO scmt_lwc SELECT number, 0, 5 FROM numbers(10)" \
    "WHERE p = 1 AND (SELECT count() FROM scmt_lwc) = 20" "$before_read"

echo "-- concurrent updates, mutations and merges: every one of them is applied once"
for mode in sync auto async; do
    create_table
    function update_in_loop()
    {
        for _ in 1 2 3 4 5; do
            $CLICKHOUSE_CLIENT $SETTINGS --update_parallel_mode="$mode" -q "UPDATE scmt_lwc SET a = a + 1 WHERE 1"
        done
    }
    update_in_loop & update_in_loop & update_in_loop & update_in_loop &
    for _ in 1 2 3; do
        q "ALTER TABLE scmt_lwc UPDATE a = a + 100 WHERE 1"
        q "OPTIMIZE TABLE scmt_lwc"
    done
    wait
    echo "${mode}: $(q "SELECT count(), min(a), max(a) FROM scmt_lwc")"
    q "ALTER TABLE scmt_lwc UPDATE a = a + 1000 WHERE 1 SETTINGS mutations_sync = 2"
    q "OPTIMIZE TABLE scmt_lwc FINAL"
    echo "${mode}: $(q "SELECT count(), min(a), max(a) FROM scmt_lwc SETTINGS apply_patch_parts = 0, apply_mutations_on_fly = 0")"
    q "SYSTEM CHECK SCMT CATALOG scmt_lwc"
done
