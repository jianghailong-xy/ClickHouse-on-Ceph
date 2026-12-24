#!/usr/bin/env bash
# Tags: no-ordinary-database, no-fasttest, no-parallel
# no-ordinary-database: `SharedCatalogMergeTree` requires a table UUID.
# no-fasttest: needs Keeper and `s3_disk`.
# no-parallel: a GC round acts on the catalogs of all tables of the server, and the test arms the server-global failpoints
# `scmt_gc_snapshot_every_commit` and `scmt_merge_executor_idle`.
#
# P1.17: GC publishes a snapshot of the catalog, truncates the log below it and deletes the entries (design section 5.8). A node
# that attaches the table afterwards starts from the snapshot: it has the same parts, detached parts, patch parts, metadata,
# mutations with their history, and deduplication as before, applies the commits after the snapshot, and the next snapshots
# reuse the objects of the partitions that did not change. A table whose snapshot is damaged does not serve until the snapshot
# can be read.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

disk_path="${CLICKHOUSE_DISKS_FILES%/}/${CLICKHOUSE_TEST_UNIQUE_NAME}_blobs/"
rm -rf "$disk_path"

cleanup()
{
    for failpoint in scmt_gc_snapshot_every_commit scmt_merge_executor_idle; do
        $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT ${failpoint}" >/dev/null 2>&1 || true
    done
    $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS scmt_snap SYNC" >/dev/null 2>&1 || true
    # GC purges the catalog, which needs the snapshots, before the directory of the disk is removed.
    [ -n "${uuid:-}" ] && for _ in $(seq 1 100); do
        [ "$($CLICKHOUSE_CLIENT -q "SELECT count() FROM system.zookeeper WHERE path = '/clickhouse/scmt/tables' AND name = '${uuid}'")" == 0 ] && break
        $CLICKHOUSE_CLIENT --send_logs_level=fatal -q "SYSTEM SCMT GC" >/dev/null 2>&1
        sleep 0.1
    done
    rm -rf "$disk_path"
}
trap cleanup EXIT

SETTINGS="--async_insert=0 --max_insert_threads=1 --optimize_on_insert=0 --insert_keeper_fault_injection_probability=0 --scmt_keeper_fault_injection_probability=0 --mutations_sync=1 --alter_sync=1 --enable_lightweight_update=1 --alter_update_mode=heavy --apply_patch_parts=1 --optimize_throw_if_noop=0 --optimize_skip_merged_partitions=0 --insert_deduplicate=1 --deduplicate_insert=backward_compatible_choice"

function q()
{
    $CLICKHOUSE_CLIENT $SETTINGS -q "$1"
}

catalog="FROM system.scmt_catalog WHERE database = currentDatabase() AND table = 'scmt_snap'"

# Rounds until the latest snapshot is at the applied position, and the whole log below it is deleted: the entry of the position
# itself is left, which is the last one of its group.
function snapshot()
{
    local state=""
    for _ in $(seq 1 300); do
        $CLICKHOUSE_CLIENT --send_logs_level=fatal -q "SYSTEM SCMT GC" > /dev/null 2>&1
        state=$(q "SELECT snapshot_position = applied_position, truncated_below = applied_position, lag,
            (SELECT count() FROM system.zookeeper WHERE path = '${root}/log') $catalog")
        [ "$state" == "1	1	0	1" ] && break
        sleep 0.1
    done
    echo "snapshot at the tip, truncated, lag, log entries: ${state}"
}

function table_state()
{
    q "SELECT p, count(), sum(k), sum(v), sum(w) FROM scmt_snap GROUP BY p ORDER BY p"
    q "SELECT name, partition_id, rows, level, data_version, uuid FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_snap' AND active ORDER BY name"
    q "SELECT name, partition_id, reason FROM system.detached_parts WHERE database = currentDatabase() AND table = 'scmt_snap' ORDER BY name"
    q "SELECT mutation_id, command, create_time, parts_to_do_names, is_done, is_killed FROM system.mutations WHERE database = currentDatabase() AND table = 'scmt_snap' ORDER BY mutation_id"
    q "SHOW CREATE TABLE scmt_snap"
}

function attach_again()
{
    local before after
    before=$(table_state)
    q "DETACH TABLE scmt_snap SYNC"
    q "ATTACH TABLE scmt_snap"
    after=$(table_state)
    [ "$before" == "$after" ] && echo "the state after ATTACH is the same" || diff <(echo "$before") <(echo "$after")
}

for disk in "disk(name = '${CLICKHOUSE_TEST_UNIQUE_NAME}', type = 'object_storage', object_storage_type = 'local_blob_storage', metadata_type = 'local', path = '${disk_path}')" "'s3_disk'"
do
    [ "$disk" == "'s3_disk'" ] && echo "== s3_disk" || echo "== local_blob_storage"
    q "DROP TABLE IF EXISTS scmt_snap SYNC"
    q "CREATE TABLE scmt_snap (k UInt64, p UInt8, v UInt64) ENGINE = SharedCatalogMergeTree PARTITION BY p ORDER BY k
        SETTINGS disk = ${disk}, merges_executor = 'local', enable_block_number_column = 1, enable_block_offset_column = 1,
            max_bytes_to_merge_at_max_space_in_pool = 1, remove_unused_patch_parts = 0" || exit 1
    uuid=$(q "SELECT uuid FROM system.tables WHERE database = currentDatabase() AND name = 'scmt_snap'")
    root="/clickhouse/scmt/tables/${uuid}"

    # Merges, mutations (finished and killed), a change of the columns, patch parts, a dropped and a detached partition.
    for p in 1 2 3 4; do
        q "INSERT INTO scmt_snap SELECT number, $p, 0 FROM numbers(10)"
        q "INSERT INTO scmt_snap SELECT number, $p, 0 FROM numbers(10, 10)"
    done
    q "OPTIMIZE TABLE scmt_snap PARTITION 1 FINAL"
    q "ALTER TABLE scmt_snap UPDATE v = v + 1 WHERE p != 4"
    q "ALTER TABLE scmt_snap ADD COLUMN w UInt64 DEFAULT k * 2"
    q "UPDATE scmt_snap SET v = v + 10 WHERE p = 2 AND k < 5"
    q "INSERT INTO scmt_snap (k, p, v) VALUES (0, 3, 0), (1, 3, 0)"
    q "ALTER TABLE scmt_snap DROP PARTITION 3"
    q "ALTER TABLE scmt_snap DETACH PARTITION 4"
    q "INSERT INTO scmt_snap (k, p, v) VALUES (0, 5, 0), (1, 5, 0)"
    # The next mutations stay pending while the table is attached again.
    q "SYSTEM ENABLE FAILPOINT scmt_merge_executor_idle"
    q "ALTER TABLE scmt_snap UPDATE v = 0 WHERE k = 1 SETTINGS mutations_sync = 0"
    q "KILL MUTATION WHERE database = currentDatabase() AND table = 'scmt_snap' AND NOT is_done" > /dev/null
    q "ALTER TABLE scmt_snap UPDATE v = v + 100 WHERE k = 2 SETTINGS mutations_sync = 0"

    q "SELECT snapshot_position, snapshot_root, truncated_below $catalog"
    q "SYSTEM ENABLE FAILPOINT scmt_gc_snapshot_every_commit"
    snapshot
    q "SELECT snapshot_root LIKE 'snapshots/${uuid}/%/root.bin' $catalog"
    # The dropped partition 3 has an object only while its parts are not collected.
    [ -d "$disk_path" ] && find "$disk_path" -type f -path "*snapshots/${uuid}*" -printf '%f\n' | sort | sed 's/^patch.*/patch/' | grep -vx 3
    attach_again
    q "SELECT p, count(), sum(k), sum(v), sum(w) FROM scmt_snap GROUP BY p ORDER BY p"
    q "SELECT command, is_done, is_killed FROM system.mutations WHERE database = currentDatabase() AND table = 'scmt_snap' ORDER BY mutation_id"

    echo "-- the pending mutation goes on, and the detached parts are attached"
    q "SYSTEM DISABLE FAILPOINT scmt_merge_executor_idle"
    for _ in $(seq 1 600); do
        [ "$(q "SELECT count() FROM system.mutations WHERE database = currentDatabase() AND table = 'scmt_snap' AND NOT is_done")" == 0 ] && break
        sleep 0.1
    done
    q "ALTER TABLE scmt_snap ATTACH PARTITION 4"
    q "SELECT p, count(), sum(k), sum(v), sum(w) FROM scmt_snap GROUP BY p ORDER BY p"

    echo "-- deduplication, before and after the partition was dropped"
    q "INSERT INTO scmt_snap (k, p, v) VALUES (0, 5, 0), (1, 5, 0)"
    q "INSERT INTO scmt_snap (k, p, v) VALUES (0, 3, 0), (1, 3, 0)"
    q "SELECT p, count() FROM scmt_snap WHERE p IN (3, 5) GROUP BY p ORDER BY p"

    echo "-- the commits after the snapshot are applied from the log, then in the next snapshot"
    q "SELECT snapshot_position < applied_position $catalog"
    attach_again
    snapshot
    attach_again

    if [ -d "$disk_path" ] && [ "$disk" != "'s3_disk'" ]; then
        echo "-- a snapshot that cannot be read"
        q "DETACH TABLE scmt_snap SYNC"
        snapshot_root=$(q "SELECT extract(value, 'snapshots/${uuid}/[0-9]+-[0-9]+/root.bin') FROM system.zookeeper WHERE path = '${root}' AND name = 'snapshot'")
        file=$(find "$disk_path" -type f -path "*${snapshot_root}")
        cp "$file" "${file}.saved"
        truncate -s -1 "$file"
        $CLICKHOUSE_CLIENT --send_logs_level=fatal -q "ATTACH TABLE scmt_snap"
        q "SELECT count() FROM scmt_snap" 2>&1 | grep -o -m1 "SCMT_TABLE_NOT_SERVED"
        q "INSERT INTO scmt_snap (k, p, v) VALUES (1000, 1, 0)" 2>&1 | grep -o -m1 "SCMT_TABLE_NOT_SERVED"
        mv "${file}.saved" "$file"
        for _ in $(seq 1 600); do
            q "SELECT p, count(), sum(k), sum(v), sum(w) FROM scmt_snap GROUP BY p ORDER BY p" 2>/dev/null && break
            sleep 0.1
        done
    fi
    cleanup
done
