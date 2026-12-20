#!/usr/bin/env bash
# Tags: no-ordinary-database, no-fasttest, no-parallel
# no-ordinary-database: `SharedCatalogMergeTree` requires a table UUID.
# no-fasttest: needs Keeper.
# no-parallel: a GC round acts on the catalogs of all tables of the server, and the test tells the blobsets of its table
# from the others by listing the whole catalog.
#
# P2.6: a mutation of a wide part writes only the files it changes, and its result refers to the blobset of the source for
# the others (design section 9.1, protocol section 7.2). GC collects the source part and keeps its blobset as long as a
# mutated part refers to it, over several mutations, and deletes it once no part does.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# A server that restarted moments ago is not the GC leader until the Keeper session of its previous process expires and
# that process's candidate goes away.
for _ in $(seq 1 1200); do
    $CLICKHOUSE_CLIENT --send_logs_level=fatal -q "SYSTEM SCMT GC" > /dev/null 2>&1 && break
    sleep 0.1
done

disk_name="${CLICKHOUSE_TEST_UNIQUE_NAME}_mgc"
disk_path="${CLICKHOUSE_DISKS_FILES%/}/${CLICKHOUSE_TEST_UNIQUE_NAME}_mgc_blobs/"
disk_definition="disk = disk(name = '${disk_name}', type = 'object_storage', object_storage_type = 'local_blob_storage', metadata_type = 'local', path = '${disk_path}')"
rm -rf "$disk_path"

cleanup()
{
    $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS scmt_mgc SYNC" >/dev/null 2>&1 || true
    rm -rf "$disk_path"
}
trap cleanup EXIT

# Single-part inserts, no random Keeper faults, synchronous mutations that rewrite only the updated columns, and an
# `OPTIMIZE ... FINAL` that merges the only part of a partition again.
SETTINGS="--async_insert=0 --max_insert_threads=1 --optimize_on_insert=0 --insert_keeper_fault_injection_probability=0 --scmt_keeper_fault_injection_probability=0 --mutations_sync=2 --lightweight_deletes_sync=2 --lightweight_delete_mode=alter_update --optimize_skip_merged_partitions=0"

function q()
{
    $CLICKHOUSE_CLIENT $SETTINGS -q "$1"
}

# The part is wide with a file per column: only then are the files of a source reused. No `_block_number` column: the first
# mutation would write it, and the later parts would refer to the blobset of that mutation for it.
$CLICKHOUSE_CLIENT -q "
    DROP TABLE IF EXISTS scmt_mgc SYNC;
    CREATE TABLE scmt_mgc (k UInt64, a UInt64, b String) ENGINE = SharedCatalogMergeTree ORDER BY k
    SETTINGS ${disk_definition}, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0,
        enable_block_number_column = 0, enable_block_offset_column = 0;
" || exit 1

function list_blobsets()
{
    q "SELECT name FROM system.zookeeper WHERE path = '/clickhouse/scmt/blobsets' ORDER BY name"
}

# The blobsets of the table in the order of their creation.
blobsets=()
known_blobsets=$(list_blobsets)
function remember_new_blobset()
{
    local current_blobsets
    current_blobsets=$(list_blobsets)
    blobsets+=("$(comm -13 <(echo "$known_blobsets") <(echo "$current_blobsets"))")
    known_blobsets=$current_blobsets
}

# For each blobset: its state (`-` once its node is gone), the number of parts that refer to it, and whether it still has
# objects on the disk.
function blobset_states()
{
    local states="" b state refs files
    for b in "${blobsets[@]}"; do
        state=$(q "SELECT substring(value, 2, 1) FROM system.zookeeper WHERE path = '/clickhouse/scmt/blobsets' AND name = '${b}'")
        refs=$(q "SELECT count() FROM system.zookeeper WHERE path = '/clickhouse/scmt/blobsets/${b}/refs'" 2>/dev/null)
        files=$(find "$disk_path" -type f -path "*${b}*" | wc -l)
        states="${states}${state:--}${state:+${refs}}$([ "$files" -gt 0 ] && echo '+' || echo '0') "
    done
    echo "${states% }"
}

# Runs GC rounds until the blobsets are in the expected states: readers publish their positions every second, and GC keeps
# what a reader may still read.
function gc_until_states()
{
    local expected=$1 result=""
    for _ in $(seq 1 100); do
        $CLICKHOUSE_CLIENT --send_logs_level=fatal -q "SYSTEM SCMT GC"
        result=$(blobset_states)
        [ "$result" == "$expected" ] && break
        sleep 0.2
    done
    echo "$result"
}

check_rows="SELECT count(), sum(k), sum(a), sum(length(b)) FROM scmt_mgc"

echo "-- the insert writes one blobset"
q "INSERT INTO scmt_mgc SELECT number, number, repeat('x', 100) FROM numbers(1000)"
remember_new_blobset
blobset_states
insert_size=$(find "$disk_path" -type f -path "*${blobsets[0]}*" -printf '%s\n' | awk '{ s += $1 } END { print s }')

echo "-- a mutation of one column: the result refers to its own blobset and to that of the source"
q "ALTER TABLE scmt_mgc UPDATE a = a + 1 WHERE 1"
remember_new_blobset
gc_until_states "C1+ C1+"
echo "column b is not written again: $([ "$(find "$disk_path" -type f -path "*${blobsets[1]}*" | wc -l)" -lt "$(find "$disk_path" -type f -path "*${blobsets[0]}*" | wc -l)" ] && [ "$insert_size" -gt 0 ] && echo 1 || echo 0)"
q "$check_rows"

echo "-- a second and a third mutation, one of them a lightweight DELETE: the references go on to the new parts"
q "ALTER TABLE scmt_mgc UPDATE a = a + 1 WHERE 1"
remember_new_blobset
q "DELETE FROM scmt_mgc WHERE k = 0"
remember_new_blobset
# The blobset of the first mutation held column `a`, which the second one wrote again: nothing refers to it any more.
gc_until_states "C1+ -0 C1+ C1+"
q "$check_rows"

echo "-- the same after a restart of the table, which reads the manifests again"
q "DETACH TABLE scmt_mgc SYNC"
q "ATTACH TABLE scmt_mgc"
q "$check_rows SETTINGS use_uncompressed_cache = 0"
q "SYSTEM CHECK SCMT CATALOG scmt_mgc"

echo "-- a merge writes every file: GC deletes the blobsets of the mutated part"
q "OPTIMIZE TABLE scmt_mgc FINAL"
remember_new_blobset
gc_until_states "-0 -0 -0 -0 C1+"
q "$check_rows"
q "SYSTEM CHECK SCMT CATALOG scmt_mgc"
