#!/usr/bin/env bash
# Tags: no-ordinary-database, no-fasttest, no-parallel
# no-ordinary-database: `SharedCatalogMergeTree` requires a table UUID.
# no-fasttest: needs Keeper.
# no-parallel: a GC round acts on the catalogs of all tables of the server, and the test tells the blobsets of its table
# from the others by listing the whole catalog.
#
# P5.1: garbage collection of the objects of projections (design section 5.6). A mutated part refers to the projections that it
# does not change in the blobset of its source, and GC keeps that blobset for them. A projection that is rebuilt from several
# blocks leaves the objects of the blocks in the blobset of the part, without a reference in its manifest: GC deletes them with
# the blobset.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# A server that restarted moments ago is not the GC leader until the Keeper session of its previous process expires and
# that process's candidate goes away.
for _ in $(seq 1 1200); do
    $CLICKHOUSE_CLIENT --send_logs_level=fatal -q "SYSTEM SCMT GC" > /dev/null 2>&1 && break
    sleep 0.1
done

disk_name="${CLICKHOUSE_TEST_UNIQUE_NAME}_pgc"
disk_path="${CLICKHOUSE_DISKS_FILES%/}/${CLICKHOUSE_TEST_UNIQUE_NAME}_pgc_blobs/"
disk_definition="disk = disk(name = '${disk_name}', type = 'object_storage', object_storage_type = 'local_blob_storage', metadata_type = 'local', path = '${disk_path}')"
rm -rf "$disk_path"

cleanup()
{
    $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS scmt_pgc SYNC" >/dev/null 2>&1 || true
    rm -rf "$disk_path"
}
trap cleanup EXIT

# Single-part inserts, no random Keeper faults, synchronous mutations, and an `OPTIMIZE ... FINAL` that merges a single part again.
SETTINGS="--async_insert=0 --max_insert_threads=1 --optimize_on_insert=0 --insert_keeper_fault_injection_probability=0 --scmt_keeper_fault_injection_probability=0 --mutations_sync=2 --alter_update_mode=heavy --optimize_skip_merged_partitions=0 --optimize_use_projections=1 --enable_parallel_replicas=0"

function q()
{
    $CLICKHOUSE_CLIENT $SETTINGS -q "$1"
}

# A wide part, so that a mutation reuses files. No `_block_number` column: the first mutation would write it, and the later
# parts would refer to the blobset of that mutation for it.
# No sparse columns: with random settings the number of defaults is an estimate, and `k` has one, so that two merges of the same
# rows can write different numbers of files.
$CLICKHOUSE_CLIENT -q "
    DROP TABLE IF EXISTS scmt_pgc SYNC;
    CREATE TABLE scmt_pgc (k UInt64, a UInt64, v UInt64, PROJECTION by_v (SELECT v, k ORDER BY v))
    ENGINE = SharedCatalogMergeTree ORDER BY k
    SETTINGS ${disk_definition}, merges_executor = 'local', min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0,
        enable_block_number_column = 0, enable_block_offset_column = 0, ratio_of_defaults_for_sparse_serialization = 1, max_bytes_to_merge_at_max_space_in_pool = 1,
        deduplicate_merge_projection_mode = 'rebuild';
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
    local result="" b state files names paths
    declare -A states refs
    names=$(printf "'%s'," "${blobsets[@]}")
    while read -r b state; do
        states[$b]=$state
    done < <(q "SELECT name, substring(value, 2, 1) FROM system.zookeeper WHERE path = '/clickhouse/scmt/blobsets' AND name IN (${names%,})")
    paths=$(printf "'/clickhouse/scmt/blobsets/%s/refs'," "${!states[@]}")
    while read -r b; do
        refs[$b]=$((${refs[$b]:-0} + 1))
    done < <(q "SELECT splitByChar('/', path)[5] FROM system.zookeeper WHERE path IN (${paths%,})")
    for b in "${blobsets[@]}"; do
        files=$(find "$disk_path" -type f -path "*${b}*" | wc -l)
        result="${result}${states[$b]:--}${states[$b]:+${refs[$b]:-0}}$([ "$files" -gt 0 ] && echo '+' || echo '0') "
    done
    echo "${result% }"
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
    [ "$result" == "$expected" ] || exit 1
}

# The objects of a blobset, without its manifest and journal.
function count_blobs()
{
    find "$disk_path" -type f -path "*${1}*" -not -path '*manifests/*' -not -path '*journals/*' -not -path '*commits/*' | wc -l
}

read_projection="SELECT v, count(), sum(k) FROM mergeTreeProjection(currentDatabase(), 'scmt_pgc', 'by_v') GROUP BY v ORDER BY v"

echo "-- MATERIALIZE PROJECTION writes a blobset that has only the projection"
q "INSERT INTO scmt_pgc SELECT number, number, number % 3 FROM numbers(1000)"
remember_new_blobset
q "ALTER TABLE scmt_pgc CLEAR PROJECTION by_v"
remember_new_blobset
q "ALTER TABLE scmt_pgc MATERIALIZE PROJECTION by_v"
remember_new_blobset
gc_until_states "C1+ -0 C1+"
q "$read_projection"

echo "-- a mutation of another column: the new part refers to that blobset for the projection alone, and GC keeps it"
q "ALTER TABLE scmt_pgc UPDATE a = a + 1 WHERE 1"
remember_new_blobset
gc_until_states "C1+ -0 C1+ C1+"
q "DETACH TABLE scmt_pgc SYNC"
q "ATTACH TABLE scmt_pgc"
q "$read_projection"

echo "-- a mutation of a column of the projection writes it again: GC deletes the blobset"
q "ALTER TABLE scmt_pgc UPDATE v = v + 1 WHERE 1"
remember_new_blobset
gc_until_states "C1+ -0 -0 C1+ C1+"
q "$read_projection"
q "SYSTEM CHECK SCMT CATALOG scmt_pgc"

echo "-- a merge of the projections, and the same merge with a rebuild of the projection from several blocks"
# A merge calculates a projection for each million rows (`min_insert_block_size_rows` of the background context).
q "INSERT INTO scmt_pgc SELECT 1000 + number, 0, 5 FROM numbers(1200000) SETTINGS max_insert_block_size = 3000000, min_insert_block_size_rows = 3000000, min_insert_block_size_bytes = 0"
remember_new_blobset
q "OPTIMIZE TABLE scmt_pgc FINAL"
remember_new_blobset
merged_blobs=$(count_blobs "${blobsets[6]}")
q "OPTIMIZE TABLE scmt_pgc FINAL DEDUPLICATE"
remember_new_blobset
q "$read_projection"
gc_until_states "-0 -0 -0 -0 -0 -0 -0 C1+"
echo "objects of the blocks stay in the blobset: $([ "$(count_blobs "${blobsets[7]}")" -gt "$merged_blobs" ] && echo 1 || echo 0)"

echo "-- GC deletes them with the blobset of the part"
q "OPTIMIZE TABLE scmt_pgc FINAL"
remember_new_blobset
gc_until_states "-0 -0 -0 -0 -0 -0 -0 -0 C1+"
echo "objects of a merge without a rebuild: $([ "$(count_blobs "${blobsets[8]}")" -eq "$merged_blobs" ] && echo 1 || echo 0)"
q "$read_projection"
q "SYSTEM CHECK SCMT CATALOG scmt_pgc"
