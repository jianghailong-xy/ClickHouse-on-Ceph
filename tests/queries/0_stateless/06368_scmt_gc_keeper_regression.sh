#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: needs Keeper.
#
# P1.16: the regression checks at the start of a GC round (design section 5.6, step 4; protocol section 8.5), in a catalog of its
# own. A Keeper that lacks what GC recorded in the meta store was restored from an older state or replaced: GC creates the
# latch, whatever becomes of the response, and the round deletes nothing. Once the cause is resolved and the latch is
# removed, GC goes on.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./06367_scmt_local_catalog.lib
. "$CUR_DIR"/06367_scmt_local_catalog.lib
trap drop_catalog EXIT

latch="${catalog_root}/gc/latch"
state="SELECT latched, extract(latch_data, 'reason: (\\\\w+)') AS reason, last_round_latched, (SELECT value FROM system.metrics WHERE metric = 'SharedCatalogMergeTreeGCLatched') AS latched_metric, blobsets_deleted, errors FROM system.scmt_gc FORMAT TSKV"

function gc()
{
    node "$load_table $1 SYSTEM SCMT GC; $state"
}

gc_config ""
node "CREATE DATABASE d ENGINE = Atomic; CREATE TABLE d.t (k UInt64, p UInt8) ENGINE = SharedCatalogMergeTree PARTITION BY p ORDER BY k SETTINGS ${disk_definition}"
insert_part "INSERT INTO d.t SELECT number, 0 FROM numbers(10)"
dropped=$new_blobset
insert_part "INSERT INTO d.t SELECT number, 1 FROM numbers(10)"
uuid=$(node "SELECT uuid FROM system.tables WHERE database = 'd' AND name = 't'")
meta="${disk_path}scmt/meta"
state_dir="${meta}/gc_state/${catalog_root//\//%2F}"

echo "-- two rounds record the state of GC"
gc
gc
ls "$state_dir"
echo "generations: $(find "${state_dir}/generation" -type f | wc -l)"
objects=$(objects_of "$dropped")
node "ALTER TABLE d.t DROP PARTITION 0"

echo "-- gc_generation in Keeper is below the one in the meta store; the response of M-GC-LATCH is lost, or its copy comes late"
last_generation=$(find "${state_dir}/generation" -type f -printf '%f\n')
higher="${state_dir}/generation/$(printf '%020d' $((10#$last_generation + 100)))"
touch "$higher"
gc
gc
echo "kept: $(( $(objects_of "$dropped") == objects ))"
for failpoint in scmt_m_gc_latch_before scmt_m_gc_latch_after scmt_m_gc_latch_late; do
    keeper "rm '${latch}'"
    gc "SYSTEM ENABLE FAILPOINT ${failpoint};"
done
echo "kept: $(( $(objects_of "$dropped") == objects ))"
keeper "get '${latch}'" | sed -E 's/[0-9]+/N/g'
rm "$higher"
touch "${state_dir}/generation/${last_generation}"

echo "-- the cluster_id in Keeper is not the one in the meta store"
keeper "rm '${latch}'"
cp "${state_dir}/cluster_id" "${backup_dir}/cluster_id"
tr '\000-\377' '\001-\377\000' < "${backup_dir}/cluster_id" > "${state_dir}/cluster_id"
gc
echo "kept: $(( $(objects_of "$dropped") == objects ))"
cp "${backup_dir}/cluster_id" "${state_dir}/cluster_id"

echo "-- the meta store has a snapshot after the end of the log"
keeper "rm '${latch}'"
mkdir -p "${meta}/snapshots/${uuid}/1000-1"
touch "${meta}/snapshots/${uuid}/1000-1/root.bin"
gc
echo "kept: $(( $(objects_of "$dropped") == objects ))"
rm -r "${meta}/snapshots/${uuid}/1000-1"

echo "-- everything is resolved: GC goes on"
keeper "rm '${latch}'"
gc
echo "objects of the dropped partition: $(objects_of "$dropped")"
echo "generations: $(find "${state_dir}/generation" -type f | wc -l)"
node "SELECT p, count() FROM d.t GROUP BY p"
