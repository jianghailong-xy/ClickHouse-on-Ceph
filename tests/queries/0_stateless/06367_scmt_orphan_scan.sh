#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: needs Keeper.
#
# P1.16: the orphan scan of GC (design section 5.6, step 4; protocol section 8.9), in a catalog of its own. Objects that a writer
# leaves after GC deleted its blobset are recorded by one round and deleted by a later one, after `orphan_grace`. An object is
# deleted only if GC left a tombstone of its blobset: an object that nobody knows stays, and a blobset that Keeper has forgotten
# latches GC, which stops all deletion, as too many orphans do.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./06367_scmt_local_catalog.lib
. "$CUR_DIR"/06367_scmt_local_catalog.lib
trap drop_catalog EXIT

latch="${catalog_root}/gc/latch"
stats="SELECT latched, extract(latch_data, 'reason: (\\\\w+)') AS reason, orphan_scans_finished AS scans, orphan_candidates AS candidates,
    orphan_objects_deleted AS deleted, orphan_objects_unattributed AS unattributed, errors FROM system.scmt_gc FORMAT TSKV"
hour="<orphan_grace_ms>3600000</orphan_grace_ms>"
none="<orphan_grace_ms>0</orphan_grace_ms>"

# One round.
function gc()
{
    node "$load_table SYSTEM SCMT GC; $stats"
}

gc_config "$hour"
node "CREATE DATABASE d ENGINE = Atomic; CREATE TABLE d.t (k UInt64, p UInt8) ENGINE = SharedCatalogMergeTree PARTITION BY p ORDER BY k SETTINGS ${disk_definition}"
declare -a blobsets
for p in 0 1 2 3 4; do
    insert_part "INSERT INTO d.t SELECT number, $p FROM numbers(10)"
    blobsets[p]=$new_blobset
done

echo "-- everything is in use"
gc

echo "-- a zombie writes objects of a blobset that GC deleted: the scan records them, and they stay during the grace"
save_objects "${blobsets[0]}"
zombie_objects=$(objects_of "${blobsets[0]}")
node "ALTER TABLE d.t DROP PARTITION 0"
gc
echo "objects of the dropped partition: $(objects_of "${blobsets[0]}")"
bring_back_objects "${blobsets[0]}"
gc | sed "s/candidates=${zombie_objects}\t/candidates=all\t/"
# The next scan finds them again, so each object is recorded twice.
gc | sed "s/candidates=$((zombie_objects * 2))\t/candidates=twice\t/"
echo "kept: $(( $(objects_of "${blobsets[0]}") == zombie_objects ))"

echo "-- after the grace they are checked again and deleted; a lost response and a late copy of the check change nothing"
gc_config "$none"
for failpoint in scmt_m_gc_orphan_recheck_before scmt_m_gc_orphan_recheck_after scmt_m_gc_orphan_recheck_late; do
    node "$load_table SYSTEM ENABLE FAILPOINT ${failpoint}; SYSTEM SCMT GC; SELECT latched, errors, orphan_objects_deleted >= ${zombie_objects} FROM system.scmt_gc;
        SELECT enabled FROM system.fail_points WHERE name = '${failpoint}'"
    echo "objects: $(objects_of "${blobsets[0]}")"
    bring_back_objects "${blobsets[0]}"
    gc_config "$hour"
    gc > /dev/null
    gc_config "$none"
done
gc > /dev/null
echo "objects: $(objects_of "${blobsets[0]}")"

echo "-- an object that neither Keeper nor GC knows is not deleted"
unknown=$($CLICKHOUSE_CLIENT -q "SELECT generateUUIDv4()")
mkdir -p "${disk_path}${unknown}" "${disk_path}scmt/meta/snapshots/${unknown}"
echo x > "${disk_path}${unknown}/blob"
echo x > "${disk_path}scmt/meta/snapshots/${unknown}/object"
gc
gc
echo "objects: $(objects_of "$unknown")"
rm -rf "${disk_path:?}/${unknown}" "${disk_path}scmt/meta/snapshots/${unknown}"

echo "-- the snapshots of a purged table"
node "CREATE TABLE d.purged (k UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k SETTINGS ${disk_definition}; INSERT INTO d.purged SELECT 1"
purged=$(node "SELECT uuid FROM system.tables WHERE database = 'd' AND name = 'purged'")
node "$load_table SYSTEM ENABLE FAILPOINT scmt_gc_snapshot_every_commit; SYSTEM SCMT GC"
save_objects "$purged"
snapshot_objects=$(objects_of "$purged")
node "DROP TABLE d.purged SYNC"
gc > /dev/null
echo "objects of the purged table: $(objects_of "$purged")"
bring_back_objects "$purged"
echo "came back: $(( $(objects_of "$purged") == snapshot_objects && snapshot_objects > 0 ))"
gc > /dev/null
gc | sed "s/deleted=${snapshot_objects}\t/deleted=all\t/"
echo "objects of the purged table: $(objects_of "$purged")"

echo "-- too many orphans latch GC, by the fraction and by the count, and nothing is deleted"
bring_back_objects "${blobsets[0]}"
for limits in "<orphan_max_fraction>0.01</orphan_max_fraction><orphan_fraction_min_count>0</orphan_fraction_min_count>" "<orphan_max_count>1</orphan_max_count>"; do
    # The second `orphan_max_fraction` of the configuration replaces the first one.
    gc_config "$none"
    sed -i "s|<orphan_max_fraction>1</orphan_max_fraction>|${limits}|" "$node_dir/config.xml"
    gc
    gc
    echo "kept: $(( $(objects_of "${blobsets[0]}") == zombie_objects ))"
    keeper "rm '${latch}'"
done

echo "-- a small number of orphans does not latch GC, whatever the fraction"
gc_config "$none"
sed -i "s|<orphan_max_fraction>1</orphan_max_fraction>|<orphan_max_fraction>0</orphan_max_fraction>|" "$node_dir/config.xml"
gc | sed "s/candidates=${zombie_objects}\t/candidates=all\t/"
gc | sed "s/deleted=${zombie_objects}\t/deleted=all\t/"

echo "-- Keeper forgets a committed blobset: GC latches, and deletes nothing, not even a dropped partition"
gc_config "$none"
lost_objects=$(objects_of "${blobsets[1]}")
dropped_objects=$(objects_of "${blobsets[2]}")
keeper "rmr '${catalog_root}/blobsets/${blobsets[1]}'"
gc
node "ALTER TABLE d.t DROP PARTITION 2"
gc
echo "kept: $(( $(objects_of "${blobsets[1]}") == lost_objects && $(objects_of "${blobsets[2]}") == dropped_objects ))"
keeper "get '${latch}'" | sed -e "s/${blobsets[1]}/<blobset>/g" -e "s|object \`[^\`]*\`|object <key>|" -e "s|${catalog_root}|<root>|g"

echo "-- without the latch the same finding latches GC again, after the steps before the scan"
keeper "rm '${latch}'"
gc
echo "kept: $(( $(objects_of "${blobsets[1]}") == lost_objects )), the dropped partition: $(objects_of "${blobsets[2]}")"
node "SELECT p, count() FROM d.t WHERE p > 2 GROUP BY p ORDER BY p"
