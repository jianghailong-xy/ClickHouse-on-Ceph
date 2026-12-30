#include <Storages/System/StorageSystemScmtGc.h>
#include <Storages/System/SystemTableSourceRegistry.h>

#include <Columns/ColumnString.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <Interpreters/Context.h>
#include <Storages/MergeTree/SharedCatalog/CatalogNode.h>
#include <Storages/MergeTree/SharedCatalog/CatalogPaths.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>


namespace DB
{

ColumnsDescription StorageSystemScmtGc::getColumnsDescription()
{
    const auto nullable_uint64 = [] { return make_intrusive<DataTypeNullable>(make_intrusive<DataTypeUInt64>()); };
    const auto nullable_uint8 = [] { return make_intrusive<DataTypeNullable>(make_intrusive<DataTypeUInt8>()); };
    return ColumnsDescription
    {
        {"root", make_intrusive<DataTypeString>(), "The catalog root `R` (`shared_catalog.root`)."},
        {"latched", make_intrusive<DataTypeUInt8>(),
            "The fail-closed latch `R/gc/latch` exists: all deletion stopped (a failed regression check, or a finding of the "
            "orphan scan, protocol sections 8.5, 8.9), until an operator removes it."},
        {"latch_data", make_intrusive<DataTypeString>(), "The content of the latch: the reason and the details."},
        {"eligible", make_intrusive<DataTypeUInt8>(),
            "This node is a candidate for the GC leadership (`shared_catalog.gc_leader_eligible`). A server without the `gc_keyring` of a `rados` disk is not."},
        {"is_leader", make_intrusive<DataTypeUInt8>(), "This process is the current GC leader under `R/leaders/gc`."},
        {"last_round", make_intrusive<DataTypeNullable>(make_intrusive<DataTypeDateTime>()),
            "When the last GC round of this process finished. NULL before the first round."},
        {"last_round_leader", nullable_uint8(), "The last round found this process the leader (0: another node is)."},
        {"last_round_latched", nullable_uint8(), "The last round found the latch and did nothing, or created it and stopped."},
        {"generation", nullable_uint64(), "The `gc_generation` of the last round."},
        {"tables", nullable_uint64(), "Tables the last round looked at."},
        {"horizons_advanced", nullable_uint64(), "`gc_horizon` nodes the last round advanced."},
        {"parts_collected", nullable_uint64(), "Removed parts collected at or below the horizon."},
        {"selection_ms", nullable_uint64(), "Wall milliseconds spent selecting removed-part candidates and reading their removal entries."},
        {"collect_ms", nullable_uint64(), "Wall milliseconds spent removing part records and their blobset references."},
        {"object_deletion_ms", nullable_uint64(), "Wall milliseconds spent on `M-GC-DELETE`, object and journal deletion, and tombstones."},
        {"node_removal_ms", nullable_uint64(), "Wall milliseconds spent removing blobset nodes after their tombstones."},
        {"snapshot_truncation_ms", nullable_uint64(), "Wall milliseconds spent publishing snapshots and truncating and deleting log entries."},
        {"preparation_ms", nullable_uint64(), "Wall milliseconds spent on regression checks, generation, and clock preparation."},
        {"horizon_ms", nullable_uint64(), "Wall milliseconds spent on operations, log application, and horizon confirmation per table."},
        {"global_cleanup_ms", nullable_uint64(), "Wall milliseconds spent on attempts, backups, and release records."},
        {"orphan_scan_ms", nullable_uint64(), "Wall milliseconds spent on the orphan scan."},
        {"round_ms", nullable_uint64(), "Wall milliseconds of the whole GC round."},
        {"blobsets_deleted", nullable_uint64(), "Blobsets whose objects and record were deleted."},
        {"blobsets_still_referenced", nullable_uint64(), "Candidate blobsets that still had a reference."},
        {"attempts_abandoned", nullable_uint64(), "`writing` blobsets of dead owners abandoned by the last round."},
        {"objects_deleted", nullable_uint64(),
            "Objects deleted from the object storage: every key in the journals of the deleted blobsets. It includes keys that were "
            "recorded in advance and never written, whose deletion does nothing."},
        {"dedup_hashes_cleared", nullable_uint64(), "Deduplication hashes cleared for range-dropped partitions."},
        {"dedup_hashes_expired", nullable_uint64(), "Deduplication hashes removed because they were outside of the deduplication window of their table."},
        {"operations_abandoned", nullable_uint64(), "Multi-step operations of dead owners abandoned by the last round."},
        {"operations_removed", nullable_uint64(), "Abandoned multi-step operations whose cleanup finished."},
        {"operation_refs_released", nullable_uint64(), "`op-<o>` references removed by operation cleanups."},
        {"released_records_processed", nullable_uint64(), "`R/gc/released/*` records processed."},
        {"backups_deleted", nullable_uint64(), "In-place backups deleted: incomplete backups of abandoned operations, and unfinished deletions."},
        {"snapshots_published", nullable_uint64(), "Snapshots of the catalog of a table written, validated and published."},
        {"snapshot_objects_deleted", nullable_uint64(), "Objects of snapshots older than the kept ones, of attempts that were not published, and of purged tables."},
        {"logs_truncated", nullable_uint64(), "Tables whose `truncated_below` the last round raised."},
        {"log_entries_deleted", nullable_uint64(), "Log entries deleted, of truncated logs and of purged tables."},
        {"tables_purged", nullable_uint64(), "Dropped tables purged from the catalog."},
        {"orphan_scans_finished", nullable_uint64(), "Orphan scans that the last round finished: one per disk, or one for all `rados` disks with the same pools."},
        {"orphan_objects_scanned", nullable_uint64(), "Objects of this catalog that the orphan scan looked at in the last round. On a `rados` disk these are RADOS objects: a large blob has several."},
        {"orphan_candidates", nullable_uint64(),
            "Objects of deleted blobsets and purged tables that the finished scans found. They are deleted after `gc.orphan_grace_ms`."},
        {"orphan_objects_deleted", nullable_uint64(), "Orphaned objects deleted."},
        {"orphan_objects_unattributed", nullable_uint64(),
            "Scanned objects of which neither Keeper nor GC knows anything, for example of another catalog root. They are never deleted."},
        {"tombstones_expired", nullable_uint64(), "Records of deleted blobsets and purged tables that the last round removed."},
        {"errors", nullable_uint64(), "Steps of the last round that failed and are retried by the next one."},
    };
}

void StorageSystemScmtGc::fillData(MutableColumns & res_columns, ContextPtr, const ActionsDAG::Node *, std::vector<UInt8>) const
{
    auto component_guard = Coordination::setCurrentComponent("SharedCatalog::SystemScmtGc");
    const auto node = SharedCatalog::CatalogNode::getIfStarted();
    if (!node)
        return;

    auto zookeeper = node->getZooKeeper();
    String latch_data;
    const bool latched = zookeeper->tryGet(SharedCatalog::CatalogPaths::gcLatchPath(node->root()), latch_data);
    const auto last = node->lastGcRound();

    size_t i = 0;
    res_columns[i++]->insert(node->root());
    res_columns[i++]->insert(static_cast<UInt8>(latched));
    res_columns[i++]->insert(latch_data);
    res_columns[i++]->insert(static_cast<UInt8>(node->isGcLeaderEligible()));
    res_columns[i++]->insert(static_cast<UInt8>(node->isGcLeader()));
    if (!last)
    {
        for (size_t n = res_columns.size() - i; n > 0; --n)
            res_columns[i++]->insertDefault();
        return;
    }
    const auto & stats = last->stats;
    res_columns[i++]->insert(static_cast<UInt64>(last->finished_at));
    res_columns[i++]->insert(static_cast<UInt64>(stats.leader));
    res_columns[i++]->insert(static_cast<UInt64>(stats.latched));
    res_columns[i++]->insert(stats.generation);
    res_columns[i++]->insert(stats.tables);
    res_columns[i++]->insert(stats.horizons_advanced);
    res_columns[i++]->insert(stats.parts_collected);
    res_columns[i++]->insert(stats.selection_ms);
    res_columns[i++]->insert(stats.collect_ms);
    res_columns[i++]->insert(stats.object_deletion_ms);
    res_columns[i++]->insert(stats.node_removal_ms);
    res_columns[i++]->insert(stats.snapshot_truncation_ms);
    res_columns[i++]->insert(stats.preparation_ms);
    res_columns[i++]->insert(stats.horizon_ms);
    res_columns[i++]->insert(stats.global_cleanup_ms);
    res_columns[i++]->insert(stats.orphan_scan_ms);
    res_columns[i++]->insert(stats.round_ms);
    res_columns[i++]->insert(stats.blobsets_deleted);
    res_columns[i++]->insert(stats.blobsets_still_referenced);
    res_columns[i++]->insert(stats.attempts_abandoned);
    res_columns[i++]->insert(stats.objects_deleted);
    res_columns[i++]->insert(stats.dedup_hashes_cleared);
    res_columns[i++]->insert(stats.dedup_hashes_expired);
    res_columns[i++]->insert(stats.operations_abandoned);
    res_columns[i++]->insert(stats.operations_removed);
    res_columns[i++]->insert(stats.operation_refs_released);
    res_columns[i++]->insert(stats.released_records_processed);
    res_columns[i++]->insert(stats.backups_deleted);
    res_columns[i++]->insert(stats.snapshots_published);
    res_columns[i++]->insert(stats.snapshot_objects_deleted);
    res_columns[i++]->insert(stats.logs_truncated);
    res_columns[i++]->insert(stats.log_entries_deleted);
    res_columns[i++]->insert(stats.tables_purged);
    res_columns[i++]->insert(stats.orphans.scans_finished);
    res_columns[i++]->insert(stats.orphans.objects_scanned);
    res_columns[i++]->insert(stats.orphans.candidates);
    res_columns[i++]->insert(stats.orphans.objects_deleted);
    res_columns[i++]->insert(stats.orphans.objects_unattributed);
    res_columns[i++]->insert(stats.orphans.tombstones_expired);
    res_columns[i++]->insert(stats.errors);
}

}

namespace DB { REGISTER_SYSTEM_TABLE_SOURCE(StorageSystemScmtGc) }
