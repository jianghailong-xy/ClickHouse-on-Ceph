#pragma once

#include <Storages/MergeTree/MergeTreeData.h>


namespace DB
{

namespace SharedCatalog
{
class BucketMapHolder;
}

/** The `SharedCatalogMergeTree` family of table engines (design/clickhouse-on-ceph.md, section 5.1).
  *
  * The set of parts of the table is kept in a shared catalog, and the data in object storage, exactly once.
  * The engine derives from `MergeTreeData` and reuses everything below the part level (readers, writers, merges,
  * mutations, indices, projections), but replaces the management of the set of parts.
  *
  * This class is the skeleton (work item P1.1). It fixes the identity of the engine and its limits:
  *  - all `MergingParams` modes are accepted, the engine name is `SharedCatalog<Mode>MergeTree`;
  *  - a storage policy with several volumes is refused;
  *  - transactions are not supported;
  *  - `FREEZE` and `UNFREEZE` are refused, the data is not in a local directory;
  *  - every operation that needs the catalog is refused with `NOT_IMPLEMENTED` until the later work items add it,
  *    instead of silently doing something else.
  */
class StorageSharedCatalogMergeTree final : public MergeTreeData
{
public:
    StorageSharedCatalogMergeTree(
        const StorageID & table_id_,
        const String & relative_data_path_,
        const StorageInMemoryMetadata & metadata,
        LoadingStrictnessLevel mode,
        ContextMutablePtr context_,
        const String & date_column_name,
        const MergingParams & merging_params_,
        std::unique_ptr<MergeTreeSettings> settings_);

    ~StorageSharedCatalogMergeTree() override;

    std::string getName() const override { return "SharedCatalog" + merging_params.getModeName() + "MergeTree"; }

    /// Transactions are not supported: a commit is a single atomic `multi` in the catalog.
    bool supportsTransactions() const override { return false; }

    /// Everything is in the shared catalog: there is no local state to flush or to stop.
    void drop() override {}

    void alter(const AlterCommands & commands, ContextPtr context, AlterLockHolder & table_lock_holder, DDLGuardPtr & ddl_guard) override;

    /// Refuses `FREEZE` and `UNFREEZE`, delegates the rest to `MergeTreeData`.
    Pipe alterPartition(
        const StorageMetadataPtr & metadata_snapshot,
        const PartitionCommands & commands,
        ContextPtr query_context) override;

    MutationCounters getMutationCounters() const override;
    std::map<std::string, MutationCommands> getUnfinishedMutationCommands() const override;
    std::vector<MergeTreeMutationStatus> getMutationsStatus() const override;
    MutationsSnapshotPtr getMutationsSnapshot(const IMutationsSnapshot::Params & params) const override;
    CursorPromotersMap buildPromoters() override;

    /// The node's copy of the table's bucket map (design section 7.3): the table's own, or the holder shared by every
    /// table on the node that uses the same `shared_bucket_map`. Until the storage is wired to the catalog (`P1.8`,
    /// `P1.19`) it holds the initial map that `M-TABLE-CREATE` writes (epoch 1, one shard `all`).
    const std::shared_ptr<SharedCatalog::BucketMapHolder> & getBucketMap() const { return bucket_map; }

private:
    std::shared_ptr<SharedCatalog::BucketMapHolder> bucket_map;

    void dropPartNoWaitNoThrow(const String & part_name) override;
    void dropPart(const String & part_name, bool detach, ContextPtr context) override;
    void dropPartition(const ASTPtr & partition, bool detach, ContextPtr context) override;
    PartitionCommandsResultInfo attachPartition(
        const PartitionCommand & command, const StorageMetadataPtr & metadata_snapshot, ContextPtr query_context) override;
    void replacePartitionFrom(const StoragePtr & source_table, const ASTPtr & partition, bool replace, ContextPtr context) override;
    void movePartitionToTable(const StoragePtr & dest_table, const ASTPtr & partition, ContextPtr context) override;
    bool partIsAssignedToBackgroundOperation(const DataPartPtr & part) const override;
    void attachRestoredParts(
        MutableDataPartsVector && parts,
        const ContextPtr & query_context,
        const std::optional<ZooKeeperRetriesInfo> & zookeeper_retries_info) override;
    void startBackgroundMovesIfNeeded() override;
    std::unique_ptr<MergeTreeSettings> getDefaultSettings() const override;

    /// Throws `NOT_IMPLEMENTED`: the operation needs the shared catalog, which later work items add.
    [[noreturn]] void throwNotImplemented(const char * operation) const;
};

}
