#pragma once

#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/MergeTree/SharedCatalog/CatalogPaths.h>
#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage_fwd.h>


namespace DB
{

namespace SharedCatalog
{
class BucketMapHolder;
class CatalogNode;
class CatalogLogTailer;
class ICatalogMetaStore;
class IPartManifestStore;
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
  *
  * Work item `P1.9` connects the table to its catalog: the table's subtree is created by `M-TABLE-CREATE` at `CREATE`,
  * the catalog log applier (`CatalogLogTailer`) runs between `startup` and `shutdown`, inserts are committed by
  * `SharedCatalogMergeTreeSink`, and the parts this node committed are read from its working set. The data must be on
  * one disk with an object storage (`s3` or `local_blob_storage`): the parts are written as blobs and manifests of
  * blobsets, not into a directory of the disk.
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

    void startup() override;
    void shutdown(bool is_drop) override;

    void read(
        QueryPlan & query_plan,
        const Names & column_names,
        const StorageSnapshotPtr & storage_snapshot,
        SelectQueryInfo & query_info,
        ContextPtr context,
        QueryProcessingStage::Enum processed_stage,
        size_t max_block_size,
        size_t num_streams) override;

    SinkToStoragePtr write(const ASTPtr & query, const StorageMetadataPtr & metadata_snapshot, ContextPtr context, bool async_insert) override;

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
    /// table on the node that uses the same `shared_bucket_map`. It is read from the catalog when the table is created
    /// or attached; `SYSTEM REBALANCE` (`P4.6`) installs new epochs.
    const std::shared_ptr<SharedCatalog::BucketMapHolder> & getBucketMap() const { return bucket_map; }

private:
    friend class SharedCatalogMergeTreeSink;

    /// `M-TABLE-CREATE` (protocol section 11.4): creates the table's subtree with the `CREATE_TABLE` group at sequence
    /// number 0. If another node, or an earlier attempt, created it already, the table attaches to it.
    void createCatalogIfNotExists(const StorageInMemoryMetadata & metadata, const ContextPtr & query_context);

    /// The catalog log applier, or an exception if the table is not started or is shut down.
    SharedCatalog::CatalogLogTailer & getTailer() const;

    /// Reads `T/bucket_map` (following a shared map) and installs it in the node's holder (`P4.3`).
    void loadBucketMap(const ContextPtr & query_context);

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

    std::shared_ptr<SharedCatalog::CatalogNode> catalog_node;
    std::optional<SharedCatalog::CatalogTablePaths> catalog_paths;
    ObjectStoragePtr object_storage;
    String disk_name;
    std::shared_ptr<SharedCatalog::ICatalogMetaStore> meta_store;
    std::shared_ptr<SharedCatalog::IPartManifestStore> manifest_store;
    std::unique_ptr<SharedCatalog::CatalogLogTailer> tailer;
    double keeper_fault_injection_probability = 0.0;
    UInt64 keeper_fault_injection_seed = 0;
};

}
