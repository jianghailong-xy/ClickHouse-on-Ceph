#pragma once

#include <Core/BackgroundSchedulePoolTaskHolder.h>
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
class CatalogState;
struct CatalogPartRecord;
struct DropCommitRequest;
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
  *
  * Work item `P1.8` builds the working set of parts from the catalog, never from a disk (design section 5.3). The
  * working set follows the state the applier applied: every change of that state schedules `syncWorkingSet`, which
  * loads the parts that became active from their manifests and moves the parts that are no longer active to
  * `Outdated`. This is the table's `loadDataParts`: at startup the applier catches up with the log and the working set
  * is built from the result, and an insert is acknowledged only once its parts are in the working set. Outdated parts
  * leave memory once no query uses them; nothing is removed from storage, there are no temporary directories, and
  * the format version is in the catalog's table metadata, not in `format_version.txt`.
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

    /// The totals of the active parts of the working set, which the applier callback keeps at the applied position.
    /// `totalRows` answers a trivial `count`: it is unknown while the table does not serve, so the query reads instead
    /// and fails like `read` does, rather than counting a working set that does not follow the catalog.
    std::optional<UInt64> totalRows(ContextPtr query_context) const override;
    std::optional<UInt64> totalBytes(ContextPtr query_context) const override;
    std::optional<UInt64> totalBytesUncompressed(const Settings & settings) const override;

    /// Everything is in the shared catalog: there is no local state to flush or to stop.
    void drop() override {}

    /// The parts are loaded from the catalog and removed by garbage collection (design sections 5.3, 5.6).
    bool removesPartsFromDisks() const override { return false; }

    void alter(const AlterCommands & commands, ContextPtr context, AlterLockHolder & table_lock_holder, DDLGuardPtr & ddl_guard) override;

    /// `TRUNCATE` is a table-wide range drop (`M-DROP-RANGE`, work item `P1.14`): one `DROP_RANGE` group that bumps
    /// `table_fence` and covers every part committed before it.
    void truncate(const ASTPtr & query, const StorageMetadataPtr & metadata_snapshot, ContextPtr query_context, TableExclusiveLockHolder &) override;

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

    /// Makes the working set of parts equal to the active parts of the applied catalog state (work item `P1.8`):
    /// loads the parts that are active in the state and not in the working set, and moves the parts that are no longer
    /// active to `Outdated`, in one change under the parts lock. A no-op when the working set is at the applied
    /// position already. Throws if a part cannot be loaded; the working set then stays at its previous position.
    void syncWorkingSet();

    /// Builds the working set when it was never built (catching up with the log first), then brings it to the applied
    /// position. Throws `TABLE_IS_READ_ONLY` while the applier is not running (truncated log, purge, fail-closed stop).
    void syncWorkingSetForQuery();

    /// The background task scheduled by the applier: `syncWorkingSet`, and the removal from memory of outdated
    /// parts no query uses any more.
    void runWorkingSetTask();

    /// Loads one part from its manifest (design section 5.3) with the name, block range and level of its catalog record.
    MutableDataPartPtr loadPartFromCatalog(const SharedCatalog::CatalogPartRecord & record) const;

    /// Checks the table metadata of the catalog against the table, at the first build of the working set: the data
    /// format version, kept there instead of in `format_version.txt` (design section 5.3).
    void checkCatalogTableMetadata(const SharedCatalog::CatalogState & state) const;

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

    /// Commits a range drop or a part-level drop (work item `P1.14`; protocol sections 7.3, 7.7), waits until this node
    /// applied it, and brings the working set to it, so that the next query on this node does not see the dropped parts.
    /// A range drop then clears the deduplication hashes of the dropped partitions (`M-DEDUP-CLEAR`, section 11.6).
    void commitDrop(SharedCatalog::DropCommitRequest request, const ContextPtr & query_context);

    /// Applies the catalog log to its tip after `sync` and brings the working set to it: a drop acts on every part
    /// committed before it, on any node, and `DROP PART` must find a part another node committed.
    void syncWorkingSetToCatalogTip();

    /// Throws `NOT_IMPLEMENTED`: the operation needs the shared catalog, which later work items add.
    [[noreturn]] void throwNotImplemented(const char * operation) const;

    std::shared_ptr<SharedCatalog::CatalogNode> catalog_node;
    std::optional<SharedCatalog::CatalogTablePaths> catalog_paths;
    ObjectStoragePtr object_storage;
    String disk_name;
    std::shared_ptr<SharedCatalog::ICatalogMetaStore> meta_store;
    std::shared_ptr<SharedCatalog::IPartManifestStore> manifest_store;
    /// Declared before `tailer`: the applier schedules the task until it is stopped.
    BackgroundSchedulePoolTaskHolder working_set_task;
    /// Serializes `syncWorkingSet`; guards `working_set_position`.
    mutable std::mutex working_set_mutex;
    /// The applied position the working set was built at; empty before the first build.
    std::optional<UInt64> working_set_position;
    std::unique_ptr<SharedCatalog::CatalogLogTailer> tailer;
    double keeper_fault_injection_probability = 0.0;
    UInt64 keeper_fault_injection_seed = 0;
};

}
