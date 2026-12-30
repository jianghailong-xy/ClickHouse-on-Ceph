#pragma once

#include <Core/BackgroundSchedulePoolTaskHolder.h>
#include <Storages/MergeTree/MergeSharedCatalogTask.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/MergeTree/MergeTreeDataMergerMutator.h>
#include <Storages/MergeTree/SharedCatalog/CatalogLogEntry.h>
#include <Storages/MergeTree/SharedCatalog/CatalogPaths.h>
#include <Storages/MergeTree/SharedCatalog/IPartManifestStore.h>
#include <Storages/MergeTree/SharedCatalog/MergeScheduler.h>
#include <Storages/MergeTree/SharedCatalog/MergeWorker.h>
#include <Common/CurrentMetrics.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/SetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage_fwd.h>

#include <atomic>
#include <condition_variable>
#include <mutex>
#include <shared_mutex>


namespace CurrentMetrics
{
    extern const Metric MergeQueueDepth;
    extern const Metric MergeQueueBytes;
}

namespace DB
{

class DataPartStorageFromManifest;
class PreparedSetsCache;
using PreparedSetsCachePtr = std::shared_ptr<PreparedSetsCache>;
class ZooKeeperMetadataTransaction;
using ZooKeeperMetadataTransactionPtr = std::shared_ptr<ZooKeeperMetadataTransaction>;

namespace SharedCatalog
{
struct BucketMap;
class Blobset;
class BlobsetJournal;
class BucketMapHolder;
class CatalogLeaderElection;
class CatalogNode;
class CatalogLogTailer;
class ICatalogMetaStore;
class IPartManifestStore;
class CatalogState;
class ReaderRegistration;
class ReaderQueryPin;
struct AlterPlan;
struct CatalogPartRecord;
struct CatalogTableMetadataText;
struct DetachCommitRequest;
struct DetachCommitResult;
struct DropCommitRequest;
struct InPlaceBackupManifest;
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
  *
  * Work item `P1.13` is the read path with the per-bucket snapshot of design section 5.10 for `bucket_count = 1`. The
  * node registers as a reader of the table (`ReaderRegistration` of `P1.12`, in the node's `ReaderRegistry`) at
  * startup. Every query pins the catalog position the node has applied (`getStorageSnapshot`): it waits until the node
  * has applied `scmt_min_catalog_version`, takes the pin (refused with the retryable `SCMT_TABLE_NOT_SERVED` while the
  * table is not served: before registration, before the serving gate, after a Keeper session loss), brings the working
  * set to at least the pinned position, and only then captures its parts. The storage snapshot holds the pin and a
  * lease on the bucket map until the query ends, so the node's published `pinned` position, and with it `gc_horizon`,
  * stays at or below the position of the parts the query reads. A query whose pin outlives a session loss by
  * `session_loss_query_grace` is cancelled. A blob missing on read fails the query with the retryable
  * `SCMT_BLOB_MISSING` and never marks the part broken.
  *
  * Work item `P4.5` keeps state only for the buckets the node serves (design section 5.10): the catalog index (the
  * part records of the applied state) covers every bucket, but the working set, and with it the manifests, marks and
  * primary indexes of loaded parts, holds only the parts of the buckets the bucket map assigns to the node's shard. A new
  * epoch of the map brings the working set to it: parts of buckets no longer served become `Outdated` (a query that
  * still reads them keeps them until it ends), and parts of newly served buckets are loaded. A query that reads a bucket
  * the node does not serve (until the initiator sends bucket lists, `P4.4`, every query reads all buckets) loads that
  * bucket's active parts from their manifests for the query alone, cold, at a position at least its pin. `system.parts`
  * shows the working set with the column `bucket`; `scmt_system_parts_all_buckets` adds the parts of the other buckets.
  * Marks and primary indexes of a loaded part are read on first use, as for any `MergeTree` part.
  *
  * Work item `P1.19` integrates the engine with `Replicated` databases (design section 5.12). The catalog keeps the
  * definition of the table (`SharedCatalog::TableDefinition`), and a `Replicated` database stores a stub of it; a table
  * created from a stub, without columns, takes its definition from the node's local metadata cache, or from the
  * catalog. A table loaded from the metadata of the server (at startup, by `UNDROP`) does not contact Keeper until it
  * is activated: the catalog node, the bucket map, the applier and the reader registration come up in the background as
  * soon as Keeper is available, or for the first query that uses the table. Until then the table has its structure,
  * and every query that reads or writes data gets the retryable `SCMT_TABLE_NOT_SERVED`. A table that a query creates or
  * attaches needs Keeper in the query, and is activated in `startup`.
  *
  * Work item `P2.7` is the catalog-authoritative `ALTER` (design section 9.2), in `StorageSharedCatalogMergeTreeAlter.cpp`. The
  * node that runs an `ALTER` commits an `ALTER_METADATA` group with the full new metadata (`M-ALTER`), and every node, also that
  * one, changes the metadata of its table only when it applies the group, together with the working set
  * (`bringWorkingSetTo`): first the conversion commands of the group, then the settings and the metadata, then the parts.
  * A part is committed only with the layout version of the metadata it was written with. The local metadata cache, the
  * statement of the database and the dependencies of the table follow in the background (`runMetadataTask`).
  */
class StorageSharedCatalogMergeTree final : public MergeTreeData
{
public:
    /// The delays between the attempts of the background activation of a table attached while Keeper is not available
    /// (work item `P1.19`), and of loading its definition (`StorageSharedCatalogTableStub`): doubled after each failure,
    /// up to the maximum.
    static constexpr UInt64 ACTIVATION_RETRY_MIN_MS = 500;
    static constexpr UInt64 ACTIVATION_RETRY_MAX_MS = 10'000;

    /// `initial_replicated_txn` is the metadata transaction if the initial query of a `Replicated` database creates or attaches
    /// the table.
    StorageSharedCatalogMergeTree(
        const StorageID & table_id_,
        const String & relative_data_path_,
        const StorageInMemoryMetadata & metadata,
        LoadingStrictnessLevel mode,
        ContextMutablePtr context_,
        const String & date_column_name,
        const MergingParams & merging_params_,
        std::unique_ptr<MergeTreeSettings> settings_,
        String catalog_definition_,
        const ZooKeeperMetadataTransactionPtr & initial_replicated_txn);

    ~StorageSharedCatalogMergeTree() override;

    std::string getName() const override { return "SharedCatalog" + merging_params.getModeName() + "MergeTree"; }

    void startup() override;
    void shutdown(bool is_drop) override;

    /// Activates the table for a query that finds it not activated, unless an activation failed already; throws the
    /// retryable `SCMT_TABLE_NOT_SERVED` if the table is not activated then.
    void activateForQuery() const;
    /// An activated table has registered its owner in the catalog and does not do it again.
    bool isActivated() const { return activated.load(std::memory_order_acquire); }

    /// The meta store of the table's disk, which holds the snapshots of its catalog.
    SharedCatalog::ICatalogMetaStore & catalogMetaStore() const { return *meta_store; }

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
    void checkInsertIsAllowed(ContextPtr context) const override;
    bool refusesInsertWithOutdatedMetadata() const override { return true; }
    std::string getPostfixForTempPartName() const override;

    /// A snapshot of the working set at a pinned catalog position (work item `P1.13`): see the class comment. The
    /// snapshot holds the pin until the query ends.
    StorageSnapshotPtr getStorageSnapshot(const StorageMetadataPtr & metadata_snapshot, ContextPtr query_context) const override;

    /// Never marks a part broken (design section 5.6): the data of a part in the catalog is in the object storage
    /// exactly once, there is no other replica to fetch it from, and a read error, including a missing blob, is
    /// reported to the query as it is.
    void reportBrokenPart(DataPartPtr data_part) const override;

    /// The catalog position this node has applied for the table, or nullopt if the table is not started or its catalog
    /// is not applied. An insert is acknowledged after the node applied it, so the value read after an insert is at
    /// least the insert's position: the `scmt_min_catalog_version` of a later query on any node.
    std::optional<UInt64> appliedCatalogPosition() const;

    /// Transactions are not supported: a commit is a single atomic `multi` in the catalog.
    bool supportsTransactions() const override { return false; }

    /// The totals of the active parts of the working set, which the applier callback keeps at the applied position.
    /// `totalRows` answers a trivial `count`: it is unknown while the table does not serve, so the query reads instead
    /// and fails like `read` does, rather than counting a working set that does not follow the catalog.
    std::optional<UInt64> totalRows(ContextPtr query_context) const override;
    std::optional<UInt64> totalBytes(ContextPtr query_context) const override;
    std::optional<UInt64> totalBytesUncompressed(const Settings & settings) const override;

    /// The active parts of the buckets this node does not serve, loaded from their manifests at the applied catalog
    /// position for one query (`system.parts` with `scmt_system_parts_all_buckets`), outside the working set. The
    /// manifests are read under a query pin, so garbage collection keeps them (design section 5.9).
    DataPartsVector loadActivePartsOfUnservedBuckets(const ContextPtr & query_context) const override;

    /// Everything is in the shared catalog: there is no local state to flush or to stop. The node's local metadata cache
    /// of the table is removed (work item `P1.19`).
    void drop() override;

    /// Its data is in the shared catalog and the object storage, shared by every node that has the table, never a
    /// replica's own: the table may be created in a `Replicated` database with `database_replicated_allow_only_replicated_engine`.
    bool hasUnreplicatedTableDataOnDisk() const override { return false; }

    /// The parts are loaded from the catalog and removed by garbage collection (design sections 5.3, 5.6).
    bool removesPartsFromDisks() const override { return false; }

    /// `M-ALTER` (work item `P2.7`): commits the new metadata to the catalog, and returns once this node uses it. With
    /// `alter_sync >= 1` it waits for the conversion of the parts, if the `ALTER` needs one, with `alter_sync >= 2` also until
    /// every node that serves the table uses the new metadata.
    void alter(const AlterCommands & commands, ContextPtr context, AlterLockHolder & table_lock_holder, DDLGuardPtr & ddl_guard) override;
    /// Also refuses to change the settings that are part of the identity of the table (`bucket_count`, `disk`, ...).
    void checkAlterIsPossible(const AlterCommands & commands, ContextPtr query_context) const override;

    /// `SYSTEM SYNC REPLICA`: when it returns, the queries of this node see everything that any node committed before the call.
    /// It does not wait for merges and mutations: they are assigned in the catalog, not to a replica.
    void syncReplica();

    /// Applies the log to its tip, so that an `ALTER` is validated against the metadata and the mutations of the catalog, which
    /// another node may have changed.
    void syncMetadataForAlter();

    /// Takes the metadata of the applied state into use before a query takes a metadata snapshot, if the working set is behind
    /// it. Without requests to Keeper.
    void updateExternalDynamicMetadataIfExists(ContextPtr query_context) override;

    /// `TRUNCATE` is a table-wide range drop (`M-DROP-RANGE`, work item `P1.14`): one `DROP_RANGE` group that bumps
    /// `table_fence` and covers every part committed before it.
    void truncate(const ASTPtr & query, const StorageMetadataPtr & metadata_snapshot, ContextPtr query_context, TableExclusiveLockHolder &) override;

    bool optimize(
        const ASTPtr & query,
        const StorageMetadataPtr & metadata_snapshot,
        const ASTPtr & partition,
        bool final,
        bool deduplicate,
        const Names & deduplicate_by_columns,
        bool cleanup,
        ContextPtr context) override;

    ActionLock getActionLock(StorageActionBlockType action_type) override;
    void onActionLockRemove(StorageActionBlockType action_type) override;

    /// Evaluated on the catalog index (`CatalogState::activeParts()`), never the local working set
    /// (`P1.18`, design section 8.5), so nodes serving a subset of buckets also enforce backpressure.
    size_t getActivePartsCount() const override;
    std::pair<size_t, size_t> getMaxPartsCountAndSizeForPartition() const override;
    size_t getMaxOutdatedPartsCountForPartition() const override;

    /// Refuses `FREEZE` and `UNFREEZE`, delegates the rest to `MergeTreeData`.
    Pipe alterPartition(
        const StorageMetadataPtr & metadata_snapshot,
        const PartitionCommands & commands,
        ContextPtr query_context) override;

    /// Mutations (work item `P2.6`, design section 9.1), in `StorageSharedCatalogMergeTreeMutations.cpp`. A mutation is one
    /// `MUTATION` group of the catalog log (`M-MUTATION`), visible to every node that applied it; its version is twice the
    /// position of the group, and its identifier is `mutation_<version>.txt`. The scheduler assigns the parts with a lower
    /// data version to the workers, and the mutation is done when none is left.
    void mutate(const MutationCommands & commands, ContextPtr query_context) override;
    /// Commits a `KILL_MUTATION` group (`M-KILL-MUTATION`): parts that are mutated already stay so, as in `MergeTree`.
    CancellationCode killMutation(const String & mutation_id) override;
    void waitForMutation(const String & mutation_id, bool wait_for_another_mutation) override;

    MutationCounters getMutationCounters() const override;
    std::map<std::string, MutationCommands> getUnfinishedMutationCommands() const override;
    std::vector<MergeTreeMutationStatus> getMutationsStatus() const override;
    MutationsSnapshotPtr getMutationsSnapshot(const IMutationsSnapshot::Params & params) const override;

    /// A lightweight update (work item `P2.8`, design section 9.3), in `StorageSharedCatalogMergeTreeUpdates.cpp`. The update
    /// is computed from the catalog at one position `P` and committed as patch parts of the version `2P + 1`, one per
    /// partition, in one `multi` (`M-PATCH`), which fails if another update, a range drop or a mutation of the partitions
    /// was committed after `P`: then the update is computed again at a new `P`. So it is executed here, until it is
    /// committed, and the returned pipeline is empty.
    QueryPipeline updateLightweight(const MutationCommands & commands, ContextPtr query_context) override;

    CursorPromotersMap buildPromoters() override;

    /// `CHECK TABLE` (work item `P5.8`, design section 5.13), in `StorageSharedCatalogMergeTreeCheck.cpp`. It checks the active
    /// parts of the catalog state at the tip of the log, of every bucket, under a query pin that lasts as long as the tasks, and
    /// only reads. Damaged or missing data is a failed part, any other error an exception.
    DataValidationTasksPtr getCheckTaskList(const CheckTaskFilter & check_task_filter, ContextPtr query_context) override;
    std::optional<CheckResult> checkDataNext(DataValidationTasksPtr & check_task_list) override;

    /// `M-TABLE-DROP` (work items `P1.15`, `P1.19`; protocol section 11.4): removes this database's persistent
    /// attachment and marks `T/dropped` `dropped` only if no other attachment remains. The state is tagged with the
    /// DDL entry `query-<seq>` of a `Replicated` database, or untagged (`entry` empty) for a database without a DDL
    /// log. GC purges the catalog after `drop_delay` unless `UNDROP` comes first. Called by `DROP TABLE`
    /// (`InterpreterDropQuery`) before the table is shut down, so that a failure leaves the table attached and running.
    /// Never called for a drop that is local to one replica and not the last: the catalog is shared.
    void markDroppedInCatalog(const String & entry);

    /// `M-TABLE-UNDROP` (work item `P1.15`; protocol section 11.4): sets `T/dropped` back to `live` before the server
    /// attaches the table again. Throws `UNKNOWN_TABLE` once GC started to purge the table: `UNDROP` then fails and the
    /// table stays dropped. Called by `DatabaseCatalog::undropTable` before it moves the metadata file back.
    void undropInCatalog();

    /// The node's copy of the table's bucket map (design section 7.3): the table's own, or the holder shared by every
    /// table on the node that uses the same `shared_bucket_map`. It is read from the catalog when the table is created
    /// or activated; `SYSTEM REBALANCE` (`P4.6`) installs new epochs. Empty while the table is not activated.
    std::shared_ptr<SharedCatalog::BucketMapHolder> getBucketMap() const;

    /// The definition of the table in its catalog (work item `P1.19`), from which the full statement of a stub is
    /// composed (`SHOW CREATE TABLE`, the statement a columnless `CREATE` stores in a database without stubs).
    String getCatalogDefinition() const;

    /// The catalog log applier of an already activated table, or nullptr (`system.scmt_catalog`, work item
    /// `P1.22`): unlike `getTailer`, it never activates the table. The members activation sets do not change
    /// until the table is destroyed, so a tailer seen here stays valid for the read.
    SharedCatalog::CatalogLogTailer * getTailerIfActivated() const
    {
        return activated.load(std::memory_order_acquire) ? tailer.get() : nullptr;
    }

private:
    friend class SharedCatalogMergeTreeSink;
    friend class SharedCatalogMergeTreeSinkPatch;
    friend class MergeSharedCatalogTask;

    /// `M-TABLE-CREATE` (protocol section 11.4): creates the table's subtree with the `CREATE_TABLE` group at sequence
    /// number 0. If another node, or an earlier attempt, created it already, the table attaches to it.
    void createCatalogIfNotExists(const StorageInMemoryMetadata & metadata, const ContextPtr & query_context);

    /// The catalog log applier of an activated table: a table that is not activated yet is activated by the query
    /// (`activateForQuery`). Every use of the members that activation sets (`catalog_node`, `bucket_map`, `tailer`,
    /// `reader_registration`) by a query starts here.
    SharedCatalog::CatalogLogTailer & getTailer() const;

    /// Reads `T/bucket_map` (following a shared map) and installs it in the node's holder (`P4.3`).
    void loadBucketMap(const ContextPtr & query_context);

    /// Activation (work item `P1.19`): starts the catalog node if the constructor did not, loads the bucket map, and
    /// starts serving (`startServing`). Idempotent; once it returns, `activated` is set. Throws if Keeper is not
    /// available: the activation task then retries in the background. Called under `activation_mutex`.
    void activateUnlocked();
    /// `activateUnlocked`, reporting failure; the error is kept for the queries that find the table not activated.
    bool tryActivateUnlocked();
    bool tryActivate();
    void runActivationTask();
    /// Starts the applier, builds the working set and registers the node as a reader of the table. Keeper may fail here:
    /// the applier, the working set task and the registry thread catch up later.
    void startServing();
    /// Loads the snapshot that `T/snapshot` names into the applier, if there is one (design section 5.8, `Starting node`).
    void applyLatestSnapshot();
    /// Stops what `startServing` started; called under `activation_mutex`, or by the destructor.
    void deactivateUnlocked() noexcept;

    /// The catalog node for a write of the table's lifecycle, also when the table is not activated: it starts the node
    /// if needed, which needs Keeper.
    std::shared_ptr<SharedCatalog::CatalogNode> getCatalogNodeForDdl() const;

    /// Registers the logical database as a persistent attachment owner before the table serves. A `Replicated` database
    /// needs the transaction of the initial query, which must be able to commit.
    void registerAttachmentInCatalog(
        const std::shared_ptr<SharedCatalog::CatalogNode> & node, const ZooKeeperMetadataTransactionPtr & initial_replicated_txn = nullptr);

    /// The same for a table that its database already has. In a `Replicated` database, the query that created or attached
    /// the table registered the owner, and this only checks that it is still there (protocol section 11.4): a server
    /// whose replica was removed, or that has not executed the `DROP TABLE` of another replica yet, must not register
    /// it again. Throws `UNKNOWN_TABLE` if it is gone.
    void ensureAttachmentInCatalog(const std::shared_ptr<SharedCatalog::CatalogNode> & node);

    /// Makes the working set of parts equal to the active parts of the applied catalog state in the buckets this node
    /// serves (work items `P1.8`, `P4.5`): loads the parts that are active in the state, in a served bucket, and not in
    /// the working set, and moves the parts that are no longer active or whose bucket is no longer served to
    /// `Outdated`, in one change under the parts lock. A no-op when the working set is at the applied position and the
    /// current bucket map already. Throws if a part cannot be loaded; the working set then stays at its previous
    /// position and map.
    void syncWorkingSet();

    /// The change that `syncWorkingSet` makes: brings the working set to `state`, at or after its position, and to `map`.
    /// Returns whether parts were removed; the caller then calls `removeOutdatedPartsAfterSync` without the lock. Called
    /// under `working_set_mutex`.
    bool bringWorkingSetTo(const SharedCatalog::CatalogState & state, const SharedCatalog::BucketMap & map);
    void removeOutdatedPartsAfterSync();

    /// Sets `MergeListElement::is_cancelled`, which a running step looks at, for the merges and mutations of this node whose assignment is
    /// stale in `state` (`MergeScheduler::staleReason`): their commit would be refused, and the scheduler cancels the assignment.
    /// It only saves work: the checks of the commit decide.
    void cancelStaleMerges(const SharedCatalog::CatalogState & state);
    /// Lets `cancelStaleMerges` cancel the merge until the result is destroyed.
    scope_guard registerRunningMerge(const SharedCatalog::MergeAssignment & assignment, MergeListElement & element);

    struct CheckTasks;
    /// Throws an error that says nothing about the data of the part, so that `CHECK TABLE` does not report it as a failed part.
    [[noreturn]] void rethrowErrorOfAccess(std::exception_ptr error, const String & part_name) const;

    /// Pins the applied position for a query, which is cancelled if the pin outlives a session loss by
    /// `session_loss_query_grace`. Throws `TABLE_IS_READ_ONLY` if the table is not started, and the retryable
    /// `SCMT_TABLE_NOT_SERVED` while it is not served.
    std::shared_ptr<SharedCatalog::ReaderQueryPin> acquireQueryPin(const ContextPtr & query_context) const;

    /// The applied state after `sync` and applying the log to its tip. Throws `TABLE_IS_READ_ONLY` if the applier stopped.
    SharedCatalog::CatalogState catalogStateAtTip() const;

    /// Builds the working set when it was never built (catching up with the log first), then brings it to the applied
    /// position. Throws `TABLE_IS_READ_ONLY` while the applier is not running (truncated log, purge, fail-closed stop).
    void syncWorkingSetForQuery();

    /// Waits until the node has applied `scmt_min_catalog_version`, pins the applied position for the query and brings
    /// the working set to at least that position, then captures the parts of the working set in a storage snapshot
    /// that holds the pin and a bucket map lease. With `snapshot_state`, the parts and the mutations of the snapshot are
    /// those of exactly one applied state, which is returned there: a lightweight update (work item `P2.8`) commits against
    /// the position its data was read at.
    StorageSnapshotPtr createPinnedStorageSnapshot(
        const StorageMetadataPtr & metadata_snapshot, const ContextPtr & query_context,
        std::optional<SharedCatalog::CatalogState> * snapshot_state = nullptr);

    /// Removes the registration from the node's registry, waiting until the registry thread no longer uses it, and
    /// removes the reader node (`M-READER-UNREGISTER`). Called by `shutdown` and the destructor.
    void stopReaderRegistration() noexcept;

    /// The background task scheduled by the applier: `syncWorkingSet`, and the removal from memory of outdated
    /// parts no query uses any more.
    void runWorkingSetTask();

    /// Loads one part from its manifest (design section 5.3) with the name, block range, level and bucket of its catalog
    /// record.
    MutableDataPartPtr loadPartFromCatalog(const SharedCatalog::CatalogPartRecord & record) const;

    /// Throws if `value` is not valid for the setting `manifest_inline_value_max_bytes`.
    static void checkManifestInlineValueMaxBytes(UInt64 value);
    /// The store that a writer creates the manifest of a new part with, with the settings of the table now.
    SharedCatalog::PartManifestStorePtr manifestStoreForWrite() const;
    /// The layout of the manifests on the disk of the table, for the catalog records of new parts.
    SharedCatalog::CatalogPartStorageType storageTypeOfParts() const;

    /// Loads the active parts of `state` whose bucket is not marked in `skip_buckets` (one element per bucket),
    /// outside the working set (work item `P4.5`).
    DataPartsVector loadActivePartsOutsideBuckets(const SharedCatalog::CatalogState & state, const VectorWithMemoryTracking<UInt8> & skip_buckets) const;

    /// Whether the working set is built and holds the parts of every bucket; called under `working_set_mutex`.
    bool workingSetHoldsAllBuckets() const;

    /// The bucket of a catalog record; a bucket outside the table's `bucket_count` is corruption (fail closed).
    UInt64 checkedBucket(const SharedCatalog::CatalogPartRecord & record) const;

    /// Checks the table metadata of the catalog against the table, at the first build of the working set of a table whose
    /// metadata was never altered: the data format version, kept there instead of in `format_version.txt` (design section 5.3).
    void checkCatalogTableMetadata(const SharedCatalog::CatalogState & state) const;

    /// The newest pending mutation that an `ALTER` has to wait for, by the rules of `StorageMergeTree::alter`. A `RENAME COLUMN`
    /// waits for any mutation, which would write a part with the new metadata and lose the column that has the old name there.
    /// Any other `ALTER`, but one of settings or comments, waits for a `RENAME COLUMN`: the parts still have the old name, and
    /// the `ALTER` may use either name for another column.
    std::optional<UInt64> getMutationBlockingAlter(const AlterCommands & commands, const SharedCatalog::CatalogState & state) const;
    /// What an `ALTER` changes, computed against `state` (work item `P2.7`). Returns nullopt if the table already uses newer
    /// metadata.
    std::optional<SharedCatalog::AlterPlan> planAlter(
        const AlterCommands & commands, const SharedCatalog::CatalogState & state, const ContextPtr & query_context);
    SharedCatalog::AlterPlan planAlterOfMetadata(
        const AlterCommands & commands, const SharedCatalog::CatalogState & state, const StorageMetadataPtr & metadata_snapshot,
        const ContextPtr & query_context);

    /// Throws if an `ALTER` removes columns from the sorting key of a table whose merges collapse or combine rows (protocol
    /// section 5.1).
    void checkSortingKeyColumnsAreKept(const StorageInMemoryMetadata & old_metadata, const StorageInMemoryMetadata & new_metadata) const;

    /// The metadata of the table from the text in the catalog, as any node builds it.
    StorageInMemoryMetadata buildMetadataFromCatalog(
        const SharedCatalog::CatalogTableMetadataText & text, UInt64 metadata_version, const StorageInMemoryMetadata & old_metadata) const;

    /// Whether the metadata of `state` has to be taken into use, or checked, before its parts; under `working_set_mutex`.
    bool needsCatalogMetadata(const SharedCatalog::CatalogState & state) const;
    /// Takes the metadata and the settings of `state` into use; under `working_set_mutex`. The catalog always wins.
    void installCatalogMetadata(const SharedCatalog::CatalogState & state);

    /// The layout version of the metadata version of `metadata`. Metadata that did not come from the catalog (a table attached
    /// from an older statement) counts as the oldest layout (fail closed).
    UInt64 layoutVersionOf(const StorageInMemoryMetadata & metadata) const;
    /// Throws the retryable `SCMT_TABLE_NOT_SERVED` if the parts of a state with `last_conversion_layout` may be converted to a
    /// layout newer than that of `metadata`, which a query took before.
    void checkLayoutOfSnapshot(const StorageInMemoryMetadata & metadata, UInt64 last_conversion_layout) const;

    /// The last position whose metadata is in use, while that of the applied state is not (`ReaderRegistration`).
    std::optional<UInt64> appliedPositionLimit() const;

    /// Rewrites the copies of the definition on the disk of the node, the local metadata cache and the statement of the
    /// database, and registers the dependencies of the table again (design section 5.12). The caller holds the DDL guard of the
    /// table.
    void persistCatalogMetadata();
    bool isCatalogMetadataPersisted() const;
    /// Publishes the applied position after a change of the metadata (`ReaderRegistry::flushUrgent`), and `persistCatalogMetadata`.
    void runMetadataTask();

    /// `alter_sync = 2`: until the `applied` position of every reader of the table is at least `position`.
    void waitForReadersToApply(UInt64 position, const ContextPtr & query_context);

    std::shared_ptr<SharedCatalog::BucketMapHolder> bucket_map;

    /// Work item `P5.5`, in `StorageSharedCatalogMergeTreeBackup.cpp`.
    void backupData(BackupEntriesCollector & backup_entries_collector, const String & data_path_in_backup, const std::optional<ASTs> & partitions) override;
    void restoreDataFromBackup(RestorerFromBackup & restorer, const String & data_path_in_backup, const std::optional<ASTs> & partitions) override;
    /// Pins a position, references its parts, and adds them to the backup; the backup of all hosts is written by one of them.
    void backupPartsOfCatalog(
        BackupEntriesCollector & backup_entries_collector,
        const Strings & data_paths_in_backup,
        const std::optional<std::unordered_set<String>> & partition_ids,
        UInt64 layout_version);
    class RestoreSession;
    /// Checks that the data of an in-place backup can be used by this table, and that the backup is active. Returns the version of
    /// its record, which every commit of the restore checks.
    int32_t findInPlaceBackup(const SharedCatalog::InPlaceBackupManifest & manifest, const ContextPtr & query_context) const;

    void dropPartsNoWaitNoThrow(const Strings & part_names) override;
    void dropPart(const String & part_name, bool detach, ContextPtr context) override;
    void dropPartition(const ASTPtr & partition, bool detach, ContextPtr context) override;
    PartitionCommandsResultInfo attachPartition(
        const PartitionCommand & command, const StorageMetadataPtr & metadata_snapshot, ContextPtr query_context) override;
    /// Work item `P5.4`, in `StorageSharedCatalogMergeTreeAttach.cpp`: `ATTACH` / `REPLACE PARTITION FROM`.
    void replacePartitionFrom(const StoragePtr & source_table, const ASTPtr & partition, bool replace, ContextPtr context) override;
    /// Writes the manifest of `part_uuid` into the blobset of `journal`: the new part of this table with the data of `source_part`. With
    /// `share_objects` it refers to the objects of the source part, otherwise the data is copied. `adopted_partition` is the
    /// partition in this table if the partition keys are different.
    MutableDataPartPtr writeAdoptedPart(
        const DataPartPtr & source_part,
        const MergeTreePartition * adopted_partition,
        bool share_objects,
        const SharedCatalog::BlobsetJournal & journal,
        const UUID & part_uuid,
        const StorageMetadataPtr & metadata_snapshot,
        UInt64 layout_version,
        const ContextPtr & query_context,
        SharedCatalog::CatalogPartRecord & record) const;
    /// For a part whose files a multi-step operation wrote for this table (`P5.4`, `P5.5`): `M-INTENT` of its blobset; the part
    /// loaded from the sealed manifest, as every node will load it; and the catalog record that the commit adds, in bucket 0.
    SharedCatalog::Blobset createBlobsetOfOperation(const char * kind, const ContextPtr & query_context, size_t max_retries) const;
    MutableDataPartPtr loadWrittenPart(
        const MergeTreePartInfo & info,
        const UUID & part_uuid,
        const String & part_dir,
        const String & manifest_key,
        const StorageInMemoryMetadata & metadata) const;
    SharedCatalog::CatalogPartRecord makeRecordOfWrittenPart(
        const IMergeTreeDataPart & part,
        const DataPartStorageFromManifest & part_storage,
        const SharedCatalog::Blobset & blobset,
        const StorageInMemoryMetadata & metadata,
        UInt64 layout_version) const;
    /// Follow-up of `P5.4`, in `StorageSharedCatalogMergeTreeAttach.cpp`: `MOVE PARTITION TO TABLE`.
    void movePartitionToTable(const StoragePtr & dest_table, const ASTPtr & partition, ContextPtr context) override;
    bool partIsAssignedToBackgroundOperation(const DataPartPtr & part) const override;
    bool scheduleDataProcessingJob(BackgroundJobsAssignee & assignee) override;
    void attachRestoredParts(
        MutableDataPartsVector && parts,
        const ContextPtr & query_context,
        const std::optional<ZooKeeperRetriesInfo> & zookeeper_retries_info) override;
    void startBackgroundMovesIfNeeded() override;
    std::unique_ptr<MergeTreeSettings> getDefaultSettings() const override;

    /// What this node does for the merges of the table (work item `P2.3`): from `merges_executor`, whether the server is
    /// a merge node, and whether it is eligible as the scheduler. Nothing before the catalog node is known.
    SharedCatalog::MergeExecutionRole mergeExecutionRole() const;

    /// Ensures this node participates in `T/leaders/scheduler/` if its role schedules, and returns its
    /// own candidate path if it is currently the scheduler leader. `only_if_changed` (the background rounds): no request
    /// while nothing changed (`CatalogLeaderElection::refreshIfChanged`).
    std::optional<String> ensureSchedulerLeadership(const ContextPtr & query_context, bool only_if_changed = false);

    /// The selectors of `src/Storages/MergeTree/Compaction/` over the applied catalog state `state` (work item `P2.2`,
    /// design section 8.2): chooses one merge among the active parts that does not conflict with `usage` (of the assignments
    /// in the queue and of the merges executing on this node), with `SharedCatalogPartsCollector` and
    /// `SharedCatalogMergePredicate`, which forbids merging across a pending mutation version and chooses the patch parts
    /// that the merge applies (`apply_patches_on_merge`). With an empty
    /// `partition_id`, the background selection; otherwise all parts of the partition (`OPTIMIZE`). The result has no
    /// basis yet. Called under `currently_merging_mutex`.
    std::expected<SharedCatalog::MergeAssignment, SelectMergeFailure> selectMergeAssignment(
        const StorageMetadataPtr & metadata_snapshot,
        const SharedCatalog::CatalogState & state,
        const SharedCatalog::MergeQueueUsage & usage,
        bool aggressive,
        const String & partition_id,
        bool final,
        bool optimize_skip_merged_partitions);

    /// The patch parts of one patch partition that every part of the base partition has applied already, or whose base
    /// partition has no parts (work item `P2.8`), as an assignment that drops them; nullopt if there are none, or if
    /// `remove_unused_patch_parts` is off.
    std::optional<SharedCatalog::MergeAssignment> selectObsoletePatches(
        const SharedCatalog::CatalogState & state, const SharedCatalog::MergeQueueUsage & usage) const;

    /// The parts without rows of one partition that are older than `empty_parts_lifetime` (work item `P5.7`), as an assignment
    /// that drops them; nullopt if there are none, or if `remove_empty_parts` is off. `MergeTree` does this in `clearEmptyParts`.
    std::optional<SharedCatalog::MergeAssignment> selectEmptyParts(
        const SharedCatalog::CatalogState & state, const SharedCatalog::MergeQueueUsage & usage) const;

    /// Chooses one active part not in `excluded` with a pending mutation above its data version (work item `P2.6`), and the
    /// version to mutate it to: several pending mutations are executed at once by the rules of `MergeTree`. The result has
    /// no basis yet. Called under `currently_merging_mutex`.
    std::optional<SharedCatalog::MergeAssignment> selectMutationAssignment(
        const SharedCatalog::CatalogState & state, const SetWithMemoryTracking<UUID> & excluded);

    /// The commands of a claimed `MUTATE` assignment: those of every mutation pending in `state` that applies to the part
    /// `source`, above its data version and up to the version of the assignment. Fills their versions in `versions`.
    MutationCommandsConstPtr getCommandsToMutate(
        const SharedCatalog::CatalogState & state, const SharedCatalog::CatalogPartRecord & source, UInt64 mutation_version,
        VectorWithMemoryTracking<UInt64> & versions) const;

    /// The pending mutations of the applied state at the position of the working set, with their commands parsed. Replaced
    /// as a whole by `syncWorkingSet` together with the parts, so that a query reads the parts and the mutations of one
    /// position.
    struct PendingMutations
    {
        struct Entry
        {
            MutationCommandsConstPtr commands;
            /// `CatalogPendingMutation::partition_ids`.
            std::shared_ptr<const VectorWithMemoryTracking<String>> partition_ids;
            UInt64 create_time_sec = 0;
        };
        MapWithMemoryTracking<UInt64, Entry> by_version;
        MutationCounters counters;
    };
    using PendingMutationsPtr = std::shared_ptr<const PendingMutations>;

    PendingMutationsPtr getPendingMutations() const;
    /// Parses the mutations pending in `state`, taking those parsed already from `getPendingMutations`.
    PendingMutationsPtr parsePendingMutations(const SharedCatalog::CatalogState & state) const;
    /// `mutations` and those pending now.
    PendingMutationsPtr withCurrentPendingMutations(const PendingMutationsPtr & mutations) const;
    /// Takes the metadata of `state` into use, if it is not yet, before parts of the state are loaded. Returns the mutations
    /// pending in the state. Called under `working_set_mutex`.
    PendingMutationsPtr useMetadataOfState(const SharedCatalog::CatalogState & state);
    MutationCommandsConstPtr parseMutationCommands(const SharedCatalog::CatalogPendingMutation & mutation) const;
    /// The partitions that the commands of a mutation with this basis apply to (protocol section 7.8). Requires resolved partitions.
    SharedCatalog::CatalogMutationScope getMutationScope(
        const MutationCommands & commands, const SharedCatalog::CatalogState & basis, const ContextPtr & query_context);

    /// One attempt of a lightweight update at the applied position. Returns why it has to be computed again, or an empty
    /// string if it was committed or changes no rows.
    String tryUpdateLightweight(const MutationCommands & commands, const ContextPtr & query_context);

    /// Until the mutation is done in the applied state and the working set has its result. Throws if it was killed or failed.
    void waitForMutation(UInt64 version, const String & mutation_id);

    /// Why no assignment has the part `part` of a pending mutation as a source (`parts_postpone_reasons` of
    /// `system.mutations`). Only the scheduler leader knows its own limits (`is_scheduler_leader`: this node is the leader);
    /// `queued_mutations` is the number of `MUTATE` assignments in the queue.
    const char * whyMutationIsNotAssigned(
        const SharedCatalog::CatalogPartRecord & part, bool is_scheduler_leader, size_t queued_mutations) const;

    /// How many assignments, and how many `MUTATE` assignments among them, a scheduler round of this node keeps in the queue.
    struct MergeQueueLimits
    {
        size_t max_assignments = 0;
        size_t max_mutations = 0;
    };
    MergeQueueLimits getMergeQueueLimits() const;

    /// One round of the merge scheduler (`SharedCatalog::MergeScheduler`) in the leader role of `candidate_path`.
    /// `known_empty_queue`: from `merge_queue_watch`.
    SharedCatalog::MergeSchedulerRoundResult runSchedulerRound(
        const String & candidate_path,
        const StorageMetadataPtr & metadata_snapshot,
        const ContextPtr & query_context,
        const std::optional<SharedCatalog::EmptyMergeQueue> & known_empty_queue);
    /// Counts `queue` in `CurrentMetrics::MergeQueueDepth` and `MergeQueueBytes` instead of what this table counted before. Only the
    /// leader of the scheduler counts, so that the sum over the nodes is the backlog; every other node counts an empty queue.
    void updateMergeQueueMetrics(const SharedCatalog::QueuedMergeAssignments & queue) const;

    /// The worker (work items `P2.2`, `P2.3`): claims the assignment `queued` (`M-CLAIM`) and prepares its merge. A
    /// non-empty `candidate_path` is the local executor's leader role, whose commit carries `SCHED-FENCE`; a worker of the
    /// merge service passes an empty one. The merge writes its result with `metadata_snapshot`, which must have the layout of
    /// the assignment. Returns nullptr, with nothing claimed, if the assignment cannot be executed now (a source executes on this
    /// node already, the applied state is behind its basis or lost a source, or another worker claimed it first). The
    /// sources are tagged as merging before the claim and untagged when the entry is finalized.
    SharedCatalogMergeEntryPtr claimMergeAssignment(
        const SharedCatalog::QueuedMergeAssignment & queued,
        const StorageMetadataPtr & metadata_snapshot,
        const String & candidate_path,
        const ContextPtr & query_context,
        bool cancel_on_failure);

    /// The first assignment of `queue` (in order of priority, then sequence) that the local executor can claim now, and
    /// its merge or mutation; nullptr if there is none. `partition_id`, if not empty, restricts to one partition.
    /// `OPTIMIZE` claims no mutations (`with_mutations`).
    SharedCatalogMergeEntryPtr claimNextMergeAssignment(
        const SharedCatalog::QueuedMergeAssignments & queue,
        const StorageMetadataPtr & metadata_snapshot,
        const String & candidate_path,
        const ContextPtr & query_context,
        const String & partition_id,
        bool with_mutations);

    /// `OPTIMIZE ... DEDUPLICATE` is refused if the table has projections that the merge would not keep in step with the rows.
    void checkProjectionsAllowDeduplicate(const StorageInMemoryMetadata & metadata) const;

    /// The merge of `OPTIMIZE` in one partition. `deduplicate_by_columns` and the check of the projections are from
    /// `deduplicate_metadata_snapshot`: with other columns or projections nothing is assigned.
    bool merge(
        bool aggressive,
        const String & partition_id,
        bool final,
        bool deduplicate,
        const Names & deduplicate_by_columns,
        const StorageMetadataPtr & deduplicate_metadata_snapshot,
        bool cleanup,
        const ContextPtr & local_context,
        TableLockHolder & table_lock_holder,
        const ThreadGroupPtr & query_thread_group,
        PreformattedMessage & out_disable_reason,
        bool optimize_skip_merged_partitions);

    /// The size of a part that is not in the working set yet, for the `max_table_size_*` settings.
    struct NewPartSize
    {
        explicit NewPartSize(const DataPartPtr & part);

        UUID part_uuid;
        PartsSize size;
        /// A part without rows is always allowed, as in `MergeTree`.
        bool is_empty = false;
    };
    using NewPartSizes = VectorWithMemoryTracking<NewPartSize>;

    /// Counts parts in the size of the table while this node commits them, until its working set has them.
    class TableSizeReservation : private boost::noncopyable
    {
    public:
        explicit TableSizeReservation(StorageSharedCatalogMergeTree & storage_) : storage(storage_) {}
        ~TableSizeReservation();

    private:
        friend class StorageSharedCatalogMergeTree;
        StorageSharedCatalogMergeTree & storage;
        VectorWithMemoryTracking<UUID> part_uuids;
    };

    /// The check of `MergeTreeData::throwIfTableSizeLimitsExceeded` for new parts that are committed together: `MergeTree` commits
    /// them one after another and refuses a part if the table with the parts before it is over a limit. Here the whole commit is
    /// refused then. Counts the working set of this node and the parts of every live reservation (as `MergeTree` counts `PreActive` parts).
    /// Returns the message of the exception `TABLE_SIZE_LIMIT_EXCEEDED`, or nothing; then `reservation`, if given, has the parts.
    std::optional<PreformattedMessage> findExceededTableSizeLimitForNewParts(const NewPartSizes & parts, TableSizeReservation * reservation);

    /// Commits a range drop or a part-level drop (work item `P1.14`; protocol sections 7.3, 7.7), waits until this node
    /// applied it, and brings the working set to it, so that the next query on this node does not see the dropped parts.
    /// A range drop then clears the deduplication hashes of the dropped partitions (`M-DEDUP-CLEAR`, section 11.6).
    void commitDrop(SharedCatalog::DropCommitRequest request, const ContextPtr & query_context);

    /// Writes the `NewPart` event of the part `part` that a sink wrote and committed under the name `committed_name`. The
    /// part of the working set describes it best, but it is not there if its bucket is not served here or if it is merged already.
    void writeNewPartLog(
        const MutableDataPartPtr & part,
        const String & committed_name,
        UInt64 elapsed_ns,
        const std::shared_ptr<ProfileEvents::Counters::Snapshot> & profile_counters,
        Strings deduplication_block_ids) const;

    /// Work item `P5.3`, in `StorageSharedCatalogMergeTreeDetached.cpp`: `DETACH`, `ATTACH`, and `DROP DETACHED` of parts and
    /// partitions change the `detached` state of the parts in the catalog (protocol sections 7.4 - 7.6).
    void detachPart(const String & part_name, const ContextPtr & query_context);
    void detachPartition(const ASTPtr & partition, const ContextPtr & query_context);
    /// The detached parts of an activated table, from its applied state; nothing for any other table, without contacting Keeper.
    DetachedPartsInfo getDetachedParts() const override;
    void dropDetached(const ASTPtr & partition, bool part, bool part_like, ContextPtr query_context) override;
    /// Commits `request` in batches of `max_parts_per_commit` parts until none are left, waits until this node applied them, and
    /// brings the working set to them. Returns the results of the batches.
    VectorWithMemoryTracking<SharedCatalog::DetachCommitResult> commitDetachedState(
        SharedCatalog::DetachCommitRequest request, const ContextPtr & query_context);

    /// Writes the `RemovePart` events of `system.part_log` for the parts `removed` that a drop of this node removed from the
    /// catalog (work item `P6.1`). `parts_before` is the working set before the drop. A part that is not in it (its bucket is
    /// not served here, or another node committed it meanwhile) is described from its catalog record. Never throws.
    void writeDroppedPartsLog(
        const VectorWithMemoryTracking<SharedCatalog::CatalogPartRecord> & removed, const DataPartsVector & parts_before) const;

    /// Applies the catalog log to its tip after `sync` and brings the working set to it: a drop acts on every part
    /// committed before it, on any node, and `DROP PART` must find a part another node committed.
    void syncWorkingSetToCatalogTip();

    /// Throws if the setting `table_readonly` is on (work item `P5.7`, design section 9.2). The setting is a part of the metadata
    /// in the catalog, so it is that of the last applied position: `AtTip` applies the log to its tip first, so a statement
    /// that starts after the `ALTER` finished is refused on every node. Statements that already run may finish, as documented.
    enum class ReadonlyCheck : UInt8
    {
        Applied,
        AtTip,
    };
    void assertNotReadonly(ReadonlyCheck check);

    /// The sets of the subqueries of a mutation, shared by its tasks that run at the same time on this node. The tasks hold them:
    /// the sets are freed with the last one (as `StorageMergeTree::getPreparedSetsCache`).
    PreparedSetsCachePtr getPreparedSetsCache(Int64 mutation_version);
    std::mutex mutation_prepared_sets_cache_mutex;
    MapWithMemoryTracking<Int64, std::weak_ptr<PreparedSetsCache>> mutation_prepared_sets_cache TSA_GUARDED_BY(mutation_prepared_sets_cache_mutex);

    bool isTableReadonly() const;
    [[noreturn]] void throwTableIsReadonly() const;

    /// A Keeper connection for a catalog write outside of a query: with fault injection of the table, and replaced by
    /// the current session of the server when a fault drops it.
    std::function<ZooKeeperWithFaultInjectionPtr()> makeCatalogZooKeeperGetter(
        const std::shared_ptr<SharedCatalog::CatalogNode> & node, const ContextPtr & query_context, const char * name) const;

    /// Throws `NOT_IMPLEMENTED`: the operation needs the shared catalog, which later work items add.
    [[noreturn]] void throwNotImplemented(const char * operation) const;

    /// The metadata of the catalog in use (work item `P2.7`). Changed under `working_set_mutex` and this mutex, by
    /// `installCatalogMetadata`.
    mutable std::mutex catalog_metadata_mutex;
    /// The definition of the table in its catalog (`SharedCatalog::TableDefinition::fromCreateQuery`).
    String catalog_definition;
    /// The metadata of `catalog_definition`; empty until metadata is taken from the catalog.
    StorageMetadataPtr catalog_metadata;
    /// The layout version of every metadata version the table used since it was loaded.
    MapWithMemoryTracking<UInt64, UInt64> layout_by_metadata_version;
    UInt64 installed_metadata_position = 0;
    std::atomic<UInt64> installed_metadata_version{0};

    /// Serializes `persistCatalogMetadata`. Taken after the DDL guard of the table.
    mutable std::mutex metadata_persist_mutex;
    /// The definition that the copies on the disk of the node have.
    String persisted_definition;
    /// Used by `metadata_task` alone.
    UInt64 published_metadata_position = 0;

    /// Set by the constructor when it creates the table, otherwise by `activate`; read by queries only once `activated`.
    std::shared_ptr<SharedCatalog::CatalogNode> catalog_node;
    std::optional<SharedCatalog::CatalogTablePaths> catalog_paths;
    ObjectStoragePtr object_storage;
    String disk_name;
    std::shared_ptr<SharedCatalog::ICatalogMetaStore> meta_store;
    /// Reads the manifests of this table. A writer of parts takes `manifestStoreForWrite`.
    SharedCatalog::PartManifestStorePtr manifest_store;
    MergeTreeDataMergerMutator merger_mutator;
    /// Declared before `tailer`: the applier schedules the task until it is stopped.
    BackgroundSchedulePoolTaskHolder working_set_task;
    /// `runMetadataTask`, scheduled when the metadata changed.
    BackgroundSchedulePoolTaskHolder metadata_task;
    /// Serializes `syncWorkingSet`; guards `working_set_position`.
    mutable std::mutex working_set_mutex;
    /// The applied position the working set was built at; empty before the first build.
    std::optional<UInt64> working_set_position;
    /// The epoch of the bucket map the working set was built for, and the buckets it holds (one element per bucket,
    /// 1 for a served bucket): the working set has the active parts of these buckets only (work item `P4.5`).
    UInt64 working_set_epoch = 0;
    VectorWithMemoryTracking<UInt8> working_set_buckets;
    /// The layout version of the last `ALTER` with a conversion of the parts at the position of the working set.
    UInt64 working_set_conversion_layout = 0;
    /// False while a change of the working set is incomplete (after a failed load), until a sync completes.
    bool working_set_consistent = true;
    /// Changed under `working_set_mutex` and `pending_mutations_mutex`; read under either.
    PendingMutationsPtr pending_mutations = std::make_shared<PendingMutations>();
    mutable std::mutex pending_mutations_mutex;
    std::unique_ptr<SharedCatalog::CatalogLogTailer> tailer;
    /// The node's registration as a reader of the table (work item `P1.12`), from `startup` on. Declared after
    /// `tailer`, which it refers to; `shutdown` removes it from the node's registry, which waits until the registry
    /// thread no longer uses it.
    std::shared_ptr<SharedCatalog::ReaderRegistration> reader_registration;
    UInt64 bucket_map_listener_id = 0;
    double keeper_fault_injection_probability = 0.0;
    UInt64 keeper_fault_injection_seed = 0;

    /// `merges_executor`, read by the constructor.
    SharedCatalog::MergesExecutor merges_executor = SharedCatalog::MergesExecutor::Local;

    mutable std::mutex scheduler_election_mutex;
    std::unique_ptr<SharedCatalog::CatalogLeaderElection> scheduler_election;
    /// The merge scheduler of the table (work item `P2.2`); used while this node is the scheduler leader.
    std::unique_ptr<SharedCatalog::MergeScheduler> merge_scheduler;
    /// A commit in the scheduler role failed, or may have: the next background round does a complete election refresh.
    std::atomic<bool> recheck_scheduler_election{false};
    /// Wakes the worker of the merge service when the queue changes (work item `P2.3`), and tells the background rounds
    /// that the queue is still empty; guarded by `scheduler_election_mutex`, stopped by the deactivation.
    std::unique_ptr<SharedCatalog::MergeQueueWatch> merge_queue_watch;

    mutable std::mutex currently_merging_mutex;
    mutable std::condition_variable currently_merging_condition;
    SetWithMemoryTracking<UUID> currently_merging_parts;

    /// The merges and mutations that this node executes and has not started to commit, with their assignments.
    std::mutex running_merges_mutex;
    MapWithMemoryTracking<MergeListElement *, SharedCatalog::MergeAssignment> running_merges;

    /// Keeps the lightweight updates of this node from computing in vain (`updateLightweight`); never needed for correctness.
    std::shared_timed_mutex lightweight_updates_mutex;

    /// The parts of the live `TableSizeReservation`s. Locked before the parts lock.
    std::mutex reserved_table_size_mutex;
    MapWithMemoryTracking<UUID, PartsSize> reserved_table_size TSA_GUARDED_BY(reserved_table_size_mutex);

    std::atomic<bool> shutting_down{false};
    /// The queue of this table in the autoscaling signal of merge nodes (design section 8.5), while this node leads its scheduler.
    mutable std::mutex merge_queue_metrics_mutex;
    mutable CurrentMetrics::Increment merge_queue_depth TSA_GUARDED_BY(merge_queue_metrics_mutex) {CurrentMetrics::MergeQueueDepth, 0};
    mutable CurrentMetrics::Increment merge_queue_bytes TSA_GUARDED_BY(merge_queue_metrics_mutex) {CurrentMetrics::MergeQueueBytes, 0};

    /// Activation (work item `P1.19`). `activateUnlocked` sets the members above and then `activated` (release); a query
    /// reads them only after it saw `activated` (acquire, `getTailer`), and they do not change until the table is
    /// destroyed. `activation_mutex` serializes the activation with `shutdown` and with the writes of the table's
    /// lifecycle, and guards the members below but `activated`.
    mutable std::mutex activation_mutex;
    std::atomic<bool> activated{false};
    bool shutdown_called = false;
    /// The error of the last failed activation, for the queries that find the table not activated.
    String activation_error;
    /// The delay before the next attempt of the activation task; used by the task alone.
    UInt64 activation_retry_ms = 0;
    /// A table loaded from the metadata of the server (`FORCE_ATTACH`, `FORCE_RESTORE`: at startup, by `UNDROP`) is
    /// activated in the background, never on the path that loads it.
    bool activate_in_background = false;
    /// Declared last: destroyed, and so deactivated, first.
    BackgroundSchedulePoolTaskHolder activation_task;
};

}
