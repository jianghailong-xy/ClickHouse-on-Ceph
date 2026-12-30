#include <Storages/MergeTree/StorageSharedCatalogMergeTree.h>

#include <base/EnumReflection.h>
#include <Common/CurrentMetrics.h>
#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/Stopwatch.h>
#include <Common/scope_guard_safe.h>
#include <Common/MemoryTracker.h>
#include <Common/assert_cast.h>
#include <Common/saturatedDuration.h>
#include <Common/typeid_cast.h>
#include <Common/CurrentThread.h>
#include <Common/formatReadable.h>
#include <Common/SetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/logger_useful.h>
#include <Core/BackgroundSchedulePool.h>
#include <Core/Settings.h>
#include <Core/UUID.h>
#include <Databases/DatabaseAtomic.h>
#include <Databases/DatabaseReplicated.h>
#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage.h>
#include <Disks/IStoragePolicy.h>
#include <Disks/IVolume.h>
#include <IO/SharedThreadPools.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/Context.h>
#include <Interpreters/DDLTask.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/MergeTreeTransaction/VersionMetadata.h>
#include <Interpreters/PartLog.h>
#include <Interpreters/ProcessList.h>
#include <Interpreters/QueryMetadataCache.h>
#include <QueryPipeline/QueryPlanResourceHolder.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <QueryPipeline/Pipe.h>
#include <Storages/AlterCommands.h>
#include <Storages/MergeTree/Compaction/CompactionStatistics.h>
#include <Storages/MergeTree/Compaction/MergePredicates/SharedCatalogMergePredicate.h>
#include <Storages/MergeTree/Compaction/MergeSelectorApplier.h>
#include <Storages/MergeTree/Compaction/PartsCollectors/SharedCatalogPartsCollector.h>
#include <Storages/MergeTree/DataPartStorageFromManifest.h>
#include <Storages/MergeTree/FutureMergedMutatedPart.h>
#include <Storages/MergeTree/MergeList.h>
#include <Storages/MergeTree/MergeSharedCatalogTask.h>
#include <Storages/MergeTree/MergeTreeDataPartBuilder.h>
#include <Storages/MergeTree/MergeTreeDataSelectExecutor.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/MergeTree/PatchParts/PatchPartsUtils.h>
#include <Storages/MergeTree/ReplicatedMergeTreeTableMetadata.h>
#include <Storages/MergeTree/SharedCatalog/Blobset.h>
#include <Storages/MergeTree/SharedCatalog/BucketMap.h>
#include <Storages/MergeTree/SharedCatalog/CatalogAttachments.h>
#include <Storages/MergeTree/SharedCatalog/CatalogKeeper.h>
#include <Storages/MergeTree/SharedCatalog/CatalogLogEntry.h>
#include <Storages/MergeTree/SharedCatalog/CatalogLogTailer.h>
#include <Storages/MergeTree/SharedCatalog/CatalogNode.h>
#include <Storages/MergeTree/SharedCatalog/CatalogSnapshot.h>
#include <Storages/MergeTree/SharedCatalog/CatalogState.h>
#include <Storages/MergeTree/SharedCatalog/DropCommit.h>
#include <Storages/MergeTree/SharedCatalog/FaultInjectingObjectStorage.h>
#include <Storages/MergeTree/SharedCatalog/ICatalogMetaStore.h>
#include <Storages/MergeTree/SharedCatalog/LeaderElection.h>
#include <Storages/MergeTree/SharedCatalog/MergeAssignment.h>
#include <Storages/MergeTree/SharedCatalog/MergeScheduler.h>
#include <Storages/MergeTree/SharedCatalog/MergeWorker.h>
#include <Storages/MergeTree/SharedCatalog/PartManifestStoreRados.h>
#include <Storages/MergeTree/SharedCatalog/ReaderRegistration.h>
#include <Storages/MergeTree/SharedCatalog/TableDefinition.h>
#include <Storages/MergeTree/SharedCatalog/TableLifecycle.h>
#include <Storages/MergeTree/SharedCatalogMergeTreeSink.h>
#include <Parsers/ASTPartition.h>
#include <Storages/PartitionCommands.h>

#include <Poco/Event.h>

#include <algorithm>
#include <chrono>
#include <thread>


namespace DB::FailPoints
{
    extern const char scmt_activation_fail_before_attachment[];
    extern const char scmt_merge_executor_idle[];
    extern const char scmt_optimize_pause_before_state[];
}

namespace ProfileEvents
{
    extern const Event MergesRejectedByMemoryLimit;
    extern const Event SharedStorageSnapshotReused;
}

namespace CurrentMetrics
{
    extern const Metric BackgroundMergesAndMutationsPoolTask;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int ABORTED;
    extern const int BAD_ARGUMENTS;
    extern const int CANNOT_ASSIGN_OPTIMIZE;
    extern const int CORRUPTED_DATA;
    extern const int FAULT_INJECTED;
    extern const int INCOMPATIBLE_COLUMNS;
    extern const int INVALID_CONFIG_PARAMETER;
    extern const int LOGICAL_ERROR;
    extern const int METADATA_MISMATCH;
    extern const int NOT_A_LEADER;
    extern const int NO_SUCH_DATA_PART;
    extern const int NOT_IMPLEMENTED;
    extern const int SCMT_TABLE_NOT_SERVED;
    extern const int SUPPORT_IS_DISABLED;
    extern const int TABLE_IS_PERMANENTLY_READ_ONLY;
    extern const int TABLE_IS_READ_ONLY;
    extern const int TIMEOUT_EXCEEDED;
    extern const int UNKNOWN_STATUS_OF_TRANSACTION;
}

namespace ActionLocks
{
    extern const StorageActionBlockType PartsMerge;
    extern const StorageActionBlockType PartsTTLMerge;
}

namespace Setting
{
    extern const SettingsBool apply_patch_parts;
    extern const SettingsBool enable_shared_storage_snapshot_in_query;
    extern const SettingsSeconds lock_acquire_timeout;
    extern const SettingsUInt64 scmt_min_catalog_version;
    extern const SettingsUInt64 scmt_min_catalog_version_timeout_ms;
    extern const SettingsUInt64 insert_keeper_max_retries;
    extern const SettingsUInt64 max_partitions_per_insert_block;
    extern const SettingsBool optimize_skip_merged_partitions;
    extern const SettingsBool optimize_throw_if_noop;
    extern const SettingsFloat scmt_keeper_fault_injection_probability;
    extern const SettingsUInt64 scmt_keeper_fault_injection_seed;
}

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsBool allow_experimental_replacing_merge_with_cleanup;
    extern const MergeTreeSettingsBool apply_patches_on_merge;
    extern const MergeTreeSettingsUInt64 bucket_count;
    extern const MergeTreeSettingsDeduplicateMergeProjectionMode deduplicate_merge_projection_mode;
    extern const MergeTreeSettingsSeconds empty_parts_lifetime;
    extern const MergeTreeSettingsBool enable_replacing_merge_with_cleanup_for_min_age_to_force_merge;
    extern const MergeTreeSettingsBool exclude_deleted_rows_for_part_size_in_merge;
    extern const MergeTreeSettingsBool leader_election;
    extern const MergeTreeSettingsSeconds lock_acquire_timeout_for_background_operations;
    extern const MergeTreeSettingsUInt64 manifest_inline_value_max_bytes;
    extern const MergeTreeSettingsUInt64 max_number_of_merges_with_ttl_in_pool;
    extern const MergeTreeSettingsUInt64 max_parts_per_commit;
    extern const MergeTreeSettingsUInt64 max_merge_attempts;
    extern const MergeTreeSettingsUInt64 max_replicated_merges_in_queue;
    extern const MergeTreeSettingsUInt64 max_replicated_mutations_in_queue;
    extern const MergeTreeSettingsUInt64 merge_failure_backoff_initial_ms;
    extern const MergeTreeSettingsUInt64 merge_failure_backoff_max_ms;
    extern const MergeTreeSettingsString merges_executor;
    extern const MergeTreeSettingsBool min_age_to_force_merge_on_partition_only;
    extern const MergeTreeSettingsUInt64 min_age_to_force_merge_seconds;
    extern const MergeTreeSettingsBool remove_empty_parts;
    extern const MergeTreeSettingsBool remove_unused_patch_parts;
    extern const MergeTreeSettingsBool serialization_spill_to_part_disk_only;
    extern const MergeTreeSettingsSeconds session_loss_query_grace;
    extern const MergeTreeSettingsString shared_bucket_map;
    extern const MergeTreeSettingsBool table_readonly;
}

namespace
{

/// How long a drop waits for this node to apply its own commit.
constexpr UInt64 APPLY_OWN_DROP_TIMEOUT_MS = 300'000;

/// The new merge assignments of one scheduler round at most (one `M-ASSIGN` `multi`).
constexpr size_t MAX_NEW_ASSIGNMENTS_PER_ROUND = 4;

/// While `OPTIMIZE ... FINAL` waits for the merges of its partition, it lists the queue again at this interval: a merge
/// claimed by another node does not notify it.
constexpr UInt64 OPTIMIZE_WAIT_RECHECK_MS = 500;

/// Why `OPTIMIZE ... DEDUPLICATE` merges nothing, as in `StorageMergeTree`.
constexpr auto DEDUPLICATE_STRUCTURE_CHANGED = "The table columns or projections changed while OPTIMIZE with DEDUPLICATE was running";

/// Attempts of `M-READER-REGISTER` at startup; the registry thread retries after that.
constexpr size_t STARTUP_REGISTER_ATTEMPTS = 10;

/// The catalog of a table is named when the table is constructed, by the root of the configuration; the catalog node
/// of the server must use the same root (the configuration may have been reloaded meanwhile).
void checkCatalogRoot(const SharedCatalog::CatalogNode & node, const SharedCatalog::CatalogTablePaths & paths, const StorageID & table_id)
{
    if (SharedCatalog::CatalogPaths::tablePath(node.root(), table_id.uuid) != paths.root)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "The catalog node of the server uses the catalog root {}, but the catalog of table {} is {}: "
            "`shared_catalog.root` changed after the table was attached",
            node.root(), table_id.getNameForLogs(), paths.root);
}

/// Resources of a storage snapshot of the engine (work item `P1.13`), held by `SnapshotData::keepalive` so that the
/// snapshot data itself stays exactly `MergeTreeData::SnapshotData` for the shared code.
struct SharedCatalogSnapshotResources final
{
    SharedCatalogSnapshotResources(SharedCatalog::ReaderQueryPinPtr pin_, SharedCatalog::BucketMapLeasePtr bucket_map_lease_)
        : pin(std::move(pin_))
        , bucket_map_lease(std::move(bucket_map_lease_))
    {
    }

    /// Keeps the node's published `pinned` position at or below the position of `parts`, so that GC collects none of them.
    SharedCatalog::ReaderQueryPinPtr pin;
    /// Keeps the node's published `bucket_map_epoch` at or below the epoch of the map the query uses (design section 7.3).
    SharedCatalog::BucketMapLeasePtr bucket_map_lease;
};

/// Holds a storage snapshot until the query pipeline is destroyed.
struct StorageSnapshotHolder final : public ICustomResourceHolder
{
    explicit StorageSnapshotHolder(StorageSnapshotPtr snapshot_) : snapshot(std::move(snapshot_)) {}
    StorageSnapshotPtr snapshot;
};

}

StorageSharedCatalogMergeTree::StorageSharedCatalogMergeTree(
    const StorageID & table_id_,
    const String & relative_data_path_,
    const StorageInMemoryMetadata & metadata_,
    LoadingStrictnessLevel mode,
    ContextMutablePtr context_,
    const String & date_column_name,
    const MergingParams & merging_params_,
    std::unique_ptr<MergeTreeSettings> settings_,
    String catalog_definition_,
    const ZooKeeperMetadataTransactionPtr & initial_replicated_txn)
    : MergeTreeData(
          table_id_,
          metadata_,
          context_,
          date_column_name,
          merging_params_,
          std::move(settings_),
          false, /// require_part_metadata
          mode)
    , catalog_definition(std::move(catalog_definition_))
    , persisted_definition(catalog_definition)
    , merger_mutator(*this)
{
    if (catalog_definition.empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "{} is constructed without the definition of table {}", getName(), table_id_.getNameForLogs());

    /// No directory is created there: parts are manifests in the object storage. The path only names the parts, and
    /// it must be unique per table, because the mark, uncompressed and primary key caches key their entries by the
    /// path of a part; with an empty path every table would have a part `all_4_4_0` at the same path.
    relative_data_path = relative_data_path_;
    if (relative_data_path.empty())
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "{} needs a data path for table {}, its database gives none", getName(), table_id_.getNameForLogs());

    /// The data is in object storage, and the catalog says which blobs belong to which part, so there is nothing
    /// to place on several volumes, to move between them, or to load from a local directory.
    const auto volumes_count = getStoragePolicy()->getVolumes().size();
    if (volumes_count != 1)
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
            "{} does not support a storage policy with several volumes, the policy of table {} has {}",
            getName(), getStorageID().getNameForLogs(), volumes_count);

    /// Parts are named from their catalog records with the names of custom partitioning; the old month-partitioned
    /// syntax names parts by dates that are not in the catalog.
    if (format_version < MERGE_TREE_DATA_MIN_FORMAT_VERSION_WITH_CUSTOM_PARTITIONING)
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "{} does not support the deprecated syntax with a date column", getName());

    if (metadata_.hasUniqueKey())
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "{} does not support `UNIQUE KEY`", getName());

    /// `leader_election` coordinates nodes that share the directories of a `MergeTree` table: `MergeTreeData` then rescans them and
    /// forgets the parts it does not find. The parts of this engine are in the catalog, which every node may write.
    if ((*getSettings())[MergeTreeSetting::leader_election])
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "The `leader_election` setting is only supported on the `MergeTree` engine, not on {}: the nodes of its tables coordinate "
            "through the shared catalog", getName());

    /// A table that exists is loaded, whatever the defaults of the server are now: a write that would need the disk fails.
    if (!expectsExistingState(mode) && (*getSettings())[MergeTreeSetting::serialization_spill_to_part_disk_only])
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
            "The `serialization_spill_to_part_disk_only` setting is not supported by {}: its parts are objects of the shared catalog, "
            "and temporary files next to them would not be removed after a crash. Writes spill to the temporary storage of the server", getName());

    if ((*getSettings())[MergeTreeSetting::max_parts_per_commit] == 0)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The `max_parts_per_commit` setting must be positive");
    checkManifestInlineValueMaxBytes((*getSettings())[MergeTreeSetting::manifest_inline_value_max_bytes]);

    /// Work items `P2.2` and `P2.3`: the scheduler with its local executor (`'local'`), or the merge service of the merge
    /// nodes (`'service'`). Fails on an unknown value.
    merges_executor = SharedCatalog::parseMergesExecutor((*getSettings())[MergeTreeSetting::merges_executor].value);

    /// The catalog is keyed by the table UUID (design section 5.2), which databases with `Ordinary` engine do not have.
    if (table_id_.uuid == UUIDHelpers::Nil)
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "{} needs a table UUID: create it in a database with the `Atomic` or `Replicated` engine", getName());

    /// Parts are written as blobs and manifests of blobsets directly into the object storage (design section 5.3).
    const auto disk = getStoragePolicy()->getVolume(0)->getDisk();
    const auto description = disk->getDataSourceDescription();
    if (description.type != DataSourceType::ObjectStorage
        || (description.object_storage_type != ObjectStorageType::S3 && description.object_storage_type != ObjectStorageType::Local
            && description.object_storage_type != ObjectStorageType::Rados)
        || description.is_encrypted)
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
            "{} needs a disk with an `s3`, `rados` or `local_blob_storage` object storage, the disk `{}` of table {} is {}",
            getName(), disk->getName(), getStorageID().getNameForLogs(), description.toString());
    /// Such a table could store nothing, neither parts nor the state of GC, and nothing of it could be removed. A table that exists
    /// is loaded: another node may write to its disk.
    if (mode == LoadingStrictnessLevel::CREATE && disk->isReadOnly())
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "{} needs a writable disk, the disk `{}` of table {} is read-only",
            getName(), disk->getName(), getStorageID().getNameForLogs());
    disk_name = disk->getName();
    auto disk_storage = disk->getObjectStorage();
    object_storage = std::make_shared<SharedCatalog::FaultInjectingObjectStorage>(disk_storage);
    auto raw_storage = SharedCatalog::unwrapUnderlyingObjectStorage(disk_storage);
    auto meta_object_storage = raw_storage == disk_storage
        ? object_storage
        : std::make_shared<SharedCatalog::FaultInjectingObjectStorage>(raw_storage);
    meta_store = SharedCatalog::createCatalogMetaStore(meta_object_storage, "scmt/");
    manifest_store = SharedCatalog::createPartManifestStore(meta_store);

    if (context_)
    {
        const auto & query_settings = context_->getSettingsRef();
        keeper_fault_injection_probability = static_cast<double>(query_settings[Setting::scmt_keeper_fault_injection_probability]);
        keeper_fault_injection_seed = query_settings[Setting::scmt_keeper_fault_injection_seed];
    }

    /// The catalog is named by the root of the configuration and the table UUID, without Keeper.
    catalog_paths.emplace(SharedCatalog::CatalogPaths::tablePath(SharedCatalog::CatalogNode::rootFromConfig(getContext()), table_id_.uuid));

    const String shared_bucket_map = (*getSettings())[MergeTreeSetting::shared_bucket_map];
    if (!shared_bucket_map.empty() && !SharedCatalog::isValidBucketMapName(shared_bucket_map))
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Invalid `shared_bucket_map` '{}': 1 to 128 letters, digits, `_` or `-`", shared_bucket_map);

    /// A table that a query creates or attaches starts the catalog node, creates its catalog (`M-TABLE-CREATE`) or attaches
    /// to the existing one, and loads its bucket map, which fails if the catalog does not exist: the query needs Keeper.
    /// A table loaded from the metadata of the server (at startup, by `UNDROP`) does that when it is activated, in the
    /// background or by the first query that uses it, so that the server starts without Keeper (work item `P1.19`).
    activate_in_background = isLoadingFromExistingMetadata(mode);
    if (!activate_in_background)
    {
        auto component_guard = Coordination::setCurrentComponent("StorageSharedCatalogMergeTree::StorageSharedCatalogMergeTree");
        catalog_node = SharedCatalog::CatalogNode::get(getContext());
        checkCatalogRoot(*catalog_node, *catalog_paths, table_id_);

        /// In a `Replicated` database, the initial query registers the owner before it commits the table to the database.
        /// The other replicas, the recovery of a lost replica and `ATTACH DATABASE` load a table that the database has:
        /// its activation checks the owner.
        const auto database = DatabaseCatalog::instance().getDatabase(table_id_.database_name);
        const auto * replicated_database = typeid_cast<const DatabaseReplicated *>(database.get());
        /// Before the catalog exists: if the query fails after this, the record tells the cleanup of the database about it.
        if (replicated_database && initial_replicated_txn)
            replicated_database->recordCatalogOfInitialQuery(table_id_.uuid, *initial_replicated_txn);
        else if (const auto * atomic_database = dynamic_cast<const DatabaseAtomic *>(database.get()); atomic_database && !replicated_database)
            atomic_database->recordUncommittedSharedCatalogTable(table_id_);

        if (!expectsExistingState(mode))
            createCatalogIfNotExists(metadata_, context_);
        loadBucketMap(context_);
        if (!replicated_database || initial_replicated_txn)
            registerAttachmentInCatalog(catalog_node, initial_replicated_txn);
    }

    /// The definition of a table on the node is known from here on: a `Replicated` database composes the statement of the
    /// table's stub from it at the next startup, also without Keeper (design section 5.12).
    SharedCatalog::MetadataCache::write(table_id_.uuid, catalog_definition);
}

StorageSharedCatalogMergeTree::~StorageSharedCatalogMergeTree()
{
    auto component_guard = Coordination::setCurrentComponent("StorageSharedCatalogMergeTree::~StorageSharedCatalogMergeTree");
    /// No activation runs or starts any more: stop assignees before tearing down scheduler/tailer/reader state.
    if (activation_task)
        activation_task->deactivate();
    shutting_down.store(true, std::memory_order_release);
    merger_mutator.merges_blocker.cancelForever();
    merger_mutator.ttl_merges_blocker.cancelForever();
    background_operations_assignee.finish();
    deactivateUnlocked();
}

void StorageSharedCatalogMergeTree::createCatalogIfNotExists(const StorageInMemoryMetadata & metadata, const ContextPtr & query_context)
{
    using namespace SharedCatalog;
    const auto & paths = *catalog_paths;
    const auto effective_context = query_context ? query_context : getContext();
    const size_t max_retries = effective_context->getSettingsRef()[Setting::insert_keeper_max_retries];
    auto faulty_zookeeper = catalog_node->getZooKeeperWithFaultInjection(
        effective_context, "StorageSharedCatalogMergeTree::createCatalog", log.load(), /*is_insert=*/ false);
    auto get_zookeeper = [faulty_zookeeper, node = catalog_node]()
    {
        if (faulty_zookeeper->expired())
            faulty_zookeeper->setKeeper(node->getZooKeeper());
        return faulty_zookeeper;
    };

    /// The table metadata, the columns and the definition of the table (protocol appendix A): a node that has a stub of
    /// the table composes its statement from the definition (work item `P1.19`).
    SharedCatalog::CatalogTableMetadataText metadata_text;
    metadata_text.table_metadata = ReplicatedMergeTreeTableMetadata(*this, std::make_shared<StorageInMemoryMetadata>(metadata)).toString();
    metadata_text.columns = metadata.getColumns().toString(true);
    metadata_text.definition = catalog_definition;
    const String table_metadata = metadata_text.serialize();

    WriteBufferFromOwnString table_record;
    writeChar(static_cast<char>(CATALOG_FORMAT_VERSION), table_record);
    writeVarUInt(CATALOG_FORMAT_VERSION, table_record);

    CatalogLogHeader create_header;
    create_header.type = CatalogLogGroupType::CreateTable;
    create_header.part_count = 0;
    create_header.commit_id = UUIDHelpers::generateV4();
    create_header.issuer_node = catalog_node->registry().nodeId();
    create_header.issuer_incarnation = catalog_node->registry().incarnation();
    create_header.wall_time_sec = static_cast<UInt64>(::time(nullptr));
    create_header.metadata = table_metadata;
    create_header.catalog_format = CATALOG_FORMAT_VERSION;

    /// The order of the protocol: the table node first, so that `ZNODEEXISTS` on it means the catalog exists.
    Coordination::Requests ops;
    const auto create = [&](const String & path, const String & data, int mode = zkutil::CreateMode::Persistent)
    {
        ops.emplace_back(zkutil::makeCreateRequest(path, data, mode));
    };
    create(paths.root, table_record.str());
    create(paths.metadata(), CatalogTableMetadataText::serializeRecord(table_metadata));
    create(paths.layoutVersion(), "");
    create(paths.mutationFence(), "");
    create(paths.tableFence(), "");
    create(paths.log(), "");
    create(paths.logEntryPrefix(), create_header.serialize(), zkutil::CreateMode::PersistentSequential);
    create(paths.snapshot(), CatalogSnapshotPointer{}.serialize());
    create(paths.gcHorizon(), CatalogGcHorizonRecord{}.serialize());
    create(paths.parts(), "");
    create(paths.fences(), "");
    create(paths.patchFences(), "");
    create(paths.dedup(), "");
    create(paths.readers(), "");
    create(SharedCatalog::CatalogAttachments::containerPath(paths.root), "");
    create(paths.ops(), "");
    create(paths.root + "/merges", "");
    create(paths.mergeQueue(), "");
    create(paths.root + "/leaders", "");
    create(paths.root + "/leaders/scheduler", "");
    /// Step 7 (`P4.3`): the table's own initial map, or the reference to a shared map, which
    /// `M-BUCKET-MAP-SHARED-CREATE` creates first (protocol sections 11.4, 11.8).
    const UInt64 bucket_count = (*getSettings())[MergeTreeSetting::bucket_count];
    const String shared_bucket_map = (*getSettings())[MergeTreeSetting::shared_bucket_map];
    if (!shared_bucket_map.empty())
    {
        auto zk = get_zookeeper();
        ensureSharedBucketMap(*zk, catalog_node->root(), shared_bucket_map, bucket_count);
    }
    for (auto & request : bucketMapCreateRequests(catalog_node->root(), paths, bucket_count, shared_bucket_map))
        ops.emplace_back(std::move(request));

    for (size_t attempt = 0;; ++attempt)
    {
        Coordination::Responses responses;
        Coordination::Error code = Coordination::Error::ZOK;
        try
        {
            auto zookeeper = get_zookeeper();
            code = catalogTryMulti(CatalogWriteId::MTableCreate, *zookeeper, ops, responses);
        }
        catch (const Coordination::Exception & e)
        {
            if (!Coordination::isHardwareError(e.code))
                throw;
            /// The guard of `M-TABLE-CREATE` is the creation of `T` (protocol section 3.7): read it after `sync`
            /// with a fresh session. If it exists, the creation applied; otherwise retry up to `max_retries`.
            try
            {
                auto fresh = get_zookeeper();
                fresh->sync(paths.root);
                if (fresh->exists(paths.root))
                {
                    LOG_INFO(log, "Resolved unknown outcome of M-TABLE-CREATE for {}: catalog exists", paths.root);
                    return;
                }
            }
            catch (const Coordination::Exception & reread_error)
            {
                if (!Coordination::isHardwareError(reread_error.code) || attempt >= max_retries)
                    throw;
            }
            if (attempt >= max_retries)
                throw;
            continue;
        }

        if (code == Coordination::Error::ZOK)
        {
            LOG_INFO(log, "Created the catalog of the table under {}", paths.root);
            return;
        }
        if (code == Coordination::Error::ZNODEEXISTS && zkutil::getFailedOpIndex(code, responses) == 0)
        {
            /// Another node, or an earlier attempt, initialized the catalog: attach to it, never initialize it again.
            LOG_INFO(log, "Attaching to the existing catalog of the table under {}", paths.root);
            return;
        }
        throw zkutil::KeeperException::fromPath(code, ops[zkutil::getFailedOpIndex(code, responses)]->getPath());
    }
}

void StorageSharedCatalogMergeTree::loadBucketMap(const ContextPtr & query_context)
{
    using namespace SharedCatalog;
    const UInt64 bucket_count = (*getSettings())[MergeTreeSetting::bucket_count];
    const String shared_name = (*getSettings())[MergeTreeSetting::shared_bucket_map];
    const auto effective_context = query_context ? query_context : getContext();
    auto zookeeper = catalog_node->getZooKeeperWithFaultInjection(
        effective_context, "StorageSharedCatalogMergeTree::loadBucketMap", log.load(), /*is_insert=*/ false);
    LoadedBucketMap loaded = SharedCatalog::loadBucketMap(*zookeeper, catalog_node->root(), *catalog_paths);
    /// The catalog and the table's settings come from the same `CREATE`; a difference is corruption (fail closed).
    if (loaded.shared_name != shared_name || loaded.map->bucketCount() != bucket_count)
        throw Exception(ErrorCodes::CORRUPTED_DATA,
            "The bucket map of table {} in the catalog ({}, bucket_count {}) does not match its settings "
            "(shared_bucket_map '{}', bucket_count {})",
            getStorageID().getNameForLogs(), loaded.path, loaded.map->bucketCount(), shared_name, bucket_count);

    if (shared_name.empty())
    {
        bucket_map = std::make_shared<BucketMapHolder>(tableBucketMapRelativePath(getStorageID().uuid), "", *loaded.map);
        return;
    }
    bucket_map = SharedBucketMapRegistry::instance().getOrCreate(shared_name, bucket_count, [&] { return *loaded.map; });
    /// Another table on the node may hold the map at an older epoch.
    if (loaded.map->epoch > bucket_map->currentEpoch())
        bucket_map->update(*loaded.map);
}

void StorageSharedCatalogMergeTree::startup()
{
    activation_task = getContext()->getSchedulePool()->createTask(
        getStorageID(), getStorageID().getFullTableName() + " (SharedCatalog activation)", [this] { runActivationTask(); });
    activation_retry_ms = ACTIVATION_RETRY_MIN_MS;
    /// A table loaded from the metadata of the server is activated in the background, so that the server starts
    /// without Keeper; a query that comes first activates the table itself (`getTailer`). A table that a query creates
    /// or attaches is activated here, and in the background if Keeper is not available.
    if (activate_in_background)
    {
        activation_task->schedule();
        return;
    }
    if (!tryActivate())
        activation_task->scheduleAfter(activation_retry_ms);
}

bool StorageSharedCatalogMergeTree::tryActivate()
{
    std::lock_guard activation_lock(activation_mutex);
    return tryActivateUnlocked();
}

bool StorageSharedCatalogMergeTree::tryActivateUnlocked()
{
    try
    {
        activateUnlocked();
        return true;
    }
    catch (...)
    {
        tryLogCurrentException(log, "Cannot activate the table, retrying in the background: it does not serve until it is activated");
        activation_error = getCurrentExceptionMessage(/*with_stacktrace=*/ false);
        return false;
    }
}

void StorageSharedCatalogMergeTree::runActivationTask()
{
    if (tryActivate())
        return;
    activation_task->scheduleAfter(activation_retry_ms);
    activation_retry_ms = std::min(activation_retry_ms * 2, ACTIVATION_RETRY_MAX_MS);
}

void StorageSharedCatalogMergeTree::activateForQuery() const
{
    /// The members that activation sets are not constant, the table is.
    auto * self = const_cast<StorageSharedCatalogMergeTree *>(this);
    std::lock_guard activation_lock(activation_mutex);
    if (activated.load(std::memory_order_relaxed))
        return;
    /// As the background task would, unless an activation failed already: Keeper is then not available, the query
    /// fails at once, and the task retries.
    if (activation_error.empty() && self->tryActivateUnlocked())
        return;
    throw Exception(ErrorCodes::SCMT_TABLE_NOT_SERVED,
        "Table {} is not activated: it has not connected to its catalog {} yet ({}); retry the query",
        getStorageID().getNameForLogs(), catalog_paths->root, activation_error);
}

void StorageSharedCatalogMergeTree::activateUnlocked()
{
    using namespace SharedCatalog;
    if (activated.load(std::memory_order_relaxed))
        return;
    if (shutdown_called)
        throw Exception(ErrorCodes::SCMT_TABLE_NOT_SERVED, "Table {} is shut down", getStorageID().getNameForLogs());

    auto component_guard = Coordination::setCurrentComponent("StorageSharedCatalogMergeTree::activate");
    if (!catalog_node)
    {
        auto node = CatalogNode::get(getContext());
        checkCatalogRoot(*node, *catalog_paths, getStorageID());
        catalog_node = std::move(node);
    }
    if (!bucket_map)
        loadBucketMap(nullptr);
    fiu_do_on(FailPoints::scmt_activation_fail_before_attachment,
    {
        throw Exception(ErrorCodes::FAULT_INJECTED, "Injecting a failure of the activation of a table");
    });
    ensureAttachmentInCatalog(catalog_node);

    try
    {
        startServing();
    }
    catch (...)
    {
        /// The next attempt starts again from the bucket map.
        background_operations_assignee.finish();
        deactivateUnlocked();
        {
            std::lock_guard election_lock(scheduler_election_mutex);
            scheduler_election.reset();
        }
        reader_registration.reset();
        tailer.reset();
        working_set_task = {};
        metadata_task = {};
        throw;
    }

    activated.store(true, std::memory_order_release);
    activation_error.clear();
    LOG_INFO(log, "The table is activated: it serves from its catalog {}", catalog_paths->root);
}

void StorageSharedCatalogMergeTree::startServing()
{
    using namespace SharedCatalog;
    working_set_task = getContext()->getSchedulePool()->createTask(
        getStorageID(), getStorageID().getFullTableName() + " (SharedCatalog working set)", [this] { runWorkingSetTask(); });
    /// A new task is active: the applied callback would run it once per group of the replay below, concurrently with
    /// the startup that builds the working set at the tip anyway. It starts after that build.
    working_set_task->deactivate();
    metadata_task = getContext()->getSchedulePool()->createTask(
        getStorageID(), getStorageID().getFullTableName() + " (SharedCatalog metadata)", [this] { runMetadataTask(); });
    /// It uses the registration, which is created below.
    metadata_task->deactivate();

    /// The applier starts from the latest snapshot (loaded below), or at entry 0 of the log if there is none. If GC truncates
    /// the log past the applier later, it reports `Truncated`, the table stops serving, and the next registration loads the
    /// latest snapshot (`resetFromState`), which rebuilds the working set like any other change of the applied state.
    const double prob = keeper_fault_injection_probability;
    const UInt64 seed = keeper_fault_injection_seed;
    tailer = std::make_unique<CatalogLogTailer>(
        *catalog_paths,
        CatalogLogTailer::FaultInjectingZooKeeperGetter(
            [node = catalog_node, prob, seed, logger = log.load()]()
            {
                return ZooKeeperWithFaultInjection::createInstance(
                    prob, seed, node->getZooKeeper(), "CatalogLogTailer", logger);
            }),
        CatalogState{},
        /*retry_backoff_ms=*/ 50,
        /// Truncation, purge and fail-closed stops reach the registration (protocol section 10.6). It is set below,
        /// before the applier runs, and lives as long as the applier.
        [this](CatalogTailerStatus status)
        {
            if (reader_registration)
                reader_registration->onTailerStatus(status);
        },
        catalog_node->watchFallbackIntervalMs());
    tailer->setAppliedCallback([this]
    {
        working_set_task->schedule();
        background_operations_assignee.trigger();
    });

    const auto role = mergeExecutionRole();
    if (role.schedules)
    {
        std::lock_guard election_lock(scheduler_election_mutex);
        scheduler_election = std::make_unique<CatalogLeaderElection>(
            catalog_paths->root + "/leaders/scheduler",
            NodeOwner{catalog_node->registry().nodeId(), catalog_node->registry().incarnation(), "scheduler"},
            log.load(),
            catalog_node->watchFallbackIntervalMs());
        scheduler_election->setWakeCallback([this] { background_operations_assignee.trigger(); });
        if (!merge_scheduler)
            merge_scheduler = std::make_unique<MergeScheduler>(catalog_node->root(), *catalog_paths, log.load());
    }
    /// A worker of the merge service learns of the assignments of the scheduler, which may run on another node, from a
    /// watch on the queue (work item `P2.3`). The local executor fills the queue itself and needs no wake-up: its watch only
    /// tells that the queue is still empty.
    if (role.any())
    {
        std::function<void()> wake;
        if (!role.executes_as_leader)
            wake = [this] { background_operations_assignee.trigger(); };
        std::lock_guard election_lock(scheduler_election_mutex);
        merge_queue_watch = std::make_unique<MergeQueueWatch>(std::move(wake), catalog_node->watchFallbackIntervalMs());
    }

    /// The node registers as a reader of the table (design section 5.9). The registration is renewed by the node's
    /// registry thread, which also writes the positions, and which loads a snapshot if the log was truncated past the node.
    ReaderRegistrationSettings registration_settings;
    registration_settings.session_loss_query_grace_ms = (*getSettings())[MergeTreeSetting::session_loss_query_grace].totalMilliseconds();
    reader_registration = std::make_shared<ReaderRegistration>(
        *catalog_paths,
        catalog_node->registry().nodeId(),
        catalog_node->registry().incarnation(),
        [node = catalog_node, logger = log.load()]() { return node->getZooKeeperWithFaultInjection(nullptr, "ReaderRegistration", logger); },
        *tailer,
        [this](const CatalogSnapshotPointer & pointer) { return loadCatalogSnapshot(*meta_store, getStorageID().uuid, pointer); },
        registration_settings,
        [holder = bucket_map]() { return holder->oldestEpochInUse(); },
        [this]() { return appliedPositionLimit(); });
    /// A new epoch of the bucket map is published at once (rule 4 of protocol section 10.4.1), and the working set
    /// follows the buckets the new map assigns to the node (work item `P4.5`). The task may be deactivated by then.
    bucket_map_listener_id = bucket_map->addEpochListener(
        [weak_registration = std::weak_ptr<ReaderRegistration>(reader_registration),
         weak_task = std::weak_ptr<BackgroundSchedulePoolTaskInfo>(working_set_task.getTaskInfoPtr()),
         node = catalog_node, logger = log.load()](UInt64)
        {
            if (auto task = weak_task.lock())
                task->schedule();
            auto registration = weak_registration.lock();
            if (!registration)
                return;
            try
            {
                node->readerRegistry().flushUrgent(*registration);
            }
            catch (...)
            {
                /// The next tick of the registry writes the epoch.
                tryLogCurrentException(logger, "Cannot write the new bucket map epoch of the reader at once");
            }
        });

    /// `loadDataParts`: catch up with the log and build the working set before the table is used. Keeper may be
    /// unavailable while the server starts; the table must still start, it then serves once the background task has
    /// built the working set, and a query that comes first builds it itself or fails (`syncWorkingSetForQuery`).
    try
    {
        applyLatestSnapshot();
        const auto status = tailer->syncAndApplyToTip();
        if (status == CatalogTailerStatus::Running)
        {
            syncWorkingSet();
            prewarmCaches(getActivePartsLoadingThreadPool().get(), getCachesToPrewarm(0));
        }
        else if (status == CatalogTailerStatus::Truncated)
            LOG_INFO(log, "GC truncated the log after the snapshot was read: the registration loads a newer one");
        else
            LOG_ERROR(log, "The catalog of the table is not applied at startup (status {}), the table does not serve", static_cast<int>(status));
    }
    catch (...)
    {
        tryLogCurrentException(log, "Cannot load the parts of the table from its catalog at startup, retrying in the background");
    }

    tailer->start();
    working_set_task->activateAndSchedule();
    metadata_task->activateAndSchedule();

    /// Register before the table is used, so that the first query is served. If Keeper is not available, the
    /// registry thread keeps trying, and queries get the retryable `SCMT_TABLE_NOT_SERVED` until it succeeds.
    catalog_node->readerRegistry().add(reader_registration);
    if (!reader_registration->registerWithRetries(STARTUP_REGISTER_ATTEMPTS))
        LOG_WARNING(log, "The node is not registered as a reader of the table yet (phase {}), retrying in the background",
            static_cast<int>(reader_registration->phase()));

    if (role.any())
    {
        background_operations_assignee.start();
        background_operations_assignee.trigger();
    }
}

void StorageSharedCatalogMergeTree::applyLatestSnapshot()
{
    using namespace SharedCatalog;
    auto zookeeper = catalog_node->getZooKeeperWithFaultInjection(nullptr, "StorageSharedCatalogMergeTree::applyLatestSnapshot", log.load());
    zookeeper->sync(catalog_paths->snapshot());
    String data;
    if (!zookeeper->tryGet(catalog_paths->snapshot(), data))
        return; /// The table is being purged, which the applier finds too.
    const auto pointer = CatalogSnapshotPointer::parse(data);
    if (pointer.root.empty())
        return;
    std::optional<CatalogLogEntryIdentity> snapshot_entry;
    Coordination::Stat entry_stat;
    if (zookeeper->exists(catalog_paths->logEntry(pointer.position), &entry_stat))
        snapshot_entry = CatalogLogEntryIdentity{
            .position = pointer.position, .czxid = entry_stat.czxid, .ctime = entry_stat.ctime};
    tailer->resetFromState(loadCatalogSnapshot(*meta_store, getStorageID().uuid, pointer), std::move(snapshot_entry));
    LOG_INFO(log, "Loaded the snapshot of the catalog at position {} (`{}`)", pointer.position, pointer.root);
}

SharedCatalog::MergeExecutionRole StorageSharedCatalogMergeTree::mergeExecutionRole() const
{
    if (!catalog_node)
        return {};
    return SharedCatalog::MergeExecutionRole::of(merges_executor, catalog_node->isMergeWorker(), catalog_node->isSchedulerEligible());
}

void StorageSharedCatalogMergeTree::stopReaderRegistration() noexcept
{
    if (!reader_registration)
        return;
    if (bucket_map_listener_id)
    {
        bucket_map->removeEpochListener(bucket_map_listener_id);
        bucket_map_listener_id = 0;
    }
    /// Waits until the registry thread no longer uses the registration.
    catalog_node->readerRegistry().remove(reader_registration);
    try
    {
        /// `M-READER-UNREGISTER`: the node stops holding `gc_horizon` back at once, not when its session ends.
        reader_registration->unregister();
    }
    catch (...)
    {
        /// The reader node is ephemeral: it is removed with the session at the latest.
        tryLogCurrentException(log, "Cannot remove the reader node of the table");
    }
}

void StorageSharedCatalogMergeTree::deactivateUnlocked() noexcept
{
    {
        std::lock_guard election_lock(scheduler_election_mutex);
        if (merge_queue_watch)
            merge_queue_watch->stop();
        if (scheduler_election)
        {
            scheduler_election->setWakeCallback({});
            if (catalog_node)
            {
                try
                {
                    auto zk = makeCatalogZooKeeperGetter(catalog_node, nullptr, "StorageSharedCatalogMergeTree::resignScheduler")();
                    scheduler_election->resign(*zk);
                }
                catch (...)
                {
                    tryLogCurrentException(log, "Cannot resign scheduler leadership of table");
                    scheduler_election->reset();
                }
            }
            else
            {
                scheduler_election->reset();
            }
        }
    }
    /// The task uses the registration. The working set task and queries may still schedule it, which does nothing then.
    if (metadata_task)
        metadata_task->deactivate();
    /// The registration refers to the applier: the registry must not use it any more when the applier stops.
    stopReaderRegistration();
    /// The applier schedules the task, and the task uses the applier: stop the applier first, then the task.
    if (tailer)
        tailer->stop();
    if (working_set_task)
        working_set_task->deactivate();
    updateMergeQueueMetrics({});
}

void StorageSharedCatalogMergeTree::shutdown(bool /*is_drop*/)
{
    /// `M-READER-UNREGISTER`. A shutdown for a drop does not mark the catalog `dropped`: most drops are local to the
    /// node (the recovery of a lost replica of a `Replicated` database, the drop of one replica of it), and the
    /// catalog is shared by every node and database that has the table. `DROP TABLE` releases the attachment with
    /// `markDroppedInCatalog` first; the last replica removed by `DatabaseReplicated` does it from the Keeper stubs.
    auto component_guard = Coordination::setCurrentComponent("StorageSharedCatalogMergeTree::shutdown");
    if (activation_task)
        activation_task->deactivate();
    shutting_down.store(true, std::memory_order_release);
    merger_mutator.merges_blocker.cancelForever();
    merger_mutator.ttl_merges_blocker.cancelForever();
    {
        std::lock_guard activation_lock(activation_mutex);
        shutdown_called = true;
    }
    /// Finish background jobs outside `activation_mutex` before tearing down reader/tailer state.
    background_operations_assignee.finish();
    std::lock_guard activation_lock(activation_mutex);
    deactivateUnlocked();
}

void StorageSharedCatalogMergeTree::drop()
{
    /// The data and the catalog are shared, the node keeps nothing of the table but its definition.
    SharedCatalog::MetadataCache::remove(getStorageID().uuid);
}

std::shared_ptr<SharedCatalog::BucketMapHolder> StorageSharedCatalogMergeTree::getBucketMap() const
{
    if (!activated.load(std::memory_order_acquire))
        return nullptr;
    return bucket_map;
}

std::shared_ptr<SharedCatalog::CatalogNode> StorageSharedCatalogMergeTree::getCatalogNodeForDdl() const
{
    {
        std::lock_guard activation_lock(activation_mutex);
        if (catalog_node)
            return catalog_node;
    }
    auto node = SharedCatalog::CatalogNode::get(getContext());
    checkCatalogRoot(*node, *catalog_paths, getStorageID());
    return node;
}

void StorageSharedCatalogMergeTree::checkCatalogTableMetadata(const SharedCatalog::CatalogState & state) const
{
    /// The table metadata of the `CREATE_TABLE` group, or of the last `ALTER_METADATA` group (protocol section 5.1),
    /// followed by the columns, as `createCatalogIfNotExists` writes it. Every node writes parts by its own definition
    /// of the table, so a node whose sorting key, granularity, indices or columns differ from the catalog's would commit
    /// parts that the other nodes read wrong: it must not use the table. No `ALTER` was committed, so the local definition must
    /// equal the catalog's. Once one is, the table takes its metadata from the catalog (`installCatalogMetadata`).
    /// The definition of the table that follows (work item `P1.19`) is not compared: it is the statement the table
    /// metadata and the columns were computed from.
    SharedCatalog::CatalogTableMetadataText text;
    try
    {
        text = SharedCatalog::CatalogTableMetadataText::parse(state.metadata());
    }
    catch (Exception & e)
    {
        e.addMessage("The table metadata of table {} in its catalog", getStorageID().getNameForLogs());
        throw;
    }

    const auto metadata_snapshot = getInMemoryMetadataPtr(/*context=*/ nullptr, /*bypass_metadata_cache=*/ false);
    const auto from_catalog = ReplicatedMergeTreeTableMetadata::parseAndNormalize(
        text.table_metadata,
        metadata_snapshot->getColumns(),
        metadata_snapshot->add_minmax_index_for_numeric_columns,
        metadata_snapshot->add_minmax_index_for_string_columns,
        getContext());
    if (from_catalog.data_format_version != format_version)
        throw Exception(ErrorCodes::CORRUPTED_DATA,
            "The data format version of table {} in its catalog is {}, the table has {}",
            getStorageID().getNameForLogs(), from_catalog.data_format_version.toUnderType(), format_version.toUnderType());

    /// Throws `METADATA_MISMATCH` on the first difference (strict check).
    if (!ReplicatedMergeTreeTableMetadata(*this, metadata_snapshot).checkEquals(
            from_catalog, metadata_snapshot->columns, metadata_snapshot->virtuals, getStorageID().getNameForLogs(), getContext()))
        throw Exception(ErrorCodes::METADATA_MISMATCH, "The table metadata of table {} differs from its catalog", getStorageID().getNameForLogs());

    if (text.columns != metadata_snapshot->getColumns().toString(true))
    {
        const auto catalog_columns = ColumnsDescription::parse(text.columns);
        if (catalog_columns != metadata_snapshot->getColumns())
            throw Exception(ErrorCodes::INCOMPATIBLE_COLUMNS, "The columns of table {} differ from its catalog: {} in the catalog, {} in the table",
                getStorageID().getNameForLogs(), catalog_columns.toString(true), metadata_snapshot->getColumns().toString(true));
    }
}

void StorageSharedCatalogMergeTree::checkManifestInlineValueMaxBytes(UInt64 value)
{
    if (value > SharedCatalog::PartManifestStoreRados::MAX_BYTES_PER_CREATE)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The `manifest_inline_value_max_bytes` setting must be at most {}, got {}",
            SharedCatalog::PartManifestStoreRados::MAX_BYTES_PER_CREATE, value);
}

SharedCatalog::PartManifestStorePtr StorageSharedCatalogMergeTree::manifestStoreForWrite() const
{
    return SharedCatalog::createPartManifestStore(meta_store, (*getSettings())[MergeTreeSetting::manifest_inline_value_max_bytes]);
}

SharedCatalog::CatalogPartStorageType StorageSharedCatalogMergeTree::storageTypeOfParts() const
{
    return meta_store->hasNativeMaps() ? SharedCatalog::CatalogPartStorageType::RadosOmap : SharedCatalog::CatalogPartStorageType::PlainObject;
}

MergeTreeData::MutableDataPartPtr StorageSharedCatalogMergeTree::loadPartFromCatalog(const SharedCatalog::CatalogPartRecord & record) const
{
    using namespace SharedCatalog;
    if (record.storage_type != storageTypeOfParts())
        throw Exception(ErrorCodes::INVALID_CONFIG_PARAMETER,
            "The manifest of part {} of table {} has the {} layout, and the disk `{}` of this server keeps manifests in the {} layout: "
            "the disk is not the one that the part was written to",
            record.part_uuid, getStorageID().getNameForLogs(), record.storage_type, disk_name, storageTypeOfParts());

    /// The name follows from the record (protocol section 3.1): the block range and level, and the data version as
    /// the mutation version when it is not the minimum block, as for any `MergeTree` part.
    const MergeTreePartInfo info = catalogPartInfoFromRecord(record);
    const String name = info.getPartNameV1();

    /// Nothing in storage depends on the name: the part directory is the name only for the paths of the caches.
    auto part_storage = std::make_shared<DataPartStorageFromManifest>(
        getRelativeDataPath(), name, manifest_store, Blobset::manifestKey(record.manifest_blobset, record.manifestPartUUID()), object_storage);

    auto part = MergeTreeDataPartBuilder(*this, name, part_storage, getReadSettings(), PartDirIntent::OpenExisting)
        .withPartInfo(info)
        .withPartFormatFromDisk()
        .build();
    part->loadColumnsChecksumsIndexes(/*require_columns_checksums=*/ true, /*check_consistency=*/ true);
    /// A catalog record is already committed and its manifest has no `txn_version.txt`. Initialize the same
    /// non-transactional state as the ordinary part loader; `EmptyTID` otherwise looks transactional in every build type.
    part->version->loadAndUpdateMetadata();

    /// The record and the manifest are written by the same attempt: a difference is corruption (fail closed).
    if (part->rows_count != record.rows)
        throw Exception(ErrorCodes::CORRUPTED_DATA, "Part {} ({}) of table {} has {} rows in its manifest and {} in its catalog record",
            name, record.part_uuid, getStorageID().getNameForLogs(), part->rows_count, record.rows);
    if (part->uuid != UUIDHelpers::Nil && part->uuid != record.manifestPartUUID())
        throw Exception(ErrorCodes::CORRUPTED_DATA, "Part {} of table {} has UUID {} in its manifest and {} in its catalog record",
            name, getStorageID().getNameForLogs(), part->uuid, record.manifestPartUUID());
    part->uuid = record.part_uuid;
    part->modification_time = static_cast<time_t>(record.creation_time_sec);
    part->bucket = record.bucket;
    /// `loadColumnsChecksumsIndexes` does not load `ttl.txt` from a sealed manifest (read-only storage), so the TTL infos
    /// come from the record, which holds the same text (work item `P5.2`). Merges read them: the bounds decide which
    /// rows a TTL merge removes and the recompression bounds the codec of the result, as the scheduler selected them.
    if (!record.ttl_infos.empty())
        part->ttl_infos = SharedCatalogPartsCollector::parseCatalogTTLInfos(record);
    return part;
}

bool StorageSharedCatalogMergeTree::workingSetHoldsAllBuckets() const
{
    return working_set_position.has_value() && working_set_consistent && !working_set_buckets.empty()
        && std::find(working_set_buckets.begin(), working_set_buckets.end(), 0) == working_set_buckets.end();
}

UInt64 StorageSharedCatalogMergeTree::checkedBucket(const SharedCatalog::CatalogPartRecord & record) const
{
    if (record.bucket >= bucket_map->bucketCount())
        throw Exception(ErrorCodes::CORRUPTED_DATA, "Part {} of table {} is in bucket {} of its catalog record, the table has {} buckets",
            record.part_uuid, getStorageID().getNameForLogs(), record.bucket, bucket_map->bucketCount());
    return record.bucket;
}

MergeTreeData::DataPartsVector StorageSharedCatalogMergeTree::loadActivePartsOutsideBuckets(
    const SharedCatalog::CatalogState & state, const VectorWithMemoryTracking<UInt8> & skip_buckets) const
{
    if (skip_buckets.size() != bucket_map->bucketCount())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Table {} has {} buckets, the bucket set to skip has {}",
            getStorageID().getNameForLogs(), bucket_map->bucketCount(), skip_buckets.size());

    DataPartsVector parts;
    for (const auto & [part_uuid, record] : state.activeParts())
    {
        if (skip_buckets[checkedBucket(record)])
            continue;
        auto part = loadPartFromCatalog(record);
        /// Outside the working set: never `Temporary` (nothing to roll back) and never `Outdated` (no removal pending).
        part->setState(DataPartState::Active);
        parts.push_back(std::move(part));
    }
    return parts;
}

MergeTreeData::DataPartsVector StorageSharedCatalogMergeTree::loadActivePartsOfUnservedBuckets(const ContextPtr &) const
{
    auto & catalog_tailer = getTailer();
    if (!reader_registration)
        throw Exception(ErrorCodes::TABLE_IS_READ_ONLY, "Table {} is not started", getStorageID().getNameForLogs());

    /// The pin keeps the manifests the state names from garbage collection while they are read (design section 5.9).
    auto pin = reader_registration->acquireQueryPin();
    VectorWithMemoryTracking<UInt8> held_buckets;
    {
        std::lock_guard sync_lock(working_set_mutex);
        held_buckets = working_set_buckets;
    }
    /// Before the first build the working set holds no bucket.
    if (held_buckets.empty())
        held_buckets.assign(bucket_map->bucketCount(), 0);
    if (std::find(held_buckets.begin(), held_buckets.end(), 0) == held_buckets.end())
        return {};
    return loadActivePartsOutsideBuckets(catalog_tailer.stateSnapshot(), held_buckets);
}

void StorageSharedCatalogMergeTree::syncWorkingSet()
{
    bool had_removals = false;
    {
        std::lock_guard sync_lock(working_set_mutex);

        /// Not `getTailer`: the activation builds the working set before the table is activated.
        if (!tailer)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "The working set of table {} is synchronized before its applier is created",
                getStorageID().getNameForLogs());
        auto & catalog_tailer = *tailer;
        const auto applied = catalog_tailer.appliedPosition();
        /// The buckets the node serves in the current map (work item `P4.5`, design section 5.10).
        const auto map = bucket_map->current();
        if (!applied || (applied == working_set_position && map->epoch == working_set_epoch))
            return;

        const SharedCatalog::CatalogState state = catalog_tailer.stateSnapshot();
        /// Before its `CREATE_TABLE` group the table has neither metadata nor parts: build at a later position.
        if (!working_set_position && state.metadata().empty())
            return;
        cancelStaleMerges(state);
        had_removals = bringWorkingSetTo(state, *map);
    }

    if (had_removals)
        removeOutdatedPartsAfterSync();
}

void StorageSharedCatalogMergeTree::cancelStaleMerges(const SharedCatalog::CatalogState & state)
{
    std::lock_guard lock(running_merges_mutex);
    for (const auto & [element, assignment] : running_merges)
    {
        /// Taken before the merge was claimed: the next state is not.
        if (!state.hasPosition() || *state.position() < assignment.basis_position)
            continue;
        if (element->is_cancelled.load(std::memory_order_relaxed))
            continue;
        if (const auto reason = SharedCatalog::MergeScheduler::staleReason(assignment, state))
        {
            LOG_INFO(log, "Cancelling the running merge of {}: {}", element->result_part_name, *reason);
            element->is_cancelled.store(true, std::memory_order_relaxed);
        }
    }
}

scope_guard StorageSharedCatalogMergeTree::registerRunningMerge(const SharedCatalog::MergeAssignment & assignment, MergeListElement & element)
{
    {
        std::lock_guard lock(running_merges_mutex);
        running_merges.emplace(&element, assignment);
    }
    scope_guard registration = [this, &element]
    {
        std::lock_guard lock(running_merges_mutex);
        running_merges.erase(&element);
    };
    /// A state applied since the claim may not come again.
    cancelStaleMerges(tailer->stateSnapshot());
    return registration;
}

void StorageSharedCatalogMergeTree::removeOutdatedPartsAfterSync()
{
    /// Destroy unreferenced outdated parts immediately so their cache entries are evicted on `TRUNCATE`, `DROP`, and merges.
    removeOldPartsFromMemory(/*force=*/ true);
    if (working_set_task && !getDataPartsVectorForInternalUsage({DataPartState::Outdated}, {DataPartKind::Regular, DataPartKind::Patch}).empty())
        working_set_task->scheduleAfter(1000);
}

StorageSharedCatalogMergeTree::PendingMutationsPtr StorageSharedCatalogMergeTree::useMetadataOfState(const SharedCatalog::CatalogState & state)
{
    auto mutations = parsePendingMutations(state);
    if (needsCatalogMetadata(state))
    {
        {
            /// Before the metadata: whoever uses the new metadata sees the conversion of the parts that still have the old layout.
            /// The mutations that finished since stay until the end, for the parts of the old position.
            auto all_mutations = withCurrentPendingMutations(mutations);
            std::lock_guard mutations_lock(pending_mutations_mutex);
            pending_mutations = std::move(all_mutations);
        }
        installCatalogMetadata(state);
    }
    return mutations;
}

bool StorageSharedCatalogMergeTree::bringWorkingSetTo(const SharedCatalog::CatalogState & state, const SharedCatalog::BucketMap & map)
{
    auto served = map.servedBuckets(catalog_node->registry().nodeId());

    /// Throws, like the loading of the parts below, before the set of parts is changed.
    auto mutations = useMetadataOfState(state);

    const auto & active_records = state.activeParts();

    MapWithMemoryTracking<UUID, DataPartPtr> current;
    DataPartsVector to_remove;
    for (const auto & part : getDataPartsVectorForInternalUsage({DataPartState::Active}, {DataPartKind::Regular, DataPartKind::Patch}))
    {
        if (part->uuid == UUIDHelpers::Nil || !current.emplace(part->uuid, part).second)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Part {} of table {} has no UUID or a UUID of another part ({})",
                part->name, getStorageID().getNameForLogs(), part->uuid);
        auto record_it = active_records.find(part->uuid);
        /// A bucket the node no longer serves: its parts leave the working set. A query that reads them still holds
        /// them, so they leave memory when the last query that uses the old map ends (design section 7.5, step 5).
        if (record_it == active_records.end() || !served[checkedBucket(record_it->second)])
            to_remove.push_back(part);
    }

    /// Loading reads the manifests, outside the parts lock.
    MutableDataPartsVector to_add;
    size_t unserved = 0;
    for (const auto & [part_uuid, record] : active_records)
    {
        if (!served[checkedBucket(record)])
        {
            ++unserved;
            continue;
        }
        auto it = current.find(part_uuid);
        if (it == current.end())
        {
            to_add.push_back(loadPartFromCatalog(record));
            continue;
        }
        /// A part never changes its block range: a merge or a mutation commits a part with a new UUID.
        if (it->second->info.min_block != static_cast<Int64>(record.min_block) || it->second->info.max_block != static_cast<Int64>(record.max_block)
            || it->second->info.level != record.level || it->second->info.getPartitionId() != record.partition_id)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Part {} ({}) of table {} does not match its catalog record",
                it->second->name, part_uuid, getStorageID().getNameForLogs());
    }

    const bool had_removals = !to_remove.empty();
    if (!to_add.empty() || had_removals)
    {
        /// Until the change is complete, the working set matches neither the old nor the new position and buckets: a
        /// query must not capture it (`createPinnedStorageSnapshot`), it would miss the removed parts.
        working_set_consistent = false;
        auto parts_lock = lockParts();
        /// Removed first: the active parts of the state never intersect, but a new part may cover a removed one. If
        /// adding fails, the removed parts stay outdated and the next sync, still behind the applied position, adds
        /// the new ones again.
        removePartsFromWorkingSet(nullptr, to_remove, /*clear_without_timeout=*/ true, parts_lock);
        addLoadedPartsToWorkingSet(to_add, parts_lock);
        if (working_set_position)
            updateSerializationHints(to_add, to_remove, parts_lock);
    }
    /// The hints of a table that is loaded have no columns yet, also when it has no parts.
    if (!working_set_position)
        resetSerializationHints(lockParts());
    {
        std::lock_guard mutations_lock(pending_mutations_mutex);
        pending_mutations = std::move(mutations);
    }
    working_set_consistent = true;

    working_set_position = state.position();
    working_set_epoch = map.epoch;
    working_set_buckets = std::move(served);
    working_set_conversion_layout = state.lastConversionLayout();
    LOG_DEBUG(log, "The working set is at catalog position {} and bucket map epoch {}: {} parts loaded, {} parts outdated, "
        "{} active, of which {} in buckets the node does not serve",
        *working_set_position, working_set_epoch, to_add.size(), to_remove.size(), active_records.size(), unserved);
    return had_removals;
}

void StorageSharedCatalogMergeTree::syncWorkingSetForQuery()
{
    using namespace SharedCatalog;
    auto & catalog_tailer = getTailer();
    bool built = false;
    {
        std::lock_guard sync_lock(working_set_mutex);
        built = working_set_position.has_value();
    }
    if (!built)
        catalog_tailer.syncAndApplyToTip();

    const auto status = catalog_tailer.status();
    if (status == CatalogTailerStatus::Truncated || status == CatalogTailerStatus::LogLost)
        throw Exception(ErrorCodes::SCMT_TABLE_NOT_SERVED,
            "The log of the catalog of table {} was truncated past this node or replaced by a Keeper restore; "
            "the node loads the latest snapshot before serving; retry the query",
            getStorageID().getNameForLogs());
    if (status != CatalogTailerStatus::Running)
        throw Exception(ErrorCodes::TABLE_IS_READ_ONLY,
            "The catalog of table {} is not applied (status {}): the table does not serve",
            getStorageID().getNameForLogs(), static_cast<int>(status));
    syncWorkingSet();
}

void StorageSharedCatalogMergeTree::runWorkingSetTask()
{
    try
    {
        syncWorkingSet();
        /// Outdated parts leave memory once no query uses them, never storage (design section 5.6).
        removeOldPartsFromMemory(/*force=*/ true);
    }
    catch (...)
    {
        tryLogCurrentException(log, "Cannot bring the working set of the table to its catalog");
        working_set_task->scheduleAfter(1000);
        return;
    }

    /// A query still uses an outdated part: come back for it.
    if (!getDataPartsVectorForInternalUsage({DataPartState::Outdated}, {DataPartKind::Regular, DataPartKind::Patch}).empty())
        working_set_task->scheduleAfter(1000);
}

std::optional<UInt64> StorageSharedCatalogMergeTree::totalRows(ContextPtr query_context) const
{
    /// Below `scmt_min_catalog_version` the trivial count would miss the rows the client waits for: the query reads
    /// instead, which waits for the position (`getStorageSnapshot`).
    const UInt64 min_version = query_context ? query_context->getSettingsRef()[Setting::scmt_min_catalog_version].value : 0;
    if (!activated.load(std::memory_order_acquire))
        return std::nullopt;
    {
        std::lock_guard sync_lock(working_set_mutex);
        if (!working_set_position || tailer->status() != SharedCatalog::CatalogTailerStatus::Running)
            return std::nullopt;
        if (*working_set_position < min_version)
            return std::nullopt;
        /// The working set lacks the buckets the node does not serve: the query reads them (work item `P4.5`).
        if (!workingSetHoldsAllBuckets())
            return std::nullopt;
    }

    UInt64 res = 0;
    auto lock = readLockParts();
    for (const auto & part : getDataPartsStateRange(DataPartState::Active, MergeTreePartInfo::Kind::Regular))
        res += part->rows_count;
    return res;
}

std::optional<UInt64> StorageSharedCatalogMergeTree::totalBytes(ContextPtr) const
{
    {
        std::lock_guard sync_lock(working_set_mutex);
        if (!workingSetHoldsAllBuckets())
            return std::nullopt;
    }
    UInt64 res = 0;
    auto lock = readLockParts();
    for (const auto & part : getDataPartsStateRange(DataPartState::Active, MergeTreePartInfo::Kind::Regular))
        res += part->getBytesOnDisk();
    return res;
}

std::optional<UInt64> StorageSharedCatalogMergeTree::totalBytesUncompressed(const Settings &) const
{
    {
        std::lock_guard sync_lock(working_set_mutex);
        if (!workingSetHoldsAllBuckets())
            return std::nullopt;
    }
    UInt64 res = 0;
    auto lock = readLockParts();
    for (const auto & part : getDataPartsStateRange(DataPartState::Active, MergeTreePartInfo::Kind::Regular))
        res += part->getBytesUncompressedOnDisk();
    return res;
}

std::optional<UInt64> StorageSharedCatalogMergeTree::appliedCatalogPosition() const
{
    if (!activated.load(std::memory_order_acquire) || tailer->status() != SharedCatalog::CatalogTailerStatus::Running)
        return std::nullopt;
    return tailer->appliedPosition();
}

void StorageSharedCatalogMergeTree::reportBrokenPart(DataPartPtr data_part) const
{
    if (data_part)
        LOG_WARNING(log, "A read of part {} failed; the part is not marked broken, its data is in the object storage once (design section 5.6)",
            data_part->name);
}

StorageSnapshotPtr StorageSharedCatalogMergeTree::getStorageSnapshot(const StorageMetadataPtr & metadata_snapshot, ContextPtr query_context) const
{
    /// As `MergeTreeData::getStorageSnapshot`, with a pinned snapshot instead of an unpinned one.
    if (auto pinned = query_context->getPinnedStorageSnapshot(getStorageID().uuid))
        return pinned;

    auto * self = const_cast<StorageSharedCatalogMergeTree *>(this);
    if (!query_context->getSettingsRef()[Setting::enable_shared_storage_snapshot_in_query] || !query_context->hasQueryContext())
        return self->createPinnedStorageSnapshot(metadata_snapshot, query_context);

    auto query_metadata_cache = query_context->getQueryMetadataCache();
    if (!query_metadata_cache)
        return self->createPinnedStorageSnapshot(metadata_snapshot, query_context);

    {
        auto [cache, lock] = query_metadata_cache->getStorageSnapshotCache();
        auto it = cache->find(this);
        if (it != cache->end())
        {
            ProfileEvents::increment(ProfileEvents::SharedStorageSnapshotReused);
            return it->second;
        }
    }
    /// Not under the lock of the cache: taking the pin may wait for `scmt_min_catalog_version`. If another thread of the
    /// query cached a snapshot meanwhile, the query uses that one, and this one releases its pin.
    auto snapshot = self->createPinnedStorageSnapshot(metadata_snapshot, query_context);
    auto [cache, lock] = query_metadata_cache->getStorageSnapshotCache();
    return cache->emplace(this, std::move(snapshot)).first->second;
}

SharedCatalog::ReaderQueryPinPtr StorageSharedCatalogMergeTree::acquireQueryPin(const ContextPtr & query_context) const
{
    if (!reader_registration)
        throw Exception(ErrorCodes::TABLE_IS_READ_ONLY, "Table {} is not started", getStorageID().getNameForLogs());
    auto pin = reader_registration->acquireQueryPin();

    /// A query that outlives a session loss by `session_loss_query_grace`, or the registration itself (`DROP`, `DETACH`), reads
    /// a state GC may collect: cancel it.
    if (auto process_list_element = query_context->getProcessListElementSafe())
    {
        std::weak_ptr<QueryStatus> weak_element = process_list_element;
        pin->setCancelCallback([weak_element, table = getStorageID().getNameForLogs()]
        {
            auto element = weak_element.lock();
            if (!element)
                return;
            auto reason = std::make_exception_ptr(Exception(ErrorCodes::SCMT_TABLE_NOT_SERVED,
                "The query on table {} was cancelled: the table was dropped, detached or shut down on this node, or the Keeper session of "
                "the node's reader registration was lost and `session_loss_query_grace` expired; retry the query", table));
            element->cancelQuery(CancelReason::CANCELLED_BY_ERROR, reason);
        });
    }
    return pin;
}

StorageSnapshotPtr StorageSharedCatalogMergeTree::createPinnedStorageSnapshot(
    const StorageMetadataPtr & metadata_snapshot, const ContextPtr & query_context, std::optional<SharedCatalog::CatalogState> * snapshot_state)
{
    using namespace SharedCatalog;
    /// Every read takes its snapshot here; the first one may apply the log to its tip.
    auto component_guard = Coordination::setCurrentComponent("StorageSharedCatalogMergeTree::read");
    auto & catalog_tailer = getTailer();

    /// Read-your-writes across connections and nodes (design section 5.10): the node first applies the position the
    /// client passes.
    const auto & settings = query_context->getSettingsRef();
    const UInt64 min_version = settings[Setting::scmt_min_catalog_version];
    if (min_version > 0)
    {
        const UInt64 timeout_ms = settings[Setting::scmt_min_catalog_version_timeout_ms];
        const auto wait = catalog_tailer.waitForPosition(min_version, timeout_ms);
        if (wait == CatalogWaitResult::Timeout)
        {
            const auto applied = catalog_tailer.appliedPosition();
            throw Exception(ErrorCodes::TIMEOUT_EXCEEDED,
                "Table {} has applied its catalog up to position {} on this node, below `scmt_min_catalog_version` = {}, "
                "after waiting {} ms (`scmt_min_catalog_version_timeout_ms`); retry the query",
                getStorageID().getNameForLogs(), applied ? std::to_string(*applied) : "none", min_version, timeout_ms);
        }
        if (wait != CatalogWaitResult::Reached)
            throw Exception(ErrorCodes::TABLE_IS_READ_ONLY,
                "The catalog of table {} is not applied (wait result {}): the table does not serve",
                getStorageID().getNameForLogs(), static_cast<int>(wait));
    }

    /// The pin first, then the parts: the parts are captured at a position at least the pinned one, so the published
    /// `pinned`, and with it `gc_horizon`, never passes the position of a part the query reads (design section 5.9).
    /// Refused with the retryable `SCMT_TABLE_NOT_SERVED` while the table is not served.
    auto pin = acquireQueryPin(query_context);
    if (pin->position() < min_version)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Table {} pinned position {} below `scmt_min_catalog_version` = {} it applied",
            getStorageID().getNameForLogs(), pin->position(), min_version);

    auto bucket_map_lease = bucket_map->acquire();

    syncWorkingSetForQuery();
    /// The parts of the working set are captured together with the buckets they cover, under the lock that every change
    /// of the working set holds, so that each bucket is read either from the working set or from the catalog state below,
    /// exactly once.
    StorageSnapshotPtr snapshot;
    VectorWithMemoryTracking<UInt8> held_buckets;
    bool had_removals = false;
    {
        std::lock_guard sync_lock(working_set_mutex);
        if (snapshot_state)
        {
            /// The snapshot is needed at one exact position: the working set is brought to the same state under the lock.
            const auto map = bucket_map->current();
            snapshot_state->emplace(catalog_tailer.stateSnapshot());
            if ((*snapshot_state)->position() != working_set_position || map->epoch != working_set_epoch)
                had_removals = bringWorkingSetTo(**snapshot_state, *map);
        }
        if (!working_set_position || *working_set_position < pin->position())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "The working set of table {} is at position {}, below the query's pin {}",
                getStorageID().getNameForLogs(), working_set_position ? std::to_string(*working_set_position) : "none", pin->position());
        /// A change that failed half way, after the sync above, by another thread.
        if (!working_set_consistent)
            throw Exception(ErrorCodes::SCMT_TABLE_NOT_SERVED,
                "The working set of table {} failed to follow its catalog; retry the query", getStorageID().getNameForLogs());
        checkLayoutOfSnapshot(*metadata_snapshot, working_set_conversion_layout);
        held_buckets = working_set_buckets;
        snapshot = createStorageSnapshot(metadata_snapshot, query_context, /*without_data=*/ false);
    }
    if (had_removals)
        removeOutdatedPartsAfterSync();
    const auto & base = assert_cast<const SnapshotData &>(*snapshot->data);

    /// The buckets the node does not serve are read cold (design sections 5.10, 7.4): their active parts are loaded for
    /// this query from the applied state, at a position at least the working set's and so at least the pin. Merges never
    /// cross buckets, so each bucket is consistent at its own position (the per-bucket snapshot).
    RangesInDataPartsPtr parts = base.parts;
    if (std::find(held_buckets.begin(), held_buckets.end(), 0) != held_buckets.end())
    {
        const CatalogState cold_state = snapshot_state ? **snapshot_state : catalog_tailer.stateSnapshot();
        checkLayoutOfSnapshot(*metadata_snapshot, cold_state.lastConversionLayout());
        auto cold_parts = loadActivePartsOutsideBuckets(cold_state, held_buckets);

        /// The patch parts of these buckets are not read by themselves: they join those of the working set (`P2.8`).
        DataPartsVector cold_patches;
        std::erase_if(cold_parts, [&](const DataPartPtr & part)
        {
            if (part->info.isPatch())
                cold_patches.push_back(part);
            return part->info.isPatch();
        });
        if (!cold_patches.empty() && query_context->getSettingsRef()[Setting::apply_patch_parts])
        {
            auto & mutations = const_cast<IMutationsSnapshot &>(*base.mutations_snapshot);
            for (const auto & [_, patches] : assert_cast<const MutationsSnapshotBase &>(mutations).patches_by_partition)
                cold_patches.insert(cold_patches.end(), patches.begin(), patches.end());
            /// Replaces the patch parts of the snapshot, which no one else uses yet.
            mutations.addPatches(std::move(cold_patches));
        }

        if (!cold_parts.empty())
        {
            DataPartsVector all_parts;
            all_parts.reserve(base.parts->size() + cold_parts.size());
            for (const auto & range : *base.parts)
                all_parts.push_back(range.data_part);
            for (auto & part : cold_parts)
                all_parts.push_back(std::move(part));
            std::sort(all_parts.begin(), all_parts.end(), [](const DataPartPtr & lhs, const DataPartPtr & rhs) { return lhs->info < rhs->info; });
            parts = std::make_shared<const RangesInDataParts>(all_parts);
        }
    }

    auto data = std::make_shared<SnapshotData>();
    data->storage = base.storage;
    data->parts = std::move(parts);
    data->mutations_snapshot = base.mutations_snapshot;
    data->uk_read_snapshot = base.uk_read_snapshot;
    data->keepalive = std::make_shared<SharedCatalogSnapshotResources>(std::move(pin), std::move(bucket_map_lease));
    return snapshot->clone(std::move(data));
}

void StorageSharedCatalogMergeTree::checkLayoutOfSnapshot(const StorageInMemoryMetadata & metadata, UInt64 last_conversion_layout) const
{
    if (const UInt64 layout = layoutVersionOf(metadata); last_conversion_layout > layout)
        throw Exception(ErrorCodes::SCMT_TABLE_NOT_SERVED,
            "An `ALTER` of table {} that converts the parts (layout version {}) was applied after the query took the metadata of the table "
            "(layout version {}); retry the query", getStorageID().getNameForLogs(), last_conversion_layout, layout);
}

SharedCatalog::CatalogLogTailer & StorageSharedCatalogMergeTree::getTailer() const
{
    if (!activated.load(std::memory_order_acquire))
        activateForQuery();
    return *tailer;
}

void StorageSharedCatalogMergeTree::read(
    QueryPlan & query_plan,
    const Names & column_names,
    const StorageSnapshotPtr & storage_snapshot,
    SelectQueryInfo & query_info,
    ContextPtr local_context,
    QueryProcessingStage::Enum /*processed_stage*/,
    size_t max_block_size,
    size_t num_streams)
{
    /// Per-bucket snapshot (design section 5.10): the bucket is read by this node alone, never split between parallel
    /// replicas, which could read at different catalog positions a merge's sources and its result.
    if (local_context->canUseParallelReplicasOnFollower())
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
            "{} does not support parallel replicas: a bucket is read by one node at one catalog position", getName());

    /// The parts of the snapshot are pinned (`getStorageSnapshot`). A snapshot taken otherwise, such as one without data,
    /// is replaced by a pinned one.
    StorageSnapshotPtr pinned_snapshot = storage_snapshot;
    const auto * snapshot_data = typeid_cast<const SnapshotData *>(storage_snapshot->data.get());
    if (!snapshot_data || !snapshot_data->keepalive)
        pinned_snapshot = createPinnedStorageSnapshot(storage_snapshot->metadata, local_context);

    QueryPlanPtr plan = MergeTreeDataSelectExecutor(*this).read(
        column_names,
        pinned_snapshot,
        query_info,
        local_context,
        max_block_size,
        num_streams,
        /*max_block_numbers_to_read=*/ nullptr,
        /*enable_parallel_reading=*/ false);

    if (plan)
    {
        query_plan = std::move(*plan);
        /// The pin lives until the pipeline is destroyed, whatever step of the plan holds the snapshot.
        QueryPlanResourceHolder resources;
        resources.custom_resources.push_back(std::make_shared<StorageSnapshotHolder>(pinned_snapshot));
        query_plan.addResources(std::move(resources));
    }
}

SinkToStoragePtr StorageSharedCatalogMergeTree::write(
    const ASTPtr & /*query*/, const StorageMetadataPtr & metadata_snapshot, ContextPtr local_context, bool /*async_insert*/)
{
    auto & catalog_tailer = getTailer();
    catalog_node->checkNotZombie();
    if (!catalog_tailer.appliedPosition())
        catalog_tailer.syncAndApplyToTip();
    /// Without a round trip: the setting changes the layout version, so the commit of an insert that started before this node
    /// applied it is refused.
    assertNotReadonly(ReadonlyCheck::Applied);
    return std::make_shared<SharedCatalogMergeTreeSink>(
        *this, metadata_snapshot, local_context->getSettingsRef()[Setting::max_partitions_per_insert_block], local_context);
}

void StorageSharedCatalogMergeTree::checkInsertIsAllowed(ContextPtr) const
{
    /// An asynchronous insert is acknowledged before `write` is called.
    if (isTableReadonly())
        throwTableIsReadonly();
}

bool StorageSharedCatalogMergeTree::isTableReadonly() const
{
    return (*getSettings())[MergeTreeSetting::table_readonly];
}

void StorageSharedCatalogMergeTree::throwTableIsReadonly() const
{
    throw Exception(ErrorCodes::TABLE_IS_PERMANENTLY_READ_ONLY,
        "Table {} is in readonly mode (`table_readonly`)", getStorageID().getNameForLogs());
}

void StorageSharedCatalogMergeTree::assertNotReadonly(ReadonlyCheck check)
{
    if (check == ReadonlyCheck::AtTip)
        syncWorkingSetToCatalogTip();
    if (isTableReadonly())
        throwTableIsReadonly();
}

size_t StorageSharedCatalogMergeTree::getActivePartsCount() const
{
    if (!activated.load(std::memory_order_acquire) || !tailer)
        return 0;
    return tailer->activePartsCount();
}

std::pair<size_t, size_t> StorageSharedCatalogMergeTree::getMaxPartsCountAndSizeForPartition() const
{
    if (!activated.load(std::memory_order_acquire) || !tailer)
        return {0, 0};
    return tailer->maxActivePartsCountAndSizeForPartition();
}

size_t StorageSharedCatalogMergeTree::getMaxOutdatedPartsCountForPartition() const
{
    return 0;
}

std::string StorageSharedCatalogMergeTree::getPostfixForTempPartName() const
{
    /// The catalog assigns block numbers at commit, so concurrent writes to a partition have the same provisional part name.
    return toString(UUIDHelpers::generateV4());
}

void StorageSharedCatalogMergeTree::throwNotImplemented(const char * operation) const
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "{} is not implemented yet for {}", operation, getName());
}

Pipe StorageSharedCatalogMergeTree::alterPartition(
    const StorageMetadataPtr & metadata_snapshot, const PartitionCommands & commands, ContextPtr query_context)
{
    /// `DROP PART` and `DROP PARTITION` apply the log to its tip and commit the drop.
    auto component_guard = Coordination::setCurrentComponent("StorageSharedCatalogMergeTree::alterPartition");
    for (const auto & command : commands)
    {
        switch (command.type)
        {
            case PartitionCommand::FREEZE_PARTITION:
            case PartitionCommand::FREEZE_ALL_PARTITIONS:
            case PartitionCommand::UNFREEZE_PARTITION:
            case PartitionCommand::UNFREEZE_ALL_PARTITIONS:
                throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
                    "`FREEZE` and `UNFREEZE` are not supported by {}: the data is in object storage, not in a local directory", getName());
            default:
                /// `MergeTreeData` checks the part or partition of a drop against the working set (`checkPartCanBeDropped`): it
                /// must contain what other nodes committed before the query. It also refuses the commands that change a table
                /// with `table_readonly`, and the detached parts are loaded for a check with the metadata of the table.
                syncWorkingSetToCatalogTip();
                break;
        }
    }

    return MergeTreeData::alterPartition(metadata_snapshot, commands, query_context);
}

void StorageSharedCatalogMergeTree::truncate(const ASTPtr &, const StorageMetadataPtr &, ContextPtr query_context, TableExclusiveLockHolder &)
{
    auto component_guard = Coordination::setCurrentComponent("StorageSharedCatalogMergeTree::truncate");
    assertNotReadonly(ReadonlyCheck::AtTip);
    SharedCatalog::DropCommitRequest request;
    request.kind = SharedCatalog::DropCommitRequest::Kind::Range;
    request.table_wide = true;
    commitDrop(std::move(request), query_context);
}

void StorageSharedCatalogMergeTree::syncWorkingSetToCatalogTip()
{
    const auto status = getTailer().syncAndApplyToTip();
    if (status != SharedCatalog::CatalogTailerStatus::Running)
        throw Exception(ErrorCodes::TABLE_IS_READ_ONLY, "The catalog of table {} is not applied (status {}): the table does not serve",
            getStorageID().getNameForLogs(), static_cast<int>(status));
    syncWorkingSetForQuery();
}

void StorageSharedCatalogMergeTree::syncReplica()
{
    auto component_guard = Coordination::setCurrentComponent("StorageSharedCatalogMergeTree::syncReplica");
    syncWorkingSetToCatalogTip();
}

std::function<ZooKeeperWithFaultInjectionPtr()> StorageSharedCatalogMergeTree::makeCatalogZooKeeperGetter(
    const std::shared_ptr<SharedCatalog::CatalogNode> & node, const ContextPtr & query_context, const char * name) const
{
    return SharedCatalog::makeCatalogZooKeeperGetter(node, query_context ? query_context : getContext(), name, log.load());
}

/// The table is activated without a DDL lock, and `EXCHANGE DATABASES` gives the names of two databases to each other before it
/// gives their tables the new names: by the name, the table would get the other database as its owner.
static DatabasePtr getDatabaseOfTable(const StorageID & table_id)
{
    if (auto database = DatabaseCatalog::instance().tryGetByUUID(table_id.uuid).first)
        return database;
    /// The database does not have the table yet, or not any more.
    return DatabaseCatalog::instance().getDatabase(table_id.database_name);
}

void StorageSharedCatalogMergeTree::registerAttachmentInCatalog(
    const std::shared_ptr<SharedCatalog::CatalogNode> & node, const ZooKeeperMetadataTransactionPtr & initial_replicated_txn)
{
    node->checkNotZombie();
    const auto database = getDatabaseOfTable(getStorageID());
    std::function<bool()> can_register;
    if (const auto * replicated = typeid_cast<const DatabaseReplicated *>(database.get()))
    {
        if (!initial_replicated_txn)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Only an initial query registers a `Replicated` database in the catalog of table {}",
                getStorageID().getNameForLogs());
        can_register = [replicated, initial_replicated_txn] { return replicated->canCommitInitialQuery(*initial_replicated_txn); };
    }
    SharedCatalog::CatalogAttachments::registerAttachment(
        makeCatalogZooKeeperGetter(node, nullptr, "StorageSharedCatalogMergeTree::registerAttachmentInCatalog"), *catalog_paths,
        SharedCatalog::CatalogAttachments::databaseOwner(*database), can_register,
        getContext()->getSettingsRef()[Setting::insert_keeper_max_retries], log.load());
}

void StorageSharedCatalogMergeTree::ensureAttachmentInCatalog(const std::shared_ptr<SharedCatalog::CatalogNode> & node)
{
    const auto database = getDatabaseOfTable(getStorageID());
    if (!typeid_cast<const DatabaseReplicated *>(database.get()))
    {
        registerAttachmentInCatalog(node);
        return;
    }
    node->checkNotZombie();
    SharedCatalog::CatalogAttachments::checkAttachment(
        makeCatalogZooKeeperGetter(node, nullptr, "StorageSharedCatalogMergeTree::ensureAttachmentInCatalog"), *catalog_paths,
        SharedCatalog::CatalogAttachments::databaseOwner(*database), getContext()->getSettingsRef()[Setting::insert_keeper_max_retries],
        log.load());
}

void StorageSharedCatalogMergeTree::markDroppedInCatalog(const String & entry)
{
    /// Also for a table that is not activated: the drop needs Keeper, not the applier.
    auto component_guard = Coordination::setCurrentComponent("StorageSharedCatalogMergeTree::markDroppedInCatalog");
    const auto node = getCatalogNodeForDdl();
    node->checkNotZombie();
    const auto database = getDatabaseOfTable(getStorageID());
    const size_t max_retries = getContext()->getSettingsRef()[Setting::insert_keeper_max_retries];
    SharedCatalog::CatalogAttachments::dropAttachmentAndMarkDropped(
        makeCatalogZooKeeperGetter(node, nullptr, "StorageSharedCatalogMergeTree::markDroppedInCatalog"), *catalog_paths,
        SharedCatalog::CatalogAttachments::databaseOwner(*database), entry, max_retries, log.load());
}

void StorageSharedCatalogMergeTree::undropInCatalog()
{
    auto component_guard = Coordination::setCurrentComponent("StorageSharedCatalogMergeTree::undropInCatalog");
    const auto node = getCatalogNodeForDdl();
    node->checkNotZombie();
    const size_t max_retries = getContext()->getSettingsRef()[Setting::insert_keeper_max_retries];
    SharedCatalog::TableLifecycle::markUndropped(
        makeCatalogZooKeeperGetter(node, nullptr, "StorageSharedCatalogMergeTree::undropInCatalog"), *catalog_paths, /*entry=*/ "",
        max_retries, log.load());
    registerAttachmentInCatalog(node);
}

StorageSharedCatalogMergeTree::NewPartSize::NewPartSize(const DataPartPtr & part)
    : part_uuid(part->uuid)
    , size(calculatePartsSize({part}))
    , is_empty(part->rows_count == 0)
{
}

StorageSharedCatalogMergeTree::TableSizeReservation::~TableSizeReservation()
{
    if (part_uuids.empty())
        return;
    std::lock_guard lock(storage.reserved_table_size_mutex);
    for (const auto & part_uuid : part_uuids)
        storage.reserved_table_size.erase(part_uuid);
}

std::optional<PreformattedMessage> StorageSharedCatalogMergeTree::findExceededTableSizeLimitForNewParts(
    const NewPartSizes & parts, TableSizeReservation * reservation)
{
    if (!hasTableSizeLimits())
        return std::nullopt;

    /// What this node applied already, also from the commits of the other nodes.
    syncWorkingSet();

    const auto add = [](PartsSize & total, const PartsSize & size)
    {
        total.rows += size.rows;
        total.bytes_compressed += size.bytes_compressed;
        total.bytes_uncompressed += size.bytes_uncompressed;
    };

    /// The check and the reservation are one step: of two commits at the same time, one sees the other.
    std::lock_guard lock(reserved_table_size_mutex);
    PartsSize current;
    {
        auto parts_lock = readLockParts();
        current = calculateTableSizeForLimits(parts_lock);
        if (!reserved_table_size.empty())
        {
            /// A reserved part can be in the working set already: do not count it twice.
            SetWithMemoryTracking<UUID> counted;
            for (const auto state : {DataPartState::Active, DataPartState::Outdated})
                for (const auto & part : getDataPartsStateRange(state))
                    if (reserved_table_size.contains(part->uuid))
                        counted.insert(part->uuid);
            for (const auto & [part_uuid, size] : reserved_table_size)
                if (!counted.contains(part_uuid))
                    add(current, size);
        }
    }

    for (const auto & part : parts)
    {
        if (!part.is_empty)
            if (auto message = findExceededTableSizeLimit(current, part.size, /*covered=*/ {}))
                return message;
        add(current, part.size);
    }

    if (reservation)
    {
        reservation->part_uuids.reserve(reservation->part_uuids.size() + parts.size());
        for (const auto & part : parts)
        {
            reserved_table_size.emplace(part.part_uuid, part.size);
            reservation->part_uuids.push_back(part.part_uuid);
        }
    }
    return std::nullopt;
}

void StorageSharedCatalogMergeTree::commitDrop(SharedCatalog::DropCommitRequest request, const ContextPtr & query_context)
{
    using namespace SharedCatalog;
    auto & catalog_tailer = getTailer();
    catalog_node->checkNotZombie();
    const auto effective_context = query_context ? query_context : getContext();
    const size_t max_retries = effective_context->getSettingsRef()[Setting::insert_keeper_max_retries];

    auto faulty_zookeeper = catalog_node->getZooKeeperWithFaultInjection(
        effective_context, "StorageSharedCatalogMergeTree::drop", log.load(), /*is_insert=*/ false);
    DropCommit::ZooKeeperGetter get_zookeeper = [faulty_zookeeper, node = catalog_node]
    {
        /// A fault, injected or real, drops the session of the wrapper: continue with the current one of the server.
        if (faulty_zookeeper->expired())
            faulty_zookeeper->setKeeper(node->getZooKeeper());
        return faulty_zookeeper;
    };

    request.root = catalog_node->root();
    request.table_root = catalog_paths->root;
    request.issuer_node = catalog_node->registry().nodeId();
    request.issuer_incarnation = catalog_node->registry().incarnation();
    request.commit_id = UUIDHelpers::generateV4();

    const bool range = request.kind == DropCommitRequest::Kind::Range;
    const bool table_wide = request.table_wide;
    const VectorWithMemoryTracking<String> partitions = request.partitions;

    /// The tailer knows exactly which parts the group removes: also those that other nodes commit before it, and those of
    /// buckets this node does not serve. The rest of their description comes from the parts of the working set.
    const UUID commit_id = request.commit_id;
    const bool log_removed_parts = getContext()->getPartLog() != nullptr;
    DataPartsVector parts_before;
    if (log_removed_parts)
    {
        catalog_tailer.recordRemovedParts(commit_id);
        parts_before = getDataPartsVectorForInternalUsage({DataPartState::Active}, {DataPartKind::Regular, DataPartKind::Patch});
    }
    SCOPE_EXIT_SAFE({
        if (log_removed_parts)
            catalog_tailer.takeRemovedParts(commit_id);
    });

    DropCommit commit(std::move(request), get_zookeeper, catalog_tailer, max_retries);
    const auto result = commit.run();
    LOG_INFO(log, "Committed the {} at catalog position {} (basis {}, {} attempts, {} unknown outcomes, {} new bases{})",
        range ? (table_wide ? "table-wide range drop" : "range drop") : "part-level drop",
        result.position, result.basis, result.attempts, result.unknown_outcomes, result.new_bases,
        result.resolved_by_log ? ", resolved by the log" : "");

    /// The query returns once this node applied the drop and its working set no longer contains the dropped parts.
    const auto wait = catalog_tailer.waitForPosition(result.position, APPLY_OWN_DROP_TIMEOUT_MS);
    if (wait != CatalogWaitResult::Reached)
        throw Exception(ErrorCodes::UNKNOWN_STATUS_OF_TRANSACTION,
            "The drop was committed to the catalog of table {} at position {}, but this node did not apply it (wait result {})",
            getStorageID().getNameForLogs(), result.position, static_cast<int>(wait));
    if (log_removed_parts)
    {
        writeDroppedPartsLog(catalog_tailer.takeRemovedParts(commit_id), parts_before);
        /// A referenced part cannot leave memory below.
        parts_before.clear();
    }
    syncWorkingSet();
    /// `syncWorkingSet` is a no-op when the background working-set task already moved the position. That task drops
    /// its mutex before `removeOutdatedPartsAfterSync`, so the statement would otherwise return while the outdated
    /// parts are still in memory. Remove them on this thread before the statement returns.
    removeOutdatedPartsAfterSync();

    if (!range)
        return;

    try
    {
        DropCommit::clearDeduplication(get_zookeeper, *catalog_paths, result.position, table_wide, partitions, max_retries, log.load());
    }
    catch (Exception & e)
    {
        e.addMessage("The range drop of table {} was committed at catalog position {}, but its deduplication hashes were not "
            "cleared: an identical insert into the dropped partitions is deduplicated until they are",
            getStorageID().getNameForLogs(), result.position);
        throw;
    }
}

void StorageSharedCatalogMergeTree::writeNewPartLog(
    const MutableDataPartPtr & part,
    const String & committed_name,
    UInt64 elapsed_ns,
    const std::shared_ptr<ProfileEvents::Counters::Snapshot> & profile_counters,
    Strings deduplication_block_ids) const
{
    if (auto active_part = getActiveContainingPart(committed_name); active_part && active_part->uuid == part->uuid)
    {
        PartLog::addNewPart(
            getContext(),
            PartLog::PartLogEntry(std::const_pointer_cast<IMergeTreeDataPart>(active_part), elapsed_ns, profile_counters),
            std::move(deduplication_block_ids));
        return;
    }

    /// Only for the event: the part must not be destroyed under the committed name, which would evict the cache entries of
    /// the active part.
    const String temporary_name = part->name;
    part->setName(committed_name);
    SCOPE_EXIT({ part->setName(temporary_name); });
    PartLog::addNewPart(
        getContext(), PartLog::PartLogEntry(part, elapsed_ns, profile_counters), std::move(deduplication_block_ids));
}

void StorageSharedCatalogMergeTree::writeDroppedPartsLog(
    const VectorWithMemoryTracking<SharedCatalog::CatalogPartRecord> & removed, const DataPartsVector & parts_before) const
try
{
    MapWithMemoryTracking<UUID, DataPartPtr> known_parts;
    for (const auto & part : parts_before)
        known_parts.emplace(part->uuid, part);

    DataPartsVector removed_parts;
    VectorWithMemoryTracking<const SharedCatalog::CatalogPartRecord *> unknown_parts;
    for (const auto & record : removed)
    {
        if (auto it = known_parts.find(record.part_uuid); it != known_parts.end())
            removed_parts.push_back(it->second);
        else
            unknown_parts.push_back(&record);
    }
    writePartRemovalLog(removed_parts);

    auto part_log = getContext()->getPartLog();
    if (!part_log || unknown_parts.empty())
        return;

    const auto table_id = getStorageID();
    const auto metadata_handle = getInMemoryMetadataPtr(getContext(), /*bypass_metadata_cache=*/ true);
    const StorageMetadataPtr metadata = metadata_handle;
    const Block partition_key_sample = MergeTreePartition::adjustPartitionKey(metadata, getContext()).sample_block;
    const auto now = std::chrono::system_clock::now();
    for (const auto * record : unknown_parts)
    {
        PartLogElement element;
        element.event_type = PartLogElement::REMOVE_PART;
        element.event_time = timeInSeconds(now);
        element.event_time_microseconds = timeInMicroseconds(now);
        element.database_name = table_id.database_name;
        element.table_name = table_id.table_name;
        element.table_uuid = table_id.uuid;
        element.part_name = catalogPartInfoFromRecord(*record).getPartNameV1();
        element.partition_id = record->partition_id;
        /// The record has no partition value, and not every partition ID can be converted back to one.
        if (auto value = MergeTreePartition::tryParseValueFromID(basePartitionIdOf(*record), partition_key_sample))
            element.partition = MergeTreePartition(std::move(*value)).serializeToString(partition_key_sample);
        element.rows = record->rows;
        element.bytes_compressed_on_disk = record->bytes;
        element.part_format = {MergeTreeDataPartType::Unknown, MergeTreeDataPartStorageType::FromManifest};
        part_log->add([&](PartLogElement & added) { added = element; });
    }
}
catch (...)
{
    tryLogCurrentException(log, "Cannot write the removed parts to `system.part_log`");
}

CursorPromotersMap StorageSharedCatalogMergeTree::buildPromoters()
{
    throwNotImplemented("Streaming reads");
}

void StorageSharedCatalogMergeTree::dropPartsNoWaitNoThrow(const Strings &)
{
    /// Must not throw. There is no part to drop until the engine can hold parts.
}

void StorageSharedCatalogMergeTree::dropPart(const String & part_name, bool detach, ContextPtr query_context)
{
    auto component_guard = Coordination::setCurrentComponent("StorageSharedCatalogMergeTree::dropPart");
    if (detach)
    {
        detachPart(part_name, query_context);
        return;
    }

    /// The part is named by the working set at the catalog tip; the commit checks that it is still active at its
    /// basis, and never drops a part that merged it instead (protocol section 7.3).
    syncWorkingSetToCatalogTip();
    const auto part = getPartIfExists(part_name, {MergeTreeDataPartState::Active});
    if (!part)
        throw Exception(ErrorCodes::NO_SUCH_DATA_PART, "No active part {} in table {}", part_name, getStorageID().getNameForLogs());
    if (part->uuid == UUIDHelpers::Nil)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Part {} of table {} has no UUID", part_name, getStorageID().getNameForLogs());

    SharedCatalog::DropCommitRequest request;
    request.kind = SharedCatalog::DropCommitRequest::Kind::Parts;
    request.parts.push_back(part->uuid);
    commitDrop(std::move(request), query_context);
}

void StorageSharedCatalogMergeTree::dropPartition(const ASTPtr & partition, bool detach, ContextPtr query_context)
{
    auto component_guard = Coordination::setCurrentComponent("StorageSharedCatalogMergeTree::dropPartition");
    if (detach)
    {
        detachPartition(partition, query_context);
        return;
    }

    SharedCatalog::DropCommitRequest request;
    request.kind = SharedCatalog::DropCommitRequest::Kind::Range;
    const auto * partition_ast = partition->as<ASTPartition>();
    if (partition_ast && partition_ast->all)
    {
        /// `DROP PARTITION ALL` drops every partition at once: a table-wide range drop, like `TRUNCATE`.
        request.table_wide = true;
    }
    else
    {
        /// The range covers every part of the partition committed before the drop, whatever this node has applied: the
        /// basis only provides the fence version. With one bucket, a user partition is one catalog partition; work item
        /// `P4.2` expands it to its bucket partitions (design section 7.1).
        const String partition_id = getPartitionIDFromQuery(partition, query_context);
        if (isPatchPartitionId(partition_id))
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Cannot drop partition '{}' of table {}: it holds the patch parts of lightweight updates, which are dropped with "
                "partition '{}'. To apply the updates to its data, use `ALTER TABLE ... APPLY PATCHES`",
                partition_id, getStorageID().getNameForLogs(), getOriginalPartitionIdOfPatch(partition_id));
        request.partitions.push_back(partition_id);
    }
    commitDrop(std::move(request), query_context);
}


bool StorageSharedCatalogMergeTree::partIsAssignedToBackgroundOperation(const DataPartPtr & part) const
{
    if (!part || part->uuid == UUIDHelpers::Nil)
        return false;
    std::lock_guard lock(currently_merging_mutex);
    return currently_merging_parts.contains(part->uuid);
}

ActionLock StorageSharedCatalogMergeTree::getActionLock(StorageActionBlockType action_type)
{
    if (action_type == ActionLocks::PartsMerge)
        return merger_mutator.merges_blocker.cancel();
    if (action_type == ActionLocks::PartsTTLMerge)
        return merger_mutator.ttl_merges_blocker.cancel();
    return {};
}

void StorageSharedCatalogMergeTree::onActionLockRemove(StorageActionBlockType action_type)
{
    if (action_type == ActionLocks::PartsMerge || action_type == ActionLocks::PartsTTLMerge)
        background_operations_assignee.trigger();
}

std::optional<String> StorageSharedCatalogMergeTree::ensureSchedulerLeadership(const ContextPtr & query_context, bool only_if_changed)
{
    if (shutting_down.load(std::memory_order_acquire) || !activated.load(std::memory_order_acquire)
        || !catalog_node || !mergeExecutionRole().schedules)
        return std::nullopt;

    std::lock_guard election_lock(scheduler_election_mutex);
    if (!scheduler_election || shutting_down.load(std::memory_order_acquire))
        return std::nullopt;

    auto zookeeper = makeCatalogZooKeeperGetter(catalog_node, query_context, "StorageSharedCatalogMergeTree::schedulerElection")();
    if (recheck_scheduler_election.exchange(false))
        scheduler_election->invalidate();
    if (!(only_if_changed ? scheduler_election->refreshIfChanged(*zookeeper) : scheduler_election->refresh(*zookeeper)))
        return std::nullopt;

    return scheduler_election->candidatePath();
}

std::expected<SharedCatalog::MergeAssignment, SelectMergeFailure> StorageSharedCatalogMergeTree::selectMergeAssignment(
    const StorageMetadataPtr & metadata_snapshot,
    const SharedCatalog::CatalogState & state,
    const SharedCatalog::MergeQueueUsage & usage,
    bool aggressive,
    const String & partition_id,
    bool final,
    bool optimize_skip_merged_partitions)
{
    using namespace SharedCatalog;

    const auto cannot_select = [](PreformattedMessage message)
    {
        return std::unexpected(SelectMergeFailure{
            .reason = SelectMergeFailure::Reason::CANNOT_SELECT,
            .explanation = std::move(message),
        });
    };

    if (shutting_down.load(std::memory_order_acquire) || merger_mutator.merges_blocker.isCancelledForPartition(partition_id))
        return cannot_select(PreformattedMessage::create("Merging parts was cancelled"));
    if (!state.hasPosition())
        return cannot_select(PreformattedMessage::create("The catalog state of table {} is not applied yet", getStorageID().getNameForLogs()));
    if (!canEnqueueBackgroundTask())
    {
        ProfileEvents::increment(ProfileEvents::MergesRejectedByMemoryLimit);
        return cannot_select(PreformattedMessage::create(
            "Current background tasks memory usage ({}) is more than the limit ({})",
            formatReadableSizeWithBinarySuffix(background_memory_tracker.get()),
            formatReadableSizeWithBinarySuffix(background_memory_tracker.getSoftLimit())));
    }

    /// The parts collector and the predicate over the applied state; `usage` is what an assignment or a merge of this node
    /// uses already.
    auto merge_predicate = std::make_shared<SharedCatalogMergePredicate>(
        state, usage, &merger_mutator.merges_blocker, (*getSettings())[MergeTreeSetting::apply_patches_on_merge]);
    auto parts_collector = std::make_shared<SharedCatalogPartsCollector>(
        state, merge_predicate, (*getSettings())[MergeTreeSetting::exclude_deleted_rows_for_part_size_in_merge]);

    std::expected<MergeSelectorChoices, SelectMergeFailure> select_result;
    if (partition_id.empty())
    {
        const UInt64 max_source_parts_bytes_for_merge = CompactionStatistics::getMaxSourcePartsBytesForMerge(*this);
        if (max_source_parts_bytes_for_merge == 0)
            return cannot_select(PreformattedMessage::create("Current value of max_source_parts_bytes is zero"));

        const UInt64 max_result_part_rows = CompactionStatistics::getMaxResultPartRowsCount(*this);
        const size_t max_parts_to_merge_for_memory = CompactionStatistics::getMaxPartsToMergeAtOnceForMemory(*this);
        const bool merge_with_ttl_allowed = getTotalMergesWithTTLInMergeList() < (*getSettings())[MergeTreeSetting::max_number_of_merges_with_ttl_in_pool];

        select_result = merger_mutator.selectPartsToMerge(
            parts_collector,
            merge_predicate,
            MergeSelectorApplier(
                /*merge_constraints=*/{{max_source_parts_bytes_for_merge, max_result_part_rows, max_parts_to_merge_for_memory}},
                /*merge_with_ttl_allowed=*/merge_with_ttl_allowed,
                /*aggressive=*/aggressive,
                /*range_filter_=*/nullptr,
                /*storage_id_=*/getStorageID()),
            /*partitions_hint=*/std::nullopt);
    }
    else
    {
        select_result = merger_mutator.selectAllPartsToMergeWithinPartition(
            metadata_snapshot,
            parts_collector,
            merge_predicate,
            partition_id,
            final,
            optimize_skip_merged_partitions);
    }

    if (!select_result.has_value())
        return std::unexpected(std::move(select_result.error()));

    chassert(select_result->size() == 1);
    MergeSelectorChoice choice = std::move(select_result->front());
    const String selected_partition_id = choice.range.front().info.getPartitionId();
    const auto rollback_ttl_merge_time = [&]
    {
        if (partition_id.empty() && isTTLMergeType(choice.merge_type))
            merger_mutator.rollbackTTLMergeTime(selected_partition_id, choice.merge_type);
    };

    MergeAssignment assignment;
    assignment.type = isTTLMergeType(choice.merge_type) ? MergeAssignmentType::Ttl : MergeAssignmentType::Merge;
    assignment.merge_type = choice.merge_type;
    assignment.partition_id = selected_partition_id;
    assignment.final = (choice.merge_coverage == MergeCoverage::FullPartition);

    MergeTreePartInfo result_info;
    bool first = true;
    /// Whether every source's rows TTL has expired (`MergeTask::isRowsTTLExpired` over the catalog records).
    const time_t now = ::time(nullptr);
    bool all_rows_expired = true;
    for (const auto & prop : choice.range)
    {
        const CatalogPartRecord * record = parts_collector->findRecord(prop.info);
        if (!record)
        {
            rollback_ttl_merge_time();
            return cannot_select(PreformattedMessage::create("Selected part {} is absent in catalog snapshot", prop.name));
        }
        if (usage.sources.contains(record->part_uuid) || usage.applied_patches.contains(record->part_uuid))
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Selected part {} ({}) that is assigned to a merge already. This is a bug.", prop.name, record->part_uuid);

        if (first)
        {
            assignment.bucket = record->bucket;
            assignment.base_partition_id = basePartitionIdOf(*record);
            result_info = catalogPartInfoFromRecord(*record);
            first = false;
        }
        else if (assignment.bucket != record->bucket)
        {
            rollback_ttl_merge_time();
            return cannot_select(PreformattedMessage::create("Selected parts span buckets {} and {}", assignment.bucket, record->bucket));
        }

        const auto info = catalogPartInfoFromRecord(*record);
        result_info.min_block = std::min(result_info.min_block, info.min_block);
        result_info.max_block = std::max(result_info.max_block, info.max_block);
        result_info.level = std::max(result_info.level, info.level);
        result_info.mutation = std::max(result_info.mutation, info.mutation);

        assignment.source_parts.push_back(record->part_uuid);
        assignment.estimated_bytes += record->bytes;
        assignment.estimated_rows += record->rows;
        if (!record->has_ttl || static_cast<time_t>(record->ttl_max_sec) > now)
            all_rows_expired = false;
    }

    /// A whole-part TTL drop (work item `P5.2`, design section 5.5): an assignment that writes no data and commits
    /// `M-PART-DROP` of its sources. Only where `MergeTask` would drop every row without reading them (a table with only
    /// an unconditional rows TTL, every source expired); any other `TTLDrop` choice is executed as a TTL merge, whose
    /// result, if it has no rows, is committed as a drop as well.
    if (choice.merge_type == MergeType::TTLDrop && metadata_snapshot->hasOnlyRowsTTL() && all_rows_expired)
        assignment.type = MergeAssignmentType::DropExpiredParts;
    if (!assignment.writesNoData())
    {
        for (const auto & prop : choice.range_patches)
        {
            const CatalogPartRecord * record = parts_collector->findRecord(prop.info);
            if (!record)
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Patch part {} to apply on merge is absent in the catalog snapshot", prop.name);
            assignment.applied_patches.push_back(record->part_uuid);
            assignment.estimated_bytes += record->bytes;
            result_info.mutation = std::max(result_info.mutation, prop.info.getDataVersion());
        }
        if (!result_info.isPatch())
            assignment.result_data_version = static_cast<UInt64>(result_info.getDataVersion());
    }
    ++result_info.level;
    assignment.result_part_name = result_info.getPartNameV1();
    /// Small merges first (design section 8.5).
    assignment.priority = assignment.estimated_bytes;

    if (partition_id.empty())
    {
        assignment.cleanup = assignment.final
            && (*getSettings())[MergeTreeSetting::allow_experimental_replacing_merge_with_cleanup]
            && (*getSettings())[MergeTreeSetting::enable_replacing_merge_with_cleanup_for_min_age_to_force_merge]
            && (*getSettings())[MergeTreeSetting::min_age_to_force_merge_seconds]
            && (*getSettings())[MergeTreeSetting::min_age_to_force_merge_on_partition_only];
    }
    return assignment;
}

std::optional<SharedCatalog::MergeAssignment> StorageSharedCatalogMergeTree::selectObsoletePatches(
    const SharedCatalog::CatalogState & state, const SharedCatalog::MergeQueueUsage & usage) const
{
    using namespace SharedCatalog;

    if (!(*getSettings())[MergeTreeSetting::remove_unused_patch_parts] || shutting_down.load(std::memory_order_acquire))
        return std::nullopt;

    /// The first patch partition, by name, that has a patch part nothing needs, and all such patch parts of it.
    MapWithMemoryTracking<String, UInt64> min_data_versions;
    MapWithMemoryTracking<String, VectorWithMemoryTracking<const CatalogPartRecord *>> patches;
    for (const auto & [part_uuid, record] : state.activeParts())
    {
        if (record.kind == CatalogPartKind::Regular)
        {
            auto & min_version = min_data_versions.emplace(record.partition_id, record.data_version).first->second;
            min_version = std::min(min_version, record.data_version);
        }
        else if (!usage.sources.contains(part_uuid) && !usage.applied_patches.contains(part_uuid))
        {
            patches[record.partition_id].push_back(&record);
        }
    }

    for (auto & [partition_id, records] : patches)
    {
        if (merger_mutator.merges_blocker.isCancelledForPartition(partition_id))
            continue;
        /// The state lists parts by UUID; the block range of the executed assignment is that of its first and last source.
        std::sort(records.begin(), records.end(), [](const CatalogPartRecord * lhs, const CatalogPartRecord * rhs)
        {
            return catalogPartInfoFromRecord(*lhs) < catalogPartInfoFromRecord(*rhs);
        });
        MergeAssignment assignment;
        assignment.type = MergeAssignmentType::DropPatches;
        for (const auto * record : records)
        {
            /// A part committed later has a higher data version than every patch part of this state, or is made of the parts
            /// of this state: once every part has the update, every later one does.
            const auto min_version = min_data_versions.find(basePartitionIdOf(*record));
            if (min_version != min_data_versions.end() && min_version->second < record->data_version)
                continue;
            if (assignment.source_parts.empty())
            {
                assignment.partition_id = partition_id;
                assignment.base_partition_id = basePartitionIdOf(*record);
                assignment.bucket = record->bucket;
                assignment.result_part_name = catalogPartInfoFromRecord(*record).getPartNameV1();
            }
            else if (assignment.bucket != record->bucket)
                continue;
            assignment.source_parts.push_back(record->part_uuid);
            if (assignment.source_parts.size() >= (*getSettings())[MergeTreeSetting::max_parts_per_commit])
                break;
        }
        if (!assignment.source_parts.empty())
            return assignment;
    }
    return std::nullopt;
}

std::optional<SharedCatalog::MergeAssignment> StorageSharedCatalogMergeTree::selectEmptyParts(
    const SharedCatalog::CatalogState & state, const SharedCatalog::MergeQueueUsage & usage) const
{
    using namespace SharedCatalog;

    const auto settings = getSettings();
    if (!(*settings)[MergeTreeSetting::remove_empty_parts] || shutting_down.load(std::memory_order_acquire))
        return std::nullopt;

    const UInt64 lifetime = static_cast<UInt64>((*settings)[MergeTreeSetting::empty_parts_lifetime].totalSeconds());
    const UInt64 now = static_cast<UInt64>(::time(nullptr));
    const auto is_removable = [&](const CatalogPartRecord & record)
    {
        return record.kind == CatalogPartKind::Regular && record.rows == 0
            && (lifetime == 0 || now >= record.creation_time_sec + lifetime)
            && !usage.sources.contains(record.part_uuid) && !usage.skipped.contains(record.part_uuid)
            && !merger_mutator.merges_blocker.isCancelledForPartition(record.partition_id);
    };

    /// All of one partition: the commit checks the range fence of a single one.
    const CatalogPartRecord * first = nullptr;
    for (const auto & [_, record] : state.activeParts())
    {
        if (is_removable(record)
            && (!first || std::tie(record.partition_id, record.bucket, record.min_block) < std::tie(first->partition_id, first->bucket, first->min_block)))
            first = &record;
    }
    if (!first)
        return std::nullopt;

    VectorWithMemoryTracking<const CatalogPartRecord *> records;
    for (const auto & [_, record] : state.activeParts())
    {
        if (record.partition_id == first->partition_id && record.bucket == first->bucket && is_removable(record))
            records.push_back(&record);
    }
    /// The block range of the executed assignment is that of its first and last source.
    std::ranges::sort(records, {}, &CatalogPartRecord::min_block);
    if (const size_t max_parts = (*settings)[MergeTreeSetting::max_parts_per_commit]; records.size() > max_parts)
        records.resize(max_parts);

    MergeAssignment assignment;
    assignment.type = MergeAssignmentType::DropEmptyParts;
    assignment.partition_id = first->partition_id;
    assignment.base_partition_id = basePartitionIdOf(*first);
    assignment.bucket = first->bucket;
    assignment.result_part_name = catalogPartInfoFromRecord(*first).getPartNameV1();
    for (const auto * record : records)
        assignment.source_parts.push_back(record->part_uuid);
    return assignment;
}

StorageSharedCatalogMergeTree::MergeQueueLimits StorageSharedCatalogMergeTree::getMergeQueueLimits() const
{
    const auto settings = getSettings();
    MergeQueueLimits limits;
    /// The local executor runs at most as many merges as the pool has slots: more assignments would only wait. The
    /// workers of the merge service have pools of their own.
    limits.max_assignments = (*settings)[MergeTreeSetting::max_replicated_merges_in_queue];
    if (auto executor = getContext()->getMergeMutateExecutor(); executor && mergeExecutionRole().executes_as_leader)
        limits.max_assignments = std::min(limits.max_assignments, executor->getMaxTasksCount());

    /// Mutations leave at least half of the queue to merges, which keep the number of parts low.
    limits.max_mutations = std::min<size_t>(
        (*settings)[MergeTreeSetting::max_replicated_mutations_in_queue], std::max<size_t>(1, limits.max_assignments / 2));
    return limits;
}

SharedCatalog::MergeSchedulerRoundResult StorageSharedCatalogMergeTree::runSchedulerRound(
    const String & candidate_path,
    const StorageMetadataPtr & metadata_snapshot,
    const ContextPtr & query_context,
    const std::optional<SharedCatalog::EmptyMergeQueue> & known_empty_queue)
{
    using namespace SharedCatalog;

    if (!merge_scheduler || !tailer)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The merge scheduler of table {} is not started", getStorageID().getNameForLogs());

    auto zookeeper = makeCatalogZooKeeperGetter(catalog_node, query_context, "MergeScheduler")();
    /// The applied state of this node (design section 8.2): the selection and the basis of the new assignments come
    /// from it, never from reads of the catalog in Keeper.
    const CatalogState state = tailer->stateSnapshot();
    const auto scheduler_fence = zkutil::makeCheckRequest(candidate_path, -1);

    const auto selector = [&](const CatalogState & selection_state, const MergeQueueUsage & queue_usage) -> std::optional<MergeAssignment>
    {
        std::lock_guard lock(currently_merging_mutex);
        MergeQueueUsage usage = queue_usage;
        usage.sources.insert(currently_merging_parts.begin(), currently_merging_parts.end());
        /// The patch parts that nothing needs any more first: every query and merge of the partition loads them.
        if (auto obsolete = selectObsoletePatches(selection_state, usage))
            return obsolete;
        if (auto empty = selectEmptyParts(selection_state, usage))
            return empty;
        auto selected = selectMergeAssignment(
            metadata_snapshot, selection_state, usage, /*aggressive=*/ false, /*partition_id=*/ {}, /*final=*/ false,
            /*optimize_skip_merged_partitions=*/ false);
        if (!selected)
        {
            LOG_TRACE(LogFrequencyLimiter(log.load(), 300), "Didn't assign merge: {}", selected.error().explanation.text);
            return std::nullopt;
        }
        return std::move(*selected);
    };

    const auto mutation_selector = [&](const CatalogState & selection_state, const MergeQueueUsage & queue_usage)
    {
        std::lock_guard lock(currently_merging_mutex);
        SetWithMemoryTracking<UUID> excluded = queue_usage.sources;
        excluded.insert(currently_merging_parts.begin(), currently_merging_parts.end());
        return selectMutationAssignment(selection_state, excluded);
    };

    const auto limits = getMergeQueueLimits();
    auto round = merge_scheduler->runRound(
        *zookeeper, state, scheduler_fence, selector, limits.max_assignments, MAX_NEW_ASSIGNMENTS_PER_ROUND, catalog_node->ownerTimeoutMs(),
        (*getSettings())[MergeTreeSetting::max_merge_attempts], mutation_selector, limits.max_mutations,
        [this] { return catalogStateAtTip(); }, known_empty_queue);
    /// A round without an applied position lists nothing.
    if (!round.lagging || !round.queue.empty())
        updateMergeQueueMetrics(round.queue);
    return round;
}

SharedCatalog::CatalogState StorageSharedCatalogMergeTree::catalogStateAtTip() const
{
    auto & catalog_tailer = getTailer();
    const auto status = catalog_tailer.syncAndApplyToTip();
    if (status != SharedCatalog::CatalogTailerStatus::Running)
        throw Exception(ErrorCodes::TABLE_IS_READ_ONLY, "The catalog of table {} is not applied (status {})",
            getStorageID().getNameForLogs(), static_cast<int>(status));
    return catalog_tailer.stateSnapshot();
}

void StorageSharedCatalogMergeTree::updateMergeQueueMetrics(const SharedCatalog::QueuedMergeAssignments & queue) const
{
    UInt64 bytes = 0;
    for (const auto & queued : queue)
        bytes += queued.assignment.estimated_bytes;

    std::lock_guard lock(merge_queue_metrics_mutex);
    merge_queue_depth.changeTo(static_cast<CurrentMetrics::Value>(queue.size()));
    merge_queue_bytes.changeTo(static_cast<CurrentMetrics::Value>(bytes));
}

SharedCatalogMergeEntryPtr StorageSharedCatalogMergeTree::claimMergeAssignment(
    const SharedCatalog::QueuedMergeAssignment & queued,
    const StorageMetadataPtr & metadata_snapshot,
    const String & candidate_path,
    const ContextPtr & query_context,
    bool cancel_on_failure)
{
    using namespace SharedCatalog;

    const MergeAssignment & assignment = queued.assignment;
    const bool is_mutation = assignment.type == MergeAssignmentType::Mutate;
    if (assignment.owner)
        return nullptr;
    /// A mutation is retried until it succeeds or is killed (`MergeScheduler`).
    if (const UInt64 max_attempts = (*getSettings())[MergeTreeSetting::max_merge_attempts];
        !is_mutation && max_attempts > 0 && assignment.attempts >= max_attempts)
        return nullptr;
    if (merger_mutator.merges_blocker.isCancelledForPartition(assignment.partition_id))
        return nullptr;
    if (isTTLMergeType(assignment.merge_type) && merger_mutator.ttl_merges_blocker.isCancelled())
        return nullptr;

    /// Tag the sources before the claim, so that no other merge of this node takes them meanwhile.
    {
        std::lock_guard lock(currently_merging_mutex);
        for (const auto & source : assignment.source_parts)
        {
            if (currently_merging_parts.contains(source))
                return nullptr;
        }
        for (const auto & source : assignment.source_parts)
            currently_merging_parts.insert(source);
    }
    auto untag = [this, uuids = assignment.source_parts]()
    {
        std::lock_guard guard(currently_merging_mutex);
        for (const auto & uuid : uuids)
            currently_merging_parts.erase(uuid);
        currently_merging_condition.notify_all();
    };
    bool handed_over = false;
    SCOPE_EXIT({
        if (!handed_over)
            untag();
    });

    /// Acquire the reader query pin BEFORE snapshotting `CatalogState` (invariants `I-H1` and `I-H2`), keeping
    /// `gc_horizon` at or below every source part's state position while `MergeTask` reads blobs.
    ReaderQueryPinPtr pin;
    try
    {
        pin = reader_registration->acquireQueryPin();
    }
    catch (const Exception & e)
    {
        if (e.code() == ErrorCodes::SCMT_TABLE_NOT_SERVED || e.code() == ErrorCodes::TABLE_IS_READ_ONLY)
            return nullptr;
        throw;
    }

    const CatalogState state = tailer->stateSnapshot();
    /// Behind the basis: the sources may not be applied yet. Stale: the scheduler cancels it (`M-CANCEL`).
    if (!state.hasPosition() || *state.position() < assignment.basis_position)
        return nullptr;
    if (auto reason = MergeScheduler::staleReason(assignment, state))
    {
        LOG_DEBUG(log, "Not claiming merge assignment {}: {}", queued.name, *reason);
        return nullptr;
    }
    /// The commit checks that the layout version is still that of the assignment, so the result must be written with the
    /// metadata of it. The applied state can be ahead of the metadata in use: the change of the metadata wakes the executor.
    if (const UInt64 layout = layoutVersionOf(*metadata_snapshot); layout != assignment.layout_version)
    {
        LOG_DEBUG(log, "Not claiming merge assignment {} yet: it has layout version {}, the metadata of the table in use has {}",
            queued.name, assignment.layout_version, layout);
        return nullptr;
    }
    if (assignment.dropsExpiredParts())
    {
        /// A whole-part TTL drop removes rows without reading them: every source's rows TTL must have expired by the
        /// clock of this node too (the scheduler judged it by its own). Not yet: claim it later.
        const time_t now = ::time(nullptr);
        for (const auto & source : assignment.source_parts)
        {
            const CatalogPartRecord * record = state.findActivePart(source);
            if (!record->has_ttl || static_cast<time_t>(record->ttl_max_sec) > now)
            {
                LOG_DEBUG(log, "Not claiming the whole-part TTL drop {} yet: the rows TTL of part {} has not expired", queued.name, source);
                return nullptr;
            }
        }
    }

    const ContextPtr effective_context = query_context ? query_context : getContext();
    const size_t max_retries = effective_context->getSettingsRef()[Setting::insert_keeper_max_retries];
    const auto get_zookeeper = makeCatalogZooKeeperGetter(catalog_node, query_context, "MergeClaim");

    auto claim = SharedCatalog::claimMergeAssignment(
        get_zookeeper, catalog_node->root(), *catalog_paths, catalog_node->registry(), getStorageID().uuid, disk_name,
        object_storage->getObjectsNamespace(), queued, max_retries, log.load());
    if (!claim)
        return nullptr;

    try
    {
        /// From the working set, or cold (a bucket this node does not serve).
        const auto get_part = [&](const UUID & part_uuid) -> DataPartPtr
        {
            const CatalogPartRecord * record = state.findActivePart(part_uuid);
            if (!record)
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Part {} of merge assignment {} is not active", part_uuid, queued.name);
            DataPartPtr part = getPartIfExists(catalogPartInfoFromRecord(*record), {DataPartState::Active});
            if (part && part->uuid == record->part_uuid)
                return part;
            auto cold_part = loadPartFromCatalog(*record);
            cold_part->setState(DataPartState::Active);
            return cold_part;
        };
        DataPartsVector source_parts;
        source_parts.reserve(assignment.source_parts.size());
        for (const auto & source : assignment.source_parts)
            source_parts.push_back(get_part(source));
        DataPartsVector patch_parts;
        patch_parts.reserve(assignment.applied_patches.size());
        for (const auto & patch : assignment.applied_patches)
            patch_parts.push_back(get_part(patch));

        auto future_part = std::make_shared<FutureMergedMutatedPart>();
        MutationCommandsConstPtr mutation_commands;
        VectorWithMemoryTracking<UInt64> mutation_versions;
        VectorWithMemoryTracking<UUID> source_blobsets;
        if (is_mutation)
        {
            if (source_parts.size() != 1)
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Mutation assignment {} has {} sources", queued.name, source_parts.size());
            /// From the state in which the source is active: a mutation killed since the assignment is left out.
            const CatalogPartRecord & source_record = *state.findActivePart(assignment.source_parts.front());
            mutation_commands = getCommandsToMutate(state, source_record, assignment.mutation_version, mutation_versions);
            source_blobsets = source_record.blobsets;

            /// The updates before the mutation, as of the same state as the commands (work item `P2.8`). No patch part spans
            /// the version of a pending mutation.
            for (const auto & [part_uuid, record] : state.activeParts())
            {
                if (record.kind == CatalogPartKind::Patch && basePartitionIdOf(record) == assignment.base_partition_id
                    && record.data_version > source_record.data_version && record.data_version < assignment.mutation_version)
                    patch_parts.push_back(get_part(part_uuid));
            }

            const DataPartPtr & source = source_parts.front();
            future_part->part_info = source->info;
            future_part->part_info.mutation = static_cast<Int64>(assignment.mutation_version);
            future_part->name = source->getNewName(future_part->part_info);
            future_part->part_format = source->getFormat();
            future_part->parts = std::move(source_parts);
            future_part->patch_parts = std::move(patch_parts);
        }
        else
        {
            future_part->merge_type = assignment.merge_type;
            future_part->assign(std::move(source_parts), std::move(patch_parts), ProjectionDescriptionRawPtr{nullptr});
            future_part->final = assignment.final;
        }
        /// The scheduler planned merges of patch parts around this data version.
        if (assignment.result_data_version && future_part->part_info.getDataVersion() != static_cast<Int64>(assignment.result_data_version))
            throw Exception(ErrorCodes::LOGICAL_ERROR, "The result {} of merge assignment {} has data version {}, planned {}",
                future_part->name, queued.name, future_part->part_info.getDataVersion(), assignment.result_data_version);
        future_part->part_format.storage_type = MergeTreeDataPartStorageType::FromManifest;
        future_part->path = getRelativeDataPath() + "/" + future_part->name;
        future_part->uuid = UUIDHelpers::generateV4();

        MergeList::TTLMergeSlot ttl_merge_slot;
        if (isTTLMergeType(future_part->merge_type))
            ttl_merge_slot = MergeList::TTLMergeSlot(getContext()->getMergeList());

        auto entry = std::make_shared<SharedCatalogMergeEntry>();
        entry->future_part = std::move(future_part);
        entry->mutation_commands = std::move(mutation_commands);
        entry->mutation_versions = std::move(mutation_versions);
        entry->source_blobsets = std::move(source_blobsets);
        entry->basis = assignment.commitBasis();
        entry->source_uuids = assignment.source_parts;
        entry->applied_patches = assignment.applied_patches;
        entry->base_partition_id = assignment.base_partition_id;
        entry->bucket = assignment.bucket;
        entry->scheduler_candidate_path = candidate_path;
        entry->reader_pin = std::move(pin);
        entry->ttl_merge_slot = std::move(ttl_merge_slot);
        entry->claim = std::move(*claim);
        entry->cancel_on_failure = cancel_on_failure;
        entry->untag_callback = std::move(untag);
        handed_over = true;
        return entry;
    }
    catch (...)
    {
        const String message = getCurrentExceptionMessage(/*with_stacktrace=*/ false);
        try
        {
            const UInt64 now_ms = static_cast<UInt64>(
                std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::system_clock::now().time_since_epoch()).count());
            const UInt64 not_before_ms = SharedCatalog::mergeFailureNotBeforeMs(
                claim->assignment.attempts + 1, now_ms,
                (*getSettings())[MergeTreeSetting::merge_failure_backoff_initial_ms],
                (*getSettings())[MergeTreeSetting::merge_failure_backoff_max_ms]);
            releaseMergeClaimWithRetries(
                get_zookeeper, catalog_node->root(), *catalog_paths, claim->name, *claim->assignment.owner, claim->assignment.blobset,
                message, not_before_ms, max_retries, log.load());
        }
        catch (...)
        {
            /// The claim stays with this process, untracked once `claim` is gone: the self-cleanup releases it.
            tryLogCurrentException(log, fmt::format("Cannot release merge assignment {}", claim->name));
            claim.reset();
            catalog_node->registry().ownRecords()->notifyUnknownOutcome();
        }
        throw;
    }
}

SharedCatalogMergeEntryPtr StorageSharedCatalogMergeTree::claimNextMergeAssignment(
    const SharedCatalog::QueuedMergeAssignments & queue,
    const StorageMetadataPtr & metadata_snapshot,
    const String & candidate_path,
    const ContextPtr & query_context,
    const String & partition_id,
    bool with_mutations)
{
    const UInt64 now_ms = static_cast<UInt64>(
        std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::system_clock::now().time_since_epoch()).count());

    for (const auto * queued : SharedCatalog::MergeWorker::claimable(queue, now_ms, partition_id))
    {
        if (!with_mutations && queued->assignment.type == SharedCatalog::MergeAssignmentType::Mutate)
            continue;
        if (auto entry = claimMergeAssignment(*queued, metadata_snapshot, candidate_path, query_context, /*cancel_on_failure=*/ false))
            return entry;
    }
    return nullptr;
}

bool StorageSharedCatalogMergeTree::scheduleDataProcessingJob(BackgroundJobsAssignee & assignee)
{
    using namespace SharedCatalog;
    auto component_guard = Coordination::setCurrentComponent("StorageSharedCatalogMergeTree::scheduleDataProcessingJob");

    if (shutting_down.load(std::memory_order_acquire) || !activated.load(std::memory_order_acquire))
        return false;

    /// A node that runs no rounds does not know the queue, and must not report an old one as the backlog.
    if (!tailer || tailer->status() != CatalogTailerStatus::Running || merger_mutator.merges_blocker.isCancelled())
    {
        updateMergeQueueMetrics({});
        return false;
    }

    /// Nothing is assigned and nothing is claimed while the table is read-only. The `ALTER` that turns the setting off triggers
    /// this function again on every node that applies it.
    if (isTableReadonly())
    {
        updateMergeQueueMetrics({});
        return false;
    }

    /// What this node does for the merges of the table (work item `P2.3`, design section 8.1): with `'local'` the
    /// scheduler leader runs the rounds and executes as the local executor; with `'service'` the leader among the merge
    /// nodes runs the rounds, and every merge node is a worker.
    const MergeExecutionRole role = mergeExecutionRole();
    if (!role.any())
        return false;

    std::optional<String> candidate;
    if (role.schedules)
    {
        try
        {
            candidate = ensureSchedulerLeadership(nullptr, /*only_if_changed=*/ true);
            if (!candidate)
                updateMergeQueueMetrics({});
        }
        catch (...)
        {
            /// The metrics keep the last known queue: without Keeper the backlog must not look empty.
            tryLogCurrentException(log, "Scheduler election refresh failed");
            if (role.executes_as_leader)
                return false;
        }
    }
    if (role.executes_as_leader && !candidate)
        return false;

    auto shared_lock = lockForShare(RWLockImpl::NO_QUERY, (*getSettings())[MergeTreeSetting::lock_acquire_timeout_for_background_operations]);
    auto metadata_snapshot_handle = getInMemoryMetadataPtr(getContext(), false);
    StorageMetadataPtr metadata_snapshot = metadata_snapshot_handle;

    /// The scheduler (work item `P2.2`, design section 8.2): assignments in `T/merges/queue`.
    QueuedMergeAssignments queue;
    bool queue_listed = false;
    /// Set if the queue is empty since an earlier round listed it. Such a round sends nothing to Keeper.
    std::optional<EmptyMergeQueue> known_empty_queue;
    try
    {
        std::lock_guard election_lock(scheduler_election_mutex);
        if (merge_queue_watch)
        {
            auto zookeeper = makeCatalogZooKeeperGetter(catalog_node, nullptr, "MergeQueueWatch")();
            known_empty_queue = merge_queue_watch->knownEmpty(*zookeeper, *catalog_paths);
            if (!known_empty_queue)
                merge_queue_watch->arm(*zookeeper, *catalog_paths);
        }
    }
    catch (...)
    {
        /// The round lists the queue, and the next one tries to watch it again.
        tryLogCurrentException(log, "Cannot watch the merge queue");
    }
    const auto remember_empty_queue = [&](const std::optional<EmptyMergeQueue> & empty_queue)
    {
        std::lock_guard election_lock(scheduler_election_mutex);
        if (!merge_queue_watch)
            return;
        if (empty_queue)
            merge_queue_watch->listedEmpty(*empty_queue);
        else
            merge_queue_watch->invalidate();
    };
    if (candidate)
    {
        try
        {
            MergeSchedulerRoundResult round = runSchedulerRound(*candidate, metadata_snapshot, nullptr, known_empty_queue);
            /// After an `M-ASSIGN` the queue is not empty any more.
            known_empty_queue = round.empty_queue;
            remember_empty_queue(known_empty_queue);
            /// A lagging leader catches up with the log first. A worker claims only assignments whose basis it applied.
            if (round.lagging && role.executes_as_leader)
                return false;
            /// A round without an applied position lists nothing.
            queue_listed = !round.lagging || !round.queue.empty();
            queue = std::move(round.queue);
        }
        catch (...)
        {
            tryLogCurrentException(log, "Merge scheduler round failed");
            /// The fence may have failed, or an assignment may have been made.
            recheck_scheduler_election.store(true);
            known_empty_queue.reset();
            remember_empty_queue({});
            if (role.executes_as_leader)
                return false;
        }
    }
    if (!role.executes)
        return false;

    /// The worker (work item `P2.3`, design section 8.3): claims an assignment and merges. The local executor commits
    /// in the leader role of `candidate` (`SCHED-FENCE`), a worker of the merge service without a leader fence.
    fiu_do_on(FailPoints::scmt_merge_executor_idle, { return false; });

    /// A claim that the pool cannot take would only be released again, with one more failed attempt.
    if (auto executor = getContext()->getMergeMutateExecutor();
        executor && static_cast<size_t>(CurrentMetrics::get(CurrentMetrics::BackgroundMergesAndMutationsPoolTask)) >= executor->getMaxTasksCount())
        return false;

    SharedCatalogMergeEntryPtr merge_entry;
    try
    {
        if (!queue_listed && !known_empty_queue)
        {
            auto zookeeper = makeCatalogZooKeeperGetter(catalog_node, nullptr, "MergeWorker")();
            int32_t queue_version = 0;
            queue = listMergeQueue(*zookeeper, *catalog_paths, &queue_version);
            if (queue.empty())
                remember_empty_queue(EmptyMergeQueue{.version = queue_version, .applied_to_tip = false});
        }
        merge_entry = claimNextMergeAssignment(
            queue, metadata_snapshot, role.executes_as_leader ? *candidate : String{}, nullptr, /*partition_id=*/ {}, /*with_mutations=*/ true);
    }
    catch (...)
    {
        tryLogCurrentException(log, "Cannot claim a merge assignment");
        return false;
    }
    if (!merge_entry)
        return false;

    const auto & assignment = merge_entry->claim->assignment;
    const bool deduplicate = assignment.deduplicate;
    Names deduplicate_by_columns = assignment.deduplicate_by_columns;
    const bool cleanup = assignment.cleanup;
    auto task = std::make_shared<MergeSharedCatalogTask>(
        *this,
        std::move(metadata_snapshot),
        deduplicate,
        std::move(deduplicate_by_columns),
        cleanup,
        std::move(merge_entry),
        std::move(shared_lock),
        common_assignee_trigger,
        /*query_thread_group=*/nullptr);

    return assignee.scheduleMergeMutateTask(std::move(task));
}

bool StorageSharedCatalogMergeTree::merge(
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
    bool optimize_skip_merged_partitions)
{
    using namespace SharedCatalog;

    const bool is_service = (merges_executor == MergesExecutor::Service);
    auto merge_mutate_executor = is_service ? nullptr : getContext()->getMergeMutateExecutor();
    size_t reserved_merge_slot = 0;
    SCOPE_EXIT({
        if (reserved_merge_slot)
            merge_mutate_executor->releaseTaskSlots(reserved_merge_slot);
    });

    const auto timeout = saturatedMilliseconds(
        (*getSettings())[MergeTreeSetting::lock_acquire_timeout_for_background_operations].totalMilliseconds());
    Stopwatch waiting;

    const auto find_service_scheduler_leader = [&](ZooKeeperWithFaultInjection & zookeeper) -> std::optional<String>
    {
        const String dir = catalog_paths->root + "/leaders/scheduler";
        Strings children;
        if (zookeeper.tryGetChildren(dir, children) != Coordination::Error::ZOK)
            return std::nullopt;

        std::optional<std::pair<UInt64, String>> best;
        for (const String & child : children)
        {
            const auto seq = CatalogPaths::tryParseSequentialName("candidate-", child);
            if (!seq)
                continue;
            if (!best || *seq < best->first)
                best.emplace(*seq, child);
        }
        if (!best)
            return std::nullopt;
        return dir + "/" + best->second;
    };

    const auto wait_for_queued_assignment = [&](ZooKeeperWithFaultInjection & zookeeper, const String & assignment_name) -> bool
    {
        const String assignment_path = catalog_paths->mergeQueue() + "/" + assignment_name;
        auto event = std::make_shared<Poco::Event>();
        while (true)
        {
            CurrentThread::checkIfNotCancelled();
            if (shutting_down.load(std::memory_order_acquire) || merger_mutator.merges_blocker.isCancelledForPartition(partition_id))
                throw Exception(ErrorCodes::ABORTED, "Cancelled merging parts");

            const UInt64 elapsed_ms = waiting.elapsedMilliseconds();
            if (elapsed_ms >= static_cast<UInt64>(timeout.count()))
            {
                String last_error;
                if (const auto current = readMergeAssignment(zookeeper, *catalog_paths, assignment_name);
                    current && !current->assignment.last_exception.empty())
                {
                    last_error = fmt::format(" (last worker error: {})", current->assignment.last_exception);
                }
                out_disable_reason = PreformattedMessage::create(
                    "Timeout ({} ms) while waiting for merge service to finish assignment {}{}.",
                    timeout.count(), assignment_name, last_error);
                return false;
            }

            event->reset();
            if (!zookeeper.existsWatch(assignment_path, /*stat=*/nullptr, event))
                return true;

            const UInt64 remaining_ms = static_cast<UInt64>(timeout.count()) - elapsed_ms;
            event->tryWait(std::min<UInt64>(remaining_ms, OPTIMIZE_WAIT_RECHECK_MS));
        }
    };

    while (true)
    {
        /// `OPTIMIZE` calls this per partition, and waits here for other merges.
        CurrentThread::checkIfNotCancelled();

        std::optional<String> candidate;
        if (!is_service)
        {
            candidate = ensureSchedulerLeadership(local_context);
            if (!candidate)
            {
                throw Exception(ErrorCodes::NOT_A_LEADER,
                    "OPTIMIZE cannot be done on this node because it is not the scheduler leader of table {}",
                    getStorageID().getNameForLogs());
            }
        }
        if (shutting_down.load(std::memory_order_acquire) || merger_mutator.merges_blocker.isCancelledForPartition(partition_id))
            throw Exception(ErrorCodes::ABORTED, "Cancelled merging parts");

        /// A slot of the pool before anything is claimed (the merge executes here, counted against the pool).
        if (merge_mutate_executor && reserved_merge_slot == 0)
        {
            reserved_merge_slot = merge_mutate_executor->tryReserveTaskSlots(1);
            if (reserved_merge_slot == 0)
                reserved_merge_slot = merge_mutate_executor->reserveTaskSlots(1);
            if (reserved_merge_slot == 0)
                throw Exception(ErrorCodes::ABORTED, "Cannot OPTIMIZE because merge executor is shutting down");
        }

        if (is_service)
            syncWorkingSetToCatalogTip();

        auto zookeeper = makeCatalogZooKeeperGetter(catalog_node, local_context, "StorageSharedCatalogMergeTree::merge")();
        int32_t queue_version = 0;
        const QueuedMergeAssignments queue = listMergeQueue(*zookeeper, *catalog_paths, &queue_version);
        /// The metadata in effect now, not when the query started: a merge with an older layout cannot be claimed.
        syncWorkingSet();
        auto metadata_snapshot_handle = getInMemoryMetadataPtr(local_context, /*bypass_metadata_cache=*/ true);
        StorageMetadataPtr metadata_snapshot = metadata_snapshot_handle;

        if (is_service)
        {
            /// Drain any assignment already queued for this partition before selecting a new one.
            const QueuedMergeAssignment * existing = nullptr;
            for (const auto & queued : queue)
            {
                if ((partition_id.empty() || queued.assignment.isInPartition(partition_id)) && !queued.assignment.isMutationWaitingForRetry())
                {
                    existing = &queued;
                    break;
                }
            }
            if (existing)
            {
                if (!wait_for_queued_assignment(*zookeeper, existing->name))
                    return false;
                syncWorkingSetToCatalogTip();
                if (final)
                    continue;
                return true;
            }
        }

        /// The assignments already in the queue for the partition first: their sources are not selectable otherwise.
        SharedCatalogMergeEntryPtr merge_entry = is_service
            ? nullptr
            : claimNextMergeAssignment(queue, metadata_snapshot, *candidate, local_context, partition_id, /*with_mutations=*/ false);
        const bool executes_queued = merge_entry != nullptr;

        if (!merge_entry)
        {
            FailPointInjection::pauseFailPoint(FailPoints::scmt_optimize_pause_before_state);
            /// After the queue was listed, as in a round of the scheduler (`MergeScheduler::needsStateAtTip`).
            if (MergeScheduler::needsStateAtTip(getTailer().stateSnapshot()))
                catalogStateAtTip();
            std::unique_lock lock(currently_merging_mutex);
            const CatalogState state = getTailer().stateSnapshot();
            MergeQueueUsage usage = MergeScheduler::usageOf(queue);
            usage.sources.insert(currently_merging_parts.begin(), currently_merging_parts.end());

            bool partition_busy = false;
            bool patches_busy = false;
            for (const auto & queued : queue)
                partition_busy |= queued.assignment.isInPartition(partition_id) && !queued.assignment.isMutationWaitingForRetry();
            for (const auto & uuid : usage.sources)
            {
                const auto * record = state.findActivePart(uuid);
                if (!record || basePartitionIdOf(*record) != partition_id)
                    continue;
                patches_busy |= record->kind == CatalogPartKind::Patch;
                partition_busy |= currently_merging_parts.contains(uuid);
            }

            auto selected = selectMergeAssignment(
                metadata_snapshot, state, usage, aggressive, partition_id, final, optimize_skip_merged_partitions);
            /// A merge of the whole partition applies every update of it: it waits for the patch parts that are being merged.
            const bool waits_for_patches = final && selected && patches_busy;
            if (!selected || waits_for_patches)
            {
                if (final && !partition_id.empty() && partition_busy
                    && (waits_for_patches || selected.error().reason != SelectMergeFailure::Reason::NOTHING_TO_MERGE))
                {
                    /// Wait for the merges of the partition that run here or are claimed elsewhere, as `MergeTree` does.
                    if (waiting.elapsedMilliseconds() >= static_cast<UInt64>(timeout.count()))
                    {
                        out_disable_reason = PreformattedMessage::create(
                            "Timeout ({} ms) while waiting for already running merges before running OPTIMIZE with FINAL.",
                            timeout.count());
                        return false;
                    }
                    LOG_DEBUG(log, "Waiting for the merges of partition {} to perform OPTIMIZE FINAL", partition_id);
                    if (reserved_merge_slot)
                    {
                        merge_mutate_executor->releaseTaskSlots(reserved_merge_slot);
                        reserved_merge_slot = 0;
                    }
                    background_operations_assignee.trigger();
                    /// The merges of other nodes do not notify this condition: it bounds the wait, and the queue is
                    /// listed again.
                    currently_merging_condition.wait_for(lock, std::chrono::milliseconds(OPTIMIZE_WAIT_RECHECK_MS));
                    continue;
                }

                out_disable_reason = std::move(selected.error().explanation);
                return selected.error().reason == SelectMergeFailure::Reason::NOTHING_TO_MERGE;
            }

            /// `DEDUPLICATE` and `CLEANUP` are about the rows of the table, not about those of patch parts.
            if (!isPatchPartitionId(selected->partition_id))
            {
                if (deduplicate)
                {
                    /// Whoever claims the assignment executes it with the layout of its basis `state`. A projection added after `state` is in
                    /// none of the sources.
                    if (static_cast<UInt64>(metadata_snapshot->getMetadataVersion()) != state.metadataVersion())
                        continue;
                    if (metadata_snapshot->getColumns() != deduplicate_metadata_snapshot->getColumns()
                        || metadata_snapshot->getProjections() != deduplicate_metadata_snapshot->getProjections())
                    {
                        out_disable_reason = PreformattedMessage::create(DEDUPLICATE_STRUCTURE_CHANGED);
                        return false;
                    }
                    /// The setting may have changed. A change after this is a new layout, with which nobody claims the assignment.
                    checkProjectionsAllowDeduplicate(*metadata_snapshot);
                }
                selected->deduplicate = deduplicate;
                selected->deduplicate_by_columns = deduplicate_by_columns;
                selected->cleanup = cleanup;
            }
            selected->setBasis(state);
            lock.unlock();

            if (is_service)
            {
                auto leader_candidate = find_service_scheduler_leader(*zookeeper);
                if (!leader_candidate)
                {
                    throw Exception(ErrorCodes::NOT_A_LEADER,
                        "OPTIMIZE cannot be done on table {} with `merges_executor = 'service'` because no merge worker is currently the scheduler leader",
                        getStorageID().getNameForLogs());
                }

                std::optional<Strings> names;
                try
                {
                    names = assignMerges(*zookeeper, *catalog_paths, zkutil::makeCheckRequest(*leader_candidate, -1), queue_version, {*selected});
                }
                catch (const Exception & e)
                {
                    if (e.code() == ErrorCodes::ABORTED && waiting.elapsedMilliseconds() < static_cast<UInt64>(timeout.count()))
                        continue;
                    throw;
                }

                /// Another assignment came in meanwhile: wait for it, or select again.
                if (!names)
                    continue;

                if (!wait_for_queued_assignment(*zookeeper, names->at(0)))
                    return false;
                syncWorkingSetToCatalogTip();
                return true;
            }

            /// `M-ASSIGN` in the leader role, then the claim of the new assignment.
            const auto names = assignMerges(*zookeeper, *catalog_paths, zkutil::makeCheckRequest(*candidate, -1), queue_version, {*selected});
            /// Another assignment came in meanwhile: list the queue and select again.
            if (!names)
                continue;
            const QueuedMergeAssignment queued{.name = names->at(0), .version = 0, .assignment = std::move(*selected)};
            merge_entry = claimMergeAssignment(queued, metadata_snapshot, *candidate, local_context, /*cancel_on_failure=*/ true);
            /// The background executor claimed it first: the next round waits for it (`FINAL`) or selects again.
            if (!merge_entry)
                continue;
        }

        const auto & assignment = merge_entry->claim->assignment;
        IExecutableTask::TaskResultCallback empty_callback = [](bool) {};
        auto task = std::make_shared<MergeSharedCatalogTask>(
            *this,
            std::move(metadata_snapshot),
            assignment.deduplicate,
            assignment.deduplicate_by_columns,
            assignment.cleanup,
            std::move(merge_entry),
            table_lock_holder,
            std::move(empty_callback),
            query_thread_group,
            local_context);

        executeHere(task);

        /// `OPTIMIZE ... FINAL` merges the whole partition after the queued merges of the partition.
        if (executes_queued && final)
            continue;
        return true;
    }
}

void StorageSharedCatalogMergeTree::checkProjectionsAllowDeduplicate(const StorageInMemoryMetadata & metadata) const
{
    const auto mode = (*getSettings())[MergeTreeSetting::deduplicate_merge_projection_mode];
    if (metadata.hasProjections() && (mode == DeduplicateMergeProjectionMode::THROW || mode == DeduplicateMergeProjectionMode::IGNORE))
    {
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
            "OPTIMIZE DEDUPLICATE query is not supported for table {} as it has projections. "
            "Please drop all projections manually before running the query, "
            "or set setting 'deduplicate_merge_projection_mode' to 'drop' or 'rebuild'",
            getStorageID().getTableName());
    }
}

bool StorageSharedCatalogMergeTree::optimize(
    const ASTPtr & /*query*/,
    const StorageMetadataPtr & query_metadata_snapshot,
    const ASTPtr & partition,
    bool final,
    bool deduplicate,
    const Names & deduplicate_by_columns,
    bool cleanup,
    ContextPtr local_context)
{
    auto component_guard = Coordination::setCurrentComponent("StorageSharedCatalogMergeTree::optimize");
    assertNotReadonly(ReadonlyCheck::AtTip);
    stopDelayingMergesAfterStartup();

    auto & catalog_tailer = getTailer();
    catalog_node->checkNotZombie();

    const auto metadata_snapshot_handle = getInMemoryMetadataPtr(local_context, false);
    const StorageMetadataPtr metadata_snapshot = metadata_snapshot_handle;
    if (deduplicate)
        checkProjectionsAllowDeduplicate(*metadata_snapshot);

    const auto refuse = [&](const PreformattedMessage & reason)
    {
        constexpr auto message = "Cannot OPTIMIZE table: {}";
        LOG_INFO(log, message, reason.text);
        if (local_context->getSettingsRef()[Setting::optimize_throw_if_noop])
            throw Exception(ErrorCodes::CANNOT_ASSIGN_OPTIMIZE, message, reason.text);
        return false;
    };

    /// `deduplicate_by_columns` are from `query_metadata_snapshot`, which is an earlier read without
    /// `enable_shared_storage_snapshot_in_query`. `merge` compares with `metadata_snapshot`.
    if (deduplicate && !deduplicate_by_columns.empty() && query_metadata_snapshot
        && query_metadata_snapshot->getColumns().getNamesOfPhysical() != metadata_snapshot->getColumns().getNamesOfPhysical())
        return refuse(PreformattedMessage::create(DEDUPLICATE_STRUCTURE_CHANGED));

    if (cleanup)
    {
        if (merging_params.mode != MergingParams::Mode::Replacing)
            throw Exception(ErrorCodes::CANNOT_ASSIGN_OPTIMIZE, "Cannot OPTIMIZE with CLEANUP table: only ReplacingMergeTree can be CLEANUP");
        if (!(*getSettings())[MergeTreeSetting::allow_experimental_replacing_merge_with_cleanup])
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "Experimental merges with CLEANUP are not allowed");
    }

    auto table_lock_holder = lockForShare(
        local_context->getCurrentQueryId(),
        local_context->getSettingsRef()[Setting::lock_acquire_timeout]);

    if (merges_executor == SharedCatalog::MergesExecutor::Local && !ensureSchedulerLeadership(local_context))
    {
        throw Exception(ErrorCodes::NOT_A_LEADER,
            "OPTIMIZE cannot be done on this node because it is not the scheduler leader of table {}",
            getStorageID().getNameForLogs());
    }

    /// Ensure the catalog index contains every commit acknowledged before OPTIMIZE starts.
    syncWorkingSetToCatalogTip();

    const ThreadGroupPtr query_thread_group = CurrentThread::getGroup();
    const bool optimize_skip_merged_partitions = local_context->getSettingsRef()[Setting::optimize_skip_merged_partitions];
    PreformattedMessage disable_reason;

    if (!partition && final)
    {
        SetWithMemoryTracking<String> partition_ids_set;
        {
            const SharedCatalog::CatalogState state = catalog_tailer.stateSnapshot();
            for (const auto & [_, record] : state.activeParts())
            {
                if (record.kind == SharedCatalog::CatalogPartKind::Regular)
                    partition_ids_set.insert(record.partition_id);
            }
        }

        std::optional<PreformattedMessage> failure_reason;
        for (const String & partition_id : partition_ids_set)
        {
            PreformattedMessage partition_reason;
            if (!merge(
                    /*aggressive=*/true,
                    partition_id,
                    /*final=*/true,
                    deduplicate,
                    deduplicate_by_columns,
                    metadata_snapshot,
                    cleanup,
                    local_context,
                    table_lock_holder,
                    query_thread_group,
                    partition_reason,
                    optimize_skip_merged_partitions))
            {
                failure_reason = std::move(partition_reason);
                break;
            }
        }

        if (failure_reason)
            return refuse(*failure_reason);
    }
    else
    {
        String partition_id;
        if (partition)
            partition_id = getPartitionIDFromQuery(partition, local_context);

        if (!merge(
                /*aggressive=*/true,
                partition_id,
                final,
                deduplicate,
                deduplicate_by_columns,
                metadata_snapshot,
                cleanup,
                local_context,
                table_lock_holder,
                query_thread_group,
                disable_reason,
                optimize_skip_merged_partitions))
            return refuse(disable_reason);
    }

    return true;
}

void StorageSharedCatalogMergeTree::attachRestoredParts(
    MutableDataPartsVector &&, const ContextPtr &, const std::optional<ZooKeeperRetriesInfo> &)
{
    throw Exception(ErrorCodes::LOGICAL_ERROR, "`restoreDataFromBackup` commits restored parts to the catalog of {}", getStorageID().getNameForLogs());
}

void StorageSharedCatalogMergeTree::startBackgroundMovesIfNeeded()
{
    /// There are no background moves: the policy has one volume.
}

std::unique_ptr<MergeTreeSettings> StorageSharedCatalogMergeTree::getDefaultSettings() const
{
    return std::make_unique<MergeTreeSettings>(getContext()->getMergeTreeSettings());
}

}
