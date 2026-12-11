#include <Storages/MergeTree/StorageSharedCatalogMergeTree.h>

#include <Common/Exception.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/logger_useful.h>
#include <Core/BackgroundSchedulePool.h>
#include <Core/Settings.h>
#include <Core/UUID.h>
#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage.h>
#include <Disks/IStoragePolicy.h>
#include <Disks/IVolume.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/Context.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <QueryPipeline/Pipe.h>
#include <Storages/AlterCommands.h>
#include <Storages/MergeTree/DataPartStorageFromManifest.h>
#include <Storages/MergeTree/MergeTreeDataPartBuilder.h>
#include <Storages/MergeTree/MergeTreeDataSelectExecutor.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/MergeTree/ReplicatedMergeTreeTableMetadata.h>
#include <Storages/MergeTree/SharedCatalog/Blobset.h>
#include <Storages/MergeTree/SharedCatalog/CatalogKeeper.h>
#include <Storages/MergeTree/SharedCatalog/CatalogLogEntry.h>
#include <Storages/MergeTree/SharedCatalog/CatalogLogTailer.h>
#include <Storages/MergeTree/SharedCatalog/CatalogNode.h>
#include <Storages/MergeTree/SharedCatalog/CatalogState.h>
#include <Storages/MergeTree/SharedCatalog/DropCommit.h>
#include <Storages/MergeTree/SharedCatalog/FaultInjectingObjectStorage.h>
#include <Storages/MergeTree/SharedCatalog/ICatalogMetaStore.h>
#include <Storages/MergeTree/SharedCatalog/PartManifestStorePlain.h>
#include <Storages/MergeTree/SharedCatalog/ReaderRegistration.h>
#include <Storages/MergeTree/SharedCatalogMergeTreeSink.h>
#include <Parsers/ASTPartition.h>
#include <Storages/PartitionCommands.h>
#include <Storages/MergeTree/SharedCatalog/BucketMap.h>


namespace DB
{

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsUInt64 bucket_count;
    extern const MergeTreeSettingsString shared_bucket_map;
}

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int CORRUPTED_DATA;
    extern const int INCOMPATIBLE_COLUMNS;
    extern const int LOGICAL_ERROR;
    extern const int METADATA_MISMATCH;
    extern const int NO_SUCH_DATA_PART;
    extern const int NOT_IMPLEMENTED;
    extern const int SUPPORT_IS_DISABLED;
    extern const int TABLE_IS_READ_ONLY;
    extern const int UNKNOWN_STATUS_OF_TRANSACTION;
}

namespace Setting
{
    extern const SettingsUInt64 insert_keeper_max_retries;
    extern const SettingsUInt64 max_partitions_per_insert_block;
    extern const SettingsFloat scmt_keeper_fault_injection_probability;
    extern const SettingsUInt64 scmt_keeper_fault_injection_seed;
}

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsUInt64 max_parts_per_commit;
}

namespace
{

/// How long a drop waits for this node to apply its own commit.
constexpr UInt64 APPLY_OWN_DROP_TIMEOUT_MS = 300'000;

/// The parts are not read by the catalog's mutations yet: there are none before `P2.6`, and no patch parts before
/// `P2.8`.
struct SharedCatalogMutationsSnapshot final : public MergeTreeData::MutationsSnapshotBase
{
    SharedCatalogMutationsSnapshot() = default;
    explicit SharedCatalogMutationsSnapshot(Params params_) : MutationsSnapshotBase(std::move(params_), {}, {}) {}

    MutationCommands getOnFlyMutationCommandsForPart(const MergeTreeData::DataPartPtr &) const override { return {}; }
    std::shared_ptr<MergeTreeData::IMutationsSnapshot> cloneEmpty() const override { return std::make_shared<SharedCatalogMutationsSnapshot>(); }
    NameSet getColumnsChangedOnFly() const override { return {}; }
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
    std::unique_ptr<MergeTreeSettings> settings_)
    : MergeTreeData(
          table_id_,
          metadata_,
          context_,
          date_column_name,
          merging_params_,
          std::move(settings_),
          false, /// require_part_metadata
          mode)
{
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

    if ((*getSettings())[MergeTreeSetting::max_parts_per_commit] == 0)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The `max_parts_per_commit` setting must be positive");

    /// The catalog is keyed by the table UUID (design section 5.2), which databases with `Ordinary` engine do not have.
    if (table_id_.uuid == UUIDHelpers::Nil)
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "{} needs a table UUID: create it in a database with the `Atomic` or `Replicated` engine", getName());

    /// Parts are written as blobs and manifests of blobsets directly into the object storage (design section 5.3).
    const auto disk = getStoragePolicy()->getVolume(0)->getDisk();
    const auto description = disk->getDataSourceDescription();
    if (description.type != DataSourceType::ObjectStorage
        || (description.object_storage_type != ObjectStorageType::S3 && description.object_storage_type != ObjectStorageType::Local)
        || description.is_encrypted)
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
            "{} needs a disk with an `s3` or `local_blob_storage` object storage, the disk `{}` of table {} is {}",
            getName(), disk->getName(), getStorageID().getNameForLogs(), description.toString());
    disk_name = disk->getName();
    object_storage = std::make_shared<SharedCatalog::FaultInjectingObjectStorage>(disk->getObjectStorage());
    meta_store = SharedCatalog::createPlainCatalogMetaStore(object_storage, "scmt/");
    manifest_store = std::make_shared<SharedCatalog::PartManifestStorePlain>(meta_store);

    if (context_)
    {
        const auto & query_settings = context_->getSettingsRef();
        keeper_fault_injection_probability = static_cast<double>(query_settings[Setting::scmt_keeper_fault_injection_probability]);
        keeper_fault_injection_seed = query_settings[Setting::scmt_keeper_fault_injection_seed];
    }

    catalog_node = SharedCatalog::CatalogNode::get(getContext());
    catalog_paths.emplace(SharedCatalog::CatalogPaths::tablePath(catalog_node->root(), table_id_.uuid));

    const String shared_bucket_map = (*getSettings())[MergeTreeSetting::shared_bucket_map];
    if (!shared_bucket_map.empty() && !SharedCatalog::isValidBucketMapName(shared_bucket_map))
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Invalid `shared_bucket_map` '{}': 1 to 128 letters, digits, `_` or `-`", shared_bucket_map);

    if (mode <= LoadingStrictnessLevel::SECONDARY_CREATE)
        createCatalogIfNotExists(metadata_, context_);
    loadBucketMap(context_);
}

StorageSharedCatalogMergeTree::~StorageSharedCatalogMergeTree()
{
    /// The applier schedules the task, and the task uses the applier: stop the applier first, then the task.
    if (tailer)
        tailer->stop();
    if (working_set_task)
        working_set_task->deactivate();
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

    const String table_metadata = ReplicatedMergeTreeTableMetadata(*this, std::make_shared<StorageInMemoryMetadata>(metadata)).toString()
        + "columns:\n" + metadata.getColumns().toString(true);

    WriteBufferFromOwnString table_record;
    writeChar(static_cast<char>(CATALOG_FORMAT_VERSION), table_record);
    writeVarUInt(CATALOG_FORMAT_VERSION, table_record);
    WriteBufferFromOwnString metadata_record;
    writeChar(static_cast<char>(CATALOG_FORMAT_VERSION), metadata_record);
    writeStringBinary(table_metadata, metadata_record);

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
    create(paths.metadata(), metadata_record.str());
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
    using namespace SharedCatalog;
    working_set_task = getContext()->getSchedulePool()->createTask(
        getStorageID(), getStorageID().getFullTableName() + " (SharedCatalog working set)", [this] { runWorkingSetTask(); });
    /// A new task is active: the applied callback would run it once per group of the replay below, concurrently with
    /// the startup that builds the working set at the tip anyway. It starts after that build.
    working_set_task->deactivate();

    /// The applier starts from an empty state at entry 0 of the log. A table whose log is truncated
    /// (`truncated_below > 0`) needs its snapshot (design section 5.8): the applier reports `Truncated`, the table
    /// does not serve, and the start from a snapshot of work item `P1.17` loads it and calls `resetFromState`, which
    /// rebuilds the working set like any other change of the applied state.
    const double prob = keeper_fault_injection_probability;
    const UInt64 seed = keeper_fault_injection_seed;
    tailer = std::make_unique<CatalogLogTailer>(
        *catalog_paths,
        CatalogLogTailer::FaultInjectingZooKeeperGetter(
            [node = catalog_node, prob, seed, logger = log.load()]()
            {
                return ZooKeeperWithFaultInjection::createInstance(
                    prob, seed, node->getZooKeeper(), "CatalogLogTailer", logger);
            }));
    tailer->setAppliedCallback([this] { working_set_task->schedule(); });

    /// `loadDataParts`: catch up with the log and build the working set before the table is used. Keeper may be
    /// unavailable while the server starts; the table must still start, it then serves once the background task has
    /// built the working set, and a query that comes first builds it itself or fails (`syncWorkingSetForQuery`).
    try
    {
        const auto status = tailer->syncAndApplyToTip();
        if (status == CatalogTailerStatus::Running)
            syncWorkingSet();
        else
            LOG_ERROR(log, "The catalog of the table is not applied at startup (status {}), the table does not serve", static_cast<int>(status));
    }
    catch (...)
    {
        tryLogCurrentException(log, "Cannot load the parts of the table from its catalog at startup, retrying in the background");
    }

    tailer->start();
    working_set_task->activateAndSchedule();
}

void StorageSharedCatalogMergeTree::shutdown(bool)
{
    if (tailer)
        tailer->stop();
    if (working_set_task)
        working_set_task->deactivate();
}

void StorageSharedCatalogMergeTree::checkCatalogTableMetadata(const SharedCatalog::CatalogState & state) const
{
    /// The table metadata of the `CREATE_TABLE` group, or of the last `ALTER_METADATA` group (protocol section 5.1),
    /// followed by the columns, as `createCatalogIfNotExists` writes it. Every node writes parts by its own definition
    /// of the table, so a node whose sorting key, granularity, indices or columns differ from the catalog's would commit
    /// parts that the other nodes read wrong: it must not use the table. `ALTER` is not implemented yet, so the local
    /// definition must equal the catalog's.
    static constexpr std::string_view columns_marker = "columns:\n";
    const String & raw = state.metadata();
    const auto columns_pos = raw.find(columns_marker);
    if (columns_pos == String::npos)
        throw Exception(ErrorCodes::CORRUPTED_DATA, "The table metadata of table {} in its catalog has no columns", getStorageID().getNameForLogs());

    const auto metadata_snapshot = getInMemoryMetadataPtr(/*context=*/ nullptr, /*bypass_metadata_cache=*/ false);
    const auto from_catalog = ReplicatedMergeTreeTableMetadata::parseAndNormalize(
        raw.substr(0, columns_pos),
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

    const auto catalog_columns = ColumnsDescription::parse(raw.substr(columns_pos + columns_marker.size()));
    if (catalog_columns != metadata_snapshot->getColumns())
        throw Exception(ErrorCodes::INCOMPATIBLE_COLUMNS, "The columns of table {} differ from its catalog: {} in the catalog, {} in the table",
            getStorageID().getNameForLogs(), catalog_columns.toString(true), metadata_snapshot->getColumns().toString(true));
}

MergeTreeData::MutableDataPartPtr StorageSharedCatalogMergeTree::loadPartFromCatalog(const SharedCatalog::CatalogPartRecord & record) const
{
    using namespace SharedCatalog;
    if (record.kind != CatalogPartKind::Regular)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Part {} of table {} is a patch part, which is not implemented yet for {} (work item P2.8)",
            record.part_uuid, getStorageID().getNameForLogs(), getName());
    if (record.storage_type != CatalogPartStorageType::PlainObject)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Part {} of table {} has a manifest in the omap layout, which is not implemented yet (work item P1R.13)",
            record.part_uuid, getStorageID().getNameForLogs());

    /// The name follows from the record (protocol section 3.1): the block range and level, and the data version as
    /// the mutation version when it is not the minimum block, as for any `MergeTree` part.
    MergeTreePartInfo info(
        record.partition_id,
        static_cast<Int64>(record.min_block),
        static_cast<Int64>(record.max_block),
        record.level,
        record.data_version == record.min_block ? 0 : static_cast<Int64>(record.data_version));
    const String name = info.getPartNameV1();

    /// Nothing in storage depends on the name: the part directory is the name only for the paths of the caches.
    auto part_storage = std::make_shared<DataPartStorageFromManifest>(
        getRelativeDataPath(), name, manifest_store, Blobset::manifestKey(record.manifest_blobset, record.part_uuid), object_storage);

    auto part = MergeTreeDataPartBuilder(*this, name, part_storage, getReadSettings(), PartDirIntent::OpenExisting)
        .withPartInfo(info)
        .withPartFormatFromDisk()
        .build();
    part->loadColumnsChecksumsIndexes(/*require_columns_checksums=*/ true, /*check_consistency=*/ true);

    /// The record and the manifest are written by the same attempt: a difference is corruption (fail closed).
    if (part->rows_count != record.rows)
        throw Exception(ErrorCodes::CORRUPTED_DATA, "Part {} ({}) of table {} has {} rows in its manifest and {} in its catalog record",
            name, record.part_uuid, getStorageID().getNameForLogs(), part->rows_count, record.rows);
    if (part->uuid != UUIDHelpers::Nil && part->uuid != record.part_uuid)
        throw Exception(ErrorCodes::CORRUPTED_DATA, "Part {} of table {} has UUID {} in its manifest and {} in its catalog record",
            name, getStorageID().getNameForLogs(), part->uuid, record.part_uuid);
    part->uuid = record.part_uuid;
    part->modification_time = static_cast<time_t>(record.creation_time_sec);
    return part;
}

void StorageSharedCatalogMergeTree::syncWorkingSet()
{
    using namespace SharedCatalog;
    std::lock_guard sync_lock(working_set_mutex);

    auto & catalog_tailer = getTailer();
    const auto applied = catalog_tailer.appliedPosition();
    if (!applied || applied == working_set_position)
        return;

    const CatalogState state = catalog_tailer.stateSnapshot();
    if (!working_set_position)
    {
        /// Before its `CREATE_TABLE` group the table has neither metadata nor parts: build at a later position.
        if (state.metadata().empty())
            return;
        checkCatalogTableMetadata(state);
    }

    const auto & active_records = state.activeParts();

    MapWithMemoryTracking<UUID, DataPartPtr> current;
    DataPartsVector to_remove;
    for (const auto & part : getDataPartsVectorForInternalUsage({DataPartState::Active}))
    {
        if (part->uuid == UUIDHelpers::Nil || !current.emplace(part->uuid, part).second)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Part {} of table {} has no UUID or a UUID of another part ({})",
                part->name, getStorageID().getNameForLogs(), part->uuid);
        if (!active_records.contains(part->uuid))
            to_remove.push_back(part);
    }

    /// Loading reads the manifests, outside the parts lock.
    MutableDataPartsVector to_add;
    for (const auto & [part_uuid, record] : active_records)
    {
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

    if (!to_add.empty() || !to_remove.empty())
    {
        auto parts_lock = lockParts();
        /// Removed first: the active parts of the state never intersect, but a new part may cover a removed one. If
        /// adding fails, the removed parts stay outdated and the next sync, still behind the applied position, adds
        /// the new ones again.
        removePartsFromWorkingSet(nullptr, to_remove, /*clear_without_timeout=*/ true, parts_lock);
        addLoadedPartsToWorkingSet(to_add, parts_lock);
    }

    working_set_position = state.position();
    LOG_DEBUG(log, "The working set is at catalog position {}: {} parts loaded, {} parts outdated, {} active",
        *working_set_position, to_add.size(), to_remove.size(), active_records.size());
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
    if (status != CatalogTailerStatus::Running)
        throw Exception(ErrorCodes::TABLE_IS_READ_ONLY,
            "The catalog of table {} is not applied (status {}{}): the table does not serve",
            getStorageID().getNameForLogs(), static_cast<int>(status),
            status == CatalogTailerStatus::Truncated ? ", the log is truncated and the start from a snapshot is work item P1.17" : "");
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
    if (!getDataPartsVectorForInternalUsage({DataPartState::Outdated}).empty())
        working_set_task->scheduleAfter(1000);
}

std::optional<UInt64> StorageSharedCatalogMergeTree::totalRows(ContextPtr) const
{
    {
        std::lock_guard sync_lock(working_set_mutex);
        if (!tailer || !working_set_position || tailer->status() != SharedCatalog::CatalogTailerStatus::Running)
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
    UInt64 res = 0;
    auto lock = readLockParts();
    for (const auto & part : getDataPartsStateRange(DataPartState::Active, MergeTreePartInfo::Kind::Regular))
        res += part->getBytesOnDisk();
    return res;
}

std::optional<UInt64> StorageSharedCatalogMergeTree::totalBytesUncompressed(const Settings &) const
{
    UInt64 res = 0;
    auto lock = readLockParts();
    for (const auto & part : getDataPartsStateRange(DataPartState::Active, MergeTreePartInfo::Kind::Regular))
        res += part->getBytesUncompressedOnDisk();
    return res;
}

SharedCatalog::CatalogLogTailer & StorageSharedCatalogMergeTree::getTailer() const
{
    if (!tailer)
        throw Exception(ErrorCodes::TABLE_IS_READ_ONLY, "Table {} is not started: its catalog log applier is not running", getStorageID().getNameForLogs());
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
    /// The parts of the working set, at least at the position the applier has applied when the query starts. The
    /// per-query pin of the catalog position and `scmt_min_catalog_version` are the read path of `P1.13`.
    syncWorkingSetForQuery();

    QueryPlanPtr plan = MergeTreeDataSelectExecutor(*this).read(
        column_names,
        storage_snapshot,
        query_info,
        local_context,
        max_block_size,
        num_streams,
        /*max_block_numbers_to_read=*/ nullptr,
        /*enable_parallel_reading=*/ false);

    if (plan)
        query_plan = std::move(*plan);
}

SinkToStoragePtr StorageSharedCatalogMergeTree::write(
    const ASTPtr & /*query*/, const StorageMetadataPtr & metadata_snapshot, ContextPtr local_context, bool /*async_insert*/)
{
    /// `async_insert` follows the setting, also for an `INSERT SELECT`. The sink refuses the chunks that come from the
    /// asynchronous insert queue (work item `P1.10`).
    catalog_node->checkNotZombie();
    getTailer();
    return std::make_shared<SharedCatalogMergeTreeSink>(
        *this, metadata_snapshot, local_context->getSettingsRef()[Setting::max_partitions_per_insert_block], local_context);
}

void StorageSharedCatalogMergeTree::throwNotImplemented(const char * operation) const
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "{} is not implemented yet for {}", operation, getName());
}

void StorageSharedCatalogMergeTree::alter(const AlterCommands &, ContextPtr, AlterLockHolder &, DDLGuardPtr &)
{
    /// The catalog log is authoritative for the metadata of the table (design section 9.2).
    throwNotImplemented("`ALTER`");
}

Pipe StorageSharedCatalogMergeTree::alterPartition(
    const StorageMetadataPtr & metadata_snapshot, const PartitionCommands & commands, ContextPtr query_context)
{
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
            case PartitionCommand::DROP_PARTITION:
                /// `MergeTreeData` checks the part or partition against the working set before the drop
                /// (`checkPartCanBeDropped`): it must contain what other nodes committed before the query.
                if (!command.detach)
                    syncWorkingSetToCatalogTip();
                break;
            default:
                break;
        }
    }

    return MergeTreeData::alterPartition(metadata_snapshot, commands, query_context);
}

void StorageSharedCatalogMergeTree::truncate(const ASTPtr &, const StorageMetadataPtr &, ContextPtr query_context, TableExclusiveLockHolder &)
{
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

void StorageSharedCatalogMergeTree::commitDrop(SharedCatalog::DropCommitRequest request, const ContextPtr & query_context)
{
    using namespace SharedCatalog;
    catalog_node->checkNotZombie();
    auto & catalog_tailer = getTailer();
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
    syncWorkingSet();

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

MutationCounters StorageSharedCatalogMergeTree::getMutationCounters() const
{
    return {};
}

std::map<std::string, MutationCommands> StorageSharedCatalogMergeTree::getUnfinishedMutationCommands() const
{
    return {};
}

std::vector<MergeTreeMutationStatus> StorageSharedCatalogMergeTree::getMutationsStatus() const
{
    return {};
}

MergeTreeData::MutationsSnapshotPtr StorageSharedCatalogMergeTree::getMutationsSnapshot(const IMutationsSnapshot::Params & params) const
{
    return std::make_shared<SharedCatalogMutationsSnapshot>(params);
}

CursorPromotersMap StorageSharedCatalogMergeTree::buildPromoters()
{
    throwNotImplemented("Streaming reads");
}

void StorageSharedCatalogMergeTree::dropPartNoWaitNoThrow(const String &)
{
    /// Must not throw. There is no part to drop until the engine can hold parts.
}

void StorageSharedCatalogMergeTree::dropPart(const String & part_name, bool detach, ContextPtr query_context)
{
    if (detach)
        throwNotImplemented("`DETACH PART` (work item P5.3)");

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
    if (detach)
        throwNotImplemented("`DETACH PARTITION` (work item P5.3)");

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
        request.partitions.push_back(getPartitionIDFromQuery(partition, query_context));
    }
    commitDrop(std::move(request), query_context);
}

PartitionCommandsResultInfo StorageSharedCatalogMergeTree::attachPartition(
    const PartitionCommand &, const StorageMetadataPtr &, ContextPtr)
{
    throwNotImplemented("`ATTACH PARTITION`");
}

void StorageSharedCatalogMergeTree::replacePartitionFrom(const StoragePtr &, const ASTPtr &, bool, ContextPtr)
{
    throwNotImplemented("`REPLACE PARTITION`");
}

void StorageSharedCatalogMergeTree::movePartitionToTable(const StoragePtr &, const ASTPtr &, ContextPtr)
{
    throwNotImplemented("`MOVE PARTITION TO TABLE`");
}

bool StorageSharedCatalogMergeTree::partIsAssignedToBackgroundOperation(const DataPartPtr &) const
{
    return false;
}

void StorageSharedCatalogMergeTree::attachRestoredParts(
    MutableDataPartsVector &&, const ContextPtr &, const std::optional<ZooKeeperRetriesInfo> &)
{
    throwNotImplemented("`RESTORE`");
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
