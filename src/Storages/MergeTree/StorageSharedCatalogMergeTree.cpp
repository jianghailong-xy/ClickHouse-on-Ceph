#include <Storages/MergeTree/StorageSharedCatalogMergeTree.h>

#include <Common/Exception.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/logger_useful.h>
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
#include <Storages/MergeTree/MergeTreeDataSelectExecutor.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/MergeTree/ReplicatedMergeTreeTableMetadata.h>
#include <Storages/MergeTree/SharedCatalog/CatalogKeeper.h>
#include <Storages/MergeTree/SharedCatalog/CatalogLogEntry.h>
#include <Storages/MergeTree/SharedCatalog/CatalogLogTailer.h>
#include <Storages/MergeTree/SharedCatalog/CatalogNode.h>
#include <Storages/MergeTree/SharedCatalog/CatalogState.h>
#include <Storages/MergeTree/SharedCatalog/FaultInjectingObjectStorage.h>
#include <Storages/MergeTree/SharedCatalog/ICatalogMetaStore.h>
#include <Storages/MergeTree/SharedCatalog/PartManifestStorePlain.h>
#include <Storages/MergeTree/SharedCatalog/ReaderRegistration.h>
#include <Storages/MergeTree/SharedCatalogMergeTreeSink.h>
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
    extern const int NOT_IMPLEMENTED;
    extern const int SUPPORT_IS_DISABLED;
    extern const int TABLE_IS_READ_ONLY;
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
    if (tailer)
        tailer->stop();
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
    tailer->start();
}

void StorageSharedCatalogMergeTree::shutdown(bool)
{
    if (tailer)
        tailer->stop();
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
    /// The parts of the working set. The per-query pin of the catalog position, `scmt_min_catalog_version`, and the
    /// parts committed by other nodes are the read path of `P1.13`, on top of the catalog loading of `P1.8`.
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
            default:
                break;
        }
    }

    return MergeTreeData::alterPartition(metadata_snapshot, commands, query_context);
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

void StorageSharedCatalogMergeTree::dropPart(const String &, bool, ContextPtr)
{
    throwNotImplemented("`DROP PART`");
}

void StorageSharedCatalogMergeTree::dropPartition(const ASTPtr &, bool, ContextPtr)
{
    throwNotImplemented("`DROP PARTITION`");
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
