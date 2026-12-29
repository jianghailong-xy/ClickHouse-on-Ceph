/// `ATTACH PARTITION FROM`, `REPLACE PARTITION FROM` and `MOVE PARTITION TO TABLE` of `SharedCatalogMergeTree` (work item `P5.4`;
/// design sections 5.6 and 5.7; protocol sections 9.2 to 9.5 and 9.9).
///
/// A multi-step operation pins a position of the source table and references the blobsets of the source parts, so that merges
/// and drops do not delete the data while it is used. Every new part gets a manifest of its own, in a new blobset of the target:
/// the block numbers and the metadata version of the source part are not valid there. If both tables keep their data in the same
/// place (one Keeper cluster, disk and objects namespace), the manifest refers to the objects of the source part and nothing is
/// copied; otherwise (another tenant or disk) the data is copied. One final commit then adds all parts:
///  - `M-OP-COMMIT-ATTACH` or `M-OP-COMMIT-REPLACE`, guarded by the operation in the source table (`OperationCommit`);
///  - `M-ATTACH-COPY` if the tables are on different Keeper clusters, guarded by a `copy` operation in the target table, and
///    then `M-OP-DONE` in the source table (`AttachCommit`);
///  - `M-OP-COMMIT-MOVE` (`OperationCommit`), which also takes the parts out of the source table. Tables on different Keeper clusters
///    are refused.

#include <Storages/MergeTree/StorageSharedCatalogMergeTree.h>

#include <Common/CurrentThread.h>
#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/ProfileEventsScope.h>
#include <Common/Stopwatch.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/assert_cast.h>
#include <Common/logger_useful.h>
#include <Common/scope_guard_safe.h>
#include <Core/Settings.h>
#include <Core/UUID.h>
#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage.h>
#include <IO/ReadBufferFromFileBase.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromFileBase.h>
#include <Interpreters/Context.h>
#include <Interpreters/PartLog.h>
#include <Interpreters/ProcessList.h>
#include <Parsers/ASTPartition.h>
#include <Storages/MergeTree/Compaction/MergePredicates/SharedCatalogMergePredicate.h>
#include <Storages/MergeTree/Compaction/PartsCollectors/SharedCatalogPartsCollector.h>
#include <Storages/MergeTree/DataPartStorageFromManifest.h>
#include <Storages/MergeTree/MergeTreeDataPartBuilder.h>
#include <Storages/MergeTree/MergeTreePartition.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/MergeTree/PartitionOfAdoptedParts.h>
#include <Storages/MergeTree/PatchParts/PatchPartsUtils.h>
#include <Storages/MergeTree/SharedCatalog/AdoptedPart.h>
#include <Storages/MergeTree/SharedCatalog/AttachCommit.h>
#include <Storages/MergeTree/SharedCatalog/BlobsetJournal.h>
#include <Storages/MergeTree/SharedCatalog/BucketMap.h>
#include <Storages/MergeTree/SharedCatalog/CatalogLogTailer.h>
#include <Storages/MergeTree/SharedCatalog/CatalogNode.h>
#include <Storages/MergeTree/SharedCatalog/CatalogState.h>
#include <Storages/MergeTree/SharedCatalog/CommitRecord.h>
#include <Storages/MergeTree/SharedCatalog/DropCommit.h>
#include <Storages/MergeTree/SharedCatalog/InsertCommit.h>
#include <Storages/MergeTree/SharedCatalog/MultiStepOperation.h>
#include <Storages/MergeTree/SharedCatalog/OperationCommit.h>
#include <Storages/StorageProxy.h>

#include <algorithm>
#include <ctime>
#include <limits>

namespace DB
{

namespace ErrorCodes
{
    extern const int ABORTED;
    extern const int BAD_ARGUMENTS;
    extern const int CORRUPTED_DATA;
    extern const int NOT_IMPLEMENTED;
    extern const int SUPPORT_IS_DISABLED;
    extern const int TABLE_IS_READ_ONLY;
    extern const int TIMEOUT_EXCEEDED;
    extern const int TOO_MANY_PARTS;
    extern const int UNKNOWN_STATUS_OF_TRANSACTION;
}

namespace FailPoints
{
    extern const char scmt_attach_from_another_cluster[];
    extern const char scmt_op_before_final_commit[];
    extern const char scmt_op_after_final_commit[];
}

namespace Setting
{
    extern const SettingsBool allow_replace_partition_from_empty_source;
    extern const SettingsUInt64 insert_keeper_max_retries;
    extern const SettingsSeconds lock_acquire_timeout;
    extern const SettingsUInt64 max_parts_to_move;
}

namespace
{

/// How long the statement waits for this node to apply a position that is in the log.
constexpr UInt64 APPLY_TIMEOUT_MS = 300'000;

/// How often `MOVE PARTITION TO TABLE` chooses its parts again. Every time, another commit changed the partition meanwhile.
constexpr size_t MAX_NEW_SOURCE_BASES = 100;

/// The parts of a pinned position of the source table that the statement takes over, in the order of their block numbers.
struct SourceParts
{
    VectorWithMemoryTracking<SharedCatalog::CatalogPartRecord> records;
    VectorWithMemoryTracking<UUID> blobsets;
};

/// Throws if the parts do not have the data that a query on the source table returns: a new part gets another block number, which
/// the versions of patch parts would not match (I-PATCH), and nobody converts a part of another table to a new layout. `last_block`:
/// only parts that have data from up to this block number.
SourceParts selectSourceParts(
    const SharedCatalog::CatalogState & state,
    const std::optional<String> & partition_id,
    UInt64 last_block,
    const String & table_name,
    const String & statement)
{
    using namespace SharedCatalog;
    SourceParts source;
    MapWithMemoryTracking<String, UInt64> min_data_versions;
    UInt64 min_data_version = std::numeric_limits<UInt64>::max();
    for (const auto & [_, record] : state.activeParts())
    {
        if (record.kind != CatalogPartKind::Regular || (partition_id && record.partition_id != *partition_id) || record.min_block > last_block)
            continue;
        source.records.push_back(record);
        source.blobsets.insert(source.blobsets.end(), record.blobsets.begin(), record.blobsets.end());
        auto & min_version = min_data_versions.emplace(record.partition_id, record.data_version).first->second;
        min_version = std::min(min_version, record.data_version);
        min_data_version = std::min(min_data_version, record.data_version);
    }
    std::sort(source.records.begin(), source.records.end(), [](const auto & lhs, const auto & rhs)
    {
        return catalogPartInfoFromRecord(lhs) < catalogPartInfoFromRecord(rhs);
    });

    for (const auto & [_, record] : state.activeParts())
    {
        if (record.kind != CatalogPartKind::Patch)
            continue;
        const String base_partition_id = basePartitionIdOf(record);
        if (const auto it = min_data_versions.find(base_partition_id); it != min_data_versions.end() && it->second < record.data_version)
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
                "Cannot execute `{}`: partition {} of table {} has lightweight updates that are not applied to its parts. "
                "Apply them with `ALTER TABLE ... APPLY PATCHES SETTINGS mutations_sync = 2` and retry the statement",
                statement, base_partition_id, table_name);
    }
    for (const auto & [version, mutation] : state.pendingMutations())
        if (mutation.is_conversion && min_data_version < version)
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
                "Cannot execute `{}`: an `ALTER` of table {} still converts its parts (mutation {}, see `system.mutations`). "
                "Wait until it is done and retry the statement", statement, table_name, version);
    return source;
}

}

SharedCatalog::Blobset StorageSharedCatalogMergeTree::createBlobsetOfOperation(
    const char * kind, const ContextPtr & query_context, size_t max_retries) const
{
    const auto get_zookeeper = makeCatalogZooKeeperGetter(catalog_node, query_context, "SharedCatalogOperationIntent");
    /// As for an insert, an intent with an unknown outcome is never sent again with the same UUID (protocol section 3.7).
    for (size_t attempt = 0;; ++attempt)
    {
        try
        {
            return SharedCatalog::Blobset::create(
                *get_zookeeper(), catalog_node->root(), catalog_node->registry(), getStorageID().uuid, kind,
                disk_name, object_storage->getObjectsNamespace());
        }
        catch (const Coordination::Exception & e)
        {
            if (!Coordination::isHardwareError(e.code) || attempt >= max_retries)
                throw;
            LOG_INFO(log, "M-INTENT of an operation ({}) failed with a hardware error (attempt {}), retrying with a new blobset: {}",
                kind, attempt + 1, e.message());
        }
    }
}

MergeTreeData::MutableDataPartPtr StorageSharedCatalogMergeTree::loadWrittenPart(
    const MergeTreePartInfo & info,
    const UUID & part_uuid,
    const String & part_dir,
    const String & manifest_key,
    const StorageInMemoryMetadata & metadata) const
{
    auto part_storage = std::make_shared<DataPartStorageFromManifest>(
        getRelativeDataPath(), part_dir, manifest_store, manifest_key, object_storage);
    auto part = MergeTreeDataPartBuilder(*this, info.getPartNameV1(), part_storage, getReadSettings(), PartDirIntent::OpenExisting)
        .withPartInfo(info)
        .withPartFormatFromDisk()
        .build();
    part->is_temp = false;
    /// Checks the sizes of the files, and that the partition ID is that of the partition key of this table.
    part->loadColumnsChecksumsIndexes(/*require_columns_checksums=*/ true, /*check_consistency=*/ true);
    part->uuid = part_uuid;

    /// Not loaded from a sealed manifest, see `loadPartFromCatalog`.
    if (metadata.hasAnyTTL() && part_storage->existsFile("ttl.txt"))
    {
        SharedCatalog::CatalogPartRecord ttl;
        auto in = part_storage->readFile("ttl.txt", getReadSettings(), std::nullopt);
        readStringUntilEOF(ttl.ttl_infos, *in);
        part->ttl_infos = SharedCatalogPartsCollector::parseCatalogTTLInfos(ttl);
    }
    return part;
}

SharedCatalog::CatalogPartRecord StorageSharedCatalogMergeTree::makeRecordOfWrittenPart(
    const IMergeTreeDataPart & part,
    const DataPartStorageFromManifest & part_storage,
    const SharedCatalog::Blobset & blobset,
    const StorageInMemoryMetadata & metadata,
    UInt64 layout_version) const
{
    using namespace SharedCatalog;
    CatalogPartRecord record;
    record.part_uuid = part.uuid;
    record.partition_id = part.info.getPartitionId();
    record.bucket = 0;
    record.kind = CatalogPartKind::Regular;
    record.has_explicit_range = false;
    record.level = part.info.level;
    record.metadata_version = static_cast<UInt64>(metadata.getMetadataVersion());
    record.layout_version = layout_version;
    record.rows = part.rows_count;
    record.bytes = part.getBytesOnDisk();
    SharedCatalogPartsCollector::fillCatalogTTLFields(record, part, metadata);
    SharedCatalogPartsCollector::fillCatalogExistingRows(record, part);
    for (const auto & [projection_name, _] : part.getProjectionParts())
        record.projections.push_back(projection_name);
    record.storage_type = CatalogPartStorageType::PlainObject;
    record.creation_time_sec = static_cast<UInt64>(::time(nullptr));
    record.manifest_blobset = blobset.id();
    record.manifest_checksum = part_storage.getManifestChecksum();
    record.blobsets.push_back(blobset.id());
    for (const auto & referenced : part_storage.getReferencedBlobsets())
        if (referenced != blobset.id())
            record.blobsets.push_back(referenced);
    return record;
}

MergeTreeData::MutableDataPartPtr StorageSharedCatalogMergeTree::writeAdoptedPart(
    const DataPartPtr & source_part,
    const MergeTreePartition * adopted_partition,
    bool share_objects,
    const SharedCatalog::BlobsetJournal & journal,
    const UUID & part_uuid,
    const StorageMetadataPtr & metadata_snapshot,
    UInt64 layout_version,
    const ContextPtr & query_context,
    SharedCatalog::CatalogPartRecord & record) const
{
    using namespace SharedCatalog;
    const auto read_settings = query_context->getReadSettings();
    const auto write_settings = query_context->getWriteSettings();
    const auto & source_storage = assert_cast<const DataPartStorageFromManifest &>(source_part->getDataPartStorage());

    const String part_dir = fmt::format("tmp_attach_{}", part_uuid);
    DataPartStorageFromManifest part_storage(
        getRelativeDataPath(), part_dir, manifest_store, journal, part_uuid, object_storage, /*fail_blob_write_after_n_=*/ 1,
        share_objects ? DataPartStorageFromManifest::WriteKind::RestoreInPlace : DataPartStorageFromManifest::WriteKind::RestoreCopy);
    part_storage.createDirectories();
    if (share_objects)
        referToFiles(source_storage, part_storage);
    else
        copyFiles(source_storage, part_storage, read_settings, write_settings, [&query_context]
        {
            if (auto process_list_element = query_context->getProcessListElementSafe())
                process_list_element->checkTimeLimit();
        });

    MergeTreePartInfo info = source_part->info;
    if (adopted_partition)
    {
        /// The files that depend on the partition key, as in `MergeTreeData::cloneAndLoadDataPart`.
        info = MergeTreePartInfo(
            adopted_partition->getID(metadata_snapshot->getPartitionKey().sample_block), info.min_block, info.max_block, info.level, info.mutation);

        MergeTreeDataPartChecksums checksums = source_part->checksums;
        const auto source_columns = getMinMaxColumns(
            *source_part->getMetadataSnapshot(), source_part->storage.getSettings(), MergeTreePartMinMaxIndexColumns::PARTITION_KEY_ONLY);
        const auto columns = getMinMaxColumns(*metadata_snapshot, getSettings(), MergeTreePartMinMaxIndexColumns::PARTITION_KEY_ONLY).getNameSet();
        for (const auto & column : source_columns)
        {
            if (columns.contains(column.name))
                continue;
            const String file_name = "minmax_" + MergeTreePartMinMaxIndex::getFileColumnName(column.name, source_part->checksums) + ".idx";
            part_storage.removeFileIfExists(file_name);
            checksums.files.erase(file_name);
        }

        checksums.files.erase("partition.dat");
        part_storage.removeFileIfExists("partition.dat");
        /// Nothing is written if this table has no partition key.
        if (auto out = adopted_partition->store(metadata_snapshot, getContext(), part_storage, checksums, write_settings))
            out->finalize();

        auto out = part_storage.writeFile("checksums.txt", 4096, WriteMode::Rewrite, write_settings);
        checksums.write(*out);
        out->finalize();
    }
    writeFilesOfNewTable(source_part->info, metadata_snapshot->getMetadataVersion(), part_storage, read_settings, write_settings);
    part_storage.commitTransaction();

    info.level = getLevelForAdoptedPart(source_part->storage, info.level);
    auto part = loadWrittenPart(info, part_uuid, part_dir, journal.manifestKey(part_uuid), *metadata_snapshot);
    if (part->rows_count != source_part->rows_count)
        throw Exception(ErrorCodes::CORRUPTED_DATA, "The new part {} has {} rows, but its source part {} of table {} has {}",
            part_uuid, part->rows_count, source_part->name, source_part->storage.getStorageID().getNameForLogs(), source_part->rows_count);
    record = makeRecordOfWrittenPart(*part, part_storage, journal.blobset(), *metadata_snapshot, layout_version);
    return part;
}

void StorageSharedCatalogMergeTree::replacePartitionFrom(
    const StoragePtr & source_table, const ASTPtr & partition, bool replace, ContextPtr query_context)
{
    using namespace SharedCatalog;
    auto component_guard = Coordination::setCurrentComponent("StorageSharedCatalogMergeTree::replacePartitionFrom");
    const auto & settings = query_context->getSettingsRef();
    const char * command = replace ? "REPLACE" : "ATTACH";
    const char * kind = replace ? "replace" : "attach";
    const size_t max_retries = settings[Setting::insert_keeper_max_retries];

    /// Another engine keeps its parts elsewhere, and nothing here protects them.
    const auto source = std::dynamic_pointer_cast<StorageSharedCatalogMergeTree>(resolveStorageProxyLoading(source_table));
    if (!source)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
            "`{} PARTITION FROM` into {} is supported only from a table of the `SharedCatalogMergeTree` family, got {}. "
            "Use `INSERT INTO ... SELECT`", command, getName(), source_table->getName());
    const String source_name = source->getStorageID().getNameForLogs();
    const String table_name = getStorageID().getNameForLogs();

    auto lock = lockForShare(query_context->getCurrentQueryId(), settings[Setting::lock_acquire_timeout]);
    auto source_lock = source->lockForShare(query_context->getCurrentQueryId(), settings[Setting::lock_acquire_timeout]);

    const bool is_all = partition->as<ASTPartition &>().all;
    if (is_all && replace)
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "Only support DROP/DETACH/ATTACH PARTITION ALL currently");

    /// Every part and every `ALTER` committed before the statement, on any node; this also takes the metadata of the catalog into use.
    source->syncWorkingSetToCatalogTip();
    syncWorkingSetToCatalogTip();
    catalog_node->checkNotZombie();
    source->catalog_node->checkNotZombie();

    const auto source_metadata_handle = source->getInMemoryMetadataPtr(query_context, false);
    const auto metadata_handle = getInMemoryMetadataPtr(query_context, false);
    const StorageMetadataPtr source_metadata = source_metadata_handle;
    const StorageMetadataPtr metadata_snapshot = metadata_handle;
    if (source_metadata->hasUniqueKey())
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "REPLACE/ATTACH PARTITION FROM a source table with UNIQUE KEY is not supported");
    /// `ATTACH` accepts a more granular partition key, see `getPartitionOfAdoptedParts`.
    checkStructureAndGetMergeTreeData(*source, source_metadata, metadata_snapshot, /*allow_different_partition_key=*/ !replace);
    const bool different_partition_key = !hasSamePartitionKey(*source_metadata, *metadata_snapshot);

    /// Of the source table, and of this one unless the partition keys are different.
    std::optional<String> partition_id;
    if (!is_all)
    {
        partition_id = different_partition_key ? source->getPartitionIDFromQuery(partition, query_context) : getPartitionIDFromQuery(partition, query_context);
        if (isPatchPartitionId(*partition_id))
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Cannot {} partition '{}' of table {}: it holds the patch parts of lightweight updates", kind, *partition_id, source_name);
    }

    /// The new parts are written with this metadata, and the commit checks that it is still the layout of the table.
    auto & catalog_tailer = getTailer();
    const auto basis = catalog_tailer.commitBasis();
    if (!basis || catalog_tailer.status() != CatalogTailerStatus::Running)
        throw Exception(ErrorCodes::TABLE_IS_READ_ONLY, "The catalog of table {} is not applied: cannot attach parts", table_name);
    if (const UInt64 layout = layoutVersionOf(*metadata_snapshot); layout != basis->layout_version)
        throw Exception(ErrorCodes::ABORTED, "An `ALTER` changed the layout of table {} (layout version {}, now {}) at the start of `{} PARTITION FROM`; retry the statement",
            table_name, layout, basis->layout_version, command);

    Stopwatch watch;
    ProfileEventsScope profile_events_scope;

    /// 1. Pin the source, and take the parts of a state at or above the pinned position.
    auto & source_tailer = source->getTailer();
    const auto source_applied = source_tailer.appliedPosition();
    if (!source_applied || source_tailer.status() != CatalogTailerStatus::Running)
        throw Exception(ErrorCodes::TABLE_IS_READ_ONLY, "The catalog of table {} is not applied: cannot take its parts", source_name);
    MultiStepOperation::PinRequest pin_request;
    pin_request.kind = replace ? OperationKind::Replace : OperationKind::Attach;
    pin_request.owner = source->catalog_node->registry().owner();
    pin_request.own_records = source->catalog_node->registry().ownRecords();
    pin_request.applied_position = *source_applied;
    pin_request.target_table = getStorageID().uuid;
    if (replace)
        pin_request.target_partitions.push_back(*partition_id);
    const auto operation = MultiStepOperation::pin(
        source->catalog_node->root(), source->getStorageID().uuid, std::move(pin_request),
        source->makeCatalogZooKeeperGetter(source->catalog_node, query_context, "SharedCatalogAttachFrom"),
        makeOperationSettings(*source->getSettings(), max_retries), log.load());

    if (const auto wait = source_tailer.waitForPosition(operation->pinnedPosition(), APPLY_TIMEOUT_MS); wait != CatalogWaitResult::Reached)
        throw Exception(ErrorCodes::TIMEOUT_EXCEEDED, "This node did not apply the catalog of table {} up to the position {} of the operation (wait result {})",
            source_name, operation->pinnedPosition(), static_cast<int>(wait));
    const auto [source_state, source_entry] = source_tailer.stateSnapshotAndLastAppliedEntry();
    operation->checkSourcePosition(source_state.position().value());
    if (const UInt64 layout = source->layoutVersionOf(*source_metadata); layout != source_state.layoutVersion())
        throw Exception(ErrorCodes::ABORTED, "An `ALTER` changed the layout of table {} (layout version {}, now {}) at the start of `{} PARTITION FROM`; retry the statement",
            source_name, layout, source_state.layoutVersion(), command);
    const SourceParts source_parts = selectSourceParts(
        source_state, partition_id, std::numeric_limits<UInt64>::max(), source_name, fmt::format("{} PARTITION FROM", command));

    DataPartsVector parts;
    parts.reserve(source_parts.records.size());
    {
        MapWithMemoryTracking<UUID, DataPartPtr> loaded;
        for (const auto & part : source->getDataPartsVectorForInternalUsage())
            loaded.emplace(part->uuid, part);
        for (const auto & record : source_parts.records)
        {
            const auto it = loaded.find(record.part_uuid);
            DataPartPtr part = it != loaded.end() ? it->second : source->loadPartFromCatalog(record);
            /// It has no rows to attach, and no min-max index to find the partition with.
            if (different_partition_key && part->isEmpty())
                continue;
            if (!canReplacePartition(part))
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot {} partition '{}' because part '{}' has inconsistent granularity with table",
                    kind, record.partition_id, part->name);
            parts.push_back(std::move(part));
        }
    }

    if (parts.empty())
    {
        operation->abandon("the source has no parts");
        if (!replace)
            return;
        if (!settings[Setting::allow_replace_partition_from_empty_source])
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Source table {} has no parts in partition {}: refusing `REPLACE PARTITION` because it would "
                "silently drop the destination partition's data. "
                "Set `allow_replace_partition_from_empty_source = 1` to restore the previous behavior, "
                "or use `ALTER TABLE ... DROP PARTITION` if you intend to drop the destination data.",
                source_name, *partition_id);
        DropCommitRequest drop;
        drop.kind = DropCommitRequest::Kind::Range;
        drop.partitions.push_back(*partition_id);
        commitDrop(std::move(drop), query_context);
        return;
    }

    MapWithMemoryTracking<String, MergeTreePartition> adopted_partitions;
    if (different_partition_key)
    {
        MapWithMemoryTracking<String, DataPartsVector> parts_by_partition;
        for (const auto & part : parts)
            parts_by_partition[part->info.getPartitionId()].push_back(part);
        for (const auto & [source_partition_id, partition_parts] : parts_by_partition)
            adopted_partitions.emplace(source_partition_id,
                getPartitionOfAdoptedParts(partition_parts, *source, source_metadata, *this, metadata_snapshot, query_context));
    }

    /// 2. Reference their blobsets, so that the objects stay when the parts are removed from the source. The identity
    /// captured with `source_state` guards this and the final commit against a Keeper restore after source selection.
    if (!source_entry)
        throw Exception(ErrorCodes::TABLE_IS_READ_ONLY,
            "The source catalog of table {} has no verified log entry identity; retry the statement", source_name);
    operation->reference(source_parts.blobsets, source_entry);

    bool same_cluster = catalog_node == source->catalog_node;
    fiu_do_on(FailPoints::scmt_attach_from_another_cluster, { same_cluster = false; });
    const bool share_objects = same_cluster && disk_name == source->disk_name
        && object_storage->getObjectsNamespace() == source->object_storage->getObjectsNamespace();
    const auto get_zookeeper = makeCatalogZooKeeperGetter(catalog_node, query_context, "SharedCatalogAttachFrom");

    std::unique_ptr<MultiStepOperation> copy_operation;
    if (!same_cluster)
    {
        MultiStepOperation::StartRequest start_request;
        start_request.kind = OperationKind::Copy;
        start_request.owner = catalog_node->registry().owner();
        start_request.own_records = catalog_node->registry().ownRecords();
        copy_operation = MultiStepOperation::start(
            catalog_node->root(), getStorageID().uuid, std::move(start_request), get_zookeeper,
            makeOperationSettings(*getSettings(), max_retries), log.load());
    }

    /// 3. Write the new parts. They are not in the catalog before the final commit.
    const Blobset blobset = createBlobsetOfOperation(kind, query_context, max_retries);
    bool committed = false;
    SCOPE_EXIT_SAFE({
        /// Returns false if a commit that is not known to have applied did apply: then there is nothing to abandon. If it throws, the
        /// self-cleanup of the node abandons the blobset, which no writer tracks any more.
        if (!committed)
            InsertCommit::abandonOwn(get_zookeeper, catalog_node->root(), blobset, "the statement failed", max_retries, log.load());
    });

    const bool same_buckets = bucket_map->bucketCount() == source->bucket_map->bucketCount();
    MapWithMemoryTracking<UUID, UInt32> source_buckets;
    for (const auto & record : source_parts.records)
        source_buckets.emplace(record.part_uuid, record.bucket);

    const BlobsetJournal journal(blobset, meta_store);
    /// All of them are known now, so the first write to the journal records the keys of all manifests.
    VectorWithMemoryTracking<UUID> part_uuids;
    part_uuids.reserve(parts.size());
    for (size_t i = 0; i < parts.size(); ++i)
        journal.expectManifest(part_uuids.emplace_back(UUIDHelpers::generateV4()));

    MutableDataPartsVector new_parts;
    VectorWithMemoryTracking<CatalogPartRecord> records;
    new_parts.reserve(parts.size());
    records.reserve(parts.size());
    for (const auto & part : parts)
    {
        if (auto process_list_element = query_context->getProcessListElementSafe())
            process_list_element->checkTimeLimit();
        const MergeTreePartition * adopted_partition = different_partition_key ? &adopted_partitions.at(part->info.getPartitionId()) : nullptr;
        CatalogPartRecord record;
        new_parts.push_back(writeAdoptedPart(
            part, adopted_partition, share_objects, journal, part_uuids[records.size()], metadata_snapshot, basis->layout_version, query_context, record));
        if (same_buckets)
            record.bucket = source_buckets.at(part->uuid);
        records.push_back(std::move(record));
    }

    {
        /// The limits are checked for the statement as a whole, against the parts that this node knows, as for an insert.
        std::optional<MergeTreePartInfo> replaced_range;
        if (replace)
            replaced_range.emplace(
                *partition_id, 0, MergeTreePartInfo::MAX_BLOCK_NUMBER, MergeTreePartInfo::MAX_LEVEL, /*mutation_=*/ MergeTreePartInfo::MAX_BLOCK_NUMBER);
        auto parts_lock = lockParts();
        throwIfTableSizeLimitsExceededForReplacement(parts_lock, new_parts, replaced_range);
    }

    /// 4. The final commit.
    const UUID commit_id = UUIDHelpers::generateV4();
    const bool log_removed_parts = replace && getContext()->getPartLog() != nullptr;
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

    VectorWithMemoryTracking<String> replaced_partitions;
    if (replace)
        replaced_partitions.push_back(*partition_id);

    FailPointInjection::pauseFailPoint(FailPoints::scmt_op_before_final_commit);
    UInt64 position = 0;
    CommitRecorder recorder(*meta_store, catalog_node->root(), get_zookeeper, max_retries, ErrorCodes::UNKNOWN_STATUS_OF_TRANSACTION);
    if (same_cluster)
    {
        OperationCommitRequest request{
            .root = catalog_node->root(),
            .paths = *catalog_paths,
            .owner_node = catalog_node->registry().nodeId(),
            .owner_incarnation = catalog_node->registry().incarnation(),
            .basis = *basis,
            .commit_id = commit_id,
            .source_table = source->getStorageID().uuid,
            .operation_id = operation->id(),
            .replace = replace,
            .move = {},
            .partitions = replaced_partitions,
            .blobset = blobset,
            .parts = std::move(records),
        };
        position = OperationCommit(std::move(request), *operation, get_zookeeper, catalog_tailer, max_retries).run().position;
    }
    else
    {
        AttachCommitRequest request{
            .root = catalog_node->root(),
            .paths = *catalog_paths,
            .blobset = blobset,
            .owner_node = catalog_node->registry().nodeId(),
            .owner_incarnation = catalog_node->registry().incarnation(),
            .basis = *basis,
            .commit_id = commit_id,
            .parts = std::move(records),
            .in_place_backup = {},
            .copied_table = source->getStorageID().uuid,
            .replace = replace,
            .partitions = replaced_partitions,
        };
        position = AttachCommit(std::move(request), *copy_operation, /*batch_=*/ 0, get_zookeeper, catalog_tailer, max_retries).run().position;
    }
    committed = true;
    FailPointInjection::pauseFailPoint(FailPoints::scmt_op_after_final_commit);

    /// 5. Release the source. The new parts do not need the operation any more: if this fails, the operation is abandoned, and GC
    /// removes its references.
    try
    {
        if (copy_operation)
        {
            copy_operation->finishBatches();
            operation->markDone();
        }
        if (operation->state() == OperationState::Committed)
            operation->releaseAndFinish();
    }
    catch (...)
    {
        tryLogCurrentException(log.load(), fmt::format("Cannot release the operation {} of a committed `{} PARTITION FROM`", operation->id(), command));
    }

    LOG_INFO(log, "`{} PARTITION FROM` {} committed {} parts at catalog position {} (operation {}, pinned position {}, {})",
        command, source_name, new_parts.size(), position, operation->id(), operation->pinnedPosition(),
        share_objects ? "sharing the objects of the source" : "copying the data");

    /// Before the acknowledgement: from here on, a restore of Keeper cannot make GC delete the new parts (protocol section 8.11).
    recorder.record({blobset.id()});

    /// 6. The statement returns once the working set of this node has the parts.
    if (const auto wait = catalog_tailer.waitForPosition(position, APPLY_TIMEOUT_MS); wait != CatalogWaitResult::Reached)
        throw Exception(ErrorCodes::UNKNOWN_STATUS_OF_TRANSACTION,
            "The parts were committed to the catalog of table {} at position {}, but this node did not apply it (wait result {})",
            table_name, position, static_cast<int>(wait));
    if (log_removed_parts)
    {
        writeDroppedPartsLog(catalog_tailer.takeRemovedParts(commit_id), parts_before);
        /// A referenced part cannot leave memory below.
        parts_before.clear();
    }
    syncWorkingSet();
    removeOutdatedPartsAfterSync();

    const UInt64 elapsed_ns = watch.elapsed();
    const auto counters = profile_events_scope.getSnapshot();
    for (size_t i = 0; i < new_parts.size(); ++i)
    {
        /// The group ends at `position`, and its part nodes are the last ones of it.
        const auto block_number = static_cast<Int64>(2 * (position - new_parts.size() + 1 + i));
        const auto & info = new_parts[i]->info;
        writeNewPartLog(
            new_parts[i], MergeTreePartInfo(info.getPartitionId(), block_number, block_number, info.level).getPartNameV1(),
            elapsed_ns, counters, /*deduplication_block_ids=*/ {});
    }

    if (!replace)
        return;
    try
    {
        DropCommit::clearDeduplication(get_zookeeper, *catalog_paths, position, /*table_wide=*/ false, replaced_partitions, max_retries, log.load());
    }
    catch (Exception & e)
    {
        e.addMessage("`REPLACE PARTITION FROM` was committed to table {} at catalog position {}, but the deduplication hashes of the partition were "
            "not cleared: an identical insert into it is deduplicated until they are", table_name, position);
        throw;
    }
}

void StorageSharedCatalogMergeTree::movePartitionToTable(const StoragePtr & dest_table, const ASTPtr & partition, ContextPtr query_context)
{
    using namespace SharedCatalog;
    auto component_guard = Coordination::setCurrentComponent("StorageSharedCatalogMergeTree::movePartitionToTable");
    const auto & settings = query_context->getSettingsRef();
    const size_t max_retries = settings[Setting::insert_keeper_max_retries];

    const auto target = std::dynamic_pointer_cast<StorageSharedCatalogMergeTree>(resolveStorageProxyLoading(dest_table));
    if (!target)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
            "`MOVE PARTITION TO TABLE` from {} is supported only to a table of the `SharedCatalogMergeTree` family, got {}. "
            "Use `INSERT INTO ... SELECT` and `DROP PARTITION`", getName(), dest_table->getName());
    const String source_name = getStorageID().getNameForLogs();
    const String target_name = target->getStorageID().getNameForLogs();

    auto lock = lockForShare(query_context->getCurrentQueryId(), settings[Setting::lock_acquire_timeout]);
    auto target_lock = target->lockForShare(query_context->getCurrentQueryId(), settings[Setting::lock_acquire_timeout]);

    /// Every part and every `ALTER` committed before the statement, on any node; this also takes the metadata of the catalog into use.
    syncWorkingSetToCatalogTip();
    target->syncWorkingSetToCatalogTip();
    catalog_node->checkNotZombie();
    target->catalog_node->checkNotZombie();
    target->assertNotReadonly(ReadonlyCheck::Applied);

    /// The rows change the table in one `multi`, which one Keeper cluster has to apply. With two commits there would be a moment with
    /// the rows in both tables or in neither of them.
    bool same_cluster = catalog_node == target->catalog_node;
    fiu_do_on(FailPoints::scmt_attach_from_another_cluster, { same_cluster = false; });
    if (!same_cluster)
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
            "`MOVE PARTITION TO TABLE` is not supported between tables whose catalogs are in different Keeper clusters ({} and {}). "
            "Use `ATTACH PARTITION FROM` and `DROP PARTITION`", source_name, target_name);

    /// The same back-pressure as for an insert.
    target->delayInsertOrThrowIfNeeded(nullptr, query_context, /*allow_throw=*/ true);

    const auto metadata_handle = getInMemoryMetadataPtr(query_context, false);
    const auto target_metadata_handle = target->getInMemoryMetadataPtr(query_context, false);
    const StorageMetadataPtr metadata_snapshot = metadata_handle;
    const StorageMetadataPtr target_metadata = target_metadata_handle;
    if (target_metadata->hasUniqueKey())
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "MOVE PARTITION TO a destination table with UNIQUE KEY is not supported");
    /// A more granular partition key of this table is accepted, see `getPartitionOfAdoptedParts`.
    target->checkStructureAndGetMergeTreeData(*this, metadata_snapshot, target_metadata, /*allow_different_partition_key=*/ true);
    const bool different_partition_key = !hasSamePartitionKey(*metadata_snapshot, *target_metadata);
    const String partition_id = getPartitionIDFromQuery(partition, query_context);

    /// The new parts are written with this metadata, and the commit checks that it is still the layout of the table.
    auto & target_tailer = target->getTailer();
    auto target_basis = target_tailer.commitBasis();
    if (!target_basis || target_tailer.status() != CatalogTailerStatus::Running)
        throw Exception(ErrorCodes::TABLE_IS_READ_ONLY, "The catalog of table {} is not applied: cannot move parts to it", target_name);
    if (const UInt64 layout = target->layoutVersionOf(*target_metadata); layout != target_basis->layout_version)
        throw Exception(ErrorCodes::ABORTED,
            "An `ALTER` changed the layout of table {} (layout version {}, now {}) at the start of `MOVE PARTITION TO TABLE`; retry the statement",
            target_name, layout, target_basis->layout_version);

    Stopwatch watch;
    ProfileEventsScope profile_events_scope;
    const auto get_zookeeper = makeCatalogZooKeeperGetter(catalog_node, query_context, "SharedCatalogMovePartition");
    /// Before the first basis, see `newestDeduplicationHash`.
    const Int64 newest_hash
        = DropCommit::newestDeduplicationHash(get_zookeeper, *catalog_paths, /*table_wide=*/ false, {partition_id}, max_retries, log.load());

    /// 1. Pin the source.
    auto & source_tailer = getTailer();
    const auto source_applied = source_tailer.appliedPosition();
    if (!source_applied || source_tailer.status() != CatalogTailerStatus::Running)
        throw Exception(ErrorCodes::TABLE_IS_READ_ONLY, "The catalog of table {} is not applied: cannot move its parts", source_name);
    MultiStepOperation::PinRequest pin_request;
    pin_request.kind = OperationKind::Move;
    pin_request.owner = catalog_node->registry().owner();
    pin_request.own_records = catalog_node->registry().ownRecords();
    pin_request.applied_position = *source_applied;
    pin_request.target_table = target->getStorageID().uuid;
    const auto operation = MultiStepOperation::pin(
        catalog_node->root(), getStorageID().uuid, std::move(pin_request), get_zookeeper,
        makeOperationSettings(*getSettings(), max_retries), log.load());
    if (const auto wait = source_tailer.waitForPosition(operation->pinnedPosition(), APPLY_TIMEOUT_MS); wait != CatalogWaitResult::Reached)
        throw Exception(ErrorCodes::TIMEOUT_EXCEEDED, "This node did not apply the catalog of table {} up to the position {} of the operation (wait result {})",
            source_name, operation->pinnedPosition(), static_cast<int>(wait));

    const bool share_objects = disk_name == target->disk_name
        && object_storage->getObjectsNamespace() == target->object_storage->getObjectsNamespace();
    const bool same_buckets = bucket_map->bucketCount() == target->bucket_map->bucketCount();
    const UUID commit_id = UUIDHelpers::generateV4();

    std::optional<Blobset> blobset;
    std::optional<BlobsetJournal> journal;
    bool committed = false;
    SCOPE_EXIT_SAFE({
        /// See `replacePartitionFrom`.
        if (blobset && !committed)
            InsertCommit::abandonOwn(get_zookeeper, catalog_node->root(), *blobset, "the statement failed", max_retries, log.load());
    });

    const bool log_removed_parts = getContext()->getPartLog() != nullptr;
    DataPartsVector parts_before;
    if (log_removed_parts)
        source_tailer.recordRemovedParts(commit_id);
    SCOPE_EXIT_SAFE({
        if (log_removed_parts)
            source_tailer.takeRemovedParts(commit_id);
    });

    /// By the UUID of the source part. A part that is chosen again keeps its new part.
    struct NewPart
    {
        MutableDataPartPtr part;
        CatalogPartRecord record;
    };
    MapWithMemoryTracking<UUID, NewPart> written;
    MutableDataPartsVector new_parts;
    /// What was in the partition at the first choice is moved, and what it was merged or mutated into since then. Later inserts stay.
    std::optional<UInt64> last_block;
    UInt64 position = 0;
    CommitRecorder recorder(*meta_store, catalog_node->root(), get_zookeeper, max_retries, ErrorCodes::UNKNOWN_STATUS_OF_TRANSACTION);

    for (size_t new_bases = 0;; ++new_bases)
    {
        if (new_bases > MAX_NEW_SOURCE_BASES)
            throw Exception(ErrorCodes::ABORTED,
                "Partition {} of table {} changed {} times while it was moved to table {}; nothing was moved, retry the statement",
                partition_id, source_name, new_bases, target_name);

        /// 2. Choose the parts. The identity of the last entry of this state guards the references and the commit.
        const auto [source_state, source_entry] = source_tailer.stateSnapshotAndLastAppliedEntry();
        operation->checkSourcePosition(source_state.position().value());
        if (!source_entry)
            throw Exception(ErrorCodes::TABLE_IS_READ_ONLY,
                "The catalog of table {} has no verified log entry identity; retry the statement", source_name);
        if (const UInt64 layout = layoutVersionOf(*metadata_snapshot); layout != source_state.layoutVersion())
            throw Exception(ErrorCodes::ABORTED,
                "An `ALTER` changed the layout of table {} (layout version {}, now {}) during `MOVE PARTITION TO TABLE`; nothing was moved, retry the statement",
                source_name, layout, source_state.layoutVersion());
        if (!last_block)
            last_block = 2 * *source_state.position();
        const SourceParts source_parts = selectSourceParts(source_state, partition_id, *last_block, source_name, "MOVE PARTITION TO TABLE");
        if (source_parts.records.size() > settings[Setting::max_parts_to_move])
            throw Exception(ErrorCodes::TOO_MANY_PARTS,
                "Cannot move {} parts at once, the limit is {}. "
                "Wait until some parts are merged and retry, move smaller partitions, or increase the setting 'max_parts_to_move'.",
                source_parts.records.size(), settings[Setting::max_parts_to_move].value);

        DataPartsVector parts;
        parts.reserve(source_parts.records.size());
        OperationMoveSource move_source{
            .paths = *catalog_paths,
            .basis = source_state.commitBasis(),
            .partition_id = partition_id,
            .parts = {},
            .target_table = target->getStorageID().uuid,
        };
        MapWithMemoryTracking<UUID, UInt32> source_buckets;
        {
            MapWithMemoryTracking<UUID, DataPartPtr> loaded;
            for (const auto & part : getDataPartsVectorForInternalUsage())
                loaded.emplace(part->uuid, part);
            for (const auto & record : source_parts.records)
            {
                const auto it = loaded.find(record.part_uuid);
                DataPartPtr part = it != loaded.end() ? it->second : loadPartFromCatalog(record);
                move_source.parts.push_back(record.part_uuid);
                source_buckets.emplace(record.part_uuid, record.bucket);
                /// It has no rows to add to the target, and no min-max index to find the partition with.
                if (different_partition_key && part->isEmpty())
                    continue;
                if (!target->canReplacePartition(part))
                    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot move partition '{}' because part '{}' has inconsistent granularity with table",
                        partition_id, part->name);
                parts.push_back(std::move(part));
            }
        }
        if (parts.empty())
        {
            operation->abandon("the partition has no parts");
            return;
        }

        std::optional<MergeTreePartition> adopted_partition;
        if (different_partition_key)
            adopted_partition = getPartitionOfAdoptedParts(parts, *this, metadata_snapshot, *target, target_metadata, query_context);

        /// 3. Reference their blobsets, except those that the operation references already, and write the new parts.
        operation->reference(source_parts.blobsets, source_entry);
        if (!blobset)
        {
            blobset.emplace(target->createBlobsetOfOperation("move", query_context, max_retries));
            journal.emplace(*blobset, target->meta_store);
        }
        VectorWithMemoryTracking<UUID> part_uuids;
        part_uuids.reserve(parts.size());
        for (const auto & part : parts)
        {
            part_uuids.push_back(UUIDHelpers::generateV4());
            if (!written.contains(part->uuid))
                journal->expectManifest(part_uuids.back());
        }
        new_parts.clear();
        VectorWithMemoryTracking<CatalogPartRecord> records;
        for (size_t i = 0; i < parts.size(); ++i)
        {
            auto it = written.find(parts[i]->uuid);
            if (it == written.end())
            {
                if (auto process_list_element = query_context->getProcessListElementSafe())
                    process_list_element->checkTimeLimit();
                NewPart new_part;
                new_part.part = target->writeAdoptedPart(
                    parts[i], adopted_partition ? &*adopted_partition : nullptr, share_objects, *journal, part_uuids[i], target_metadata,
                    target_basis->layout_version, query_context, new_part.record);
                if (same_buckets)
                    new_part.record.bucket = source_buckets.at(parts[i]->uuid);
                it = written.emplace(parts[i]->uuid, std::move(new_part)).first;
            }
            new_parts.push_back(it->second.part);
            records.push_back(it->second.record);
        }
        {
            auto parts_lock = target->lockParts();
            target->throwIfTableSizeLimitsExceededForReplacement(parts_lock, new_parts, /*drop_range=*/ std::nullopt);
        }
        if (log_removed_parts)
            parts_before = getDataPartsVectorForInternalUsage({DataPartState::Active}, {DataPartKind::Regular});

        /// 4. The final commit.
        FailPointInjection::pauseFailPoint(FailPoints::scmt_op_before_final_commit);
        OperationCommitRequest request{
            .root = catalog_node->root(),
            .paths = *target->catalog_paths,
            .owner_node = catalog_node->registry().nodeId(),
            .owner_incarnation = catalog_node->registry().incarnation(),
            .basis = *target_basis,
            .commit_id = commit_id,
            .source_table = getStorageID().uuid,
            .operation_id = operation->id(),
            .replace = false,
            .move = std::move(move_source),
            .partitions = {},
            .blobset = *blobset,
            .parts = std::move(records),
        };
        const auto result = OperationCommit(std::move(request), *operation, get_zookeeper, target_tailer, max_retries).run();
        if (!result.source_changed)
        {
            position = result.position;
            break;
        }

        /// A merge, a mutation, a drop or a lightweight update was faster.
        if (const auto status = source_tailer.syncAndApplyToTip(); status != CatalogTailerStatus::Running)
            throw Exception(ErrorCodes::TABLE_IS_READ_ONLY, "The catalog of table {} is not applied (status {}): cannot move its parts",
                source_name, static_cast<int>(status));
    }
    committed = true;
    FailPointInjection::pauseFailPoint(FailPoints::scmt_op_after_final_commit);

    /// 5. Release the source, see `replacePartitionFrom`.
    try
    {
        if (operation->state() == OperationState::Committed)
            operation->releaseAndFinish();
    }
    catch (...)
    {
        tryLogCurrentException(log.load(), fmt::format("Cannot release the operation {} of a committed `MOVE PARTITION TO TABLE`", operation->id()));
    }

    LOG_INFO(log, "`MOVE PARTITION TO TABLE` {} committed {} parts of partition {} at its catalog position {} (operation {}, pinned position {}, {})",
        target_name, new_parts.size(), partition_id, position, operation->id(), operation->pinnedPosition(),
        share_objects ? "sharing the objects of the source" : "copying the data");

    /// Before the acknowledgement: from here on, a restore of Keeper cannot make GC delete the new parts (protocol section 8.11).
    recorder.record({blobset->id()});

    /// 6. The statement returns once this node serves the rows from the target table and not from this one. One `multi` created both
    /// groups, so after `sync` the group of the source is in the log too.
    try
    {
        syncWorkingSetToCatalogTip();
        target->syncWorkingSetToCatalogTip();
        if (const auto wait = target_tailer.waitForPosition(position, APPLY_TIMEOUT_MS); wait != CatalogWaitResult::Reached)
            throw Exception(ErrorCodes::UNKNOWN_STATUS_OF_TRANSACTION, "The position {} of table {} was not applied (wait result {})",
                position, target_name, static_cast<int>(wait));
    }
    catch (Exception & e)
    {
        e.addMessage("Partition {} was moved from table {} to table {}, but this node did not apply the change", partition_id, source_name, target_name);
        throw;
    }
    if (log_removed_parts)
    {
        writeDroppedPartsLog(source_tailer.takeRemovedParts(commit_id), parts_before);
        /// A referenced part cannot leave memory below.
        parts_before.clear();
    }
    removeOutdatedPartsAfterSync();

    const UInt64 elapsed_ns = watch.elapsed();
    const auto counters = profile_events_scope.getSnapshot();
    for (size_t i = 0; i < new_parts.size(); ++i)
    {
        /// The group ends at `position`, and its part nodes are the last ones of it.
        const auto block_number = static_cast<Int64>(2 * (position - new_parts.size() + 1 + i));
        const auto & info = new_parts[i]->info;
        target->writeNewPartLog(
            new_parts[i], MergeTreePartInfo(info.getPartitionId(), block_number, block_number, info.level).getPartNameV1(),
            elapsed_ns, counters, /*deduplication_block_ids=*/ {});
    }

    /// 7. The moved data can be inserted into this table again.
    try
    {
        DropCommit::clearDeduplicationUpTo(
            get_zookeeper, *catalog_paths, newest_hash, /*table_wide=*/ false, {partition_id}, max_retries, log.load());
    }
    catch (Exception & e)
    {
        e.addMessage("Partition {} was moved from table {} to table {}, but its deduplication hashes were not cleared: an identical insert into "
            "it is deduplicated until they are", partition_id, source_name, target_name);
        throw;
    }
}

}
