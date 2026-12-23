/// `ATTACH PARTITION FROM` and `REPLACE PARTITION FROM` of `SharedCatalogMergeTree` (work item `P5.4`; design
/// sections 4.10, 5.6, 5.7; protocol sections 9.2 to 9.5).
///
/// The source table is pinned, its blobsets are referenced, and one final commit adds the parts to the target.
/// Tables of one Keeper cluster and one objects namespace share the source blobsets: each new part has a new UUID
/// and keeps the source manifest (`manifest_part_uuid`). A different tenant, disk, or Keeper cluster copies the
/// data into a new blobset of the target. Across Keeper clusters the target commit is `M-ATTACH-COPY`.

#include <Storages/MergeTree/StorageSharedCatalogMergeTree.h>

#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/SetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/assert_cast.h>
#include <Common/logger_useful.h>
#include <Common/typeid_cast.h>
#include <Core/Settings.h>
#include <Core/UUID.h>
#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage.h>
#include <IO/ReadBufferFromFileBase.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromFileBase.h>
#include <IO/WriteHelpers.h>
#include <IO/copyData.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Storages/MergeTree/MergeTreeDataPartChecksum.h>
#include <Interpreters/Context.h>
#include <Interpreters/MergeTreeTransaction/VersionMetadata.h>
#include <Parsers/ASTPartition.h>
#include <Storages/MergeTree/Compaction/MergePredicates/SharedCatalogMergePredicate.h>
#include <Storages/MergeTree/Compaction/PartsCollectors/SharedCatalogPartsCollector.h>
#include <Storages/MergeTree/DataPartStorageFromManifest.h>
#include <Storages/MergeTree/MergeTreeDataPartBuilder.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/MergeTree/PartitionOfAdoptedParts.h>
#include <Storages/MergeTree/PatchParts/PatchPartsUtils.h>
#include <Storages/MergeTree/SharedCatalog/AttachCommit.h>
#include <Storages/MergeTree/SharedCatalog/Blobset.h>
#include <Storages/MergeTree/SharedCatalog/BlobsetJournal.h>
#include <Storages/MergeTree/SharedCatalog/CatalogLogTailer.h>
#include <Storages/MergeTree/SharedCatalog/CatalogNode.h>
#include <Storages/MergeTree/SharedCatalog/CatalogState.h>
#include <Storages/MergeTree/SharedCatalog/DropCommit.h>
#include <Storages/MergeTree/SharedCatalog/InsertCommit.h>
#include <Storages/MergeTree/SharedCatalog/MultiStepOperation.h>
#include <Storages/MergeTree/SharedCatalog/OperationCommit.h>

#include <algorithm>
#include <ctime>
#include <limits>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
    extern const int SUPPORT_IS_DISABLED;
    extern const int TABLE_IS_READ_ONLY;
    extern const int TIMEOUT_EXCEEDED;
    extern const int UNKNOWN_STATUS_OF_TRANSACTION;
}

namespace FailPoints
{
    extern const char scmt_op_before_final_commit[];
    extern const char scmt_op_after_final_commit[];
}

namespace Setting
{
    extern const SettingsBool allow_replace_partition_from_empty_source;
    extern const SettingsUInt64 insert_keeper_max_retries;
    extern const SettingsUInt64 lock_acquire_timeout;
}

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsUInt64 max_parts_per_commit;
}

namespace
{

constexpr UInt64 APPLY_TIMEOUT_MS = 300'000;

SharedCatalog::MultiStepOperationSettings makeOperationSettings(const MergeTreeSettings & storage_settings, size_t max_retries)
{
    SharedCatalog::MultiStepOperationSettings settings;
    settings.max_blobsets_per_batch = storage_settings[MergeTreeSetting::max_parts_per_commit];
    settings.max_retries = max_retries;
    return settings;
}

bool isSkippedFile(const String & file_name)
{
    return file_name.ends_with(VersionMetadata::TXN_VERSION_METADATA_FILE_NAME)
        || file_name.ends_with(VersionMetadata::TMP_TXN_VERSION_METADATA_FILE_NAME)
        || file_name.ends_with(IMergeTreeDataPart::METADATA_VERSION_FILE_NAME)
        || file_name == IMergeTreeDataPart::UUID_FILE_NAME
        || file_name == IMergeTreeDataPart::INVALIDATED_SYSTEM_COLUMNS_FILE_NAME;
}

void writeOwnFiles(
    const StorageSharedCatalogMergeTree & storage,
    const StorageMetadataPtr & metadata_snapshot,
    const MergeTreePartInfo & info,
    DataPartStorageFromManifest & storage_of_part,
    const ContextPtr & query_context)
{
    const auto write_settings = query_context->getWriteSettings();
    {
        auto out = storage_of_part.writeFile(IMergeTreeDataPart::METADATA_VERSION_FILE_NAME, 4096, WriteMode::Rewrite, write_settings);
        writeIntText(metadata_snapshot->getMetadataVersion(), *out);
        out->finalize();
    }
    IMergeTreeDataPart::writeInvalidatedSystemColumnsFile(
        storage_of_part, "", IMergeTreeDataPart::getSystemColumnsToInvalidate(info), write_settings);
    if (!storage_of_part.existsFile("checksums.txt"))
        return;
    MergeTreeDataPartChecksums checksums;
    {
        auto in = storage_of_part.readFile("checksums.txt", storage.getReadSettings(), std::nullopt);
        if (!checksums.read(*in) || !checksums.files.erase(IMergeTreeDataPart::UUID_FILE_NAME))
            return;
    }
    auto out = storage_of_part.writeFile("checksums.txt", DBMS_DEFAULT_BUFFER_SIZE, WriteMode::Rewrite, write_settings);
    checksums.write(*out);
    out->finalize();
}

void copyPartFiles(
    const DataPartStorageFromManifest & source_storage,
    DataPartStorageFromManifest & target_storage,
    bool share_blobs,
    const ContextPtr & query_context)
{
    const auto write_settings = query_context->getWriteSettings();
    const auto copy_one = [&](const IDataPartStorage & source, DataPartStorageFromManifest & target, const String & name)
    {
        if (isSkippedFile(name))
            return;
        if (share_blobs)
        {
            target.createHardLinkFrom(source, name, name);
            return;
        }
        auto in = source.readFile(name, query_context->getReadSettings(), std::nullopt);
        auto out = target.writeFile(name, DBMS_DEFAULT_BUFFER_SIZE, WriteMode::Rewrite, write_settings);
        copyData(*in, *out);
        out->finalize();
    };

    for (auto it = source_storage.iterate(); it->isValid(); it->next())
    {
        if (it->isFile())
        {
            copy_one(source_storage, target_storage, it->name());
            continue;
        }
        target_storage.createProjection(it->name());
        const auto source_projection = source_storage.getProjection(it->name());
        auto target_projection = target_storage.getProjection(it->name());
        auto & target_manifest = assert_cast<DataPartStorageFromManifest &>(*target_projection);
        for (auto projection_it = source_projection->iterate(); projection_it->isValid(); projection_it->next())
            if (projection_it->isFile())
                copy_one(*source_projection, target_manifest, projection_it->name());
    }
}

void checkNoUnappliedPatches(
    const SharedCatalog::CatalogState & state,
    const VectorWithMemoryTracking<SharedCatalog::CatalogPartRecord> & parts,
    const String & command)
{
    MapWithMemoryTracking<String, UInt64> min_versions;
    for (const auto & part : parts)
    {
        auto [it, inserted] = min_versions.emplace(part.partition_id, part.data_version);
        if (!inserted)
            it->second = std::min(it->second, part.data_version);
    }
    MapWithMemoryTracking<String, size_t> unapplied;
    for (const auto & [_, patch] : state.activeParts())
    {
        if (patch.kind != SharedCatalog::CatalogPartKind::Patch)
            continue;
        const auto it = min_versions.find(SharedCatalog::basePartitionIdOf(patch));
        if (it != min_versions.end() && patch.data_version > it->second)
            ++unapplied[it->first];
    }
    if (!unapplied.empty())
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
            "Cannot execute command \"{}\" because there are {} unapplied patch parts for partition {}. "
            "Run `ALTER TABLE ... APPLY PATCHES` first",
            command, unapplied.begin()->second, unapplied.begin()->first);
}

}

void StorageSharedCatalogMergeTree::replacePartitionFrom(
    const StoragePtr & source_table, const ASTPtr & partition, bool replace, ContextPtr query_context)
{
    using namespace SharedCatalog;
    auto component_guard = Coordination::setCurrentComponent("StorageSharedCatalogMergeTree::replacePartitionFrom");

    auto * source = typeid_cast<StorageSharedCatalogMergeTree *>(source_table.get());
    if (!source)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
            "`{} PARTITION FROM` of {} requires a `SharedCatalogMergeTree` source table",
            replace ? "REPLACE" : "ATTACH", getName());

    auto lock1 = lockForShare(query_context->getCurrentQueryId(), query_context->getSettingsRef()[Setting::lock_acquire_timeout]);
    auto lock2 = source->lockForShare(query_context->getCurrentQueryId(), query_context->getSettingsRef()[Setting::lock_acquire_timeout]);

    const bool is_all = partition->as<ASTPartition>()->all;
    if (is_all && replace)
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "Only support DROP/DETACH/ATTACH PARTITION ALL currently");

    auto source_metadata_snapshot = source->getInMemoryMetadataPtr(query_context, false);
    auto my_metadata_snapshot = getInMemoryMetadataPtr(query_context, false);
    checkStructureAndGetMergeTreeData(source_table, source_metadata_snapshot, my_metadata_snapshot, /*allow_different_partition_key=*/ !replace);
    const bool different_partition_key = !hasSamePartitionKey(*source_metadata_snapshot, *my_metadata_snapshot);

    String partition_id;
    if (!is_all)
        partition_id = different_partition_key
            ? source->getPartitionIDFromQuery(partition, query_context)
            : getPartitionIDFromQuery(partition, query_context);
    if (!partition_id.empty() && isPatchPartitionId(partition_id))
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Cannot {} partition '{}' of table {}: it holds the patch parts of lightweight updates",
            replace ? "replace" : "attach", partition_id, getStorageID().getNameForLogs());

    source_metadata_snapshot = source->getInMemoryMetadataPtr(query_context, false);
    my_metadata_snapshot = getInMemoryMetadataPtr(query_context, false);
    checkStructureAndGetMergeTreeData(source_table, source_metadata_snapshot, my_metadata_snapshot, /*allow_different_partition_key=*/ !replace);

    catalog_node->checkNotZombie();
    source->catalog_node->checkNotZombie();

    auto & source_tailer = source->getTailer();
    auto & target_tailer = getTailer();
    source_tailer.syncAndApplyToTip();
    target_tailer.syncAndApplyToTip();
    const auto source_applied = source_tailer.appliedPosition();
    if (!source_applied || source_tailer.status() != CatalogTailerStatus::Running)
        throw Exception(ErrorCodes::TABLE_IS_READ_ONLY, "The catalog of table {} is not applied: cannot take its parts",
            source->getStorageID().getNameForLogs());
    if (!target_tailer.commitBasis() || target_tailer.status() != CatalogTailerStatus::Running)
        throw Exception(ErrorCodes::TABLE_IS_READ_ONLY, "The catalog of table {} is not applied: cannot attach parts",
            getStorageID().getNameForLogs());

    MultiStepOperation::PinRequest pin_request;
    pin_request.kind = replace ? OperationKind::Replace : OperationKind::Attach;
    pin_request.owner = source->catalog_node->registry().owner();
    pin_request.own_records = source->catalog_node->registry().ownRecords();
    pin_request.applied_position = *source_applied;
    pin_request.target_table = getStorageID().uuid;
    if (!is_all && replace)
        pin_request.target_partitions.push_back(partition_id);

    const size_t max_retries = query_context->getSettingsRef()[Setting::insert_keeper_max_retries];
    auto source_operation = MultiStepOperation::pin(
        source->catalog_node->root(),
        source->getStorageID().uuid,
        std::move(pin_request),
        source->makeCatalogZooKeeperGetter(source->catalog_node, query_context, "SharedCatalogAttachFrom"),
        makeOperationSettings(*source->getSettings(), max_retries),
        log.load());

    if (const auto wait = source_tailer.waitForPosition(source_operation->pinnedPosition(), APPLY_TIMEOUT_MS); wait != CatalogWaitResult::Reached)
        throw Exception(ErrorCodes::TIMEOUT_EXCEEDED,
            "This node did not apply the catalog of table {} up to the position {} of the attach (wait result {})",
            source->getStorageID().getNameForLogs(), source_operation->pinnedPosition(), static_cast<int>(wait));
    const CatalogState source_state = source_tailer.stateSnapshot();
    source_operation->checkSourcePosition(source_state.position().value());

    VectorWithMemoryTracking<CatalogPartRecord> source_parts;
    VectorWithMemoryTracking<UUID> blobsets;
    UInt64 min_data_version = std::numeric_limits<UInt64>::max();
    for (const auto & [_, record] : source_state.activeParts())
    {
        if (record.kind != CatalogPartKind::Regular)
            continue;
        if (!is_all && record.partition_id != partition_id)
            continue;
        source_parts.push_back(record);
        blobsets.insert(blobsets.end(), record.blobsets.begin(), record.blobsets.end());
        min_data_version = std::min(min_data_version, record.data_version);
    }
    std::sort(source_parts.begin(), source_parts.end(), [](const auto & lhs, const auto & rhs)
    {
        return catalogPartInfoFromRecord(lhs) < catalogPartInfoFromRecord(rhs);
    });

    const String command = fmt::format("{} PARTITION {} FROM", replace ? "REPLACE" : "ATTACH", is_all ? "ALL" : partition_id);
    checkNoUnappliedPatches(source_state, source_parts, command);
    for (const auto & [version, mutation] : source_state.pendingMutations())
    {
        if (mutation.is_conversion && min_data_version < version)
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
                "An `ALTER` of table {} still converts its parts (mutation {}): wait until it is done and retry `{}`",
                source->getStorageID().getNameForLogs(), version, command);
    }
    for (const auto & record : source_parts)
    {
        if (record.layout_version < source_state.lastConversionLayout())
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
                "Part {} of table {} has layout version {}, older than the last conversion of the table",
                record.part_uuid, source->getStorageID().getNameForLogs(), record.layout_version);
    }

    if (replace && source_parts.empty() && !query_context->getSettingsRef()[Setting::allow_replace_partition_from_empty_source])
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Source table {} has no parts in partition {}: refusing `REPLACE PARTITION` because it would "
            "silently drop the destination partition's data. "
            "Set `allow_replace_partition_from_empty_source = 1` to restore the previous behavior, "
            "or use `ALTER TABLE ... DROP PARTITION` if you intend to drop the destination data.",
            source_table->getStorageID().getNameForLogs(), partition_id);

    if (!replace && source_parts.empty())
    {
        source_operation->abandon("ATTACH PARTITION FROM of an empty partition");
        return;
    }

    source_operation->reference(blobsets);

    const bool same_cluster = catalog_node->root() == source->catalog_node->root();
    const bool same_namespace = object_storage->getObjectsNamespace() == source->object_storage->getObjectsNamespace();
    const bool same_disk = disk_name == source->disk_name;
    const bool share = same_cluster && same_namespace && same_disk;

    MapWithMemoryTracking<String, String> adopted_partition_ids;
    if (different_partition_key)
    {
        MapWithMemoryTracking<String, DataPartsVector> by_partition;
        for (const auto & record : source_parts)
        {
            auto part = source->loadPartFromCatalog(record);
            if (part->isEmpty())
                continue;
            by_partition[record.partition_id].push_back(part);
        }
        source_parts.erase(
            std::remove_if(source_parts.begin(), source_parts.end(), [&](const CatalogPartRecord & record)
            {
                return !by_partition.contains(record.partition_id);
            }),
            source_parts.end());
        for (const auto & [src_partition_id, parts] : by_partition)
        {
            const auto adopted = getPartitionOfAdoptedParts(
                parts, *source, source_metadata_snapshot, *this, my_metadata_snapshot, query_context);
            adopted_partition_ids.emplace(src_partition_id, adopted.getID(my_metadata_snapshot->getPartitionKey().sample_block));
        }
    }

    const auto target_basis = target_tailer.commitBasis();
    if (!target_basis)
        throw Exception(ErrorCodes::TABLE_IS_READ_ONLY, "The catalog of table {} is not applied: cannot attach parts",
            getStorageID().getNameForLogs());
    if (const UInt64 layout = layoutVersionOf(*my_metadata_snapshot); layout != target_basis->layout_version)
        throw Exception(ErrorCodes::TABLE_IS_READ_ONLY,
            "A layout-changing `ALTER` of table {} was committed at the start of `{}` (layout version {}, now {})",
            getStorageID().getNameForLogs(), command, layout, target_basis->layout_version);

    VectorWithMemoryTracking<String> target_partitions;
    if (replace)
    {
        if (different_partition_key)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "REPLACE PARTITION FROM requires the same partition key");
        target_partitions.push_back(partition_id);
    }

    std::optional<Blobset> copied_blobset;
    auto abandon_copy = [&]
    {
        if (!copied_blobset)
            return;
        try
        {
            InsertCommit::abandonOwn(
                makeCatalogZooKeeperGetter(catalog_node, query_context, "SharedCatalogAttachFrom"),
                catalog_node->root(), *copied_blobset, "the attach copy failed", max_retries, log.load());
        }
        catch (...)
        {
            tryLogCurrentException(log.load(), "Cannot abandon a blobset of a failed attach copy");
        }
        copied_blobset.reset();
    };

    VectorWithMemoryTracking<CatalogPartRecord> target_parts;
    try
    {
        if (!share && !source_parts.empty())
        {
            const auto get_zookeeper = makeCatalogZooKeeperGetter(catalog_node, query_context, "SharedCatalogAttachFrom");
            for (size_t attempt = 0; !copied_blobset; ++attempt)
            {
                try
                {
                    copied_blobset.emplace(Blobset::create(
                        *get_zookeeper(), catalog_node->root(), catalog_node->registry(), getStorageID().uuid,
                        replace ? "replace" : "attach", disk_name, object_storage->getObjectsNamespace()));
                }
                catch (const Coordination::Exception & e)
                {
                    if (!Coordination::isHardwareError(e.code) || attempt >= max_retries)
                        throw;
                }
            }
        }

        for (const auto & source_record : source_parts)
        {
            auto source_part = source->loadPartFromCatalog(source_record);
            CatalogPartRecord record = source_record;
            record.part_uuid = UUIDHelpers::generateV4();
            record.has_explicit_range = false;
            record.level = getLevelForAdoptedPart(*source, source_record.level);
            record.metadata_version = static_cast<UInt64>(my_metadata_snapshot->getMetadataVersion());
            record.layout_version = target_basis->layout_version;
            record.creation_time_sec = static_cast<UInt64>(::time(nullptr));
            record.bucket = 0;
            if (different_partition_key)
                record.partition_id = adopted_partition_ids.at(source_record.partition_id);

            if (share)
            {
                record.manifest_part_uuid = source_record.manifestPartUUID();
                if (record.manifest_part_uuid == record.part_uuid)
                    record.manifest_part_uuid = {};
            }
            else
            {
                const BlobsetJournal journal(*copied_blobset, meta_store);
                const String part_dir = fmt::format("tmp_attach_{}", record.part_uuid);
                DataPartStorageFromManifest target_storage(
                    getRelativeDataPath(), part_dir, manifest_store, journal, record.part_uuid, object_storage,
                    /*fail_blob_write_after_n_=*/ 1, DataPartStorageFromManifest::WriteKind::RestoreCopy);
                target_storage.createDirectories();
                const DataPartStorageFromManifest source_storage(
                    source->getRelativeDataPath(),
                    catalogPartInfoFromRecord(source_record).getPartNameV1(),
                    source->manifest_store,
                    Blobset::manifestKey(source_record.manifest_blobset, source_record.manifestPartUUID()),
                    source->object_storage);
                copyPartFiles(source_storage, target_storage, /*share_blobs=*/ same_namespace && same_cluster, query_context);
                writeOwnFiles(*this, my_metadata_snapshot, source_part->info, target_storage, query_context);
                target_storage.commitTransaction();

                auto loaded = MergeTreeDataPartBuilder(*this, source_part->name, std::make_shared<DataPartStorageFromManifest>(
                    getRelativeDataPath(), part_dir, manifest_store, copied_blobset->manifestKey(record.part_uuid), object_storage),
                    getReadSettings(), PartDirIntent::OpenExisting)
                    .withPartInfo(source_part->info)
                    .withPartFormatFromDisk()
                    .build();
                loaded->loadColumnsChecksumsIndexes(/*require_columns_checksums=*/ true, /*check_consistency=*/ true);
                if (loaded->rows_count != source_record.rows)
                    throw Exception(ErrorCodes::LOGICAL_ERROR, "Copied part {} has {} rows, the source record says {}",
                        record.part_uuid, loaded->rows_count, source_record.rows);

                record.manifest_blobset = copied_blobset->id();
                record.manifest_part_uuid = {};
                record.manifest_checksum = target_storage.getManifestChecksum();
                record.blobsets.clear();
                record.blobsets.push_back(copied_blobset->id());
                for (const auto & referenced : target_storage.getReferencedBlobsets())
                    if (referenced != copied_blobset->id())
                        record.blobsets.push_back(referenced);
                record.rows = loaded->rows_count;
                record.bytes = loaded->getBytesOnDisk();
                SharedCatalogPartsCollector::fillCatalogTTLFields(record, *loaded, *my_metadata_snapshot);
            }
            target_parts.push_back(std::move(record));
        }

        FailPointInjection::pauseFailPoint(FailPoints::scmt_op_before_final_commit);

        UInt64 commit_position = 0;
        if (!same_cluster)
        {
            MultiStepOperation::StartRequest start_request;
            start_request.kind = OperationKind::Copy;
            start_request.owner = catalog_node->registry().owner();
            start_request.own_records = catalog_node->registry().ownRecords();
            auto copy_operation = MultiStepOperation::start(
                catalog_node->root(), getStorageID().uuid, std::move(start_request),
                makeCatalogZooKeeperGetter(catalog_node, query_context, "SharedCatalogAttachFrom"),
                makeOperationSettings(*getSettings(), max_retries), log.load());

            AttachCommitRequest request{
                .root = catalog_node->root(),
                .paths = *catalog_paths,
                .blobset = *copied_blobset,
                .owner_node = catalog_node->registry().nodeId(),
                .owner_incarnation = catalog_node->registry().incarnation(),
                .basis = *target_basis,
                .commit_id = UUIDHelpers::generateV4(),
                .parts = target_parts,
                .copied_table = source->getStorageID().uuid,
                .replace = replace,
                .partitions = target_partitions,
            };
            const auto result = AttachCommit(
                std::move(request), *copy_operation, /*batch=*/ 0,
                makeCatalogZooKeeperGetter(catalog_node, query_context, "SharedCatalogAttachFrom"),
                target_tailer, max_retries).run();
            copied_blobset.reset();
            copy_operation->finishBatches();
            source_operation->markDone();
            commit_position = result.position;
        }
        else
        {
            OperationCommitRequest request;
            request.root = catalog_node->root();
            request.paths = *catalog_paths;
            request.owner_node = catalog_node->registry().nodeId();
            request.owner_incarnation = catalog_node->registry().incarnation();
            request.basis = *target_basis;
            request.commit_id = UUIDHelpers::generateV4();
            request.source_table = source->getStorageID().uuid;
            request.operation_id = source_operation->id();
            request.replace = replace;
            request.partitions = target_partitions;
            request.parts = target_parts;
            request.copied_blobset = copied_blobset;
            const auto result = OperationCommit(
                std::move(request), *source_operation,
                makeCatalogZooKeeperGetter(catalog_node, query_context, "SharedCatalogAttachFrom"),
                target_tailer, max_retries).run();
            copied_blobset.reset();
            commit_position = result.position;
        }

        FailPointInjection::pauseFailPoint(FailPoints::scmt_op_after_final_commit);
        source_operation->releaseAndFinish();

        if (const auto wait = target_tailer.waitForPosition(commit_position, APPLY_TIMEOUT_MS); wait != CatalogWaitResult::Reached)
            throw Exception(ErrorCodes::UNKNOWN_STATUS_OF_TRANSACTION,
                "The attach was committed to the catalog of table {} at position {}, but this node did not apply it (wait result {})",
                getStorageID().getNameForLogs(), commit_position, static_cast<int>(wait));
        syncWorkingSet();
        removeOutdatedPartsAfterSync();

        if (replace)
        {
            DropCommit::clearDeduplication(
                makeCatalogZooKeeperGetter(catalog_node, query_context, "SharedCatalogAttachFrom"),
                *catalog_paths, commit_position, /*table_wide=*/ false, target_partitions, max_retries, log.load());
        }
    }
    catch (...)
    {
        abandon_copy();
        throw;
    }
}

}
