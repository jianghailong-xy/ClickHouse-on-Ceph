#include <Storages/MergeTree/SharedCatalogMergeTreeSinkPatch.h>

#include <Core/Settings.h>
#include <Core/UUID.h>
#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage.h>
#include <Interpreters/Context.h>
#include <Interpreters/PartLog.h>
#include <Storages/MergeTree/DataPartStorageFromManifest.h>
#include <Storages/MergeTree/MergeTreeDataWriter.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/MergeTree/PatchParts/PatchPartsUtils.h>
#include <Storages/MergeTree/SharedCatalog/Blobset.h>
#include <Storages/MergeTree/SharedCatalog/BlobsetJournal.h>
#include <Storages/MergeTree/SharedCatalog/CatalogLogTailer.h>
#include <Storages/MergeTree/SharedCatalog/CatalogNode.h>
#include <Storages/MergeTree/SharedCatalog/CommitRecord.h>
#include <Storages/MergeTree/SharedCatalog/InsertCommit.h>
#include <Storages/MergeTree/StorageSharedCatalogMergeTree.h>
#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/ProfileEvents.h>
#include <Common/ProfileEventsScope.h>
#include <Common/Stopwatch.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/ZooKeeperWithFaultInjection.h>
#include <Common/logger_useful.h>
#include <Common/typeid_cast.h>

#include <ctime>

namespace DB
{

namespace Setting
{
    extern const SettingsUInt64 insert_keeper_max_retries;
    extern const SettingsUInt64 scmt_insert_blob_write_fail_after_n;
}

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsUInt64 max_parts_per_commit;
}

namespace ErrorCodes
{
    extern const int TABLE_SIZE_LIMIT_EXCEEDED;
    extern const int TOO_MANY_PARTS;
    extern const int UNKNOWN_STATUS_OF_INSERT;
}

namespace FailPoints
{
    extern const char scmt_patch_between_p_and_q[];
}

namespace
{

/// How long an update waits for this node to apply its own commit before it reports an unknown status.
constexpr UInt64 APPLY_OWN_PATCH_TIMEOUT_MS = 300'000;

}

SharedCatalogMergeTreeSinkPatch::SharedCatalogMergeTreeSinkPatch(
    StorageSharedCatalogMergeTree & storage_,
    PatchPartMetadata patch_metadata_,
    SharedCatalog::CatalogCommitBasis basis_,
    ContextPtr context_)
    : SinkToStorage(std::make_shared<const Block>(patch_metadata_.metadata->getSampleBlock()))
    , storage(storage_)
    , patch_metadata(std::move(patch_metadata_))
    , basis(std::move(basis_))
    , context(std::move(context_))
    , log(getLogger(storage.getLogName() + " (SharedCatalogMergeTreeSinkPatch)"))
{
}

SharedCatalogMergeTreeSinkPatch::~SharedCatalogMergeTreeSinkPatch() = default;

void SharedCatalogMergeTreeSinkPatch::consume(Chunk & chunk)
{
    if (!chunk.hasRows())
        return;

    auto block = getHeader().cloneWithColumns(chunk.getColumns());
    uncompressed_bytes += block.bytes();
    storage.throwLightweightUpdateIfNeeded(uncompressed_bytes);

    auto part_blocks = MergeTreeDataWriter::splitBlockIntoParts(std::move(block), /*max_parts=*/ 0, patch_metadata.metadata, context);
    for (auto & part_block : part_blocks)
    {
        auto & rows = rows_by_partition[part_block.partition_id];
        if (rows.blocks.empty())
            rows.partition = std::move(part_block.partition);
        rows.blocks.push_back(std::move(*part_block.block));
    }

    const size_t max_parts_per_commit = (*storage.getSettings())[MergeTreeSetting::max_parts_per_commit];
    if (rows_by_partition.size() > max_parts_per_commit)
        throw Exception(ErrorCodes::TOO_MANY_PARTS,
            "A lightweight update of table {} changes more than {} partitions (`max_parts_per_commit`). It is committed at once, so "
            "update fewer partitions per query (`IN PARTITION`), or use `ALTER TABLE ... UPDATE`, or increase the setting",
            storage.getStorageID().getNameForLogs(), max_parts_per_commit);
}

void SharedCatalogMergeTreeSinkPatch::onFinish()
{
    if (rows_by_partition.empty())
    {
        LOG_DEBUG(log, "The lightweight update at catalog position {} changes no rows: nothing to commit", basis.position);
        return;
    }
    /// On a thread of the pipeline, not on the one that created the sink.
    auto component_guard = Coordination::setCurrentComponent("SharedCatalogMergeTreeSinkPatch::onFinish");
    writeAndCommit();
}

void SharedCatalogMergeTreeSinkPatch::writeAndCommit()
{
    using namespace SharedCatalog;

    auto & tailer = storage.getTailer();
    const auto & node = *storage.catalog_node;
    node.checkNotZombie();

    const UInt64 version = patchVersionAt(basis.position);
    const auto & settings = context->getSettingsRef();
    const size_t max_retries = settings[Setting::insert_keeper_max_retries];
    const UInt64 fail_blob_write_after_n = settings[Setting::scmt_insert_blob_write_fail_after_n];
    const auto get_zookeeper = storage.makeCatalogZooKeeperGetter(storage.catalog_node, context, "SharedCatalogMergeTreeSinkPatch");

    /// `M-INTENT`, as for an insert: after an unknown outcome a new blobset UUID, never the same one (protocol section 3.7).
    std::optional<Blobset> created_blobset;
    for (size_t intent_attempt = 0; !created_blobset; ++intent_attempt)
    {
        try
        {
            auto zk = get_zookeeper();
            created_blobset.emplace(Blobset::create(
                *zk, node.root(), node.registry(), storage.getStorageID().uuid, "patch", storage.disk_name,
                storage.object_storage->getObjectsNamespace()));
        }
        catch (const Coordination::Exception & e)
        {
            if (!Coordination::isHardwareError(e.code) || intent_attempt >= max_retries)
                throw;
            LOG_INFO(log, "M-INTENT failed with hardware error (attempt {}), retrying with a new blobset UUID: {}", intent_attempt + 1, e.message());
        }
    }
    const auto & blobset = *created_blobset;
    const BlobsetJournal journal(blobset, storage.meta_store);
    /// All of them are known now, so the first write to the journal records the keys of all manifests.
    VectorWithMemoryTracking<UUID> part_uuids;
    part_uuids.reserve(rows_by_partition.size());
    for (size_t i = 0; i < rows_by_partition.size(); ++i)
        journal.expectManifest(part_uuids.emplace_back(UUIDHelpers::generateV4()));

    Stopwatch watch;
    ProfileEvents::Counters counters;
    auto profile_events_scope = std::make_unique<ProfileEventsScope>(&counters);

    VectorWithMemoryTracking<MergeTreeTemporaryPartPtr> written;
    VectorWithMemoryTracking<CatalogPartRecord> records;
    bool committed = false;
    try
    {
        MergeTreeDataWriter writer(storage);
        written.reserve(rows_by_partition.size());
        records.reserve(rows_by_partition.size());
        while (!rows_by_partition.empty())
        {
            auto rows = std::move(rows_by_partition.extract(rows_by_partition.begin()).mapped());
            BlockWithPartition block;
            block.block = std::make_shared<Block>(rows.blocks.size() == 1 ? std::move(rows.blocks.front()) : concatenateBlocks(rows.blocks));
            rows.blocks.clear();
            block.partition = std::move(rows.partition);

            /// The rows also get the version, in `_data_version`.
            auto partition_id = getPartitionIdForPatch(block.partition);
            auto patch_part_index = buildPatchPartIndex(*block.block, version, patch_metadata);

            const UUID part_uuid = part_uuids[records.size()];
            auto temp_part = writer.writeTempPatchPartToStorage(
                block, patch_metadata.metadata, std::move(partition_id), std::move(patch_part_index), context,
                [&](const String & part_dir) -> MutableDataPartStoragePtr
                {
                    return std::make_shared<DataPartStorageFromManifest>(
                        storage.getRelativeDataPath(), part_dir, storage.manifestStoreForWrite(), journal, part_uuid, storage.object_storage,
                        fail_blob_write_after_n, DataPartStorageFromManifest::WriteKind::Patch);
                });

            auto & part = temp_part->part;
            /// GC removes the objects of the attempt (design section 5.6), never the part itself.
            part->is_temp = false;
            part->uuid = part_uuid;
            temp_part->finalize();
            /// Seals the manifest: it is complete before the commit can reference it (design section 5.3).
            part->getDataPartStorage().commitTransaction();

            CatalogPartRecord record;
            record.part_uuid = part_uuid;
            record.partition_id = part->info.getPartitionId();
            /// Every user partition is one part while there is one bucket (`P4.2` adds the bucket to the partition).
            record.bucket = 0;
            record.kind = CatalogPartKind::Patch;
            record.has_explicit_range = true;
            record.min_block = version;
            record.max_block = version;
            record.level = 0;
            record.data_version = version;
            record.metadata_version = static_cast<UInt64>(patch_metadata.metadata->getMetadataVersion());
            record.layout_version = basis.layout_version;
            record.rows = part->rows_count;
            record.bytes = part->getBytesOnDisk();
            record.storage_type = storage.storageTypeOfParts();
            record.creation_time_sec = static_cast<UInt64>(::time(nullptr));
            record.manifest_blobset = blobset.id();
            record.manifest_checksum = typeid_cast<const DataPartStorageFromManifest &>(part->getDataPartStorage()).getManifestChecksum();
            record.blobsets.push_back(blobset.id());

            records.push_back(std::move(record));
            written.push_back(std::move(temp_part));
        }

        /// A patch adds no rows, but it takes space on the disk (`max_table_size_bytes_*`).
        StorageSharedCatalogMergeTree::TableSizeReservation size_reservation(storage);
        {
            StorageSharedCatalogMergeTree::NewPartSizes sizes;
            sizes.reserve(written.size());
            for (const auto & temp_part : written)
                sizes.emplace_back(temp_part->part);
            if (auto message = storage.findExceededTableSizeLimitForNewParts(sizes, &size_reservation))
                throw Exception(std::move(*message), ErrorCodes::TABLE_SIZE_LIMIT_EXCEEDED);
        }

        /// Between `P`, which the update was computed at, and `Q`, the position of its commit.
        FailPointInjection::pauseFailPoint(FailPoints::scmt_patch_between_p_and_q);

        PatchCommitRequest request{
            .root = node.root(),
            .paths = *storage.catalog_paths,
            .blobset = blobset,
            .owner_node = node.registry().nodeId(),
            .owner_incarnation = node.registry().incarnation(),
            .basis = basis,
            .commit_id = UUIDHelpers::generateV4(),
            .parts = std::move(records),
        };
        CommitRecorder recorder(storage.catalogMetaStore(), node.root(), get_zookeeper, max_retries, ErrorCodes::UNKNOWN_STATUS_OF_INSERT);
        PatchCommit commit(std::move(request), get_zookeeper, tailer, max_retries);
        const auto result = commit.run();
        committed = true;

        if (!result.position)
        {
            /// The blobset is abandoned already.
            commit_conflict = result.conflict;
            return;
        }

        LOG_DEBUG(log, "Committed M-PATCH of {} patch parts with version {} at catalog position {} ({} attempts, {} unknown outcomes)",
            written.size(), version, *result.position, result.attempts, result.unknown_outcomes);

        /// Before the acknowledgement: from here on, a restore of Keeper cannot make GC delete the update (protocol section 8.11).
        recorder.record({blobset.id()});

        /// Acknowledge only after this node applied its own group (design section 5.10, protocol section 3.6).
        tailer.notify();
        const auto wait = tailer.waitForPosition(*result.position, APPLY_OWN_PATCH_TIMEOUT_MS);
        if (wait != CatalogWaitResult::Reached)
            throw Exception(ErrorCodes::UNKNOWN_STATUS_OF_INSERT,
                "The lightweight update was committed to the catalog at position {}, but this node did not apply it (wait result {})",
                *result.position, static_cast<int>(wait));
        storage.syncWorkingSet();

        profile_events_scope.reset();
        const UInt64 elapsed_ns = watch.elapsed();
        auto counters_snapshot = std::make_shared<ProfileEvents::Counters::Snapshot>(counters.getPartiallyAtomicSnapshot());
        for (const auto & temp_part : written)
        {
            const auto & part = temp_part->part;
            /// The name that the catalog record gives the part.
            const MergeTreePartInfo committed_info(
                part->info.getPartitionId(), static_cast<Int64>(version), static_cast<Int64>(version), 0, static_cast<Int64>(version));
            storage.writeNewPartLog(part, committed_info.getPartNameV1(), elapsed_ns, counters_snapshot, /*deduplication_block_ids=*/ {});
            StorageSharedCatalogMergeTree::incrementInsertedPartsProfileEvent(part->getType());
        }
    }
    catch (...)
    {
        if (!committed)
        {
            /// The owner ends every attempt it starts (protocol section 3.5), as for an insert.
            try
            {
                if (!InsertCommit::abandonOwn(get_zookeeper, node.root(), blobset, getCurrentExceptionMessage(false), max_retries, log))
                    LOG_WARNING(log, "Blobset {} is committed although the lightweight update failed: a lost copy of the commit applied", blobset.id());
            }
            catch (...)
            {
                tryLogCurrentException(log, fmt::format("Cannot abandon blobset {}", blobset.id()));
            }
        }
        throw;
    }

    /// The scheduler may merge the patch parts now.
    storage.background_operations_assignee.trigger();
}

}
