#include <Storages/MergeTree/SharedCatalogMergeTreeSink.h>

#include <Core/Settings.h>
#include <Core/UUID.h>
#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage.h>
#include <Interpreters/Context.h>
#include <Interpreters/InsertDeduplication.h>
#include <Interpreters/PartLog.h>
#include <Interpreters/ProcessList.h>
#include <Storages/InsertMetadataOutdatedException.h>
#include <Storages/MergeTree/Compaction/PartsCollectors/SharedCatalogPartsCollector.h>
#include <Storages/MergeTree/DataPartStorageFromManifest.h>
#include <Storages/MergeTree/InsertBlockInfo.h>
#include <Storages/MergeTree/MergeTreeDataWriter.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/MergeTree/SharedCatalog/Blobset.h>
#include <Storages/MergeTree/SharedCatalog/BlobsetJournal.h>
#include <Storages/MergeTree/SharedCatalog/CatalogKeeper.h>
#include <Storages/MergeTree/SharedCatalog/CatalogLogTailer.h>
#include <Storages/MergeTree/SharedCatalog/CatalogNode.h>
#include <Storages/MergeTree/SharedCatalog/CommitRecord.h>
#include <Storages/MergeTree/SharedCatalog/InsertCommit.h>
#include <Storages/MergeTree/StorageSharedCatalogMergeTree.h>
#include <Common/ElapsedTimeProfileEventIncrement.h>
#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/ProfileEvents.h>
#include <Common/ProfileEventsScope.h>
#include <Common/Stopwatch.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/threadPoolCallbackRunner.h>
#include <base/scope_guard.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/ZooKeeperWithFaultInjection.h>
#include <Common/logger_useful.h>
#include <Common/typeid_cast.h>

#include <ctime>

namespace ProfileEvents
{
    extern const Event DuplicatedInsertedBlocks;
    extern const Event DuplicatedAsyncInserts;
    extern const Event DuplicationElapsedMicroseconds;
    extern const Event SelfDuplicatedAsyncInserts;
}

namespace DB
{

namespace Setting
{
    extern const SettingsUInt64 insert_keeper_max_retries;
    extern const SettingsUInt64 max_insert_delayed_streams_for_parallel_write;
    extern const SettingsUInt64 scmt_insert_blob_write_fail_after_n;
}

namespace FailPoints
{
    extern const char scmt_insert_before_intent[];
    extern const char scmt_insert_after_intent[];
    extern const char scmt_insert_pause_before_commit[];
    extern const char scmt_insert_before_ack[];
}

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsUInt64 max_parts_per_commit;
    extern const MergeTreeSettingsUInt64 replicated_deduplication_window;
}

namespace ErrorCodes
{
    extern const int ABORTED;
    extern const int INSERT_WAS_DEDUPLICATED;
    extern const int LOGICAL_ERROR;
    extern const int TABLE_IS_READ_ONLY;
    extern const int UNKNOWN_STATUS_OF_INSERT;
}

namespace
{

/// How long an insert waits for this node to apply its own commit before it reports an unknown status.
constexpr UInt64 APPLY_OWN_COMMIT_TIMEOUT_MS = 300'000;
constexpr size_t MAX_MANIFEST_SEAL_THREADS = 16;

struct PendingPart
{
    BlockWithPartition block;
    DeduplicationInfo::Ptr deduplication_info;
};

struct WrittenPart
{
    struct Version
    {
        MergeTreeTemporaryPartPtr temp_part;
        SharedCatalog::InsertCommitPart commit_part;
    };

    size_t pending_index = 0;
    /// More than one if duplicated sub-inserts were filtered out: every version but the last has more rows.
    VectorWithMemoryTracking<Version> versions;
    bool is_async_insert = false;
};

/// A part whose upload, seal, or commit record is still being finished.
struct UnfinishedPart
{
    size_t pending_index = 0;
    UUID part_uuid;
    MergeTreeTemporaryPartPtr temp_part;
};

}

SharedCatalogMergeTreeSink::SharedCatalogMergeTreeSink(
    StorageSharedCatalogMergeTree & storage_,
    StorageMetadataPtr metadata_snapshot_,
    size_t max_parts_per_block_,
    ContextPtr context_)
    : SinkToStorage(std::make_shared<const Block>(metadata_snapshot_->getSampleBlock()))
    , storage(storage_)
    , metadata_snapshot(std::move(metadata_snapshot_))
    , max_parts_per_block(max_parts_per_block_)
    , context(std::move(context_))
    , storage_snapshot(storage.getStorageSnapshotWithoutData(metadata_snapshot, context))
    , log(getLogger(storage.getLogName() + " (SharedCatalogMergeTreeSink)"))
{
    /// Evaluate "too many parts" on the catalog index at sink construction so sibling sinks of one
    /// insert see a consistent count before any part commits, deferring the throw to `onStart()`.
    try
    {
        storage.delayInsertOrThrowIfNeeded(nullptr, context, /*allow_throw=*/ true, /*allow_delay=*/ false);
    }
    catch (...)
    {
        too_many_parts_exception = std::current_exception();
    }
}

SharedCatalogMergeTreeSink::~SharedCatalogMergeTreeSink() = default;

void SharedCatalogMergeTreeSink::onStart()
{
    if (too_many_parts_exception)
        std::rethrow_exception(too_many_parts_exception);

    storage.delayInsertOrThrowIfNeeded(nullptr, context, /*allow_throw=*/ false, /*allow_delay=*/ true);
}

void SharedCatalogMergeTreeSink::consume(Chunk & chunk)
{
    const auto deduplication_info = chunk.getChunkInfos().getSafe<DeduplicationInfo>();
    try
    {
        writeAndCommit(chunk, deduplication_info);
    }
    catch (InsertMetadataOutdatedException & e)
    {
        /// The refused commit itself left nothing. A block can have several commits, and an `INSERT` several blocks. The rows reach the
        /// views only after this sink, but this can be the sink of a view, and then the source table has the rows already.
        const bool is_table_of_insert = deduplication_info->getVisitedViews().size() == 1;
        if (deduplication_info->isAsyncInsert() && is_table_of_insert && !has_committed_parts)
        {
            e.allowRepeat(deduplication_info->getDataHashes());
            /// The repetition must not start with the same metadata again.
            try
            {
                auto component_guard = Coordination::setCurrentComponent("SharedCatalogMergeTreeSink::consume");
                storage.syncReplica();
            }
            catch (...)
            {
                tryLogCurrentException(log, "Cannot read the ALTER that refused the insert; a repetition may be refused as well");
            }
        }
        throw;
    }
}

void SharedCatalogMergeTreeSink::writeAndCommit(Chunk & chunk, const DeduplicationInfo::Ptr & deduplication_info)
{
    using namespace SharedCatalog;
    /// On a thread of the insert pipeline, not on the one that created the sink.
    auto component_guard = Coordination::setCurrentComponent("SharedCatalogMergeTreeSink::consume");

    if (num_blocks_processed > 0)
        storage.delayInsertOrThrowIfNeeded(nullptr, context, /*allow_throw=*/ false, /*allow_delay=*/ true);
    SCOPE_EXIT({ ++num_blocks_processed; });

    /// Before any part is written: the first build of the working set checks the table definition against the catalog,
    /// so a node whose definition differs never commits parts written by it.
    storage.syncWorkingSetForQuery();

    auto block = getHeader().cloneWithColumns(chunk.getColumns());

    /// Every user partition is one part: buckets are ranges of a hash and not partitions (design section 7.1).
    IColumn::Selector partition_selector;
    auto part_blocks = MergeTreeDataWriter::splitBlockIntoParts(std::move(block), max_parts_per_block, metadata_snapshot, context, &partition_selector);

    /// Deduplication is on unless `replicated_deduplication_window = 0` (`insert_deduplicate = 0` or `deduplicate_insert = 'disable'` disables the info).
    const bool deduplicate = (*storage.getSettings())[MergeTreeSetting::replicated_deduplication_window] != 0;
    if (deduplicate && !deduplication_info->isDisabled())
        deduplication_info->prewarmDataHashes();

    VectorWithMemoryTracking<PendingPart> pending;
    pending.reserve(part_blocks.size());
    for (size_t part_index = 0; part_index < part_blocks.size(); ++part_index)
    {
        auto & current_block = part_blocks[part_index];
        auto current_deduplication_info = deduplication_info->filterToPartition(partition_selector, part_index, deduplicate);
        auto result = current_deduplication_info->deduplicateSelf(deduplicate, current_block.partition_id, context);
        if (result.removed_rows > 0)
        {
            ProfileEvents::increment(ProfileEvents::SelfDuplicatedAsyncInserts, result.removed_tokens);
            current_block.block = std::move(result.filtered_block);
            current_deduplication_info = std::move(result.deduplication_info);
        }
        pending.push_back({std::move(current_block), std::move(current_deduplication_info)});
    }

    /// The parts of the block are committed atomically up to `max_parts_per_commit` parts (design section 5.5). Every part
    /// is a user partition, so the split is always between user partitions.
    const size_t max_parts_per_commit = (*storage.getSettings())[MergeTreeSetting::max_parts_per_commit];
    for (size_t begin = 0; begin < pending.size(); begin += max_parts_per_commit)
    {
        const size_t end = std::min(pending.size(), begin + max_parts_per_commit);

        auto & tailer = storage.getTailer();
        const auto & node = *storage.catalog_node;
        node.checkNotZombie();

        /// The basis: the applied state when the parts of this commit start to be written (protocol section 7.1).
        auto basis = tailer.commitBasis();
        if (!basis)
        {
            tailer.syncAndApplyToTip();
            basis = tailer.commitBasis();
        }
        if (!basis || tailer.status() != CatalogTailerStatus::Running)
            throw Exception(ErrorCodes::TABLE_IS_READ_ONLY, "The catalog of table {} is not applied (status {}): cannot insert",
                storage.getStorageID().getNameForLogs(), static_cast<int>(tailer.status()));

        /// The commit checks that the layout version is still that of the basis, so the parts must be written with the metadata
        /// of it. After a concurrent `ALTER` the header of the insert no longer matches the table: only who has the rows can retry, the
        /// client or the queue of asynchronous inserts.
        if (const UInt64 layout = storage.layoutVersionOf(*metadata_snapshot); layout != basis->layout_version)
            throw InsertMetadataOutdatedException(ErrorCodes::ABORTED,
                "A layout-changing ALTER of table {} was applied after the INSERT took the metadata of the table (layout version {}, now {}); "
                "retry the INSERT", storage.getStorageID().getNameForLogs(), layout, basis->layout_version);

        const auto & settings = context->getSettingsRef();
        auto faulty_zookeeper = node.getZooKeeperWithFaultInjection(context, "SharedCatalogMergeTreeSink", log, /*is_insert=*/ true);
        InsertCommit::ZooKeeperGetter get_zookeeper = [faulty_zookeeper, catalog_node = storage.catalog_node]
        {
            /// A fault, injected or real, drops the session of the wrapper: continue with the current one of the server.
            if (faulty_zookeeper->expired())
                faulty_zookeeper->setKeeper(catalog_node->getZooKeeper());
            return faulty_zookeeper;
        };
        const size_t max_retries = settings[Setting::insert_keeper_max_retries];
        const UInt64 fail_blob_write_after_n = settings[Setting::scmt_insert_blob_write_fail_after_n];

        fiu_do_on(FailPoints::scmt_insert_before_intent,
        {
            throw Exception(ErrorCodes::ABORTED, "Injected failure before M-INTENT");
        });

        /// `M-INTENT`. On an unknown outcome, never retry with the same UUID (protocol section 3.7): each call to
        /// `Blobset::create` chooses a fresh blobset UUID; any lost intent that applied is left with zero blobs and an
        /// `attempts/{b}` node for self-cleanup or GC (`M-GC-ABANDON`).
        std::optional<Blobset> created_blobset;
        for (size_t intent_attempt = 0;; ++intent_attempt)
        {
            try
            {
                auto zk = get_zookeeper();
                created_blobset.emplace(Blobset::create(
                    *zk, node.root(), node.registry(), storage.getStorageID().uuid, "insert", storage.disk_name,
                    storage.object_storage->getObjectsNamespace()));
                break;
            }
            catch (const Coordination::Exception & e)
            {
                if (!Coordination::isHardwareError(e.code) || intent_attempt >= max_retries)
                    throw;
                LOG_INFO(log, "M-INTENT failed with hardware error (attempt {}), retrying with a new blobset UUID: {}",
                    intent_attempt + 1, e.message());
            }
        }
        const auto & blobset = *created_blobset;
        const BlobsetJournal journal(blobset, storage.meta_store);
        /// All of them are known now, so the first write to the journal records the keys of all manifests.
        VectorWithMemoryTracking<UUID> part_uuids;
        part_uuids.reserve(end - begin);
        for (size_t i = begin; i < end; ++i)
            journal.expectManifest(part_uuids.emplace_back(UUIDHelpers::generateV4()));

        /// Pauseable point right after `M-INTENT` (P0.8 section 3.1: zombie writer abandoned by GC before commit).
        FailPointInjection::pauseFailPoint(FailPoints::scmt_insert_after_intent);

        Stopwatch watch;
        ProfileEvents::Counters batch_counters;
        auto profile_events_scope = std::make_unique<ProfileEventsScope>(&batch_counters);

        VectorWithMemoryTracking<WrittenPart> written;
        VectorWithMemoryTracking<UnfinishedPart> unfinished;
        bool committed = false;
        try
        {
            auto record_duplicated = [&](const WrittenPart & written_entry, UInt64 elapsed_ns, const std::shared_ptr<ProfileEvents::Counters::Snapshot> & counters_snapshot)
            {
                ProfileEvents::increment(
                    written_entry.is_async_insert ? ProfileEvents::DuplicatedAsyncInserts : ProfileEvents::DuplicatedInsertedBlocks,
                    written_entry.versions.back().commit_part.dedup_hashes.size());
                const auto & dropped = written_entry.versions.back();
                Strings block_ids(dropped.commit_part.dedup_hashes.begin(), dropped.commit_part.dedup_hashes.end());
                PartLog::addNewPart(
                    storage.getContext(),
                    PartLog::PartLogEntry(dropped.temp_part->part, elapsed_ns, counters_snapshot),
                    std::move(block_ids),
                    ExecutionStatus(ErrorCodes::INSERT_WAS_DEDUPLICATED, "The part was deduplicated"));
            };

            const auto finish_upload = [](UnfinishedPart & unfinished_part)
            {
                unfinished_part.temp_part->part->uuid = unfinished_part.part_uuid;
                unfinished_part.temp_part->finalize();
            };
            const auto seal_manifest = [](IMergeTreeDataPart & part)
            {
                /// The fully written part is sealed before `M-INSERT` can reference it (design section 5.3).
                part.getDataPartStorage().commitTransaction();
            };
            const auto make_written_version = [&](UnfinishedPart & unfinished_part) -> WrittenPart::Version
            {
                auto & current = pending[unfinished_part.pending_index];
                const UUID part_uuid = unfinished_part.part_uuid;
                auto & temp_part = unfinished_part.temp_part;
                auto & part = temp_part->part;

                WrittenPart::Version entry;
                auto & record = entry.commit_part.record;
                record.part_uuid = part_uuid;
                record.partition_id = part->info.getPartitionId();
                record.kind = CatalogPartKind::Regular;
                record.has_explicit_range = false;
                record.level = part->info.level;
                record.metadata_version = static_cast<UInt64>(metadata_snapshot->getMetadataVersion());
                record.layout_version = basis->layout_version;
                record.rows = part->rows_count;
                record.bytes = part->getBytesOnDisk();
                SharedCatalogPartsCollector::fillCatalogTTLFields(record, *part, *metadata_snapshot);
                for (const auto & [projection_name, _] : part->getProjectionParts())
                    record.projections.push_back(projection_name);
                record.storage_type = storage.storageTypeOfParts();
                record.creation_time_sec = static_cast<UInt64>(::time(nullptr));
                record.manifest_blobset = blobset.id();
                record.manifest_checksum = typeid_cast<const DataPartStorageFromManifest &>(part->getDataPartStorage()).getManifestChecksum();
                record.blobsets.push_back(blobset.id());

                for (const auto & block_id : getDeduplicationBlockIds(current.deduplication_info->getDeduplicationHashes(current.block.partition_id, deduplicate)))
                    entry.commit_part.dedup_hashes.push_back(block_id);
                entry.temp_part = std::move(temp_part);
                return entry;
            };
            /// As in `MergeTreeSink`: the uploads of several parts go on at once, up to this number of open files.
            size_t max_delayed_streams = 0;
            if (settings[Setting::max_insert_delayed_streams_for_parallel_write].changed)
                max_delayed_streams = settings[Setting::max_insert_delayed_streams_for_parallel_write];
            else if (storage.object_storage->supportParallelWrite())
                max_delayed_streams = DEFAULT_DELAYED_STREAMS_FOR_PARALLEL_WRITE;
            const auto process_list_element = context->getProcessListElement();

            MergeTreeDataWriter writer(storage);
            /// Returns no part if an insert-time merge left nothing to write.
            const auto write_part = [&](size_t pending_index, const UUID & part_uuid)
            {
                if (process_list_element)
                    process_list_element->checkTimeLimit();
                auto temp_part = writer.writeTempPartToStorage(
                    pending[pending_index].block, metadata_snapshot, context,
                    [&](const String & part_dir) -> MutableDataPartStoragePtr
                    {
                        return std::make_shared<DataPartStorageFromManifest>(
                            storage.getRelativeDataPath(), part_dir, storage.manifestStoreForWrite(), journal, part_uuid, storage.object_storage,
                            fail_blob_write_after_n);
                    });
                /// GC removes the objects of the attempt (design section 5.6), never the part itself.
                if (temp_part->part)
                    temp_part->part->is_temp = false;
                return temp_part;
            };
            {
                /// An explicit zero asks to finish each part before starting the next batch of uploads.
                const size_t seal_threads = settings[Setting::max_insert_delayed_streams_for_parallel_write].changed && max_delayed_streams == 0
                    ? 1 : std::min(end - begin, MAX_MANIFEST_SEAL_THREADS);
                /// A manifest may itself wait for the object storage writer pool.
                ThreadPool seal_pool(CurrentMetrics::end(), CurrentMetrics::end(), CurrentMetrics::end(), seal_threads);
                ThreadPoolCallbackRunnerLocal<void> seals(seal_pool, ThreadName::REMOTE_FS_WRITE_THREAD_POOL);
                size_t scheduled_seals = 0;
                size_t next_upload = 0;
                size_t delayed_streams = 0;
                const auto finish_uploads = [&](size_t end_upload)
                {
                    for (; next_upload < end_upload; ++next_upload)
                    {
                        auto & entry = unfinished[next_upload];
                        finish_upload(entry);
                        if (seal_threads == 1)
                            seal_manifest(*entry.temp_part->part);
                        else
                        {
                            seals.enqueueAndKeepTrack([seal_manifest, part = entry.temp_part->part] { seal_manifest(*part); });
                            if (++scheduled_seals == seal_threads)
                            {
                                seals.waitForAllToFinishAndRethrowFirstError();
                                scheduled_seals = 0;
                            }
                        }
                    }
                };

                unfinished.reserve(end - begin);
                for (size_t i = begin; i < end; ++i)
                {
                    auto temp_part = write_part(i, part_uuids[i - begin]);
                    if (!temp_part->part)
                        continue;

                    size_t streams = 0;
                    for (const auto & stream : temp_part->streams)
                        streams += stream.stream->getNumberOfOpenStreams();
                    /// Keep the new part in `unfinished` as well, so failure while finishing older uploads cancels it too.
                    unfinished.push_back({.pending_index = i, .part_uuid = part_uuids[i - begin], .temp_part = std::move(temp_part)});
                    if (delayed_streams + streams > max_delayed_streams)
                    {
                        finish_uploads(unfinished.size() - 1);
                        delayed_streams = 0;
                    }
                    delayed_streams += streams;
                }
                finish_uploads(unfinished.size());
                seals.waitForAllToFinishAndRethrowFirstError();
                /// On error the runner joins every started seal before any upload is cancelled or the blobset is abandoned.
            }

            written.reserve(unfinished.size());
            for (auto & unfinished_part : unfinished)
            {
                WrittenPart entry;
                entry.pending_index = unfinished_part.pending_index;
                entry.is_async_insert = pending[entry.pending_index].deduplication_info->isAsyncInsert();
                entry.versions.push_back(make_written_version(unfinished_part));
                written.push_back(std::move(entry));
            }
            unfinished.clear();

            if (written.empty())
            {
                InsertCommit::abandonOwn(get_zookeeper, node.root(), blobset, "nothing to commit", max_retries, log);
                continue;
            }

            InsertCommitRequest request{
                .root = node.root(),
                .paths = *storage.catalog_paths,
                .blobset = blobset,
                .owner_node = node.registry().nodeId(),
                .owner_incarnation = node.registry().incarnation(),
                .basis_position = basis->position,
                .layout_version = basis->layout_version,
                .commit_id = UUIDHelpers::generateV4(),
                .parts = {},
            };
            request.parts.reserve(written.size());
            for (const auto & entry : written)
                request.parts.push_back(entry.versions.back().commit_part);

            CommitRecorder recorder(
                storage.catalogMetaStore(), node.root(), get_zookeeper, max_retries, ErrorCodes::UNKNOWN_STATUS_OF_INSERT);
            /// Other sinks of this `INSERT` and other queries commit at the same time: they count these parts until the working set has them.
            StorageSharedCatalogMergeTree::TableSizeReservation size_reservation(storage);
            const auto check_size_limits = [&](const VectorWithMemoryTracking<size_t> & parts_of_commit) -> std::optional<String>
            {
                StorageSharedCatalogMergeTree::NewPartSizes sizes;
                sizes.reserve(parts_of_commit.size());
                for (const size_t index : parts_of_commit)
                    sizes.emplace_back(written[index].versions.back().temp_part->part);
                if (auto message = storage.findExceededTableSizeLimitForNewParts(sizes, &size_reservation))
                    return std::move(message->text);
                return std::nullopt;
            };
            /// Some sub-inserts of an asynchronous insert are duplicates (a flush of the queue, or an `INSERT SELECT` under
            /// `async_insert = 1` whose blocks were squashed): the same filtering as in `ReplicatedMergeTreeSink`, but the
            /// part is written again into the same blobset (protocol section 7.1, operation 2).
            const auto rewrite_part = [&](size_t index, const VectorWithMemoryTracking<String> & existing_hashes) -> std::optional<InsertCommitPart>
            {
                auto & entry = written[index];
                auto & current = pending[entry.pending_index];
                {
                    ProfileEventTimeIncrement<Microseconds> duplication_elapsed(ProfileEvents::DuplicationElapsedMicroseconds);
                    auto filtered = current.deduplication_info->deduplicateBlock(
                        std::vector<std::string>(existing_hashes.begin(), existing_hashes.end()), current.block.partition_id, context);
                    if (!filtered.filtered_block)
                        throw Exception(ErrorCodes::LOGICAL_ERROR, "None of {} duplicated sub-inserts is in part {}",
                            existing_hashes.size(), entry.versions.back().commit_part.record.part_uuid);
                    ProfileEvents::increment(
                        entry.is_async_insert ? ProfileEvents::DuplicatedAsyncInserts : ProfileEvents::DuplicatedInsertedBlocks,
                        filtered.removed_tokens);
                    LOG_DEBUG(log, "Removed {} of {} rows and {} of {} sub-inserts from part {}, left {} rows", filtered.removed_rows,
                        current.deduplication_info->getRows(), filtered.removed_tokens, current.deduplication_info->getCount(),
                        entry.versions.back().commit_part.record.part_uuid, filtered.filtered_block->rows());
                    current.block.block = std::move(filtered.filtered_block);
                    current.deduplication_info = std::move(filtered.deduplication_info);
                }
                if (current.block.block->rows() == 0)
                    return std::nullopt;

                current.block.partition = MergeTreePartition(entry.versions.back().temp_part->part->partition.value);
                const UUID part_uuid = UUIDHelpers::generateV4();
                journal.expectManifest(part_uuid);
                auto temp_part = write_part(entry.pending_index, part_uuid);
                if (!temp_part->part)
                    return std::nullopt;
                /// In `unfinished`, so that its uploads are cancelled if it cannot be finished.
                unfinished.push_back({.pending_index = entry.pending_index, .part_uuid = part_uuid, .temp_part = std::move(temp_part)});
                finish_upload(unfinished.back());
                seal_manifest(*unfinished.back().temp_part->part);
                entry.versions.push_back(make_written_version(unfinished.back()));
                unfinished.clear();
                return entry.versions.back().commit_part;
            };
            /// Pauseable point between the write of the parts and their commit, in every commit until it is disabled.
            FailPointInjection::pauseFailPoint(FailPoints::scmt_insert_pause_before_commit);

            InsertCommit commit(std::move(request), get_zookeeper, tailer, max_retries, check_size_limits, rewrite_part);
            const auto result = commit.run();
            committed = true;
            if (result.position)
                has_committed_parts = true;

            /// Before the acknowledgement: from here on, a restore of Keeper cannot make GC delete the data (protocol section 8.11).
            auto acknowledged_blobsets = result.duplicated_blobsets;
            if (result.position)
                acknowledged_blobsets.push_back(blobset.id());
            recorder.record(acknowledged_blobsets);

            if (!result.position)
            {
                profile_events_scope.reset();
                const UInt64 elapsed_ns = watch.elapsed();
                auto counters_snapshot = std::make_shared<ProfileEvents::Counters::Snapshot>(batch_counters.getPartiallyAtomicSnapshot());
                for (size_t i = 0; i < written.size(); ++i)
                    if (result.parts[i].outcome == InsertCommitPartOutcome::Deduplicated)
                        record_duplicated(written[i], elapsed_ns, counters_snapshot);
                LOG_INFO(log, "Every part of blobset {} is a duplicate, the block is deduplicated", blobset.id());
                continue;
            }

            /// Pauseable point after commit applied and before this node applies its own group / acknowledges (P0.8 section 3.1).
            FailPointInjection::pauseFailPoint(FailPoints::scmt_insert_before_ack);

            /// Acknowledge only after this node applied its own group (design section 5.10, protocol section 3.6).
            const auto wait = tailer.waitForPosition(*result.position, APPLY_OWN_COMMIT_TIMEOUT_MS);
            if (wait != CatalogWaitResult::Reached)
                throw Exception(ErrorCodes::UNKNOWN_STATUS_OF_INSERT,
                    "The insert was committed to the catalog at position {}, but this node did not apply it (wait result {})",
                    *result.position, static_cast<int>(wait));

            for (size_t i = 0; i < written.size(); ++i)
            {
                const auto & outcome = result.parts[i];
                const auto & part = written[i].versions.at(outcome.version).temp_part->part;
                if (outcome.outcome != InsertCommitPartOutcome::Committed)
                    LOG_INFO(log, "Part {} in partition {} is a duplicate", part->uuid, part->info.getPartitionId());
                else
                    LOG_DEBUG(log, "Allocated block number {} in partition {} for part {} of blobset {}, committed at position {}",
                        outcome.block_number, part->info.getPartitionId(), part->uuid, blobset.id(), *result.position);
            }

            /// The working set is built from the applied catalog state, never from the sink (work item `P1.8`): the
            /// committed parts are loaded from their manifests like the parts of any other node, and the insert is
            /// acknowledged once they are in the working set.
            storage.syncWorkingSet();

            profile_events_scope.reset();
            const UInt64 elapsed_ns = watch.elapsed();
            auto counters_snapshot = std::make_shared<ProfileEvents::Counters::Snapshot>(batch_counters.getPartiallyAtomicSnapshot());

            /// Prewarm caches under the active working-set part's key (`temp_part->part` keeps `tmp_insert_...` so its
            /// destruction does not evict `active_part`'s cache entries) and record the new parts in `system.part_log`.
            for (size_t i = 0; i < written.size(); ++i)
            {
                if (result.parts[i].outcome != InsertCommitPartOutcome::Committed)
                {
                    if (result.parts[i].outcome == InsertCommitPartOutcome::Deduplicated)
                        record_duplicated(written[i], elapsed_ns, counters_snapshot);
                    continue;
                }
                const auto & version = written[i].versions.at(result.parts[i].version);
                const auto & part = version.temp_part->part;
                const MergeTreePartInfo committed_info(
                    part->info.getPartitionId(),
                    static_cast<Int64>(result.parts[i].block_number),
                    static_cast<Int64>(result.parts[i].block_number),
                    part->info.level);
                auto active_part = storage.getActiveContainingPart(committed_info.getPartNameV1());
                const bool matched_active = active_part && active_part->uuid == part->uuid;
                if (matched_active)
                    version.temp_part->prewarmCachesForPart(*active_part);
                Strings block_ids(version.commit_part.dedup_hashes.begin(), version.commit_part.dedup_hashes.end());
                storage.writeNewPartLog(part, committed_info.getPartNameV1(), elapsed_ns, counters_snapshot, std::move(block_ids));
                StorageSharedCatalogMergeTree::incrementInsertedPartsProfileEvent(part->getType());
            }
        }
        catch (...)
        {
            /// Before the blobset is abandoned: no upload goes on after that.
            for (auto & unfinished_part : unfinished)
            {
                if (unfinished_part.temp_part)
                    unfinished_part.temp_part->cancel();
            }
            if (!committed)
            {
                /// The owner ends every attempt it starts (protocol section 3.5). If the commit ran, it abandoned the
                /// blobset already on a definitive failure, and this is a no-op; after an unresolved unknown outcome it
                /// makes the outcome definitive (protocol section 8.3).
                try
                {
                    if (!InsertCommit::abandonOwn(get_zookeeper, node.root(), blobset, getCurrentExceptionMessage(false), max_retries, log))
                        LOG_WARNING(log, "Blobset {} is committed although the insert failed: a lost copy of the commit applied", blobset.id());
                }
                catch (...)
                {
                    tryLogCurrentException(log, fmt::format("Cannot abandon blobset {}", blobset.id()));
                }
            }
            throw;
        }
    }
}

}
