#include <Storages/MergeTree/MergeSharedCatalogTask.h>

#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/ThreadFuzzer.h>
#include <Common/ThreadGroupSwitcher.h>
#include <Common/ThreadStatus.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/typeid_cast.h>
#include <Core/Settings.h>
#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage.h>
#include <Interpreters/Context.h>
#include <Interpreters/PartLog.h>
#include <Interpreters/PreparedSets.h>
#include <Storages/MergeTree/Compaction/PartsCollectors/SharedCatalogPartsCollector.h>
#include <Storages/MergeTree/DataPartStorageFromManifest.h>
#include <Storages/MergeTree/MergeTreeDataMergerMutator.h>
#include <Storages/MergeTree/MergeTreeMarksLoader.h>
#include <Storages/MergeTree/MergeTreeMutationEntry.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/MergeTree/SharedCatalog/BlobsetJournal.h>
#include <Storages/MergeTree/SharedCatalog/CatalogLogTailer.h>
#include <Storages/MergeTree/SharedCatalog/CatalogNode.h>
#include <Storages/MergeTree/SharedCatalog/DropCommit.h>
#include <Storages/MergeTree/SharedCatalog/InsertCommit.h>
#include <Storages/MergeTree/SharedCatalog/MergeAssignment.h>
#include <Storages/MergeTree/SharedCatalog/MergeCommit.h>
#include <Storages/MergeTree/SharedCatalog/MergeWorker.h>
#include <Storages/MergeTree/StorageSharedCatalogMergeTree.h>

#include <algorithm>
#include <chrono>
#include <ctime>

namespace DB
{

namespace ErrorCodes
{
    extern const int ABORTED;
    extern const int LOGICAL_ERROR;
    extern const int UNKNOWN_STATUS_OF_TRANSACTION;
}

namespace FailPoints
{
    extern const char scmt_merge_after_claim[];
    extern const char scmt_merge_execute_fail[];
}

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsUInt64 merge_failure_backoff_initial_ms;
    extern const MergeTreeSettingsUInt64 merge_failure_backoff_max_ms;
}

namespace Setting
{
    extern const SettingsBool enable_sharing_sets_for_mutations;
    extern const SettingsUInt64 insert_keeper_max_retries;
}

namespace
{

constexpr UInt64 APPLY_OWN_MERGE_TIMEOUT_MS = 300'000;
/// How often an executing merge checks that its claim is still its lease (work item `P2.3`). Only saves work: a merge
/// whose lease is gone cannot commit anyway once the new owner commits or GC abandons its blobset (protocol section 7.2).
constexpr UInt64 LEASE_CHECK_INTERVAL_MS = 5'000;

}

SharedCatalogMergeEntry::~SharedCatalogMergeEntry()
{
    if (!finalized)
    {
        LOG_WARNING(
            getLogger("SharedCatalogMergeEntry"),
            "SharedCatalogMergeEntry was not finalized, the finalization will happen in the destructor");
        finalize();
    }
}

void SharedCatalogMergeEntry::finalize()
{
    if (std::exchange(finalized, true))
        return;

    /// Untracks the claim and the attempt of its blobset (protocol section 8.3): the task released or committed it, or
    /// gave up on it, and then the self-cleanup releases it.
    claim.reset();

    if (auto cb = std::exchange(untag_callback, {}))
        cb();

    reader_pin.reset();
    ttl_merge_slot = MergeList::TTLMergeSlot{};
}

MergeSharedCatalogTask::MergeSharedCatalogTask(
    StorageSharedCatalogMergeTree & storage_,
    StorageMetadataPtr metadata_snapshot_,
    bool deduplicate_,
    Names deduplicate_by_columns_,
    bool cleanup_,
    SharedCatalogMergeEntryPtr merge_entry_,
    TableLockHolder table_lock_holder_,
    IExecutableTask::TaskResultCallback task_result_callback_,
    ThreadGroupPtr query_thread_group_,
    ContextPtr keeper_context_)
    : storage(storage_)
    , metadata_snapshot(std::move(metadata_snapshot_))
    , deduplicate(deduplicate_)
    , deduplicate_by_columns(std::move(deduplicate_by_columns_))
    , cleanup(cleanup_)
    , merge_entry(std::move(merge_entry_))
    , table_lock_holder(std::move(table_lock_holder_))
    , future_part(merge_entry->future_part)
    , keeper_context(std::move(keeper_context_))
    , task_result_callback(std::move(task_result_callback_))
    , log(getLogger(storage.getLogName() + " (MergeSharedCatalogTask)"))
{
    for (const auto & item : future_part->parts)
        priority.value += item->getBytesOnDisk();

    task_context = createTaskContext();
    thread_group = ThreadGroup::createForMergeMutate(task_context, std::move(query_thread_group_));

    merge_list_entry = storage.getContext()->getMergeList().insert(
        storage.getStorageID(),
        future_part,
        task_context,
        thread_group);
    (*merge_list_entry)->setAssigned();
    if (merge_entry->claim)
        running_merge = storage.registerRunningMerge(merge_entry->claim->assignment, *merge_list_entry->operator->());
}

MergeSharedCatalogTask::~MergeSharedCatalogTask()
{
    if (!committed.load(std::memory_order_acquire) && !abandoned.load(std::memory_order_acquire))
    {
        /// The writers of the merge hold copies of the blobset handle: they go first.
        merge_task.reset();
        mutate_task.reset();
        new_part.reset();
        releaseClaimIfUncommitted("merge task destroyed");
    }

    if (merge_entry)
        merge_entry->finalize();
}

StorageID MergeSharedCatalogTask::getStorageID() const
{
    return storage.getStorageID();
}

String MergeSharedCatalogTask::getQueryId() const
{
    return getStorageID().getShortName() + "::" + future_part->name;
}

void MergeSharedCatalogTask::setWaitingForPoolSlot(bool waiting) noexcept
{
    (*merge_list_entry)->setWaitingForPoolSlot(waiting);
}

void MergeSharedCatalogTask::onCompleted()
{
    const bool delay = state != State::SUCCESS;
    task_result_callback(delay);
}

bool MergeSharedCatalogTask::executeStep()
{
    auto component_guard = Coordination::setCurrentComponent("MergeSharedCatalogTask::executeStep");

    ThreadGroupSwitcher switcher(thread_group, ThreadName::MERGE_MUTATE, /*allow_existing_group=*/ true);

    switch (state)
    {
        case State::NEED_PREPARE:
        {
            prepare();
            state = State::NEED_EXECUTE;
            return true;
        }
        case State::NEED_EXECUTE:
        {
            try
            {
                if (dropsWholeParts())
                {
                    state = State::NEED_FINISH;
                    return true;
                }
                checkLease();
                fiu_do_on(FailPoints::scmt_merge_execute_fail, {
                    throw Exception(ErrorCodes::ABORTED, "Injected failure of a SharedCatalog merge");
                });
                if (mutate_task ? mutate_task->execute() : merge_task->execute())
                    return true;

                state = State::NEED_FINISH;
                return true;
            }
            catch (...)
            {
                tryLogCurrentException(__PRETTY_FUNCTION__, mutate_task ? "Exception in mutate_task." : "Exception in merge_task.");
                if (write_part_log && !std::exchange(part_log_written, true))
                    write_part_log(ExecutionStatus::fromCurrentException("", true));
                throw;
            }
        }
        case State::NEED_FINISH:
        {
            try
            {
                if (dropsWholeParts())
                    finishPartsDrop();
                else
                    finish();
                state = State::SUCCESS;
                return false;
            }
            catch (...)
            {
                tryLogCurrentException(__PRETTY_FUNCTION__, "Exception in merge commit.");
                if (write_part_log && !std::exchange(part_log_written, true))
                    write_part_log(ExecutionStatus::fromCurrentException("", true));
                throw;
            }
        }
        case State::SUCCESS:
        {
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Task with state SUCCESS mustn't be executed again");
        }
    }
}

void MergeSharedCatalogTask::prepare()
{
    using namespace SharedCatalog;

    stopwatch_ptr = std::make_unique<Stopwatch>();
    (*merge_list_entry)->onExecutionStart();

    Strings mutation_ids;
    for (const UInt64 version : merge_entry->mutation_versions)
        mutation_ids.push_back(MergeTreeMutationEntry::versionToFileName(version));

    /// The removal of applied patch parts or empty parts merges nothing: its only events are the `RemovePart` ones of the parts.
    const bool is_logged = merge_entry->claim && merge_entry->claim->assignment.type != SharedCatalog::MergeAssignmentType::DropPatches
        && merge_entry->claim->assignment.type != SharedCatalog::MergeAssignmentType::DropEmptyParts;
    if (is_logged)
        storage.writePartLog(
            mutates() ? PartLogElement::MUTATE_PART_START : PartLogElement::MERGE_PARTS_START, {}, 0,
            future_part->name, new_part, future_part->parts, merge_list_entry.get(), {}, mutation_ids, {});

    write_part_log = [is_logged, this, mutation_ids, is_mutation = mutates()](const ExecutionStatus & execution_status)
    {
        if (!is_logged)
            return;
        if (mutate_task)
            mutate_task->updateProfileEvents();
        auto profile_counters_snapshot = std::make_shared<ProfileEvents::Counters::Snapshot>(
            thread_group->performance_counters.getPartiallyAtomicSnapshot());
        auto projections_duration_ms = merge_task ? merge_task->grabProjectionsMergeTime() : std::map<String, UInt64>{};
        storage.writePartLog(
            is_mutation ? PartLogElement::MUTATE_PART : PartLogElement::MERGE_PARTS,
            execution_status,
            stopwatch_ptr->elapsed(),
            future_part->name,
            new_part,
            future_part->parts,
            merge_list_entry.get(),
            std::move(profile_counters_snapshot),
            mutation_ids,
            projections_duration_ms);
    };

    const auto & node = *storage.catalog_node;
    node.checkNotZombie();

    const ContextPtr effective_keeper_context = keeper_context ? keeper_context : ContextPtr(task_context);
    max_retries = effective_keeper_context->getSettingsRef()[Setting::insert_keeper_max_retries];
    get_zookeeper = storage.makeCatalogZooKeeperGetter(storage.catalog_node, effective_keeper_context, "MergeSharedCatalogTask");

    result_part_uuid = UUIDHelpers::generateV4();

    if (!merge_entry->claim)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The merge of {} has no claimed assignment", future_part->name);
    /// A drop of whole parts writes nothing: no blobset, no `MergeTask` (work items `P5.2`, `P2.8`).
    if (dropsWholeParts())
    {
        if (merge_entry->claim->blobset)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "The part drop {} was claimed with a blobset", merge_entry->claim->name);
        return;
    }

    /// The blobset of the claim: `M-CLAIM` created it with the operations of `M-INTENT` (protocol section 11.5).
    if (!merge_entry->claim || !merge_entry->claim->blobset)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The merge of {} has no claimed assignment with a blobset", future_part->name);
    blobset.emplace(*merge_entry->claim->blobset);

    /// The assignment is claimed and nothing is written yet (fault-injection hook of work item `P2.2`).
    FailPointInjection::pauseFailPoint(FailPoints::scmt_merge_after_claim);

    const BlobsetJournal journal(*blobset, storage.meta_store);
    auto part_storage_factory =
        [&storage_ref = this->storage, journal, part_uuid = result_part_uuid](const String & part_dir) -> MutableDataPartStoragePtr
    {
        return std::make_shared<DataPartStorageFromManifest>(
            storage_ref.getRelativeDataPath(),
            part_dir,
            storage_ref.manifestStoreForWrite(),
            journal,
            part_uuid,
            storage_ref.object_storage,
            /*fail_blob_write_after_n_=*/ 1,
            DataPartStorageFromManifest::WriteKind::Merge);
    };

    if (mutates())
    {
        /// `MutateTask` writes this UUID into the part.
        future_part->uuid = result_part_uuid;
        /// As `MutatePlainMergeTreeTask`: the tasks of one mutation that run at the same time share the sets of its subqueries.
        if (task_context->getSettingsRef()[Setting::enable_sharing_sets_for_mutations])
            task_context->setPreparedSetsCache(
                std::make_shared<PreparedSetsCache>(storage.getPreparedSetsCache(future_part->part_info.mutation)));
        mutate_task = storage.merger_mutator.mutatePartToTemporaryPart(
            future_part,
            metadata_snapshot,
            merge_entry->mutation_commands,
            merge_list_entry.get(),
            ::time(nullptr),
            task_context,
            NO_TRANSACTION_PTR,
            /*space_reservation=*/ nullptr,
            table_lock_holder,
            std::move(part_storage_factory));
        return;
    }

    merge_task = storage.merger_mutator.mergePartsToTemporaryPart(
        future_part,
        metadata_snapshot,
        merge_list_entry.get(),
        /*projection_merge_list_element=*/ {},
        table_lock_holder,
        ::time(nullptr),
        task_context,
        /*space_reservation=*/ nullptr,
        deduplicate,
        deduplicate_by_columns,
        cleanup,
        storage.merging_params,
        NO_TRANSACTION_PTR,
        /*projection=*/ nullptr,
        /*parent_part=*/ nullptr,
        /*suffix=*/ "",
        std::move(part_storage_factory));
}

void MergeSharedCatalogTask::checkLease()
{
    if (lease_check_watch && lease_check_watch->elapsedMilliseconds() < LEASE_CHECK_INTERVAL_MS)
        return;
    if (!lease_check_watch)
        lease_check_watch.emplace();
    else
        lease_check_watch->restart();

    /// A zombie stops all catalog work (protocol section 11.1).
    storage.catalog_node->checkNotZombie();
    checkMutationsNotKilled();

    const auto & claim = *merge_entry->claim;
    std::optional<String> lost;
    try
    {
        auto zk = get_zookeeper();
        lost = SharedCatalog::MergeWorker::leaseLostReason(
            *zk, *storage.catalog_paths, claim.name, *claim.assignment.owner, claim.assignment.blobset);
    }
    catch (const Coordination::Exception & e)
    {
        /// The check is hygiene: the merge goes on, and the next check reads again.
        if (!Coordination::isHardwareError(e.code))
            throw;
        LOG_INFO(log, "Cannot check the lease of merge assignment {}: {}", claim.name, e.message());
        return;
    }
    if (lost)
        throw Exception(ErrorCodes::ABORTED,
            "The merge of {} lost its lease on assignment {}: {}", future_part->name, claim.name, *lost);
}

std::optional<UInt64> MergeSharedCatalogTask::findKilledMutation() const
{
    if (merge_entry->mutation_versions.empty())
        return std::nullopt;
    /// The source is older than the mutations, so they stay pending while it is active, unless they are killed. If it is no
    /// longer active, the commit fails anyway.
    const auto mutations = storage.getTailer().mutations();
    for (const UInt64 version : merge_entry->mutation_versions)
    {
        if (!mutations.pending.contains(version))
            return version;
    }
    return std::nullopt;
}

void MergeSharedCatalogTask::checkMutationsNotKilled() const
{
    if (const auto version = findKilledMutation())
        throw Exception(ErrorCodes::ABORTED, "Mutation {} of part {} is no longer pending: it was killed, or the part was dropped",
            MergeTreeMutationEntry::versionToFileName(*version), future_part->parts.front()->name);
}

void MergeSharedCatalogTask::finish()
{
    using namespace SharedCatalog;

    /// Its own commit makes the assignment stale.
    running_merge.reset();

    /// A kill may come after this check: the result of the mutation then stays, as in `MergeTree` (protocol section 7.9).
    checkMutationsNotKilled();

    VectorWithMemoryTracking<CatalogAffectedRows> affected_rows;
    if (mutate_task)
    {
        for (const auto & [command, rows] : mutate_task->getAffectedRows())
            affected_rows.push_back({.mutation_version = command.mutation_number, .command_index = command.command_index, .rows = rows});
    }
    new_part = mutate_task ? mutate_task->takeResultPart() : merge_task->takeResultPart();
    new_part->is_temp = false;
    new_part->uuid = result_part_uuid;

    if (new_part->rows_count == 0 && isTTLMergeType(future_part->merge_type))
    {
        /// The TTL removed every row: drop the sources instead of adding an empty part (protocol section 7.3; upstream
        /// adds the empty part and removes it later, `clearEmptyParts`). The blobset holds only the empty part and is
        /// abandoned after the commit: no part refers to it (rule R1).
        const UInt64 position = commitPartsDrop();
        LOG_DEBUG(log, "The TTL merge of {} removed every row: committed M-PART-DROP of its {} sources at catalog position {}",
            future_part->name, merge_entry->source_uuids.size(), position);

        merge_task.reset();
        new_part.reset();
        bool abandoned_blobset = false;
        try
        {
            abandoned_blobset = SharedCatalog::InsertCommit::abandonOwn(
                get_zookeeper, storage.catalog_node->root(), *blobset, "the TTL merge result has no rows", max_retries, log,
                ErrorCodes::UNKNOWN_STATUS_OF_TRANSACTION);
        }
        catch (...)
        {
            tryLogCurrentException(log, fmt::format("Cannot abandon blobset {} of the empty TTL merge result", blobset->id()));
        }
        if (!abandoned_blobset)
        {
            /// Untracked from here: the self-cleanup abandons the `writing` blobset of this process (protocol section 8.3).
            /// It is never `committed`: no `M-MERGE` was sent for it.
            blobset.reset();
            merge_entry->claim.reset();
            storage.catalog_node->registry().ownRecords()->notifyUnknownOutcome();
        }

        if (!std::exchange(part_log_written, true))
            write_part_log({});
        merge_entry->finalize();
        return;
    }

    /// As `MergeTree` (`renameTempPartAndReplaceImpl`): only a result that is larger than its sources can be refused.
    if (new_part->rows_count != 0)
    {
        auto parts_lock = storage.readLockParts();
        storage.throwIfTableSizeLimitsExceeded(parts_lock, new_part.get(), future_part->parts);
    }

    /// Seals the manifest so `getManifestChecksum` and `manifestKey` are final before `M-MERGE`.
    new_part->getDataPartStorage().commitTransaction();

    const auto & node = *storage.catalog_node;
    auto & tailer = storage.getTailer();

    CatalogPartRecord record;
    record.part_uuid = result_part_uuid;
    record.partition_id = new_part->info.getPartitionId();
    record.bucket = merge_entry->bucket;
    record.kind = new_part->info.isPatch() ? CatalogPartKind::Patch : CatalogPartKind::Regular;
    record.has_explicit_range = true;
    record.min_block = static_cast<UInt64>(new_part->info.min_block);
    record.max_block = static_cast<UInt64>(new_part->info.max_block);
    record.level = new_part->info.level;
    /// Unmutated merges carry `data_version == min_block`, matching `loadPartFromCatalog` (`mutation = 0` when
    /// `data_version == min_block`), whereas `max(source.data_version)` would synthesize a bogus mutation suffix.
    record.data_version = static_cast<UInt64>(new_part->info.getDataVersion());
    /// A mutation may keep files of the source as an older metadata version defines them, and then also keeps that version.
    /// A merged patch part has the version of its oldest source (`MergeTreeDataMergerMutator::mergePartsToTemporaryPart`).
    const bool own_metadata_version = mutate_task || new_part->info.isPatch();
    record.metadata_version = static_cast<UInt64>(own_metadata_version ? new_part->getMetadataVersion() : metadata_snapshot->getMetadataVersion());
    record.layout_version = merge_entry->basis.layout_version;
    record.rows = new_part->rows_count;
    record.bytes = new_part->getBytesOnDisk();
    if (!new_part->info.isPatch())
    {
        SharedCatalogPartsCollector::fillCatalogTTLFields(record, *new_part, *metadata_snapshot);
        SharedCatalogPartsCollector::fillCatalogExistingRows(record, *new_part);
    }
    for (const auto & [projection_name, _] : new_part->getProjectionParts())
        record.projections.push_back(projection_name);
    record.storage_type = storage.storageTypeOfParts();
    record.creation_time_sec = static_cast<UInt64>(::time(nullptr));
    record.manifest_blobset = blobset->id();
    const auto & result_storage = typeid_cast<const DataPartStorageFromManifest &>(new_part->getDataPartStorage());
    record.manifest_checksum = result_storage.getManifestChecksum();
    record.blobsets.push_back(blobset->id());
    if (mutate_task)
    {
        /// The blobsets of the reused files (protocol section 7.2, `ADD-PART(r, {b} ∪ R)`). The source's record must name
        /// them: its references keep them from garbage collection until the commit adds those of the result.
        for (const auto & referenced : result_storage.getReferencedBlobsets())
        {
            if (referenced == blobset->id())
                continue;
            if (std::ranges::find(merge_entry->source_blobsets, referenced) == merge_entry->source_blobsets.end())
                throw Exception(ErrorCodes::LOGICAL_ERROR, "The mutated part {} refers to blobset {}, which its source part {} does not refer to",
                    new_part->name, referenced, future_part->parts.front()->name);
            record.blobsets.push_back(referenced);
        }
    }

    MergeCommitRequest request{
        .root = node.root(),
        .paths = *storage.catalog_paths,
        .blobset = *blobset,
        .owner_node = node.registry().nodeId(),
        .owner_incarnation = node.registry().incarnation(),
        .basis = merge_entry->basis,
        .commit_id = UUIDHelpers::generateV4(),
        .source_parts = merge_entry->source_uuids,
        .applied_patches = merge_entry->applied_patches,
        .base_partition_id = merge_entry->base_partition_id,
        .result_part = std::move(record),
        .replace_kind = mutate_task ? CatalogReplaceKind::Mutate
            : isTTLMergeType(future_part->merge_type) ? CatalogReplaceKind::Ttl : CatalogReplaceKind::Merge,
        .affected_rows = std::move(affected_rows),
        /// The local executor commits in the scheduler leader's role (design sections 5.16, 8.1): `SCHED-FENCE`. A worker
        /// of the merge service commits without a leader fence: its lease is the assignment (protocol section 11.2).
        .scheduler_candidate_path = merge_entry->scheduler_candidate_path.empty()
            ? std::nullopt : std::optional<String>(merge_entry->scheduler_candidate_path),
        .assignment_name = merge_entry->claim->name,
    };

    MergeCommit commit(std::move(request), get_zookeeper, tailer, max_retries);
    const auto result = commit.run();
    committed.store(true, std::memory_order_release);
    /// The sources left the catalog with this commit, whether or not this node still applies it.
    storage.writePartRemovalLog(future_part->parts);
    /// The catalog owns this part now; `clearCaches` during `new_part.reset` must not evict the active part loaded under `new_part->name`.
    new_part->is_duplicate = true;
    for (const auto & [_, projection] : new_part->getProjectionParts())
        projection->is_duplicate = true;

    LOG_DEBUG(log, "Committed M-MERGE for part {} ({}) of table {} at catalog position {} ({} attempts, {} unknown outcomes)",
        new_part->name, result_part_uuid, storage.getStorageID().getNameForLogs(), result.position, result.attempts, result.unknown_outcomes);

    tailer.notify();
    const auto wait = tailer.waitForPosition(result.position, APPLY_OWN_MERGE_TIMEOUT_MS);
    if (wait != CatalogWaitResult::Reached)
    {
        throw Exception(ErrorCodes::UNKNOWN_STATUS_OF_TRANSACTION,
            "The merge was committed to the catalog of table {} at position {}, but this node did not apply it (wait result {})",
            storage.getStorageID().getNameForLogs(), result.position, static_cast<int>(wait));
    }

    storage.syncWorkingSet();

    if (auto active_part = storage.getActiveContainingPart(new_part->name);
        active_part && active_part->uuid == result_part_uuid)
    {
        auto prewarm_caches = storage.getCachesToPrewarm(new_part->getBytesUncompressedOnDisk());

        if (prewarm_caches.mark_cache && merge_task)
        {
            auto marks = merge_task->releaseCachedMarks();
            addMarksToCache(*active_part, marks, prewarm_caches.mark_cache.get());
        }

        if (prewarm_caches.index_mark_cache && merge_task)
        {
            auto index_marks = merge_task->releaseCachedIndexMarks();
            addMarksToCache(*active_part, index_marks, prewarm_caches.index_mark_cache.get());
        }

        if (prewarm_caches.primary_index_cache)
            new_part->moveIndexToCacheForPart(*active_part, *prewarm_caches.primary_index_cache);

        if (prewarm_caches.statistics_cache)
            active_part->loadStatisticsToCache(*prewarm_caches.statistics_cache);
    }

    ThreadFuzzer::maybeInjectSleep();
    ThreadFuzzer::maybeInjectMemoryLimitException();

    if (!std::exchange(part_log_written, true))
        write_part_log({});

    if (merge_task)
        StorageSharedCatalogMergeTree::incrementMergedPartsProfileEvent(new_part->getType());

    /// Destroy the writer/task resources while still under the task's `ThreadGroup` and before `finalize()`.
    merge_task.reset();
    mutate_task.reset();
    new_part.reset();
    merge_entry->finalize();
}

bool MergeSharedCatalogTask::dropsWholeParts() const
{
    return merge_entry && merge_entry->claim && merge_entry->claim->assignment.writesNoData();
}

UInt64 MergeSharedCatalogTask::commitPartsDrop()
{
    using namespace SharedCatalog;

    const auto & node = *storage.catalog_node;
    node.checkNotZombie();
    auto & tailer = storage.getTailer();

    /// Protocol section 7.3 with the assignment: the parts' records removed at version 0, the fences of the
    /// assignment's basis checked (not bumped), the assignment removed, `REPLACE_PARTS {kind: ttl}` without a result, or
    /// `{kind: drop_part}` for patch parts and empty parts.
    DropCommitRequest request;
    request.kind = DropCommitRequest::Kind::Parts;
    request.root = node.root();
    request.table_root = storage.catalog_paths->root;
    request.issuer_node = node.registry().nodeId();
    request.issuer_incarnation = node.registry().incarnation();
    request.commit_id = UUIDHelpers::generateV4();
    request.parts = merge_entry->source_uuids;
    request.assignment_name = merge_entry->claim->name;
    request.assignment_basis = merge_entry->basis;
    request.assignment_partitions = {merge_entry->base_partition_id};
    if (!merge_entry->scheduler_candidate_path.empty())
        request.scheduler_candidate_path = merge_entry->scheduler_candidate_path;
    request.replace_kind = isTTLMergeType(future_part->merge_type) ? CatalogReplaceKind::Ttl : CatalogReplaceKind::DropPart;

    DropCommit commit(std::move(request), get_zookeeper, tailer, max_retries);
    const auto result = commit.run();
    committed.store(true, std::memory_order_release);
    storage.writePartRemovalLog(future_part->parts);

    tailer.notify();
    const auto wait = tailer.waitForPosition(result.position, APPLY_OWN_MERGE_TIMEOUT_MS);
    if (wait != CatalogWaitResult::Reached)
    {
        throw Exception(ErrorCodes::UNKNOWN_STATUS_OF_TRANSACTION,
            "The part drop was committed to the catalog of table {} at position {}, but this node did not apply it (wait result {})",
            storage.getStorageID().getNameForLogs(), result.position, static_cast<int>(wait));
    }
    storage.syncWorkingSet();
    return result.position;
}

void MergeSharedCatalogTask::finishPartsDrop()
{
    const UInt64 position = commitPartsDrop();
    LOG_DEBUG(log, "Committed the {} of {} parts ({}) of table {} at catalog position {}",
        isTTLMergeType(future_part->merge_type) ? "whole-part TTL drop" : "drop",
        merge_entry->source_uuids.size(), future_part->name, storage.getStorageID().getNameForLogs(), position);
    if (!std::exchange(part_log_written, true))
        write_part_log({});
    merge_entry->finalize();
}

void MergeSharedCatalogTask::releaseClaimIfUncommitted(const String & reason) noexcept
{
    if (!merge_entry || !merge_entry->claim || committed.load(std::memory_order_acquire) || abandoned.exchange(true, std::memory_order_acq_rel))
        return;

    /// The commit may have failed because the node does not lead the scheduler any more.
    storage.recheck_scheduler_election.store(true);

    auto component_guard = Coordination::setCurrentComponent("MergeSharedCatalogTask::releaseClaim");
    const auto & claim = *merge_entry->claim;
    String exception = reason;
    if (std::current_exception())
        exception = getCurrentExceptionMessage(/*with_stacktrace=*/ false);

    bool released = false;
    try
    {
        auto zk_getter = get_zookeeper;
        if (!zk_getter && storage.catalog_node)
            zk_getter = storage.makeCatalogZooKeeperGetter(storage.catalog_node, task_context, "MergeSharedCatalogTask::release");

        if (zk_getter && storage.catalog_node)
        {
            /// The error may be the one of the killed mutation. The other mutations of the assignment, and later ones of the part,
            /// must not report it as theirs (`StorageSharedCatalogMergeTree::getMutationsStatus`). The log has the error.
            if (const auto killed = findKilledMutation())
                exception = getExceptionMessage(Exception(ErrorCodes::ABORTED, "Mutation {} was killed during the attempt, or the part was dropped",
                    MergeTreeMutationEntry::versionToFileName(*killed)), /*with_stacktrace=*/ false);

            /// `M-RELEASE` (protocol section 11.5), once: if it fails, the claim stays with this process untracked, and
            /// the self-cleanup that the unknown outcome triggers releases it (protocol section 8.3).
            auto zk = zk_getter();
            const UInt64 now_ms = static_cast<UInt64>(
                std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::system_clock::now().time_since_epoch()).count());
            const auto settings = storage.getSettings();
            const UInt64 not_before_ms = SharedCatalog::mergeFailureNotBeforeMs(
                claim.assignment.attempts + 1, now_ms,
                (*settings)[MergeTreeSetting::merge_failure_backoff_initial_ms],
                (*settings)[MergeTreeSetting::merge_failure_backoff_max_ms]);
            SharedCatalog::releaseMergeClaim(
                *zk, storage.catalog_node->root(), *storage.catalog_paths, claim.name, *claim.assignment.owner,
                claim.assignment.blobset, exception, not_before_ms);
            released = true;
            LOG_INFO(log, "Released merge assignment {} (M-RELEASE): {}", claim.name, exception);

            if (merge_entry->cancel_on_failure && !merge_entry->scheduler_candidate_path.empty())
            {
                /// `M-CANCEL` (protocol section 11.5) of the assignment `OPTIMIZE` created for itself, in the leader role.
                if (auto current = SharedCatalog::readMergeAssignment(*zk, *storage.catalog_paths, claim.name); current && !current->assignment.owner)
                {
                    auto fence = zkutil::makeCheckRequest(merge_entry->scheduler_candidate_path, -1);
                    if (SharedCatalog::cancelMergeAssignment(*zk, *storage.catalog_paths, fence, *current))
                        LOG_INFO(log, "Cancelled merge assignment {} of the failed OPTIMIZE (M-CANCEL)", claim.name);
                }
            }
        }
    }
    catch (...)
    {
        tryLogCurrentException(log, fmt::format("Cannot release merge assignment {} (blobset {})", claim.name,
            claim.assignment.blobset ? DB::toString(*claim.assignment.blobset) : String("none")));
    }

    if (!released && storage.catalog_node)
    {
        /// Untrack the claim and its attempt before asking for the self-cleanup, which releases only untracked claims.
        blobset.reset();
        merge_entry->claim.reset();
        storage.catalog_node->registry().ownRecords()->notifyUnknownOutcome();
    }
}

void MergeSharedCatalogTask::cancel() noexcept
{
    auto component_guard = Coordination::setCurrentComponent("MergeSharedCatalogTask::cancel");

    if (merge_task)
    {
        merge_task->cancel();
        merge_task.reset();
    }
    if (mutate_task)
    {
        mutate_task->cancel();
        mutate_task.reset();
    }

    /// Never call `removeIfNeeded()`: part removal in SCMT belongs to GC via blobset abandonment.
    new_part.reset();

    releaseClaimIfUncommitted("merge cancelled");

    if (merge_entry)
        merge_entry->finalize();
}

ContextMutablePtr MergeSharedCatalogTask::createTaskContext() const
{
    auto context = Context::createCopy(storage.getContext()->getBackgroundContext());
    if (mutates())
        context->makeQueryContextForMutate(*storage.getSettings());
    else
        context->makeQueryContextForMerge(*storage.getSettings());
    const auto query_id = MergeSharedCatalogTask::getQueryId();
    context->setCurrentQueryId(query_id);
    return context;
}

}
