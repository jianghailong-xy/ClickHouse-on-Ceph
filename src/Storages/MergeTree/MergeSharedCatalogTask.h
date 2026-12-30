#pragma once

#include <Storages/MergeTree/IExecutableTask.h>
#include <Storages/MergeTree/MergeList.h>
#include <Storages/MergeTree/MergeTask.h>
#include <Storages/MergeTree/MutateTask.h>
#include <Storages/MutationCommands.h>
#include <Storages/MergeTree/SharedCatalog/Blobset.h>
#include <Storages/MergeTree/SharedCatalog/CatalogState.h>
#include <Storages/MergeTree/SharedCatalog/MergeAssignment.h>
#include <Storages/MergeTree/SharedCatalog/ReaderRegistration.h>
#include <Storages/StorageInMemoryMetadata.h>

#include <Common/VectorWithMemoryTracking.h>
#include <Common/scope_guard_safe.h>
#include <Common/ZooKeeper/ZooKeeperWithFaultInjection.h>

#include <atomic>
#include <functional>
#include <memory>
#include <optional>

namespace DB
{

class StorageSharedCatalogMergeTree;

/// A claimed merge assignment prepared for `MergeSharedCatalogTask` by the local executor
/// (`StorageSharedCatalogMergeTree::claimMergeAssignment`; work items `P1.18`, `P2.2`; design sections 5.9, 8.1, 8.2).
struct SharedCatalogMergeEntry
{
    FutureMergedMutatedPartPtr future_part;
    /// For a `MUTATE` assignment (work item `P2.6`): the commands to execute, and the versions of their mutations.
    MutationCommandsConstPtr mutation_commands;
    VectorWithMemoryTracking<UInt64> mutation_versions;
    /// The blobsets in the record of the mutated part, the only ones besides the claim's that the result may refer to.
    VectorWithMemoryTracking<UUID> source_blobsets;
    /// The claim (`M-CLAIM`): the assignment, its blobset, and the tracking of both (protocol section 8.3). Reset by
    /// `finalize`, which untracks them; the task releases an uncommitted claim before (`M-RELEASE`).
    std::optional<SharedCatalog::MergeClaim> claim;
    /// An assignment that `OPTIMIZE` created for itself: cancelled (`M-CANCEL`) when its execution fails, so that the
    /// background does not repeat the user's request later.
    bool cancel_on_failure = false;
    /// From the assignment: the basis of the scheduler's applied state (invariant `I-BASIS`).
    SharedCatalog::CatalogCommitBasis basis;
    VectorWithMemoryTracking<UUID> source_uuids;
    /// The patch parts that a merge applies (work item `P2.8`): the commit checks that they are still active.
    VectorWithMemoryTracking<UUID> applied_patches;
    String base_partition_id;
    UInt32 bucket = 0;
    /// The local executor's leader candidate (`SCHED-FENCE` on the commit); empty for a worker of the merge service.
    String scheduler_candidate_path;
    /// Keeps the node's published reader pin at or below selection time while source manifests and blobs are read.
    SharedCatalog::ReaderQueryPinPtr reader_pin;
    MergeList::TTLMergeSlot ttl_merge_slot;
    std::function<void()> untag_callback;
    bool finalized = false;

    SharedCatalogMergeEntry() = default;
    ~SharedCatalogMergeEntry();

    SharedCatalogMergeEntry(const SharedCatalogMergeEntry &) = delete;
    SharedCatalogMergeEntry & operator=(const SharedCatalogMergeEntry &) = delete;

    void finalize();
};

using SharedCatalogMergeEntryPtr = std::shared_ptr<SharedCatalogMergeEntry>;

/// The merge of a claimed assignment, executed by the local executor or by a worker of the merge service of
/// `SharedCatalogMergeTree` (work items `P1.18`, `P2.2`, `P2.3`; design sections 8.1-8.3; protocol sections 7.2, 11.5).
///
/// Executes `MergeTask` into `DataPartStorageFromManifest` (`WriteKind::Merge`) in the blobset of the claim (created
/// by `M-CLAIM`), seals the manifest, and commits `REPLACE_PARTS` (`M-MERGE`) with the basis of the assignment, removing
/// the assignment (operation 5); the local executor works in the scheduler leader's role and fences its commit by the
/// scheduler candidate path (`SCHED-FENCE`, operation 0), a worker of the merge service does not. While it executes, the
/// task checks between its steps that the claim is still its lease (`MergeWorker::leaseLostReason`) and stops early if not. A step
/// that is running stops when this node applies a change that makes the assignment stale (`cancelStaleMerges`). Any failure, cancellation, or destruction before commit releases
/// the claim (`M-RELEASE`), which also abandons the blobset while it is `writing`; an assignment that `OPTIMIZE`
/// created for itself is then cancelled (`M-CANCEL`).
///
/// A `MUTATE` assignment (work item `P2.6`, design section 9.1) runs `MutateTask` instead of `MergeTask`. The files of the
/// source that the mutation does not change are not copied: the manifest of the result refers to their blobs, and its
/// catalog record names the blobsets of these blobs besides the blobset of the claim (protocol section 7.2). The task stops
/// if one of the mutations is killed. A result without rows is committed as an empty part, like an unchanged one.
///
/// A whole-part TTL drop (a `DROP_EXPIRED_PARTS` assignment, claimed without a blobset) runs no `MergeTask`:
/// it commits `M-PART-DROP` of its sources with the removal of the assignment (work item `P5.2`, protocol section 7.3).
/// A TTL merge whose result has no rows commits the same way instead of adding an empty part, and abandons its blobset.
/// A `DROP_PATCHES` assignment (work item `P2.8`) and a `DROP_EMPTY_PARTS` one (work item `P5.7`) also commit `M-PART-DROP` of its sources, of kind `drop_part`.
///
/// A merge applies the patch parts of its assignment to its sources, and a mutation those below its version (work item
/// `P2.8`). They stay active for the parts that have not applied them yet.
class MergeSharedCatalogTask final : public IExecutableTask
{
public:
    MergeSharedCatalogTask(
        StorageSharedCatalogMergeTree & storage_,
        StorageMetadataPtr metadata_snapshot_,
        bool deduplicate_,
        Names deduplicate_by_columns_,
        bool cleanup_,
        SharedCatalogMergeEntryPtr merge_entry_,
        TableLockHolder table_lock_holder_,
        IExecutableTask::TaskResultCallback task_result_callback_,
        ThreadGroupPtr query_thread_group_,
        ContextPtr keeper_context_ = nullptr);

    ~MergeSharedCatalogTask() override;

    bool executeStep() override;
    void setWaitingForPoolSlot(bool waiting) noexcept override;
    void onCompleted() override;
    StorageID getStorageID() const override;
    Priority getPriority() const override { return priority; }
    String getQueryId() const override;

    void cancel() noexcept override;

private:
    void prepare();
    /// Throws `ABORTED` once the claim is no longer this worker's lease (reassigned, cancelled, or committed by an
    /// earlier owner) or the node is a zombie; checked at most every few seconds while the merge executes.
    void checkLease();
    /// Throws `ABORTED` once one of the mutations it executes was killed, as far as this node applied the catalog.
    void checkMutationsNotKilled() const;
    std::optional<UInt64> findKilledMutation() const;
    void finish();
    /// The commit of a whole-part TTL drop, of a TTL merge whose result has no rows (work item `P5.2`), and of a drop of
    /// patch parts (work item `P2.8`): `M-PART-DROP` of the sources with the removal of the assignment, kind `ttl` or
    /// `drop_part` (protocol section 7.3). Returns the position.
    UInt64 commitPartsDrop();
    void finishPartsDrop();
    void releaseClaimIfUncommitted(const String & reason) noexcept;
    /// Whether the claimed assignment is a whole-part TTL drop or a drop of patch parts, which writes no data and runs no
    /// `MergeTask`.
    bool dropsWholeParts() const;
    bool mutates() const { return merge_entry && merge_entry->mutation_commands; }
    ContextMutablePtr createTaskContext() const;

    enum class State : uint8_t
    {
        NEED_PREPARE,
        NEED_EXECUTE,
        NEED_FINISH,
        SUCCESS,
    };

    State state{State::NEED_PREPARE};

    StorageSharedCatalogMergeTree & storage;
    StorageMetadataPtr metadata_snapshot;
    const bool deduplicate;
    const Names deduplicate_by_columns;
    const bool cleanup;
    SharedCatalogMergeEntryPtr merge_entry;
    TableLockHolder table_lock_holder;
    FutureMergedMutatedPartPtr future_part;
    ContextPtr keeper_context;

    Priority priority;
    IExecutableTask::TaskResultCallback task_result_callback;
    ContextMutablePtr task_context;
    ThreadGroupPtr thread_group;
    using MergeListEntryPtr = std::unique_ptr<MergeListEntry>;
    MergeListEntryPtr merge_list_entry;

    std::unique_ptr<Stopwatch> stopwatch_ptr;
    /// Since the last lease check; empty before the first.
    std::optional<Stopwatch> lease_check_watch;
    std::function<void(const ExecutionStatus &)> write_part_log;
    bool part_log_written = false;

    std::function<ZooKeeperWithFaultInjectionPtr()> get_zookeeper;
    size_t max_retries = 0;
    std::optional<SharedCatalog::Blobset> blobset;
    UUID result_part_uuid;
    /// One of the two, or none if the assignment only drops parts.
    MergeTaskPtr merge_task;
    MutateTaskPtr mutate_task;
    MergeTreeData::MutableDataPartPtr new_part;

    std::atomic<bool> committed{false};
    std::atomic<bool> abandoned{false};
    LoggerPtr log;
    /// Until the commit: the storage cancels the running step once the assignment is stale (`cancelStaleMerges`). The last member,
    /// as it refers to `merge_list_entry`.
    scope_guard running_merge;
};

using MergeSharedCatalogTaskPtr = std::shared_ptr<MergeSharedCatalogTask>;

[[maybe_unused]] static void executeHere(MergeSharedCatalogTaskPtr task)
{
    try
    {
        while (task->executeStep()) {}
    }
    catch (...)
    {
        task->cancel();
        throw;
    }
}

}
