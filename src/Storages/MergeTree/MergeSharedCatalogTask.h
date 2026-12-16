#pragma once

#include <Storages/MergeTree/IExecutableTask.h>
#include <Storages/MergeTree/MergeList.h>
#include <Storages/MergeTree/MergeTask.h>
#include <Storages/MergeTree/SharedCatalog/Blobset.h>
#include <Storages/MergeTree/SharedCatalog/CatalogState.h>
#include <Storages/MergeTree/SharedCatalog/ReaderRegistration.h>
#include <Storages/StorageInMemoryMetadata.h>

#include <Common/VectorWithMemoryTracking.h>
#include <Common/ZooKeeper/ZooKeeperWithFaultInjection.h>

#include <atomic>
#include <functional>
#include <memory>
#include <optional>

namespace DB
{

class StorageSharedCatalogMergeTree;

/// Selection state carried from `StorageSharedCatalogMergeTree::selectPartsToMerge` into
/// `MergeSharedCatalogTask` (work item `P1.18`, design sections 5.9 and 8.1).
struct SharedCatalogMergeEntry
{
    FutureMergedMutatedPartPtr future_part;
    SharedCatalog::CatalogCommitBasis basis;
    VectorWithMemoryTracking<UUID> source_uuids;
    String base_partition_id;
    UInt32 bucket = 0;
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

/// In-process merge task of `SharedCatalogMergeTree` (work item `P1.18`, design section 8.1, protocol section 7.2).
///
/// Creates a `"merge"` blobset (`M-INTENT`), executes `MergeTask` into `DataPartStorageFromManifest`
/// (`WriteKind::Merge`), seals the manifest, and commits `REPLACE_PARTS` (`M-MERGE`) fenced by the P1
/// scheduler candidate path (`SCHED-FENCE`). Any definitive failure, cancellation, or destruction before
/// commit abandons the blobset (`M-ABANDON-OWN`).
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
    void finish();
    void abandonBlobsetIfUncommitted(const String & reason) noexcept;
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
    std::function<void(const ExecutionStatus &)> write_part_log;
    bool part_log_written = false;

    std::function<ZooKeeperWithFaultInjectionPtr()> get_zookeeper;
    size_t max_retries = 0;
    std::optional<SharedCatalog::Blobset> blobset;
    UUID result_part_uuid;
    MergeTaskPtr merge_task;
    MergeTreeData::MutableDataPartPtr new_part;

    std::atomic<bool> committed{false};
    std::atomic<bool> abandoned{false};
    LoggerPtr log;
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
