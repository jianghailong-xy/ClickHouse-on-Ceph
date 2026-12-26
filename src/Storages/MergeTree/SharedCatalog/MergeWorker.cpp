#include <Storages/MergeTree/SharedCatalog/MergeWorker.h>

#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Core/UUID.h>
#include <IO/WriteHelpers.h>

#include <fmt/format.h>

#include <algorithm>

namespace DB::ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}

namespace DB::FailPoints
{
    extern const char scmt_merge_queue_drop_watch[];
}

namespace DB::SharedCatalog
{

MergesExecutor parseMergesExecutor(std::string_view value)
{
    if (value == "local")
        return MergesExecutor::Local;
    if (value == "service")
        return MergesExecutor::Service;
    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unknown value `{}` of `merges_executor`, expected 'local' or 'service'", value);
}

MergeExecutionRole MergeExecutionRole::of(MergesExecutor executor, bool merge_worker_node, bool scheduler_eligible)
{
    MergeExecutionRole role;
    switch (executor)
    {
        case MergesExecutor::Local:
            /// The local executor is the scheduler leader itself (design section 8.1).
            role.schedules = scheduler_eligible && !merge_worker_node;
            role.executes = role.schedules;
            role.executes_as_leader = true;
            break;
        case MergesExecutor::Service:
            /// One active scheduler among the merge nodes (design section 8.2); every merge node is a worker.
            role.schedules = scheduler_eligible && merge_worker_node;
            role.executes = merge_worker_node;
            role.executes_as_leader = false;
            break;
    }
    return role;
}

VectorWithMemoryTracking<const QueuedMergeAssignment *> MergeWorker::claimable(
    const QueuedMergeAssignments & queue, UInt64 now_ms, const String & partition_id)
{
    VectorWithMemoryTracking<const QueuedMergeAssignment *> result;
    for (const auto & queued : queue)
    {
        const auto & assignment = queued.assignment;
        if (assignment.owner || assignment.not_before_ms > now_ms)
            continue;
        if (!partition_id.empty() && !assignment.isInPartition(partition_id))
            continue;
        result.push_back(&queued);
    }
    std::stable_sort(result.begin(), result.end(), [](const auto * lhs, const auto * rhs)
    {
        return lhs->assignment.priority < rhs->assignment.priority;
    });
    return result;
}

std::optional<String> MergeWorker::leaseLostReason(
    const std::optional<QueuedMergeAssignment> & current, const NodeOwner & owner, const std::optional<UUID> & blobset)
{
    if (!current)
        return String("the assignment is gone (cancelled, or committed by an earlier owner)");
    const auto & assignment = current->assignment;
    if (!assignment.owner)
        return fmt::format("the assignment was reassigned (attempts {})", assignment.attempts);
    if (!assignment.isOwnedBy(owner) || assignment.blobset != blobset)
        return fmt::format(
            "the assignment was reassigned and claimed by `{}` (incarnation {}, process {}, attempt {})",
            assignment.owner->node, assignment.owner->incarnation, assignment.owner->process, assignment.owner_attempt);
    return std::nullopt;
}

std::optional<String> MergeWorker::leaseLostReason(
    ZooKeeperWithFaultInjection & zk,
    const CatalogTablePaths & paths,
    const String & name,
    const NodeOwner & owner,
    const std::optional<UUID> & blobset)
{
    return leaseLostReason(readMergeAssignment(zk, paths, name), owner, blobset);
}

Int64 MergeWorker::readKeeperClock(ZooKeeperWithFaultInjection & zk, const String & root)
{
    const String path = CatalogPaths::gcClockPath(root);
    zk.sync(path);
    Coordination::Stat stat;
    if (!zk.exists(path, &stat))
        return 0;
    return stat.mtime;
}

MergeQueueWatch::MergeQueueWatch(std::function<void()> wake, UInt64 watch_fallback_ms)
    : hook(std::make_shared<Hook>())
    , watch_fallback(watch_fallback_ms)
{
    hook->wake = std::move(wake);
    callback = std::make_shared<Coordination::WatchCallback>(
        [weak = std::weak_ptr<Hook>(hook)](const Coordination::WatchResponse &)
        {
            if (auto locked = weak.lock())
            {
                locked->changed.store(true);
                std::lock_guard lock(locked->mutex);
                if (locked->wake)
                    locked->wake();
            }
        });
}

MergeQueueWatch::~MergeQueueWatch()
{
    stop();
}

void MergeQueueWatch::stop()
{
    std::lock_guard lock(hook->mutex);
    hook->wake = {};
}

void MergeQueueWatch::arm(ZooKeeperWithFaultInjection & zk, const CatalogTablePaths & paths)
{
    empty_queue.reset();
    /// Before the request: a change from here on is either in the listing that follows, or makes it stale.
    hook->changed.store(false);
    /// Without a watch (the request failed), an empty listing is not remembered.
    armed_session.reset();
    bool drop_watch = false;
    fiu_do_on(FailPoints::scmt_merge_queue_drop_watch, { drop_watch = true; });
    if (!drop_watch)
        zk.getChildrenWatch(paths.mergeQueue(), nullptr, callback);
    armed_session = zk.getKeeper();
    watch_fallback.restart();
}

std::optional<EmptyMergeQueue> MergeQueueWatch::knownEmpty(ZooKeeperWithFaultInjection & zk, const CatalogTablePaths & paths)
{
    if (!empty_queue || hook->changed.load())
        return std::nullopt;
    const auto keeper = zk.getKeeper();
    if (!keeper || keeper->expired() || armed_session.lock() != keeper)
        return std::nullopt;
    if (watch_fallback.isDue())
    {
        Coordination::Stat stat;
        if (!zk.exists(paths.mergeQueue(), &stat) || stat.version != empty_queue->version || stat.numChildren != 0)
            return std::nullopt;
        watch_fallback.restart();
    }
    return empty_queue;
}

}
