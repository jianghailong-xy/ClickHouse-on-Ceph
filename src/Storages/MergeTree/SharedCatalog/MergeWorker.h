#pragma once

#include <Storages/MergeTree/SharedCatalog/CatalogPaths.h>
#include <Storages/MergeTree/SharedCatalog/MergeAssignment.h>
#include <Storages/MergeTree/SharedCatalog/NodeRegistry.h>
#include <Storages/MergeTree/SharedCatalog/WatchFallback.h>

#include <Common/VectorWithMemoryTracking.h>
#include <Common/ZooKeeper/ZooKeeperWithFaultInjection.h>
#include <base/types.h>

#include <atomic>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <string_view>

namespace DB::SharedCatalog
{

/// Where the merges of a `SharedCatalogMergeTree` table run: the MergeTree setting `merges_executor` (design section
/// 8.1).
enum class MergesExecutor : UInt8
{
    /// The scheduler and the worker run inside the servers that serve the table; the scheduler leader executes the
    /// assignments in its leader role (`SCHED-FENCE` on every commit).
    Local,
    /// The merge service: the scheduler and the workers run on the merge nodes (servers with `merge_worker`); query
    /// nodes neither select nor execute merges.
    Service,
};

/// Parses the value of `merges_executor`; throws `BAD_ARGUMENTS` for an unknown one.
MergesExecutor parseMergesExecutor(std::string_view value);

/// What a node does for the merges of one table (work item `P2.3`, design sections 8.1-8.3).
struct MergeExecutionRole
{
    /// The node is a candidate under `T/leaders/scheduler` and runs the scheduler's rounds while it leads.
    bool schedules = false;
    /// The node claims assignments (`M-CLAIM`), executes them, and commits them (`M-MERGE`).
    bool executes = false;
    /// The node executes only while it leads the scheduler, and its commits carry `SCHED-FENCE` (the local executor,
    /// protocol section 7.2 operation 0). A worker of the merge service executes whether or not it leads, and its
    /// commits carry no leader fence: its lease is the assignment (protocol section 11.2).
    bool executes_as_leader = false;

    bool any() const { return schedules || executes; }

    /// `merge_worker_node`: the server has `merge_worker`; `scheduler_eligible`: `shared_catalog.scheduler_eligible`.
    /// With `'local'` only the nodes that serve queries take part (a merge node takes no part in the merges of a table
    /// that does not use the merge service); with `'service'` only the merge nodes.
    static MergeExecutionRole of(MergesExecutor executor, bool merge_worker_node, bool scheduler_eligible);
};

/// The worker side of the merge service (work item `P2.3`, design sections 8.3 and 8.4, protocol sections 7.2 and
/// 11.5). The storage executes a claimed assignment with `MergeTask` (`MergeSharedCatalogTask`); this class holds the
/// decisions that do not need the table:
///  - which assignments of the queue a worker may claim now, and in which order;
///  - whether a claim is still this worker's lease while it executes.
///
/// A lease is not an ephemeral node: it is the claim (`owner = (node, incarnation, process, attempt)` written by
/// `M-CLAIM` with a versioned `set`) together with the owner's heartbeat in `R/nodes/<node>` (design section 8.3), so
/// a brief Keeper session loss does not cost hours of merge work. The scheduler reassigns (`M-REASSIGN`) a claim whose
/// owner is dead (protocol section 8.4): its node record is gone or names another incarnation or process, or its
/// heartbeat is older than the owner timeout in Keeper time. Reassignment does not stop the old owner: both attempts
/// remove the same `parts/` records at version 0, so at most one commits (protocol section 7.2). A worker that finds
/// its lease gone stops its merge early, which only saves work.
class MergeWorker
{
public:
    /// The assignments of `queue` that a worker may claim at `now_ms` (milliseconds since the epoch), restricted to
    /// `partition_id` if it is not empty, smallest priority first (design section 8.5: small merges first) and in queue
    /// order among equal priorities: not claimed, not before their `not before` time, and not `MUTATE` (work item
    /// `P2.6`).
    static VectorWithMemoryTracking<const QueuedMergeAssignment *> claimable(
        const QueuedMergeAssignments & queue, UInt64 now_ms, const String & partition_id);

    /// Why `claim` (claimed as `version` of the assignment `name`, with blobset `blobset`, by `owner`) is no longer the
    /// lease of `owner`, read after `sync`; nullopt while it is. The lease is lost when the assignment is gone
    /// (cancelled, or committed by an earlier owner) or names another owner or blobset (reassigned, and possibly
    /// claimed again).
    static std::optional<String> leaseLostReason(
        ZooKeeperWithFaultInjection & zk,
        const CatalogTablePaths & paths,
        const String & name,
        const NodeOwner & owner,
        const std::optional<UUID> & blobset);

    /// The pure part of `leaseLostReason`, for tests.
    static std::optional<String> leaseLostReason(
        const std::optional<QueuedMergeAssignment> & current, const NodeOwner & owner, const std::optional<UUID> & blobset);

    /// The Keeper time of the last GC round (the `mtime` of `R/gc/clock`, `M-GC-CLOCK`) read after `sync`, against
    /// which the scheduler judges the heartbeats of owners (protocol section 8.4). 0 if the clock does not exist, which
    /// makes no owner dead by its heartbeat. Never the local clock.
    static Int64 readKeeperClock(ZooKeeperWithFaultInjection & zk, const String & root);
};

/// The watch of a node on `T/merges/queue`, with two uses:
///  - it wakes a worker that does not lead the scheduler when the queue changes (an `M-ASSIGN` of another node), so that it
///    claims new assignments at once instead of after the backoff of an idle background task;
///  - it remembers that the queue was empty (`listedEmpty`, `knownEmpty`): the rounds of a table without assignments do not
///    list the queue again until the watch fires, the session changes, or the check against a lost watch (`WatchFallback.h`)
///    finds that the version of the node moved.
///
/// A one-shot children watch, armed again before a listing of the queue (so that no change after the listing is missed);
/// arming it repeatedly registers one callback, because the watch callback is always the same object. It decides nothing: a
/// worker claims by a versioned `set`, and `M-ASSIGN` checks the version of the queue. Not thread-safe, except the callback.
class MergeQueueWatch
{
public:
    /// `wake` may be empty.
    explicit MergeQueueWatch(std::function<void()> wake, UInt64 watch_fallback_ms = DEFAULT_WATCH_FALLBACK_INTERVAL_MS);
    ~MergeQueueWatch();

    /// Sets the watch on `T/merges/queue`; the caller lists the queue afterwards.
    void arm(ZooKeeperWithFaultInjection & zk, const CatalogTablePaths & paths);

    /// The queue was empty when it was listed after the last `arm`.
    void listedEmpty(const EmptyMergeQueue & queue) { empty_queue = queue; }
    /// The empty listing, if the queue did not change since. Without a request, except for the check against a lost watch.
    std::optional<EmptyMergeQueue> knownEmpty(ZooKeeperWithFaultInjection & zk, const CatalogTablePaths & paths);
    /// The next round lists the queue.
    void invalidate() { empty_queue.reset(); }

    /// After it returns, the wake function never runs again (a callback that runs meanwhile finishes first).
    void stop();

private:
    struct Hook
    {
        std::mutex mutex;
        std::function<void()> wake;
        std::atomic<bool> changed{true};
    };
    std::shared_ptr<Hook> hook;
    Coordination::WatchCallbackPtr callback;
    std::weak_ptr<zkutil::ZooKeeper> armed_session;
    std::optional<EmptyMergeQueue> empty_queue;
    WatchFallbackTimer watch_fallback;
};

}
