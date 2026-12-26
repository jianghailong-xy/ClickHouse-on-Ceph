#pragma once

#include <Storages/MergeTree/SharedCatalog/CatalogPaths.h>
#include <Storages/MergeTree/SharedCatalog/CatalogState.h>
#include <Storages/MergeTree/SharedCatalog/MergeAssignment.h>

#include <Common/Logger.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/SetWithMemoryTracking.h>
#include <Common/ZooKeeper/ZooKeeperWithFaultInjection.h>

#include <functional>
#include <mutex>
#include <optional>

namespace DB::SharedCatalog
{

/// What one round of the scheduler did.
struct MergeSchedulerRoundResult
{
    /// The applied state is behind the basis of an assignment in the queue: the round did nothing (the leader resumes
    /// after applying the log, design section 8.4).
    bool lagging = false;
    /// Assignments in the queue after the round.
    size_t queued = 0;
    size_t assigned = 0;
    size_t cancelled = 0;
    size_t reassigned = 0;
    Strings new_assignments;
    /// The assignments in the queue after the round (the cancelled ones removed, the reassigned ones without an owner).
    QueuedMergeAssignments queue;
    /// Set if the round found the queue empty and assigned nothing.
    std::optional<EmptyMergeQueue> empty_queue;

    String toString() const;
};

/// The merge scheduler of one `SharedCatalogMergeTree` table (work item `P2.2`, design section 8.2, protocol section
/// 11.5). It runs in the scheduler leader's role (design section 5.16): every write carries `SCHED-FENCE`, the `check`
/// of the leader's own candidate, which the caller passes in, so a zombie scheduler's writes fail.
///
/// A round works over the scheduler's applied catalog state, never over Keeper reads of the catalog:
///  1. it lists `T/merges/queue`; if the applied position is below the basis position of an assignment, it stops
///     (the leader catches up with the log first);
///  2. `M-CANCEL` of every assignment whose commit would fail definitively at the applied state (protocol section 7.2):
///     a source is no longer active (consumed by another commit, dropped, detached), or the range fence of its base
///     partition, `table_fence`, or `layout_version` moved since its basis; of every `MUTATE` assignment whose mutation was
///     killed (work item `P2.6`, protocol section 7.9); of every unclaimed assignment that
///     shares a source with an earlier one (a duplicate left by an unknown outcome of `M-ASSIGN`, protocol section
///     3.7); and of every unclaimed assignment that failed `max_merge_attempts` times (work item `P2.4`, design
///     section 8.4). After that cancel the partition is excluded from selection until its active part set changes. A
///     `MUTATE` assignment is never given up: it is retried until it succeeds or its mutation is killed;
///  3. `M-REASSIGN` of every claimed assignment whose owner is dead (protocol section 8.4): its node record is gone or
///     names another incarnation or process, or its heartbeat (the `mtime` of `R/nodes/<n>`) is older than
///     `owner_timeout_ms` against the Keeper time of the last GC round (the `mtime` of `R/gc/clock`, read once per
///     round; work item `P2.3`, the heartbeat lease of design section 8.3). Without GC rounds the clock does not move,
///     and only the record verdict applies;
///  4. the selectors: while the queue has fewer than `max_queue_size` assignments (and at most
///     `max_new_per_round` new ones), `selector` chooses a merge among the active parts that no assignment in the
///     queue uses, and the round fills in its basis from the applied state (`MergeAssignment::setBasis`): the position,
///     and the range fence, `table_fence` and layout versions at that position. The new assignments are written by
///     one `M-ASSIGN`. `mutation_selector` (work item `P2.6`) runs first, while the queue has fewer than
///     `max_mutations_in_queue` `MUTATE` assignments. A mutation between two attempts does not count against
///     `max_queue_size`, so a failing mutation cannot stop the merges of the table;
///
/// With patch parts in the table (work item `P2.8`), step 4 plans on the state that `state_at_tip` returns after the queue
/// was listed (`needsStateAtTip`), and `M-ASSIGN` fails if the queue got an assignment since the listing: then the round
/// assigns nothing, and the next one plans again.
///
/// The rounds of a table without assignments send nothing to Keeper: a round that found the queue empty returns
/// `empty_queue`, and the next one takes it as `known_empty_queue` instead of listing the queue, as long as `MergeQueueWatch`
/// vouches for it. The selectors still run, because new parts and the time alone (a TTL) can give them work. What they plan
/// is as safe as after a listing: `M-ASSIGN` fails if the version of the queue moved since. With patch parts, the
/// state must have reached the tip of the log after the listing, which every later applied state has too.
///
/// The selector is the storage's: the existing selectors of `src/Storages/MergeTree/Compaction/` over `PartProperties`
/// built from the applied state, with `SharedCatalogPartsCollector` and `SharedCatalogMergePredicate`, which forbids
/// merging parts across a pending mutation version.
///
/// Rounds are serialized by the scheduler.
class MergeScheduler
{
public:
    /// Chooses one merge among the active parts of `state` that does not conflict with `usage`, or nullopt. The returned
    /// assignment has its type, partitions, bucket, sources and estimates; the scheduler sets the basis.
    using Selector = std::function<std::optional<MergeAssignment>(const CatalogState & state, const MergeQueueUsage & usage)>;
    /// Returns the applied state at the tip of the log, after `sync`.
    using StateAtTip = std::function<CatalogState()>;

    MergeScheduler(String root_, CatalogTablePaths paths_, LoggerPtr log_);

    MergeSchedulerRoundResult runRound(
        ZooKeeperWithFaultInjection & zk,
        const CatalogState & state,
        const Coordination::RequestPtr & scheduler_fence,
        const Selector & selector,
        size_t max_queue_size,
        size_t max_new_per_round,
        Int64 owner_timeout_ms,
        UInt64 max_merge_attempts = 0,
        const Selector & mutation_selector = {},
        size_t max_mutations_in_queue = 0,
        const StateAtTip & state_at_tip = {},
        const std::optional<EmptyMergeQueue> & known_empty_queue = {});

    /// Why the commit of `assignment` would fail definitively at the applied state `state`, or nullopt if it can still
    /// commit. Requires `state` at or after the assignment's basis.
    static std::optional<String> staleReason(const MergeAssignment & assignment, const CatalogState & state);

    /// What the assignments of `queue` use.
    static MergeQueueUsage usageOf(const QueuedMergeAssignments & queue);

    /// Whether new assignments have to be planned on the state at the tip of the log, applied after the queue was listed
    /// (work item `P2.8`, protocol section 11.5): the table has patch parts. An assignment that is missing in the queue may
    /// have committed, and the next plan has to see its result: a merge that applied a patch part gave its result the data
    /// version of the patch, which a merge of patch parts must not span, and no check of the commits would notice.
    static bool needsStateAtTip(const CatalogState & state);

private:
    /// Drops a poisoned partition whose active part set at `state` is no longer the set recorded when it was excluded.
    void refreshPoisonedPartitions(const CatalogState & state);

    /// Records the active parts of `partition_id` so the selector skips the partition until that set changes.
    void poisonPartition(const CatalogState & state, const String & partition_id);

    const String root;
    const CatalogTablePaths paths;
    const LoggerPtr log;
    std::mutex round_mutex;
    /// Partition id → the active part UUIDs at the time the partition was excluded after `max_merge_attempts`.
    MapWithMemoryTracking<String, SetWithMemoryTracking<UUID>> poisoned_partitions;
};

}
