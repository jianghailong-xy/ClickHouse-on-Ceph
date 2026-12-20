#include <Storages/MergeTree/SharedCatalog/MergeScheduler.h>

#include <Storages/MergeTree/SharedCatalog/MergeWorker.h>
#include <Storages/MergeTree/SharedCatalog/NodeRegistry.h>

#include <Common/Exception.h>
#include <Common/logger_useful.h>
#include <Core/UUID.h>
#include <IO/WriteHelpers.h>

#include <fmt/format.h>

#include <algorithm>


namespace DB::ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

namespace DB::SharedCatalog
{

String MergeSchedulerRoundResult::toString() const
{
    return fmt::format(
        "{}queued {}, assigned {}, cancelled {}, reassigned {}",
        lagging ? "lagging; " : "", queued, assigned, cancelled, reassigned);
}

MergeScheduler::MergeScheduler(String root_, CatalogTablePaths paths_, LoggerPtr log_)
    : root(std::move(root_))
    , paths(std::move(paths_))
    , log(std::move(log_))
{
}

std::optional<String> MergeScheduler::staleReason(const MergeAssignment & assignment, const CatalogState & state)
{
    if (!state.hasPosition() || *state.position() < assignment.basis_position)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The staleness of a merge assignment needs the applied state at or after its basis");

    for (const auto & source : assignment.source_parts)
    {
        if (!state.findActivePart(source))
            return fmt::format("source part {} is no longer active", DB::toString(source));
    }
    /// The checks of the commit (protocol section 7.2, operations 2 and 3) against the applied state: a version that
    /// moved since the basis fails the commit definitively.
    if (state.rangeFenceVersion(assignment.base_partition_id) != assignment.range_fence_version)
        return fmt::format("the range fence of partition {} moved since the basis (a range drop)", assignment.base_partition_id);
    if (state.tableFenceVersion() != assignment.table_fence_version)
        return "`table_fence` moved since the basis (`TRUNCATE` or `DROP PARTITION ALL`)";
    if (state.layoutVersion() != assignment.layout_version)
        return "`layout_version` moved since the basis (a layout-changing `ALTER`)";
    /// A source of a `MUTATE` assignment has a lower data version than the mutation, so an active source keeps the mutation
    /// pending, unless a `KILL_MUTATION` group ended it (protocol section 7.9).
    if (assignment.type == MergeAssignmentType::Mutate && !state.pendingMutations().contains(assignment.mutation_version))
        return fmt::format("mutation {} was killed", assignment.mutation_version);
    return std::nullopt;
}

SetWithMemoryTracking<UUID> MergeScheduler::queuedSources(const QueuedMergeAssignments & queue)
{
    SetWithMemoryTracking<UUID> result;
    for (const auto & queued : queue)
        result.insert(queued.assignment.source_parts.begin(), queued.assignment.source_parts.end());
    return result;
}

void MergeScheduler::refreshPoisonedPartitions(const CatalogState & state)
{
    for (auto it = poisoned_partitions.begin(); it != poisoned_partitions.end();)
    {
        SetWithMemoryTracking<UUID> current;
        for (const auto & [uuid, record] : state.activeParts())
        {
            if (record.partition_id == it->first)
                current.insert(uuid);
        }
        if (current != it->second)
            it = poisoned_partitions.erase(it);
        else
            ++it;
    }
}

void MergeScheduler::poisonPartition(const CatalogState & state, const String & partition_id)
{
    SetWithMemoryTracking<UUID> parts;
    for (const auto & [uuid, record] : state.activeParts())
    {
        if (record.partition_id == partition_id)
            parts.insert(uuid);
    }
    poisoned_partitions[partition_id] = std::move(parts);
}

MergeSchedulerRoundResult MergeScheduler::runRound(
    ZooKeeperWithFaultInjection & zk,
    const CatalogState & state,
    const Coordination::RequestPtr & scheduler_fence,
    const Selector & selector,
    size_t max_queue_size,
    size_t max_new_per_round,
    Int64 owner_timeout_ms,
    UInt64 max_merge_attempts,
    const Selector & mutation_selector,
    size_t max_mutations_in_queue)
{
    std::lock_guard lock(round_mutex);
    MergeSchedulerRoundResult result;
    refreshPoisonedPartitions(state);

    if (!state.hasPosition())
    {
        result.lagging = true;
        return result;
    }
    const UInt64 position = *state.position();

    /// 1. The queue, ordered by sequence number.
    QueuedMergeAssignments queue = listMergeQueue(zk, paths);
    for (const auto & queued : queue)
    {
        if (queued.assignment.basis_position > position)
        {
            LOG_DEBUG(log, "The applied position {} is behind the basis {} of merge assignment {}: catching up first",
                position, queued.assignment.basis_position, queued.name);
            result.lagging = true;
            result.queued = queue.size();
            result.queue = std::move(queue);
            return result;
        }
    }

    /// The Keeper time against which the heartbeats of owners are judged (protocol section 8.4), read once per round
    /// and only if some assignment is claimed.
    std::optional<Int64> clock_ms;
    const auto keeper_clock = [&]
    {
        if (!clock_ms)
            clock_ms = MergeWorker::readKeeperClock(zk, root);
        return *clock_ms;
    };

    /// 2. and 3. `M-CANCEL` and `M-REASSIGN`.
    QueuedMergeAssignments kept;
    SetWithMemoryTracking<UUID> kept_sources;
    for (auto & queued : queue)
    {
        /// A failing mutation is retried until it succeeds or is killed, and its last exception stays in the queue, where
        /// `system.mutations` reads it. Giving up on it would leave the mutation pending forever without a reason.
        const bool attempts_exhausted = max_merge_attempts > 0 && queued.assignment.attempts >= max_merge_attempts
            && queued.assignment.type != MergeAssignmentType::Mutate;

        std::optional<String> cancel_reason = staleReason(queued.assignment, state);
        if (!cancel_reason && !queued.assignment.isClaimed())
        {
            for (const auto & source : queued.assignment.source_parts)
            {
                if (kept_sources.contains(source))
                {
                    cancel_reason = fmt::format("duplicate: source part {} is in an earlier assignment", DB::toString(source));
                    break;
                }
            }
        }
        if (!cancel_reason && !queued.assignment.isClaimed() && attempts_exhausted)
        {
            cancel_reason = fmt::format(
                "failed {} times (max_merge_attempts {}); last exception: {}",
                queued.assignment.attempts, max_merge_attempts, queued.assignment.last_exception);
        }

        if (cancel_reason)
        {
            if (cancelMergeAssignment(zk, paths, scheduler_fence, queued))
            {
                ++result.cancelled;
                LOG_INFO(log, "Cancelled merge assignment {} (M-CANCEL): {}", queued.name, *cancel_reason);
                if (attempts_exhausted)
                    poisonPartition(state, queued.assignment.partition_id);
                continue;
            }
            /// Changed or removed meanwhile (a commit, a claim): the next round reads it again.
            if (auto current = readMergeAssignment(zk, paths, queued.name))
                queued = std::move(*current);
            else
                continue;
        }
        else if (queued.assignment.owner
            && NodeRegistry::isOwnerDead(zk, root, *queued.assignment.owner, keeper_clock(), owner_timeout_ms))
        {
            /// The owner's node record is gone or names another incarnation or process, or its heartbeat stopped: the
            /// lease is over (design section 8.3, protocol section 8.4). The old owner may still commit; then the new
            /// owner's commit fails on the sources (protocol section 7.2).
            if (reassignMergeAssignment(zk, paths, scheduler_fence, queued))
            {
                ++result.reassigned;
                LOG_INFO(log, "Reassigned merge assignment {} (M-REASSIGN): its owner `{}` (incarnation {}, process {}) is dead "
                    "(node record, or heartbeat older than {} ms at Keeper time {})",
                    queued.name, queued.assignment.owner->node, queued.assignment.owner->incarnation, queued.assignment.owner->process,
                    owner_timeout_ms, keeper_clock());
            }
            auto current = readMergeAssignment(zk, paths, queued.name);
            if (!current)
                continue;
            queued = std::move(*current);
        }

        kept_sources.insert(queued.assignment.source_parts.begin(), queued.assignment.source_parts.end());
        kept.push_back(std::move(queued));
    }

    /// 4. The selectors over the applied state, with the basis from the same state.
    VectorWithMemoryTracking<MergeAssignment> new_assignments;
    /// The assignments that count against `max_queue_size`, and the `MUTATE` assignments among all of them. A mutation that
    /// waits for its next attempt does not take the place of merges: it may fail for a long time.
    size_t occupying = 0;
    size_t mutations = 0;
    for (const auto & queued : kept)
    {
        mutations += queued.assignment.type == MergeAssignmentType::Mutate;
        occupying += !queued.assignment.isMutationWaitingForRetry();
    }

    const auto select_next = [&](const Selector & select, SetWithMemoryTracking<UUID> & excluded)
    {
        auto selected = select(state, excluded);
        if (!selected)
            return false;
        if (selected->source_parts.empty())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "The merge selector returned an assignment without sources");
        for (const auto & source : selected->source_parts)
        {
            if (!state.findActivePart(source))
                throw Exception(ErrorCodes::LOGICAL_ERROR, "The merge selector chose part {}, which is not active at the basis", DB::toString(source));
            if (!excluded.insert(source).second)
                throw Exception(ErrorCodes::LOGICAL_ERROR, "The merge selector chose part {}, which is in another assignment", DB::toString(source));
        }
        selected->setBasis(state);
        new_assignments.push_back(std::move(*selected));
        ++occupying;
        return true;
    };

    SetWithMemoryTracking<UUID> excluded = kept_sources;

    /// Mutations first: merges of the remaining parts would otherwise keep postponing them.
    while (mutation_selector && mutations < max_mutations_in_queue && occupying < max_queue_size && new_assignments.size() < max_new_per_round
        && select_next(mutation_selector, excluded))
        ++mutations;

    /// Parts of a partition excluded after `max_merge_attempts` are treated as already queued until the partition's active
    /// parts change. They are still mutated.
    for (const auto & [partition_id, parts] : poisoned_partitions)
        excluded.insert(parts.begin(), parts.end());

    while (occupying < max_queue_size && new_assignments.size() < max_new_per_round && select_next(selector, excluded))
    {
    }

    if (!new_assignments.empty())
    {
        result.new_assignments = assignMerges(zk, paths, scheduler_fence, new_assignments);
        result.assigned = result.new_assignments.size();
        for (size_t i = 0; i < new_assignments.size(); ++i)
        {
            LOG_DEBUG(log, "Assigned {} {} of {} parts in partition {} as {} (M-ASSIGN, basis {})",
                new_assignments[i].type == MergeAssignmentType::Mutate ? "mutation" : "merge",
                new_assignments[i].result_part_name, new_assignments[i].source_parts.size(), new_assignments[i].partition_id,
                result.new_assignments[i], new_assignments[i].basis_position);
            /// The data version of a new node is 0.
            kept.push_back(QueuedMergeAssignment{.name = result.new_assignments[i], .version = 0, .assignment = std::move(new_assignments[i])});
        }
    }

    result.queued = kept.size();
    result.queue = std::move(kept);
    if (result.assigned || result.cancelled || result.reassigned)
        LOG_DEBUG(log, "Merge scheduler round at position {}: {}", position, result.toString());
    return result;
}

}
