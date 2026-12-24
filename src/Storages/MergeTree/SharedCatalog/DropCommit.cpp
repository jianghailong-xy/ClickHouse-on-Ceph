#include <Storages/MergeTree/SharedCatalog/DropCommit.h>

#include <Storages/MergeTree/SharedCatalog/CatalogKeeper.h>
#include <Storages/MergeTree/SharedCatalog/CatalogLogTailer.h>
#include <Storages/MergeTree/PatchParts/PatchPartsUtils.h>

#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/KeeperFeatureFlags.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/logger_useful.h>
#include <Common/scope_guard_safe.h>
#include <Core/UUID.h>

#include <algorithm>
#include <ctime>

namespace DB::FailPoints
{
    extern const char scmt_m_drop_range_late[];
    extern const char scmt_m_part_drop_late[];
    extern const char scmt_drop_range_before_late_copy[];
    extern const char scmt_drop_after_basis[];
}

namespace DB::ErrorCodes
{
    extern const int ABORTED;
    extern const int LOGICAL_ERROR;
    extern const int NO_SUCH_DATA_PART;
    extern const int SUPPORT_IS_DISABLED;
    extern const int TABLE_IS_READ_ONLY;
    extern const int UNKNOWN_STATUS_OF_TRANSACTION;
}

namespace DB::SharedCatalog
{

namespace
{

/// The number of removals of one `M-DEDUP-CLEAR` `multi`.
constexpr size_t DEDUP_CLEAR_BATCH = 100;

}

void appendFenceCheck(
    Coordination::Requests & ops,
    const ZooKeeperWithFaultInjection & zookeeper,
    const CatalogTablePaths & paths,
    const CatalogCommitBasis & basis,
    const VectorWithMemoryTracking<String> & partitions)
{
    for (const auto & partition_id : partitions)
    {
        if (const auto version = basis.rangeFenceVersion(partition_id))
        {
            ops.emplace_back(zkutil::makeCheckRequest(paths.fence(partition_id), static_cast<int32_t>(*version)));
            continue;
        }
        /// `check-absent`: the fence was never created, so no range drop of the partition happened up to the basis.
        if (!zookeeper.isFeatureEnabled(KeeperFeatureFlag::CHECK_NOT_EXISTS))
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
                "The catalog needs the Keeper feature `CHECK_NOT_EXISTS` to check the absent fence of partition {}; "
                "it requires ClickHouse Keeper with this feature flag enabled", partition_id);
        ops.emplace_back(zkutil::makeCheckRequest(paths.fence(partition_id), -1, /*not_exists=*/ true));
    }
    ops.emplace_back(zkutil::makeCheckRequest(paths.tableFence(), static_cast<int32_t>(basis.table_fence_version)));
}

void appendFenceBump(
    Coordination::Requests & ops,
    const CatalogTablePaths & paths,
    const CatalogCommitBasis & basis,
    const VectorWithMemoryTracking<String> & partitions,
    VectorWithMemoryTracking<CatalogFenceVersion> & new_versions)
{
    for (const auto & partition_id : partitions)
    {
        const auto version = basis.rangeFenceVersion(partition_id);
        if (!version)
        {
            /// The first range drop of the partition creates the fence and sets it, so that its version is 1: a
            /// fence that exists has a version of at least 1, and version 0 never appears in a header.
            ops.emplace_back(zkutil::makeCreateRequest(paths.fence(partition_id), "", zkutil::CreateMode::Persistent));
            ops.emplace_back(zkutil::makeSetRequest(paths.fence(partition_id), "", 0));
            new_versions.push_back({partition_id, 1});
        }
        else
        {
            ops.emplace_back(zkutil::makeSetRequest(paths.fence(partition_id), "", static_cast<int32_t>(*version)));
            new_versions.push_back({partition_id, *version + 1});
        }
    }
}

DropCommit::DropCommit(DropCommitRequest request_, ZooKeeperGetter get_zookeeper_, CatalogLogTailer & tailer_, size_t max_retries_)
    : request(std::move(request_))
    , paths(request.table_root)
    , get_zookeeper(std::move(get_zookeeper_))
    , tailer(tailer_)
    , max_retries(max_retries_)
    , log(getLogger("SharedCatalogDropCommit"))
{
    if (request.kind == DropCommitRequest::Kind::Range)
    {
        if (request.table_wide != request.partitions.empty())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "A range drop names partitions if and only if it is not table-wide");
        std::sort(request.partitions.begin(), request.partitions.end());
        request.partitions.erase(std::unique(request.partitions.begin(), request.partitions.end()), request.partitions.end());
        for (const auto & partition_id : request.partitions)
            if (isPatchPartitionId(partition_id))
                throw Exception(ErrorCodes::LOGICAL_ERROR, "A range drop names the patch partition {} instead of its base partition", partition_id);
    }
    else
    {
        if (request.parts.empty())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "A part-level drop needs at least one part");
        if (request.assignment_name.has_value() != request.assignment_basis.has_value()
            || request.assignment_name.has_value() != !request.assignment_partitions.empty()
            || (request.assignment_name && request.assignment_name->empty()))
            throw Exception(ErrorCodes::LOGICAL_ERROR, "A part-level drop of an assignment needs its name, its basis and its partitions");
        if (request.scheduler_candidate_path && (!request.assignment_name || request.scheduler_candidate_path->empty()))
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Only the local executor of an assignment drops parts in the scheduler's role");
        if (request.replace_kind != CatalogReplaceKind::DropPart && request.replace_kind != CatalogReplaceKind::Ttl)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "A part-level drop is of kind drop_part or ttl");
        /// An assignment of kind drop_part removes patch parts that nothing needs any more (work item `P2.8`).
        if (request.replace_kind == CatalogReplaceKind::Ttl && !request.assignment_name)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "A part-level drop of kind ttl executes an assignment");
        std::sort(request.assignment_partitions.begin(), request.assignment_partitions.end());
        request.assignment_partitions.erase(
            std::unique(request.assignment_partitions.begin(), request.assignment_partitions.end()), request.assignment_partitions.end());
        std::sort(request.parts.begin(), request.parts.end());
        if (std::adjacent_find(request.parts.begin(), request.parts.end()) != request.parts.end())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "A part-level drop lists a part more than once");
    }
}

DropCommit::~DropCommit() = default;

CatalogState DropCommit::syncedState()
{
    const auto status = tailer.syncAndApplyToTip();
    if (status != CatalogTailerStatus::Running)
        throw Exception(ErrorCodes::TABLE_IS_READ_ONLY, "The catalog log of {} is not applied (status {}): cannot drop",
            paths.root, static_cast<int>(status));
    auto state = tailer.stateSnapshot();
    if (!state.hasPosition() || state.metadata().empty())
        throw Exception(ErrorCodes::TABLE_IS_READ_ONLY, "The catalog of {} has no `CREATE_TABLE` group applied: cannot drop", paths.root);
    return state;
}

void DropCommit::buildOps(const CatalogState * state, const ZooKeeperWithFaultInjection & zookeeper)
{
    ops.clear();
    op_kinds.clear();
    check_partitions.clear();
    new_fence_versions.clear();
    new_table_fence_version = 0;

    if (static_cast<bool>(state) == request.assignment_basis.has_value())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "A drop is built either on an applied state or on the basis of its assignment");
    const CatalogCommitBasis basis = state ? state->commitBasis() : *request.assignment_basis;
    basis_position = basis.position;

    const auto add = [&](Coordination::RequestPtr op, OpKind kind)
    {
        ops.emplace_back(std::move(op));
        op_kinds.push_back(kind);
    };

    CatalogLogHeader header;
    header.part_count = 0;
    header.commit_id = request.commit_id;
    header.issuer_node = request.issuer_node;
    header.issuer_incarnation = request.issuer_incarnation;
    header.basis = basis.position;
    header.wall_time_sec = static_cast<UInt64>(::time(nullptr));

    if (request.kind == DropCommitRequest::Kind::Range)
    {
        /// 1. `FENCE-BUMP(Q)`, or the table-wide `set T/table_fence v<t> {}`; the first operation is the guard.
        header.type = CatalogLogGroupType::DropRange;
        if (request.table_wide)
        {
            add(zkutil::makeSetRequest(paths.tableFence(), "", static_cast<int32_t>(basis.table_fence_version)), OpKind::TableFenceSet);
            new_table_fence_version = basis.table_fence_version + 1;
            header.table_wide_drop = true;
            header.new_table_fence_version = new_table_fence_version;
        }
        else
        {
            Coordination::Requests bump;
            appendFenceBump(bump, paths, basis, request.partitions, new_fence_versions);
            for (auto & op : bump)
            {
                const bool is_create = dynamic_cast<const Coordination::CreateRequest *>(op.get()) != nullptr;
                add(std::move(op), is_create ? OpKind::FenceCreate : OpKind::FenceSet);
            }
            header.fence_versions = new_fence_versions;
        }
    }
    else
    {
        /// 0. The local executor of a `TTL` assignment commits in the scheduler leader's role: `SCHED-FENCE`.
        if (request.scheduler_candidate_path)
            add(zkutil::makeCheckRequest(*request.scheduler_candidate_path, -1), OpKind::SchedulerFence);

        /// 1. `remove T/parts/{s_i} v0` for every part; the first one is the guard.
        header.type = CatalogLogGroupType::ReplaceParts;
        header.replace_kind = request.replace_kind;
        header.assignment = request.assignment_name.value_or("");
        for (const auto & part_uuid : request.parts)
        {
            if (state)
            {
                const auto * record = state->findActivePart(part_uuid);
                if (!record)
                    throw Exception(ErrorCodes::NO_SUCH_DATA_PART,
                        "Part {} is not active in the catalog of {} at position {}: it was merged, dropped or detached",
                        part_uuid, paths.root, basis.position);
                check_partitions.push_back(basePartitionIdOf(*record));
            }
            add(zkutil::makeRemoveRequest(paths.part(part_uuid), 0), OpKind::PartRemove);
            header.source_parts.push_back(part_uuid);
        }
        /// With an assignment, the partitions of its parts at its basis (the scheduler chose them there).
        if (!state)
            check_partitions = request.assignment_partitions;
        std::sort(check_partitions.begin(), check_partitions.end());
        check_partitions.erase(std::unique(check_partitions.begin(), check_partitions.end()), check_partitions.end());

        /// 2. `FENCE-CHECK(Q)`: checked, not bumped, so merges of other parts of the partitions are not aborted.
        Coordination::Requests checks;
        appendFenceCheck(checks, zookeeper, paths, basis, check_partitions);
        for (size_t i = 0; i < checks.size(); ++i)
            add(std::move(checks[i]), i + 1 == checks.size() ? OpKind::TableFenceCheck : OpKind::FenceCheck);

        /// 3. With an assignment: `remove T/merges/queue/{a}`, at any version, as `M-MERGE` does (protocol section 7.2):
        /// the old owner of a reassigned assignment can still commit, and then the new owner fails on the parts.
        if (request.assignment_name)
            add(zkutil::makeRemoveRequest(paths.mergeQueue() + "/" + *request.assignment_name, -1), OpKind::AssignmentRemove);
    }

    /// 2. (4. for `M-PART-DROP`) The group; nothing else of the `multi` creates anything under `T/log`.
    add(zkutil::makeCreateRequest(paths.logEntryPrefix(), header.serialize(), zkutil::CreateMode::PersistentSequential), OpKind::LogHeader);

    /// The guard is the first operation after the role guard (protocol section 3.5).
    const size_t guard_index = op_kinds.front() == OpKind::SchedulerFence ? 1 : 0;
    guard_path = ops.at(guard_index)->getPath();
    switch (op_kinds.at(guard_index))
    {
        case OpKind::FenceCreate:
            guard_version.reset();
            break;
        case OpKind::FenceSet:
        case OpKind::TableFenceSet:
            guard_version = dynamic_cast<const Coordination::SetRequest &>(*ops[guard_index]).version;
            break;
        case OpKind::PartRemove:
            guard_version = 0;
            break;
        default:
            throw Exception(ErrorCodes::LOGICAL_ERROR, "The first operation of a drop is not its guard");
    }
}

void DropCommit::rebuildOnNewBasis(const ZooKeeperWithFaultInjection & zookeeper)
{
    const UInt64 old_basis = basis_position;
    if (request.assignment_basis)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The drop of an assignment is never rebuilt on a new basis");
    const auto state = syncedState();
    buildOps(&state, zookeeper);
    ++new_bases;
    LOG_INFO(log, "Rebuilt the drop {} on the new basis {} (was {})", request.commit_id, basis_position, old_basis);
}

DropCommit::GuardState DropCommit::readGuard(ZooKeeperWithFaultInjection & zookeeper) const
{
    zookeeper.sync(guard_path);
    Coordination::Stat stat;
    const bool exists = zookeeper.exists(guard_path, &stat);
    if (!guard_version)
        return exists ? GuardState::Changed : GuardState::Unchanged;
    return exists && stat.version == *guard_version ? GuardState::Unchanged : GuardState::Changed;
}

std::optional<UInt64> DropCommit::lookupInLog()
{
    /// The commit ID was registered before the first `multi` was sent, so the applier reports its header if it applied
    /// it since then; after `sync`, it has applied the log to its tip.
    const auto status = tailer.syncAndApplyToTip();
    if (auto position = tailer.lookupRegisteredCommit(request.commit_id))
        return position;
    if (status != CatalogTailerStatus::Running)
        throw Exception(ErrorCodes::UNKNOWN_STATUS_OF_TRANSACTION,
            "The outcome of the drop {} is unknown: the catalog log of {} is not applied (status {}); it may have applied",
            request.commit_id, paths.root, static_cast<int>(status));
    return std::nullopt;
}

DropCommitResult DropCommit::resultApplied(UInt64 position, bool by_log) const
{
    DropCommitResult result;
    result.position = position;
    result.basis = basis_position;
    result.new_fence_versions = new_fence_versions;
    result.new_table_fence_version = new_table_fence_version;
    result.attempts = attempts;
    result.unknown_outcomes = unknown_outcomes;
    result.new_bases = new_bases;
    result.resolved_by_log = by_log;
    return result;
}

DropCommitResult DropCommit::run()
{
    tailer.registerCommitId(request.commit_id);
    SCOPE_EXIT_SAFE(tailer.unregisterCommitId(request.commit_id));

    const CatalogWriteId write_id = request.kind == DropCommitRequest::Kind::Range ? CatalogWriteId::MDropRange : CatalogWriteId::MPartDrop;
    if (request.assignment_basis)
    {
        buildOps(nullptr, *get_zookeeper());
    }
    else
    {
        const auto state = syncedState();
        buildOps(&state, *get_zookeeper());
    }
    /// The basis is taken; another node may commit before the `multi` is sent (a lagging committer, design section 5.5).
    FailPointInjection::pauseFailPoint(FailPoints::scmt_drop_after_basis);

    /// Set after an unknown outcome until the guard is read (protocol section 3.6, step 1).
    bool outcome_unknown = false;
    /// Set once any outcome was unknown: a later conflict is checked against the log before it is taken as a conflict.
    bool lost_copy_possible = false;
    /// The next iteration asks the log whether a lost copy applied (step 4), before anything else.
    bool check_log = false;
    /// The next iteration rebuilds the `multi` on a new basis before sending it.
    bool need_new_basis = false;
    /// Set when a part record could not be removed: after the log check, the drop raises `NO_SUCH_DATA_PART`.
    std::optional<String> consumed_part;
    /// Set on a definitive failure of the drop of an assignment (work item `P5.2`): after the log check, it raises.
    std::optional<String> assignment_failure;
    const bool fixed_basis = request.assignment_basis.has_value();
    /// `scmt_m_drop_range_late`, `scmt_m_part_drop_late` (fault-injection test plan, section 3.2): the first `multi` is held
    /// back as a lost copy and sent only after the commit is resolved, where it must fail on the fence it bumps, or on the
    /// record of the part it removes.
    std::optional<Coordination::Requests> late_copy;

    std::optional<DropCommitResult> result;
    for (size_t iteration = 0; !result; ++iteration)
    {
        if (iteration > max_retries)
            throw Exception(outcome_unknown || check_log ? ErrorCodes::UNKNOWN_STATUS_OF_TRANSACTION : ErrorCodes::ABORTED,
                "The drop {} on {} did not complete after {} attempts{}", request.commit_id, paths.root, iteration,
                outcome_unknown || check_log ? "; its outcome is unknown and it may still apply, issue the drop again" : "; issue the drop again");

        Coordination::Error code = Coordination::Error::ZOK;
        Coordination::Responses responses;
        bool sent = false;
        try
        {
            auto zookeeper = get_zookeeper();
            if (outcome_unknown)
            {
                if (readGuard(*zookeeper) == GuardState::Changed)
                {
                    /// Step 4: the lost copy can no longer apply; the log decides whether it did. Otherwise the guard was
                    /// changed by another commit: a concurrent range drop, or a commit that consumed or detached the part.
                    check_log = true;
                    if (fixed_basis)
                        assignment_failure = fmt::format("its part {} was removed by another commit", guard_path);
                    else
                        need_new_basis = true;
                }
                else
                {
                    /// Step 2: not applied, but it still can be; issue the identical `multi` again.
                    LOG_INFO(log, "The drop {} did not apply yet, re-issuing it", request.commit_id);
                }
                outcome_unknown = false;
            }

            if (check_log)
            {
                if (auto position = lookupInLog())
                {
                    result = resultApplied(*position, /*by_log=*/ true);
                    break;
                }
                check_log = false;
            }

            if (assignment_failure)
                throw Exception(ErrorCodes::ABORTED, "The TTL drop {} of merge assignment {} failed definitively: {}",
                    request.commit_id, request.assignment_name.value_or(""), *assignment_failure);

            if (consumed_part)
                throw Exception(ErrorCodes::NO_SUCH_DATA_PART,
                    "Part {} was merged, collected after a range drop, or detached after the basis {} of the drop: not dropping it",
                    *consumed_part, basis_position);

            if (need_new_basis)
            {
                /// For `M-PART-DROP`, a part that is no longer active on the new basis raises `NO_SUCH_DATA_PART`.
                rebuildOnNewBasis(*zookeeper);
                need_new_basis = false;
            }

            ++attempts;
            sent = true;
            if (!late_copy && !lost_copy_possible)
            {
                /// The `multi` is sent, but Keeper applies it only later (K12): to the committer it is lost.
                const auto lose = [&]
                {
                    late_copy = ops;
                    throw Coordination::Exception(Coordination::Error::ZCONNECTIONLOSS, "Injected late copy of a drop");
                };
                if (request.kind == DropCommitRequest::Kind::Range)
                    fiu_do_on(FailPoints::scmt_m_drop_range_late, { lose(); });
                else
                    fiu_do_on(FailPoints::scmt_m_part_drop_late, { lose(); });
            }
            code = catalogTryMulti(write_id, *zookeeper, ops, responses);
        }
        catch (const Coordination::Exception & e)
        {
            if (!Coordination::isHardwareError(e.code))
                throw;
            if (sent)
            {
                LOG_INFO(log, "Unknown outcome of the drop {}: {}", request.commit_id, e.message());
                outcome_unknown = true;
                lost_copy_possible = true;
                ++unknown_outcomes;
            }
            else
            {
                /// A read of the resolution failed: the step is repeated with the flags it left.
                LOG_INFO(log, "Keeper error while resolving the drop {}: {}", request.commit_id, e.message());
            }
            continue;
        }

        if (code == Coordination::Error::ZOK)
        {
            const auto & created = dynamic_cast<const Coordination::CreateResponse &>(*responses.back()).path_created;
            const String prefix = paths.log() + "/";
            if (!created.starts_with(prefix))
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Keeper created the log entry {} outside of {}", created, paths.log());
            result = resultApplied(CatalogPaths::parseLogEntrySequence(std::string_view(created).substr(prefix.size())), /*by_log=*/ false);
            break;
        }

        const size_t failed = zkutil::getFailedOpIndex(code, responses);
        const OpKind kind = op_kinds.at(failed);
        const String failed_path = ops[failed]->getPath();

        /// `ZNONODE` on a node the table always has: the table is being purged (protocol section 3.5). Definitive.
        if (code == Coordination::Error::ZNONODE && (kind == OpKind::TableFenceSet || kind == OpKind::TableFenceCheck || kind == OpKind::LogHeader))
            throw Exception(ErrorCodes::ABORTED, "{} does not exist: the table is being purged", failed_path);

        /// Operation 0: the local executor lost the scheduler leadership; operation 3: the assignment was cancelled.
        /// Definitive (protocol section 7.3), after the log check if a lost copy may have applied.
        if ((kind == OpKind::SchedulerFence && code == Coordination::Error::ZNONODE)
            || (kind == OpKind::AssignmentRemove && code == Coordination::Error::ZNONODE))
        {
            check_log = lost_copy_possible;
            assignment_failure = kind == OpKind::SchedulerFence
                ? fmt::format("the scheduler leadership fence {} failed: the leadership was lost", failed_path)
                : fmt::format("the assignment {} no longer exists: it was cancelled", failed_path);
            continue;
        }

        const bool conflict
            = (kind == OpKind::FenceCreate && code == Coordination::Error::ZNODEEXISTS)
            || ((kind == OpKind::FenceSet || kind == OpKind::TableFenceSet) && code == Coordination::Error::ZBADVERSION)
            || (kind == OpKind::PartRemove && (code == Coordination::Error::ZNONODE || code == Coordination::Error::ZBADVERSION))
            || (kind == OpKind::FenceCheck && (code == Coordination::Error::ZNODEEXISTS || code == Coordination::Error::ZBADVERSION))
            || (kind == OpKind::TableFenceCheck && code == Coordination::Error::ZBADVERSION);
        if (!conflict)
        {
            /// A fence that the basis says exists is missing: fences are never deleted (design section 5.5).
            if (code == Coordination::Error::ZNONODE && (kind == OpKind::FenceSet || kind == OpKind::FenceCheck))
            {
                auto zookeeper = get_zookeeper();
                if (!zookeeper->exists(paths.log()))
                    throw Exception(ErrorCodes::ABORTED, "{} does not exist: the table is being purged", paths.log());
                throw Exception(ErrorCodes::LOGICAL_ERROR, "The fence {} of the basis {} does not exist", failed_path, basis_position);
            }
            throw zkutil::KeeperException::fromPath(code, failed_path);
        }

        /// After an unknown outcome, the conflict may be our own lost copy: the failing operation is in it too, so it
        /// can no longer apply, and the log decides whether it did (protocol section 3.6, steps 2 and 4).
        check_log = lost_copy_possible;
        if (kind == OpKind::PartRemove)
        {
            /// Never retried against a merged part: that would drop rows that were not asked for (protocol section 7.3).
            consumed_part = failed_path;
            continue;
        }

        if (fixed_basis)
        {
            /// The fence of the assignment's basis moved (a range drop after it): definitive, the scheduler cancels it.
            assignment_failure = fmt::format("a range drop after its basis {} moved {} ({})", basis_position, failed_path, code);
            continue;
        }

        /// A concurrent range drop (`M-DROP-RANGE`), or a range drop after the basis (`M-PART-DROP`): retry on a new
        /// basis. For `M-PART-DROP`, a part covered by the range drop is no longer active there, which raises.
        LOG_INFO(log, "The drop {} conflicts with a range drop after its basis {} on {} ({}), retrying on a new basis",
            request.commit_id, basis_position, failed_path, code);
        need_new_basis = true;
    }

    if (late_copy)
    {
        /// The lost copy arrives now, after the commit was resolved. Its guard moved, so it must fail; if it applied,
        /// the same range would be dropped twice, the second time over parts committed after the first drop.
        FailPointInjection::pauseFailPoint(FailPoints::scmt_drop_range_before_late_copy);
        sendLateCopy(write_id, *get_zookeeper(), *late_copy, request.commit_id, log);
    }

    return *result;
}

namespace
{

/// Lists the deduplication hashes of the partitions with their `czxid`, partition by partition. The caller has called `sync`.
void forEachDeduplicationPartition(
    ZooKeeperWithFaultInjection & zookeeper,
    const CatalogTablePaths & paths,
    bool table_wide,
    const VectorWithMemoryTracking<String> & partitions,
    const std::function<void(const String & partition_id, const std::vector<std::string> & hash_paths, const std::vector<Int64> & czxids)> & callback)
{
    Strings dedup_partitions;
    if (table_wide)
    {
        if (zookeeper.tryGetChildren(paths.dedup(), dedup_partitions) == Coordination::Error::ZNONODE)
            return;
    }
    else
        dedup_partitions.assign(partitions.begin(), partitions.end());

    for (const auto & partition_id : dedup_partitions)
    {
        Strings hashes;
        if (zookeeper.tryGetChildren(paths.dedupPartition(partition_id), hashes) == Coordination::Error::ZNONODE)
            continue;

        std::vector<std::string> hash_paths;
        hash_paths.reserve(hashes.size());
        for (const auto & hash : hashes)
            hash_paths.push_back(paths.dedupEntry(partition_id, hash));
        auto stats = zookeeper.exists(hash_paths);

        std::vector<std::string> existing_paths;
        std::vector<Int64> czxids;
        for (size_t i = 0; i < hash_paths.size(); ++i)
        {
            if (stats[i].error != Coordination::Error::ZOK)
                continue;
            existing_paths.push_back(std::move(hash_paths[i]));
            czxids.push_back(stats[i].stat.czxid);
        }
        callback(partition_id, existing_paths, czxids);
    }
}

/// The bound of a partition.
using DeduplicationBound = std::function<Int64(const String & partition_id)>;

/// Removes the deduplication hashes whose `czxid` is below the bound of their partition. `get_bound` is called after `sync`, and
/// again in each retry.
size_t removeDeduplicationHashes(
    const DropCommit::ZooKeeperGetter & get_zookeeper,
    const CatalogTablePaths & paths,
    const std::function<DeduplicationBound(ZooKeeperWithFaultInjection &)> & get_bound,
    bool table_wide,
    const VectorWithMemoryTracking<String> & partitions,
    size_t max_retries,
    LoggerPtr log,
    const Coordination::Requests & fence_ops)
{
    size_t removed = 0;
    for (size_t attempt = 0;; ++attempt)
    {
        try
        {
            auto zookeeper = get_zookeeper();
            zookeeper->sync(paths.dedup());
            const auto bound_of = get_bound(*zookeeper);

            forEachDeduplicationPartition(*zookeeper, paths, table_wide, partitions, [&](const String & partition_id, const auto & hash_paths, const auto & czxids)
            {
                if (hash_paths.empty())
                    return;
                const Int64 bound = bound_of(partition_id);
                std::vector<std::string> to_remove;
                for (size_t i = 0; i < hash_paths.size(); ++i)
                    if (czxids[i] < bound)
                        to_remove.push_back(hash_paths[i]);

                for (size_t begin = 0; begin < to_remove.size();)
                {
                    const size_t end = std::min(to_remove.size(), begin + DEDUP_CLEAR_BATCH);
                    std::vector<std::string> batch(to_remove.begin() + begin, to_remove.begin() + end);
                    while (!batch.empty())
                    {
                        Coordination::Requests ops = fence_ops;
                        for (const auto & path : batch)
                            ops.emplace_back(zkutil::makeRemoveRequest(path, -1));
                        Coordination::Responses responses;
                        const auto code = catalogTryMulti(CatalogWriteId::MDedupClear, *zookeeper, ops, responses);
                        if (code == Coordination::Error::ZOK)
                        {
                            removed += batch.size();
                            break;
                        }
                        const size_t failed = zkutil::getFailedOpIndex(code, responses);
                        /// A failed `GC-FENCE`, or an unexpected error.
                        if (failed < fence_ops.size() || code != Coordination::Error::ZNONODE)
                            throw zkutil::KeeperException::fromPath(code, ops[failed]->getPath());
                        /// Removed meanwhile by the window cleanup: retry without it.
                        batch.erase(batch.begin() + (failed - fence_ops.size()));
                    }
                    begin = end;
                }
            });
            LOG_DEBUG(log, "Cleared {} deduplication hashes of {}", removed, paths.root);
            return removed;
        }
        catch (const Coordination::Exception & e)
        {
            /// Removals: read what still exists and re-issue for that (protocol section 3.7).
            if (!Coordination::isHardwareError(e.code) || attempt >= max_retries)
                throw;
            LOG_INFO(log, "Retrying the clearing of deduplication hashes of {}: {}", paths.root, e.message());
        }
    }
}

}

size_t DropCommit::clearDeduplication(
    const ZooKeeperGetter & get_zookeeper,
    const CatalogTablePaths & paths,
    UInt64 header_sequence,
    bool table_wide,
    const VectorWithMemoryTracking<String> & partitions,
    size_t max_retries,
    LoggerPtr log,
    const Coordination::Requests & fence_ops)
{
    /// The hashes of parts committed before the drop: `czxid` order is Raft order within one Keeper history.
    const auto get_bound = [&](ZooKeeperWithFaultInjection & zookeeper) -> DeduplicationBound
    {
        Coordination::Stat header_stat;
        if (zookeeper.exists(paths.logEntry(header_sequence), &header_stat))
            return [czxid = header_stat.czxid](const String &) { return czxid; };

        const auto pointer = CatalogSnapshotPointer::parse(zookeeper.get(paths.snapshot()));
        if (header_sequence >= pointer.truncated_below)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "The header {} of the range drop does not exist", paths.logEntry(header_sequence));
        /// The entry was truncated since the drop (`M-TRUNCATE`). The `multi` of a drop of a partition also sets the range fence
        /// of the partition, and that of a table-wide drop sets the table fence. Both are set by range drops only, so the later
        /// one was set by this drop or by a later drop of the partition, which removes every hash created before it as well.
        Coordination::Stat table_fence_stat;
        if (!zookeeper.exists(paths.tableFence(), &table_fence_stat))
            throw zkutil::KeeperException::fromPath(Coordination::Error::ZNONODE, paths.tableFence());
        return [&zookeeper, &paths, table_mzxid = table_fence_stat.mzxid](const String & partition_id)
        {
            Coordination::Stat fence_stat;
            return zookeeper.exists(paths.fence(partition_id), &fence_stat) ? std::max(table_mzxid, fence_stat.mzxid) : table_mzxid;
        };
    };
    return removeDeduplicationHashes(get_zookeeper, paths, get_bound, table_wide, partitions, max_retries, log, fence_ops);
}

Int64 DropCommit::newestDeduplicationHash(
    const ZooKeeperGetter & get_zookeeper,
    const CatalogTablePaths & paths,
    bool table_wide,
    const VectorWithMemoryTracking<String> & partitions,
    size_t max_retries,
    LoggerPtr log)
{
    for (size_t attempt = 0;; ++attempt)
    {
        try
        {
            auto zookeeper = get_zookeeper();
            zookeeper->sync(paths.dedup());
            Int64 newest = 0;
            forEachDeduplicationPartition(*zookeeper, paths, table_wide, partitions, [&](const auto &, const auto &, const auto & czxids)
            {
                for (const Int64 czxid : czxids)
                    newest = std::max(newest, czxid);
            });
            return newest;
        }
        catch (const Coordination::Exception & e)
        {
            if (!Coordination::isHardwareError(e.code) || attempt >= max_retries)
                throw;
            LOG_INFO(log, "Retrying the listing of deduplication hashes of {}: {}", paths.root, e.message());
        }
    }
}

size_t DropCommit::clearDeduplicationUpTo(
    const ZooKeeperGetter & get_zookeeper,
    const CatalogTablePaths & paths,
    Int64 newest_czxid,
    bool table_wide,
    const VectorWithMemoryTracking<String> & partitions,
    size_t max_retries,
    LoggerPtr log)
{
    return removeDeduplicationHashes(
        get_zookeeper, paths, [&](ZooKeeperWithFaultInjection &) { return [&](const String &) { return newest_czxid + 1; }; }, table_wide, partitions, max_retries, log, {});
}

}
