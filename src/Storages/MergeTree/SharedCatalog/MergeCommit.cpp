#include <Storages/MergeTree/SharedCatalog/MergeCommit.h>

#include <Storages/MergeTree/PatchParts/PatchPartsUtils.h>
#include <Storages/MergeTree/SharedCatalog/CatalogKeeper.h>
#include <Storages/MergeTree/SharedCatalog/CatalogLogTailer.h>
#include <Storages/MergeTree/SharedCatalog/DropCommit.h>
#include <Storages/MergeTree/SharedCatalog/InsertCommit.h>

#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/SetWithMemoryTracking.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/KeeperFeatureFlags.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/logger_useful.h>
#include <Common/scope_guard_safe.h>
#include <Core/UUID.h>

#include <ctime>

namespace DB::FailPoints
{
    extern const char scmt_m_merge_late[];
    extern const char scmt_m_merge_leader_lost[];
}

namespace DB::ErrorCodes
{
    extern const int ABORTED;
    extern const int LOGICAL_ERROR;
    extern const int SUPPORT_IS_DISABLED;
    extern const int UNKNOWN_STATUS_OF_TRANSACTION;
}

namespace DB::SharedCatalog
{

namespace
{

UInt64 sequenceOfCreated(const CatalogTablePaths & paths, const Coordination::Response & response)
{
    const auto & created = dynamic_cast<const Coordination::CreateResponse &>(response).path_created;
    const String prefix = paths.log() + "/";
    if (!created.starts_with(prefix))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Keeper created the log entry {} outside of {}", created, paths.log());
    return CatalogPaths::parseLogEntrySequence(std::string_view(created).substr(prefix.size()));
}

}

MergeCommit::MergeCommit(MergeCommitRequest request_, ZooKeeperGetter get_zookeeper_, CatalogLogTailer & tailer_, size_t max_retries_)
    : request(std::move(request_))
    , get_zookeeper(std::move(get_zookeeper_))
    , tailer(tailer_)
    , max_retries(max_retries_)
    , log(getLogger("SharedCatalogMergeCommit"))
{
    if (request.root.empty() || request.paths.root.empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "MergeCommit requires non-empty catalog root and table root");
    if (request.source_parts.empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "MergeCommit requires at least one source part");
    {
        SetWithMemoryTracking<UUID> seen;
        for (const auto & src_uuid : request.source_parts)
        {
            if (src_uuid == UUIDHelpers::Nil || !seen.insert(src_uuid).second)
                throw Exception(ErrorCodes::LOGICAL_ERROR, "MergeCommit has nil or duplicate source part {}", toString(src_uuid));
        }
        for (const auto & patch_uuid : request.applied_patches)
        {
            if (patch_uuid == UUIDHelpers::Nil || !seen.insert(patch_uuid).second)
                throw Exception(ErrorCodes::LOGICAL_ERROR, "MergeCommit has nil or duplicate applied patch part {}", toString(patch_uuid));
        }
    }
    if (request.base_partition_id.empty() || isPatchPartitionId(request.base_partition_id))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "MergeCommit requires a non-empty base partition id, got '{}'", request.base_partition_id);
    if (request.replace_kind != CatalogReplaceKind::Merge && request.replace_kind != CatalogReplaceKind::Ttl
        && request.replace_kind != CatalogReplaceKind::Mutate)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "MergeCommit supports only merge, ttl and mutate kinds");
    if (request.replace_kind == CatalogReplaceKind::Mutate && request.source_parts.size() != 1)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "A mutation result replaces exactly one part, got {}", request.source_parts.size());
    if (request.scheduler_candidate_path.has_value() && request.scheduler_candidate_path->empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "MergeCommit received empty scheduler candidate path");
    if (request.assignment_name.has_value() && request.assignment_name->empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "MergeCommit received empty assignment name");
    /// Both are allowed together: with `merges_executor = 'local'` (work item `P2.2`) the scheduler leader executes the
    /// assignments it claimed in its leader role, so its commit removes the assignment (operation 5) and also carries
    /// `SCHED-FENCE` (operation 0), like every `multi` issued in a leader role (design section 5.16).

    const auto & result = request.result_part;
    if (result.part_uuid == UUIDHelpers::Nil || !result.has_explicit_range)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "MergeCommit result part {} must have non-nil UUID and explicit block range", toString(result.part_uuid));
    if (result.blobsets.empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "MergeCommit result part {} must list at least one blobset", toString(result.part_uuid));

    bool has_committing_blobset = false;
    SetWithMemoryTracking<UUID> seen_blobsets;
    for (const auto & bs : result.blobsets)
    {
        if (bs == UUIDHelpers::Nil || !seen_blobsets.insert(bs).second)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "MergeCommit result part has nil or duplicate blobset {}", toString(bs));
        if (bs == request.blobset.id())
            has_committing_blobset = true;
    }
    if (!has_committing_blobset)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "MergeCommit result part {} does not list its committing blobset {}", toString(result.part_uuid), request.blobset.id());
}

MergeCommit::~MergeCommit() = default;

void MergeCommit::buildOps(const ZooKeeperWithFaultInjection & zookeeper)
{
    ops.clear();
    op_kinds.clear();

    const auto add = [&](Coordination::RequestPtr op, OpKind kind)
    {
        ops.emplace_back(std::move(op));
        op_kinds.push_back(kind);
    };

    const auto & blobset = request.blobset;

    /// 0. P1 interim path, and the local executor of a claimed assignment (`P2.2`): `SCHED-FENCE`.
    if (request.scheduler_candidate_path)
        add(zkutil::makeCheckRequest(*request.scheduler_candidate_path, -1), OpKind::SchedulerFence);

    /// 1. `COMMIT-BLOBSET(b)`, the one-shot guard (protocol sections 3.6, 7.2).
    add(zkutil::makeSetRequest(CatalogPaths::blobsetPath(request.root, blobset.id()), blobset.recordWithState(BlobsetState::Committed), 0), OpKind::CommitBlobset);
    add(zkutil::makeRemoveRequest(CatalogPaths::nodeAttemptPath(request.root, request.owner_node, blobset.id()), -1), OpKind::RemoveAttempt);

    /// 2. `FENCE-CHECK({q})`.
    Coordination::Requests checks;
    appendFenceCheck(checks, zookeeper, request.paths, request.basis, {request.base_partition_id});
    for (size_t i = 0; i < checks.size(); ++i)
        add(std::move(checks[i]), i + 1 == checks.size() ? OpKind::TableFenceCheck : OpKind::FenceCheck);

    /// 3. `LAYOUT-CHECK`.
    add(zkutil::makeCheckRequest(request.paths.layoutVersion(), static_cast<int32_t>(request.basis.layout_version)), OpKind::LayoutCheck);

    /// 4. For each source part: `remove T/parts/{s_i} v0`.
    for (const auto & src_uuid : request.source_parts)
        add(zkutil::makeRemoveRequest(request.paths.part(src_uuid), 0), OpKind::SourcePartRemove);
    for (const auto & patch_uuid : request.applied_patches)
        add(zkutil::makeCheckRequest(request.paths.part(patch_uuid), 0), OpKind::AppliedPatchCheck);

    /// 5. With an assignment: `remove T/merges/queue/{a}`.
    if (request.assignment_name)
        add(zkutil::makeRemoveRequest(request.paths.mergeQueue() + "/" + *request.assignment_name, -1), OpKind::AssignmentRemove);

    /// 6. `ADD-PART(r, {b} ∪ R)`.
    CatalogPartStateRecord state_record;
    state_record.blobsets = request.result_part.blobsets;
    add(zkutil::makeCreateRequest(request.paths.part(request.result_part.part_uuid), state_record.serialize(), zkutil::CreateMode::Persistent), OpKind::ResultPartRecord);
    for (const auto & bs : request.result_part.blobsets)
        add(zkutil::makeCreateRequest(CatalogPaths::blobsetRefPath(request.root, bs, toString(request.result_part.part_uuid)), "", zkutil::CreateMode::Persistent), OpKind::ResultPartReference);

    /// 7. `GROUP(REPLACE_PARTS {sources, assignment, blobset: b, kind}; r)`.
    CatalogLogHeader header;
    header.type = CatalogLogGroupType::ReplaceParts;
    header.part_count = 1;
    header.commit_id = request.commit_id;
    header.issuer_node = request.owner_node;
    header.issuer_incarnation = request.owner_incarnation;
    header.basis = request.basis.position;
    header.wall_time_sec = static_cast<UInt64>(::time(nullptr));
    header.committing_blobset = blobset.id();
    header.replace_kind = request.replace_kind;
    header.assignment = request.assignment_name.value_or("");
    header.source_parts = request.source_parts;
    header.affected_rows = request.affected_rows;
    add(zkutil::makeCreateRequest(request.paths.logEntryPrefix(), header.serialize(), zkutil::CreateMode::PersistentSequential), OpKind::LogHeader);
    add(zkutil::makeCreateRequest(request.paths.logEntryPrefix(), request.result_part.serialize(), zkutil::CreateMode::PersistentSequential), OpKind::LogPartNode);
}

MergeCommit::GuardState MergeCommit::readGuard(ZooKeeperWithFaultInjection & zookeeper) const
{
    const String path = CatalogPaths::blobsetPath(request.root, request.blobset.id());
    zookeeper.sync(path);
    String data;
    Coordination::Stat stat;
    if (!zookeeper.tryGet(path, data, &stat))
        return GuardState::Missing;
    if (stat.version == 0)
        return GuardState::Unchanged;
    switch (Blobset::parseState(data))
    {
        case BlobsetState::Committed:
        case BlobsetState::Deleting:
            return GuardState::Applied;
        case BlobsetState::Abandoned:
            return GuardState::Abandoned;
        case BlobsetState::Writing:
            break;
    }
    throw Exception(ErrorCodes::LOGICAL_ERROR, "Blobset {} is `writing` at version {}", request.blobset.id(), stat.version);
}

MergeCommitResult MergeCommit::resultFromResponses(const Coordination::Responses & responses) const
{
    const UInt64 end_sequence = sequenceOfCreated(request.paths, *responses.back());
    return MergeCommitResult{
        .position = end_sequence,
        .attempts = attempts,
        .unknown_outcomes = unknown_outcomes,
        .resolved_by_log = false,
    };
}

MergeCommitResult MergeCommit::resultFromApplier()
{
    const auto status = tailer.syncAndApplyToTip();
    const auto position = tailer.lookupRegisteredCommit(request.commit_id);
    if (!position)
        throw Exception(ErrorCodes::UNKNOWN_STATUS_OF_TRANSACTION,
            "The merge commit {} of blobset {} applied, but the catalog log applier did not find its group (applier status {}): "
            "the outcome of the merge is unknown",
            request.commit_id, request.blobset.id(), static_cast<int>(status));

    return MergeCommitResult{
        .position = *position,
        .attempts = attempts,
        .unknown_outcomes = unknown_outcomes,
        .resolved_by_log = true,
    };
}

MergeCommitResult MergeCommit::failDefinitively(int error_code, const String & message)
{
    if (!InsertCommit::abandonOwn(
            get_zookeeper, request.root, request.blobset, message, max_retries, log, ErrorCodes::UNKNOWN_STATUS_OF_TRANSACTION))
    {
        LOG_INFO(log, "Blobset {} is `committed`: a lost copy of the merge commit {} applied", request.blobset.id(), request.commit_id);
        return resultFromApplier();
    }
    throw Exception(error_code, "{}", message);
}

MergeCommitResult MergeCommit::run()
{
    tailer.registerCommitId(request.commit_id);
    SCOPE_EXIT_SAFE(tailer.unregisterCommitId(request.commit_id));

    try
    {
        auto initial_zk = get_zookeeper();
        buildOps(*initial_zk);
    }
    catch (const Exception & e)
    {
        try
        {
            InsertCommit::abandonOwn(
                get_zookeeper, request.root, request.blobset, e.message(), max_retries, log, ErrorCodes::UNKNOWN_STATUS_OF_TRANSACTION);
        }
        catch (...)
        {
            tryLogCurrentException(log, fmt::format("Cannot abandon blobset {} after buildOps failure", request.blobset.id()));
        }
        throw;
    }

    /// Fault-injection hook (test plan section 3.4): pause right before sending `M-MERGE` so tests can strip
    /// scheduler leadership (`T/leaders/scheduler/...`) or commit a concurrent `DROP PARTITION` / `TRUNCATE` / `DROP PART`.
    FailPointInjection::pauseFailPoint(FailPoints::scmt_m_merge_leader_lost);

    bool outcome_unknown = false;
    bool lost_copy_possible = false;
    bool lost_scheduler_leadership = false;
    std::optional<Coordination::Requests> late_copy;
    std::optional<MergeCommitResult> result;

    for (size_t iteration = 0;; ++iteration)
    {
        if (iteration > max_retries)
        {
            return failDefinitively(ErrorCodes::ABORTED, fmt::format(
                "The merge commit {} of blobset {} did not succeed after {} attempts{}",
                request.commit_id, request.blobset.id(), iteration,
                outcome_unknown ? " (the last outcome was unknown, the abandonment made it definitive)" : ""));
        }

        Coordination::Error code = Coordination::Error::ZOK;
        Coordination::Responses responses;
        std::optional<KeeperFeatureFlag> missing_feature;
        bool sent = false;
        try
        {
            auto zookeeper = get_zookeeper();
            if (outcome_unknown)
            {
                switch (readGuard(*zookeeper))
                {
                    case GuardState::Unchanged:
                        if (lost_scheduler_leadership)
                            return failDefinitively(ErrorCodes::ABORTED, fmt::format(
                                "Scheduler leadership fence `{}` failed after an unknown outcome: lost scheduler leadership before M-MERGE",
                                request.scheduler_candidate_path.value_or("")));
                        LOG_INFO(log, "The merge commit {} of blobset {} did not apply yet, re-issuing it", request.commit_id, request.blobset.id());
                        break;
                    case GuardState::Applied:
                        result = resultFromApplier();
                        break;
                    case GuardState::Abandoned:
                        throw Exception(ErrorCodes::ABORTED,
                            "Blobset {} was abandoned, the merge was not applied", request.blobset.id());
                    case GuardState::Missing:
                        if (tailer.syncAndApplyToTip() == CatalogTailerStatus::Running && !tailer.lookupRegisteredCommit(request.commit_id))
                            throw Exception(ErrorCodes::ABORTED,
                                "Blobset {} was abandoned and removed, the merge was not applied", request.blobset.id());
                        result = resultFromApplier();
                        break;
                }
                if (result)
                    break;
                outcome_unknown = false;
            }

            ++attempts;
            missing_feature = findMissingKeeperFeature(*zookeeper, ops);
            if (!missing_feature)
            {
                sent = true;
                if (!late_copy && !lost_copy_possible)
                {
                    fiu_do_on(FailPoints::scmt_m_merge_late,
                    {
                        /// The `multi` is sent, but Keeper applies it only later (K12): to the committer it is lost.
                        late_copy = ops;
                        throw Coordination::Exception(Coordination::Error::ZCONNECTIONLOSS, "Injected late copy of M-MERGE");
                    });
                }
                code = catalogTryMulti(CatalogWriteId::MMerge, *zookeeper, ops, responses);
            }
        }
        catch (const Coordination::Exception & e)
        {
            if (!Coordination::isHardwareError(e.code))
                throw;
            if (sent)
            {
                LOG_INFO(log, "Unknown outcome of merge commit {} of blobset {}: {}", request.commit_id, request.blobset.id(), e.message());
                outcome_unknown = true;
                lost_copy_possible = true;
                ++unknown_outcomes;
            }
            else
            {
                LOG_INFO(log, "Keeper error while resolving merge commit {} of blobset {}: {}", request.commit_id, request.blobset.id(), e.message());
            }
            continue;
        }

        if (missing_feature)
        {
            return failDefinitively(ErrorCodes::SUPPORT_IS_DISABLED,
                missingKeeperFeatureMessage(catalogWriteName(CatalogWriteId::MMerge), *missing_feature));
        }

        if (code == Coordination::Error::ZOK)
        {
            result = resultFromResponses(responses);
            break;
        }

        const size_t failed = zkutil::getFailedOpIndex(code, responses);
        const OpKind kind = op_kinds.at(failed);
        const String failed_path = ops[failed]->getPath();

        switch (kind)
        {
            case OpKind::SchedulerFence:
                /// Protocol section 3.6 step 2: if a lost copy was in flight before leadership disappeared, check the
                /// guard (and log if removed) because a lost copy may have applied just before the candidate vanished;
                /// if the guard is still unchanged, do not re-issue because the candidate never comes back.
                if (lost_copy_possible)
                {
                    outcome_unknown = true;
                    lost_scheduler_leadership = true;
                    continue;
                }
                return failDefinitively(ErrorCodes::ABORTED, fmt::format(
                    "Scheduler leadership fence `{}` failed ({}): lost scheduler leadership before M-MERGE", failed_path, code));

            case OpKind::CommitBlobset:
                if (code == Coordination::Error::ZBADVERSION || code == Coordination::Error::ZNONODE)
                {
                    outcome_unknown = true;
                    continue;
                }
                break;

            case OpKind::RemoveAttempt:
                throw Exception(ErrorCodes::LOGICAL_ERROR,
                    "The attempt node {} of a `writing` merge blobset is missing: {}", failed_path, code);

            case OpKind::FenceCheck:
                if (code == Coordination::Error::ZNODEEXISTS || code == Coordination::Error::ZBADVERSION)
                    return failDefinitively(ErrorCodes::ABORTED, fmt::format(
                        "Concurrent range drop on fence `{}` after merge basis {}", failed_path, request.basis.position));
                if (code == Coordination::Error::ZNONODE)
                {
                    bool log_exists = true;
                    try
                    {
                        log_exists = get_zookeeper()->exists(request.paths.log());
                    }
                    catch (const Coordination::Exception & e)
                    {
                        if (!Coordination::isHardwareError(e.code))
                            throw;
                        continue;
                    }
                    if (!log_exists)
                        return failDefinitively(ErrorCodes::ABORTED, fmt::format("{} does not exist: the table is being purged", request.paths.log()));
                    throw Exception(ErrorCodes::LOGICAL_ERROR, "The fence {} of merge basis {} does not exist", failed_path, request.basis.position);
                }
                break;

            case OpKind::TableFenceCheck:
                if (code == Coordination::Error::ZBADVERSION)
                    return failDefinitively(ErrorCodes::ABORTED, fmt::format(
                        "Concurrent TRUNCATE or DROP PARTITION ALL on `{}` after merge basis {}", failed_path, request.basis.position));
                if (code == Coordination::Error::ZNONODE)
                    return failDefinitively(ErrorCodes::ABORTED, fmt::format("{} does not exist: the table is being purged", failed_path));
                break;

            case OpKind::LayoutCheck:
                if (code == Coordination::Error::ZBADVERSION)
                    return failDefinitively(ErrorCodes::ABORTED, fmt::format(
                        "Concurrent layout-changing ALTER on `{}` after layout version {}", failed_path, request.basis.layout_version));
                if (code == Coordination::Error::ZNONODE)
                    return failDefinitively(ErrorCodes::ABORTED, fmt::format("{} does not exist: the table is being purged", failed_path));
                break;

            case OpKind::SourcePartRemove:
                if (code == Coordination::Error::ZNONODE || code == Coordination::Error::ZBADVERSION)
                    return failDefinitively(ErrorCodes::ABORTED, fmt::format(
                        "Source part record `{}` is no longer active ({}): consumed, dropped, or detached after merge basis {}",
                        failed_path, code, request.basis.position));
                break;

            case OpKind::AppliedPatchCheck:
                if (code == Coordination::Error::ZNONODE || code == Coordination::Error::ZBADVERSION)
                    return failDefinitively(ErrorCodes::ABORTED, fmt::format(
                        "The applied patch part record `{}` is no longer active ({}): merged or dropped after merge basis {}",
                        failed_path, code, request.basis.position));
                break;

            case OpKind::AssignmentRemove:
                if (code == Coordination::Error::ZNONODE)
                    return failDefinitively(ErrorCodes::ABORTED, fmt::format(
                        "Merge assignment `{}` no longer exists: cancelled or already completed", failed_path));
                break;

            case OpKind::ResultPartRecord:
                if (code == Coordination::Error::ZNONODE)
                    return failDefinitively(ErrorCodes::ABORTED, fmt::format("{} does not exist: the table is being purged", request.paths.parts()));
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot create merged part record `{}`: {}", failed_path, code);

            case OpKind::ResultPartReference:
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot create merged part reference `{}`: {}", failed_path, code);

            case OpKind::LogHeader:
            case OpKind::LogPartNode:
                if (code == Coordination::Error::ZNONODE)
                    return failDefinitively(ErrorCodes::ABORTED, fmt::format("{} does not exist: the table was purged", request.paths.log()));
                break;
        }
        throw zkutil::KeeperException::fromPath(code, failed_path);
    }

    if (late_copy)
    {
        /// The lost copy arrives after the re-issued commit succeeded: its guard (`COMMIT-BLOBSET` v0 -> v1) and
        /// consumed source parts (`v0`) already moved, so it must fail without committing a second group.
        Coordination::Responses late_responses;
        const auto late_code = catalogTryMulti(CatalogWriteId::MMerge, *get_zookeeper(), *late_copy, late_responses);
        if (late_code == Coordination::Error::ZOK)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "The late copy of merge commit {} applied after the merge was resolved", request.commit_id);
        LOG_INFO(log, "The late copy of merge commit {} failed as expected: {} on {}",
            request.commit_id, late_code, (*late_copy)[zkutil::getFailedOpIndex(late_code, late_responses)]->getPath());
    }

    return *result;
}

}
