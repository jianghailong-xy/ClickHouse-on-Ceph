#include <Storages/MergeTree/SharedCatalog/MutationCommit.h>

#include <Storages/MergeTree/SharedCatalog/CatalogKeeper.h>
#include <Storages/MergeTree/SharedCatalog/CatalogLogTailer.h>

#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/logger_useful.h>
#include <Common/scope_guard_safe.h>

#include <ctime>

namespace DB::FailPoints
{
    extern const char scmt_mutation_after_basis[];
    extern const char scmt_m_mutation_late[];
}

namespace DB::ErrorCodes
{
    extern const int ABORTED;
    extern const int LOGICAL_ERROR;
    extern const int TABLE_IS_READ_ONLY;
    extern const int UNKNOWN_STATUS_OF_TRANSACTION;
}

namespace DB::SharedCatalog
{

namespace
{

CatalogLogHeader makeHeader(const MutationCommitRequest & request, CatalogLogGroupType type, UInt64 basis)
{
    CatalogLogHeader header;
    header.type = type;
    header.part_count = 0;
    header.commit_id = request.commit_id;
    header.issuer_node = request.issuer_node;
    header.issuer_incarnation = request.issuer_incarnation;
    header.basis = basis;
    header.wall_time_sec = static_cast<UInt64>(::time(nullptr));
    return header;
}

/// The sequence number of the header, which is the last created node of the `multi`.
UInt64 createdHeaderSequence(const CatalogTablePaths & paths, const Coordination::Responses & responses)
{
    const auto & created = dynamic_cast<const Coordination::CreateResponse &>(*responses.back()).path_created;
    const String prefix = paths.log() + "/";
    if (!created.starts_with(prefix))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Keeper created the log entry {} outside of {}", created, paths.log());
    return CatalogPaths::parseLogEntrySequence(std::string_view(created).substr(prefix.size()));
}

}

MutationCommit::MutationCommit(
    MutationCommitRequest request_, ZooKeeperGetter get_zookeeper_, CatalogLogTailer & tailer_, Validator validate_, size_t max_retries_)
    : request(std::move(request_))
    , paths(request.table_root)
    , get_zookeeper(std::move(get_zookeeper_))
    , tailer(tailer_)
    , validate(std::move(validate_))
    , max_retries(max_retries_)
    , log(getLogger("SharedCatalogMutationCommit"))
{
    if (request.commands.empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "A mutation needs at least one command");
}

void MutationCommit::buildOnAppliedState()
{
    const auto status = tailer.syncAndApplyToTip();
    if (status != CatalogTailerStatus::Running)
        throw Exception(ErrorCodes::TABLE_IS_READ_ONLY, "The catalog log of {} is not applied (status {}): cannot mutate",
            paths.root, static_cast<int>(status));
    const auto state = tailer.stateSnapshot();
    if (!state.hasPosition() || state.metadata().empty())
        throw Exception(ErrorCodes::TABLE_IS_READ_ONLY, "The catalog of {} has no `CREATE_TABLE` group applied: cannot mutate", paths.root);

    auto scope = validate(state);

    basis_position = *state.position();
    basis_mutation_fence = state.mutationFenceVersion();

    auto header = makeHeader(request, CatalogLogGroupType::Mutation, basis_position);
    header.mutation_commands = request.commands;
    header.mutation_scope = std::move(scope);
    header.checked_metadata_version = state.metadataVersion();
    header.new_mutation_fence_version = basis_mutation_fence + 1;

    /// In the order of `OpKind`.
    ops.clear();
    ops.emplace_back(zkutil::makeSetRequest(paths.mutationFence(), "", static_cast<int32_t>(basis_mutation_fence)));
    ops.emplace_back(zkutil::makeCheckRequest(paths.metadata(), static_cast<int32_t>(state.metadataVersion())));
    ops.emplace_back(zkutil::makeCreateRequest(paths.logEntryPrefix(), header.serialize(), zkutil::CreateMode::PersistentSequential));
}

bool MutationCommit::isGuardUnchanged(ZooKeeperWithFaultInjection & zookeeper) const
{
    zookeeper.sync(paths.mutationFence());
    Coordination::Stat stat;
    return zookeeper.exists(paths.mutationFence(), &stat) && stat.version == static_cast<int32_t>(basis_mutation_fence);
}

std::optional<UInt64> MutationCommit::lookupInLog()
{
    /// The commit ID was registered before the first `multi` was sent, so the applier reports its header if it applied it.
    const auto status = tailer.syncAndApplyToTip();
    if (auto position = tailer.lookupRegisteredCommit(request.commit_id))
        return position;
    if (status != CatalogTailerStatus::Running)
        throw Exception(ErrorCodes::UNKNOWN_STATUS_OF_TRANSACTION,
            "The outcome of the mutation {} is unknown: the catalog log of {} is not applied (status {}); it may have applied",
            request.commit_id, paths.root, static_cast<int>(status));
    return std::nullopt;
}

MutationCommitResult MutationCommit::resultApplied(UInt64 position, bool by_log) const
{
    return {
        .position = position,
        .basis = basis_position,
        .attempts = attempts,
        .unknown_outcomes = unknown_outcomes,
        .new_bases = new_bases,
        .resolved_by_log = by_log,
    };
}

MutationCommitResult MutationCommit::run()
{
    tailer.registerCommitId(request.commit_id);
    SCOPE_EXIT_SAFE(tailer.unregisterCommitId(request.commit_id));

    auto result = commit();
    if (late_copy)
        sendLateCopy(CatalogWriteId::MMutation, *get_zookeeper(), *late_copy, request.commit_id, log);
    return result;
}

MutationCommitResult MutationCommit::commit()
{
    buildOnAppliedState();
    /// The basis is taken; another node may commit before the `multi` is sent.
    FailPointInjection::pauseFailPoint(FailPoints::scmt_mutation_after_basis);

    /// Set after an unknown outcome until the guard is read (protocol section 3.6, step 1).
    bool outcome_unknown = false;
    /// Set once any outcome was unknown: a later conflict is checked against the log before it is taken as a conflict.
    bool lost_copy_possible = false;
    /// The next iteration asks the log whether a lost copy applied (step 4), before anything else.
    bool check_log = false;
    /// The next iteration rebuilds the `multi` on a new basis before sending it.
    bool need_new_basis = false;

    for (size_t iteration = 0;; ++iteration)
    {
        if (iteration > max_retries)
            throw Exception(outcome_unknown || check_log ? ErrorCodes::UNKNOWN_STATUS_OF_TRANSACTION : ErrorCodes::ABORTED,
                "The mutation {} on {} did not complete after {} attempts{}", request.commit_id, paths.root, iteration,
                outcome_unknown || check_log ? "; its outcome is unknown and it may still apply, check `system.mutations`" : "; issue it again");

        Coordination::Error code = Coordination::Error::ZOK;
        Coordination::Responses responses;
        bool sent = false;
        try
        {
            auto zookeeper = get_zookeeper();
            if (outcome_unknown)
            {
                if (isGuardUnchanged(*zookeeper))
                {
                    LOG_INFO(log, "The mutation {} did not apply yet, re-issuing it", request.commit_id);
                }
                else
                {
                    /// The lost copy can no longer apply; the log decides whether it did.
                    check_log = true;
                    need_new_basis = true;
                }
                outcome_unknown = false;
            }

            if (check_log)
            {
                if (auto position = lookupInLog())
                    return resultApplied(*position, /*by_log=*/ true);
                check_log = false;
            }

            if (need_new_basis)
            {
                const UInt64 old_basis = basis_position;
                buildOnAppliedState();
                ++new_bases;
                need_new_basis = false;
                LOG_INFO(log, "Rebuilt the mutation {} on the new basis {} (was {})", request.commit_id, basis_position, old_basis);
            }

            ++attempts;
            sent = true;
            if (attempts == 1)
            {
                fiu_do_on(FailPoints::scmt_m_mutation_late,
                {
                    /// The `multi` is sent, but Keeper applies it only later (K12): to the committer it is lost.
                    late_copy = ops;
                    throw Coordination::Exception(Coordination::Error::ZCONNECTIONLOSS, "Injected late copy of M-MUTATION");
                });
            }
            code = catalogTryMulti(CatalogWriteId::MMutation, *zookeeper, ops, responses);
        }
        catch (const Coordination::Exception & e)
        {
            if (!Coordination::isHardwareError(e.code))
                throw;
            if (sent)
            {
                LOG_INFO(log, "Unknown outcome of the mutation {}: {}", request.commit_id, e.message());
                outcome_unknown = true;
                lost_copy_possible = true;
                ++unknown_outcomes;
            }
            else
            {
                /// A read of the resolution failed: the step is repeated with the flags it left.
                LOG_INFO(log, "Keeper error while resolving the mutation {}: {}", request.commit_id, e.message());
            }
            continue;
        }

        if (code == Coordination::Error::ZOK)
            return resultApplied(createdHeaderSequence(paths, responses), /*by_log=*/ false);

        const size_t failed = zkutil::getFailedOpIndex(code, responses);
        const String failed_path = ops.at(failed)->getPath();

        /// Every node of the `multi` exists as long as the table does (protocol section 3.5).
        if (code == Coordination::Error::ZNONODE)
            throw Exception(ErrorCodes::ABORTED, "{} does not exist: the table is being purged", failed_path);

        const auto kind = static_cast<OpKind>(failed);
        if (code != Coordination::Error::ZBADVERSION || (kind != OpKind::MutationFenceSet && kind != OpKind::MetadataCheck))
            throw zkutil::KeeperException::fromPath(code, failed_path);

        /// After an unknown outcome, the conflict may be our own lost copy. Both operations expect versions that only grow,
        /// so it can no longer apply, and the log decides whether it did.
        check_log = lost_copy_possible;
        need_new_basis = true;
        LOG_INFO(log, "The mutation {} conflicts with a commit after its basis {} on {}, retrying on a new basis",
            request.commit_id, basis_position, failed_path);
    }
}

UInt64 commitKillMutation(
    const MutationCommitRequest & request, UInt64 mutation_version, UInt64 basis, const MutationCommit::ZooKeeperGetter & get_zookeeper,
    size_t max_retries, LoggerPtr log)
{
    const CatalogTablePaths paths(request.table_root);

    for (size_t attempt = 0;; ++attempt)
    {
        /// A group that is issued again is another commit, with its own ID: both may be in the log, where a commit ID must
        /// not appear twice (`I-LOG`).
        MutationCommitRequest issued = request;
        if (attempt > 0)
            issued.commit_id = UUIDHelpers::generateV4();
        auto header = makeHeader(issued, CatalogLogGroupType::KillMutation, basis);
        header.killed_mutation_version = mutation_version;

        Coordination::Requests ops;
        ops.emplace_back(zkutil::makeCreateRequest(paths.logEntryPrefix(), header.serialize(), zkutil::CreateMode::PersistentSequential));

        try
        {
            Coordination::Responses responses;
            auto zookeeper = get_zookeeper();
            const auto code = catalogTryMulti(CatalogWriteId::MKillMutation, *zookeeper, ops, responses);
            if (code == Coordination::Error::ZOK)
                return createdHeaderSequence(paths, responses);
            if (code == Coordination::Error::ZNONODE)
                throw Exception(ErrorCodes::ABORTED, "{} does not exist: the table is being purged", paths.log());
            throw zkutil::KeeperException::fromPath(code, ops.front()->getPath());
        }
        catch (const Coordination::Exception & e)
        {
            if (!Coordination::isHardwareError(e.code) || attempt >= max_retries)
                throw;
            LOG_INFO(log, "Unknown outcome of killing mutation {}, issuing the group again: {}", mutation_version, e.message());
        }
    }
}

}
