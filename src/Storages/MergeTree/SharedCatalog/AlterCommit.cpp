#include <Storages/MergeTree/SharedCatalog/AlterCommit.h>

#include <Storages/MergeTree/SharedCatalog/CatalogKeeper.h>
#include <Storages/MergeTree/SharedCatalog/CatalogLogTailer.h>
#include <Storages/MergeTree/SharedCatalog/TableDefinition.h>

#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/logger_useful.h>
#include <Common/scope_guard_safe.h>

#include <ctime>

namespace DB::FailPoints
{
    extern const char scmt_alter_after_basis[];
    extern const char scmt_m_alter_late[];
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

AlterCommit::AlterCommit(
    AlterCommitRequest request_, ZooKeeperGetter get_zookeeper_, CatalogLogTailer & tailer_, Planner plan_, size_t max_retries_)
    : request(std::move(request_))
    , paths(request.table_root)
    , get_zookeeper(std::move(get_zookeeper_))
    , tailer(tailer_)
    , plan_on_state(std::move(plan_))
    , max_retries(max_retries_)
    , log(getLogger("SharedCatalogAlterCommit"))
{
}

bool AlterCommit::buildOnAppliedState()
{
    for (size_t attempt = 0;; ++attempt)
    {
        const auto status = tailer.syncAndApplyToTip();
        if (status != CatalogTailerStatus::Running)
            throw Exception(ErrorCodes::TABLE_IS_READ_ONLY, "The catalog log of {} is not applied (status {}): cannot alter the table",
                paths.root, static_cast<int>(status));
        const auto state = tailer.stateSnapshot();
        if (!state.hasPosition() || state.metadata().empty())
            throw Exception(ErrorCodes::TABLE_IS_READ_ONLY, "The catalog of {} has no `CREATE_TABLE` group applied: cannot alter the table", paths.root);

        auto planned = plan_on_state(state);
        if (!planned)
        {
            /// Another `ALTER` was applied since the state was taken, or the `ALTER` waited for a mutation.
            if (attempt >= max_retries)
                throw Exception(ErrorCodes::ABORTED, "The `ALTER` {} on {} found the table changed by other `ALTER`s and mutations {} times; issue it again",
                    request.commit_id, paths.root, attempt + 1);
            continue;
        }
        plan = std::move(*planned);
        if (!plan.conversion_commands.empty() && !plan.layout_changing)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "An `ALTER` with conversion commands must change the layout version");

        basis_position = *state.position();
        basis_metadata_version = state.metadataVersion();
        ops.clear();
        if (!plan.layout_changing && plan.metadata == state.metadata())
            return false;

        CatalogLogHeader header;
        header.type = CatalogLogGroupType::AlterMetadata;
        header.part_count = 0;
        header.commit_id = request.commit_id;
        header.issuer_node = request.issuer_node;
        header.issuer_incarnation = request.issuer_incarnation;
        header.basis = basis_position;
        header.wall_time_sec = static_cast<UInt64>(::time(nullptr));
        header.alter_metadata = plan.metadata;
        header.new_metadata_version = basis_metadata_version + 1;
        header.new_layout_version = state.layoutVersion() + (plan.layout_changing ? 1 : 0);
        header.alter_mutation_fence_version = state.mutationFenceVersion() + (plan.layout_changing ? 1 : 0);
        header.conversion_commands = plan.conversion_commands;

        ops.emplace_back(zkutil::makeSetRequest(
            paths.metadata(), CatalogTableMetadataText::serializeRecord(plan.metadata), static_cast<int32_t>(basis_metadata_version)));
        if (plan.layout_changing)
        {
            ops.emplace_back(zkutil::makeSetRequest(paths.layoutVersion(), "", static_cast<int32_t>(state.layoutVersion())));
            ops.emplace_back(zkutil::makeSetRequest(paths.mutationFence(), "", static_cast<int32_t>(state.mutationFenceVersion())));
        }
        else
        {
            /// The header records the version of the fence, which the applier requires to be that of its state: a mutation
            /// committed after the basis would make every applier skip the group (protocol section 7.10).
            ops.emplace_back(zkutil::makeCheckRequest(paths.mutationFence(), static_cast<int32_t>(state.mutationFenceVersion())));
        }
        ops.emplace_back(zkutil::makeCreateRequest(paths.logEntryPrefix(), header.serialize(), zkutil::CreateMode::PersistentSequential));
        return true;
    }
}

bool AlterCommit::isGuardUnchanged(ZooKeeperWithFaultInjection & zookeeper) const
{
    zookeeper.sync(paths.metadata());
    Coordination::Stat stat;
    return zookeeper.exists(paths.metadata(), &stat) && stat.version == static_cast<int32_t>(basis_metadata_version);
}

std::optional<UInt64> AlterCommit::lookupInLog()
{
    /// The commit ID was registered before the first `multi` was sent, so the applier reports its header if it applied it.
    const auto status = tailer.syncAndApplyToTip();
    if (auto position = tailer.lookupRegisteredCommit(request.commit_id))
        return position;
    if (status != CatalogTailerStatus::Running)
        throw Exception(ErrorCodes::UNKNOWN_STATUS_OF_TRANSACTION,
            "The outcome of the `ALTER` {} is unknown: the catalog log of {} is not applied (status {}); it may have applied",
            request.commit_id, paths.root, static_cast<int>(status));
    return std::nullopt;
}

AlterCommitResult AlterCommit::resultApplied(UInt64 position, bool by_log) const
{
    return {
        .position = position,
        .committed = true,
        .has_conversion = !plan.conversion_commands.empty(),
        .layout_changing = plan.layout_changing,
        .metadata_version = basis_metadata_version + 1,
        .basis = basis_position,
        .attempts = attempts,
        .unknown_outcomes = unknown_outcomes,
        .new_bases = new_bases,
        .resolved_by_log = by_log,
    };
}

AlterCommitResult AlterCommit::resultUnchanged() const
{
    return {
        .position = basis_position,
        .metadata_version = basis_metadata_version,
        .basis = basis_position,
        .attempts = attempts,
        .unknown_outcomes = unknown_outcomes,
        .new_bases = new_bases,
    };
}

AlterCommitResult AlterCommit::run()
{
    tailer.registerCommitId(request.commit_id);
    SCOPE_EXIT_SAFE(tailer.unregisterCommitId(request.commit_id));

    auto result = commit();
    if (late_copy)
        sendLateCopy(CatalogWriteId::MAlter, *get_zookeeper(), *late_copy, request.commit_id, log);
    return result;
}

AlterCommitResult AlterCommit::commit()
{
    if (!buildOnAppliedState())
        return resultUnchanged();
    /// The basis is taken; another node may commit before the `multi` is sent.
    FailPointInjection::pauseFailPoint(FailPoints::scmt_alter_after_basis);

    /// Set after an unknown outcome until the guard is read (protocol section 3.6, step 1).
    bool outcome_unknown = false;
    /// Set once any outcome was unknown: a later conflict is checked against the log before it is taken as a conflict.
    bool lost_copy_possible = false;
    /// The next iteration asks the log whether a lost copy applied (step 4), before anything else.
    bool check_log = false;
    /// The next iteration plans the `ALTER` on a new basis before sending it.
    bool need_new_basis = false;

    for (size_t iteration = 0;; ++iteration)
    {
        if (iteration > max_retries)
            throw Exception(outcome_unknown || check_log ? ErrorCodes::UNKNOWN_STATUS_OF_TRANSACTION : ErrorCodes::ABORTED,
                "The `ALTER` {} on {} did not complete after {} attempts{}", request.commit_id, paths.root, iteration,
                outcome_unknown || check_log ? "; its outcome is unknown and it may still apply, check the definition of the table" : "; issue it again");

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
                    LOG_INFO(log, "The `ALTER` {} did not apply yet, re-issuing it", request.commit_id);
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
                const bool has_changes = buildOnAppliedState();
                ++new_bases;
                need_new_basis = false;
                LOG_INFO(log, "Planned the `ALTER` {} on the new basis {} (was {})", request.commit_id, basis_position, old_basis);
                if (!has_changes)
                    return resultUnchanged();
            }

            ++attempts;
            sent = true;
            if (attempts == 1)
            {
                fiu_do_on(FailPoints::scmt_m_alter_late,
                {
                    /// The `multi` is sent, but Keeper applies it only later (K12): to the committer it is lost.
                    late_copy = ops;
                    throw Coordination::Exception(Coordination::Error::ZCONNECTIONLOSS, "Injected late copy of M-ALTER");
                });
            }
            code = catalogTryMulti(CatalogWriteId::MAlter, *zookeeper, ops, responses);
        }
        catch (const Coordination::Exception & e)
        {
            if (!Coordination::isHardwareError(e.code))
                throw;
            if (sent)
            {
                LOG_INFO(log, "Unknown outcome of the `ALTER` {}: {}", request.commit_id, e.message());
                outcome_unknown = true;
                lost_copy_possible = true;
                ++unknown_outcomes;
            }
            else
            {
                /// A read of the resolution failed: the step is repeated with the flags it left.
                LOG_INFO(log, "Keeper error while resolving the `ALTER` {}: {}", request.commit_id, e.message());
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

        /// Every operation but the last one, the header, is a versioned `set` or `check`.
        if (code != Coordination::Error::ZBADVERSION || failed + 1 >= ops.size())
            throw zkutil::KeeperException::fromPath(code, failed_path);

        /// After an unknown outcome, the conflict may be our own lost copy. The guard expects a version that only grows, so
        /// the copy can no longer apply once the guard moved, and the log decides whether it did. If only the mutation fence
        /// moved, the lost copy expects the old version of it too, so it cannot apply either.
        check_log = lost_copy_possible;
        need_new_basis = true;
        LOG_INFO(log, "The `ALTER` {} conflicts with a commit after its basis {} on {}, retrying on a new basis",
            request.commit_id, basis_position, failed_path);
    }
}

}
