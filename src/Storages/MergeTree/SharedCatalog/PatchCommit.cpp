#include <Storages/MergeTree/SharedCatalog/PatchCommit.h>

#include <Storages/MergeTree/SharedCatalog/CatalogKeeper.h>
#include <Storages/MergeTree/SharedCatalog/CatalogLogTailer.h>
#include <Storages/MergeTree/SharedCatalog/DropCommit.h>
#include <Storages/MergeTree/SharedCatalog/InsertCommit.h>

#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/logger_useful.h>
#include <Common/scope_guard_safe.h>
#include <Core/UUID.h>

#include <algorithm>
#include <ctime>

namespace DB::FailPoints
{
    extern const char scmt_m_patch_late[];
}

namespace DB::ErrorCodes
{
    extern const int ABORTED;
    extern const int LOGICAL_ERROR;
    extern const int SUPPORT_IS_DISABLED;
    extern const int UNKNOWN_STATUS_OF_INSERT;
}

namespace DB::SharedCatalog
{

void appendPatchFenceBump(
    Coordination::Requests & ops,
    const CatalogTablePaths & paths,
    const CatalogCommitBasis & basis,
    const VectorWithMemoryTracking<String> & partitions,
    VectorWithMemoryTracking<CatalogFenceVersion> & new_versions)
{
    for (const auto & partition_id : partitions)
    {
        const auto version = basis.patchFenceVersion(partition_id);
        if (!version)
        {
            /// As for a range fence: a fence that exists has a version of at least 1.
            ops.emplace_back(zkutil::makeCreateRequest(paths.patchFence(partition_id), "", zkutil::CreateMode::Persistent));
            ops.emplace_back(zkutil::makeSetRequest(paths.patchFence(partition_id), "", 0));
            new_versions.push_back({partition_id, 1});
        }
        else
        {
            ops.emplace_back(zkutil::makeSetRequest(paths.patchFence(partition_id), "", static_cast<int32_t>(*version)));
            new_versions.push_back({partition_id, *version + 1});
        }
    }
}

PatchCommit::PatchCommit(PatchCommitRequest request_, ZooKeeperGetter get_zookeeper_, CatalogLogTailer & tailer_, size_t max_retries_)
    : request(std::move(request_))
    , get_zookeeper(std::move(get_zookeeper_))
    , tailer(tailer_)
    , max_retries(max_retries_)
    , log(getLogger("SharedCatalogPatchCommit"))
{
    if (request.parts.empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "A lightweight update commits at least one patch part");

    const UInt64 version = patchVersionAt(request.basis.position);
    for (const auto & part : request.parts)
    {
        if (part.kind != CatalogPartKind::Patch)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Part {} of a lightweight update is not a patch part", part.part_uuid);
        if (!part.has_explicit_range || part.min_block != version || part.max_block != version || part.level != 0 || part.data_version != version)
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "Patch part {} has the block range [{}, {}], level {} and data version {}, but the update was computed at position {}, so its version is {}",
                part.part_uuid, part.min_block, part.max_block, part.level, part.data_version, request.basis.position, version);
        partitions.push_back(basePartitionIdOf(part));
    }
    std::sort(partitions.begin(), partitions.end());
    if (const auto it = std::adjacent_find(partitions.begin(), partitions.end()); it != partitions.end())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "A lightweight update writes more than one patch part for the partition {}", *it);
}

PatchCommit::~PatchCommit() = default;

void PatchCommit::buildOps(const ZooKeeperWithFaultInjection & zookeeper)
{
    const auto & blobset = request.blobset;
    const auto add = [&](Coordination::RequestPtr op, OpKind kind)
    {
        ops.emplace_back(std::move(op));
        op_kinds.push_back(kind);
    };

    /// 1. `COMMIT-BLOBSET(b)`.
    add(zkutil::makeSetRequest(CatalogPaths::blobsetPath(request.root, blobset.id()), blobset.recordWithState(BlobsetState::Committed), 0), OpKind::CommitBlobset);
    add(zkutil::makeRemoveRequest(CatalogPaths::nodeAttemptPath(request.root, request.owner_node, blobset.id()), -1), OpKind::RemoveAttempt);

    /// 2. The mutation fence. 3. `LAYOUT-CHECK`.
    add(zkutil::makeCheckRequest(request.paths.mutationFence(), static_cast<int32_t>(request.basis.mutation_fence_version)), OpKind::MutationFenceCheck);
    add(zkutil::makeCheckRequest(request.paths.layoutVersion(), static_cast<int32_t>(request.basis.layout_version)), OpKind::LayoutCheck);

    /// 4. `FENCE-CHECK(Q)`.
    appendFenceCheck(ops, zookeeper, request.paths, request.basis, partitions);
    op_kinds.resize(ops.size(), OpKind::RangeFenceCheck);

    /// 5. `PATCH-FENCE-BUMP(Q)`.
    CatalogLogHeader header;
    appendPatchFenceBump(ops, request.paths, request.basis, partitions, header.fence_versions);
    op_kinds.resize(ops.size(), OpKind::PatchFenceBump);

    /// 6. `ADD-PART(u_q, {b})`.
    CatalogPartStateRecord state_record;
    state_record.blobsets.push_back(blobset.id());
    const String state_data = state_record.serialize();
    for (const auto & part : request.parts)
    {
        add(zkutil::makeCreateRequest(request.paths.part(part.part_uuid), state_data, zkutil::CreateMode::Persistent), OpKind::PartRecord);
        add(zkutil::makeCreateRequest(CatalogPaths::blobsetRefPath(request.root, blobset.id(), toString(part.part_uuid)), "", zkutil::CreateMode::Persistent),
            OpKind::PartReference);
    }

    /// 7. `GROUP(PATCH {P, new patch fence versions, blobset b}; u_q, ...)`.
    header.type = CatalogLogGroupType::Patch;
    header.part_count = request.parts.size();
    header.commit_id = request.commit_id;
    header.issuer_node = request.owner_node;
    header.issuer_incarnation = request.owner_incarnation;
    header.basis = request.basis.position;
    header.wall_time_sec = static_cast<UInt64>(::time(nullptr));
    header.committing_blobset = blobset.id();
    header.patch_position = request.basis.position;
    add(zkutil::makeCreateRequest(request.paths.logEntryPrefix(), header.serialize(), zkutil::CreateMode::PersistentSequential), OpKind::LogHeader);
    for (const auto & part : request.parts)
        add(zkutil::makeCreateRequest(request.paths.logEntryPrefix(), part.serialize(), zkutil::CreateMode::PersistentSequential), OpKind::LogPartNode);
}

PatchCommit::GuardState PatchCommit::readGuard(ZooKeeperWithFaultInjection & zookeeper) const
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

PatchCommitResult PatchCommit::resultApplied(UInt64 position) const
{
    PatchCommitResult result;
    result.position = position;
    result.attempts = attempts;
    result.unknown_outcomes = unknown_outcomes;
    return result;
}

PatchCommitResult PatchCommit::resultFromApplier()
{
    /// Section 3.6, step 4: after a `sync`, the applier applies the log to its tip and reports the registered `commit_id`.
    const auto status = tailer.syncAndApplyToTip();
    const auto position = tailer.lookupRegisteredCommit(request.commit_id, ErrorCodes::UNKNOWN_STATUS_OF_INSERT);
    if (!position)
        throw Exception(ErrorCodes::UNKNOWN_STATUS_OF_INSERT,
            "The commit {} of blobset {} applied, but the catalog log applier did not find its group (applier status {}): "
            "the outcome of the lightweight update is unknown",
            request.commit_id, request.blobset.id(), static_cast<int>(status));
    return resultApplied(*position);
}

std::optional<PatchCommitResult> PatchCommit::abandon(const String & reason)
{
    if (InsertCommit::abandonOwn(get_zookeeper, request.root, request.blobset, reason, max_retries, log))
        return std::nullopt;
    LOG_INFO(log, "Blobset {} is `committed`: a lost copy of the commit {} applied", request.blobset.id(), request.commit_id);
    return resultFromApplier();
}

PatchCommitResult PatchCommit::conflicted(const String & reason)
{
    if (auto applied = abandon(reason))
        return *applied;
    PatchCommitResult result;
    result.conflict = reason;
    result.attempts = attempts;
    result.unknown_outcomes = unknown_outcomes;
    return result;
}

PatchCommitResult PatchCommit::failDefinitively(int code, const String & message)
{
    if (auto applied = abandon(message))
        return *applied;
    throw Exception(code, "{}", message);
}

PatchCommitResult PatchCommit::run()
{
    tailer.registerCommitId(request.commit_id);
    SCOPE_EXIT_SAFE(tailer.unregisterCommitId(request.commit_id));

    auto result = commit();
    if (late_copy)
    {
        /// The lost copy arrives after the commit was resolved: its guard has moved, so it must not commit a second group.
        Coordination::Responses late_responses;
        const auto late_code = catalogTryMulti(CatalogWriteId::MPatch, *get_zookeeper(), *late_copy, late_responses);
        if (late_code == Coordination::Error::ZOK)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "The late copy of the patch commit {} applied after the commit was resolved", request.commit_id);
        LOG_INFO(log, "The late copy of the patch commit {} failed as expected: {} on {}",
            request.commit_id, late_code, (*late_copy)[zkutil::getFailedOpIndex(late_code, late_responses)]->getPath());
    }
    return result;
}

PatchCommitResult PatchCommit::commit()
{
    /// Set after an unknown outcome until the guard is read (protocol section 3.6, step 1).
    bool outcome_unknown = false;

    for (size_t iteration = 0;; ++iteration)
    {
        if (iteration > max_retries)
        {
            /// `M-ABANDON-OWN` makes an unknown outcome definitive, as for an insert.
            return failDefinitively(ErrorCodes::ABORTED, fmt::format(
                "The commit {} of blobset {} did not succeed after {} attempts{}; retry the UPDATE", request.commit_id, request.blobset.id(),
                iteration, outcome_unknown ? " (the last outcome was unknown, the abandonment made it definitive)" : ""));
        }

        Coordination::Error code = Coordination::Error::ZOK;
        Coordination::Responses responses;
        std::optional<KeeperFeatureFlag> missing_feature;
        try
        {
            auto zookeeper = get_zookeeper();
            if (outcome_unknown)
            {
                switch (readGuard(*zookeeper))
                {
                    case GuardState::Unchanged:
                        LOG_INFO(log, "The commit {} of blobset {} did not apply yet, re-issuing it", request.commit_id, request.blobset.id());
                        break;
                    case GuardState::Applied:
                        return resultFromApplier();
                    case GuardState::Abandoned:
                        throw Exception(ErrorCodes::ABORTED,
                            "Blobset {} was abandoned, the lightweight update was not applied; retry the UPDATE", request.blobset.id());
                    case GuardState::Missing:
                        if (tailer.syncAndApplyToTip() == CatalogTailerStatus::Running
                            && !tailer.lookupRegisteredCommit(request.commit_id, ErrorCodes::UNKNOWN_STATUS_OF_INSERT))
                            throw Exception(ErrorCodes::ABORTED,
                                "Blobset {} was abandoned and removed, the lightweight update was not applied; retry the UPDATE", request.blobset.id());
                        return resultFromApplier();
                }
                outcome_unknown = false;
            }

            if (ops.empty())
                buildOps(*zookeeper);
            ++attempts;
            missing_feature = findMissingKeeperFeature(*zookeeper, ops);
            if (!missing_feature && attempts == 1)
            {
                fiu_do_on(FailPoints::scmt_m_patch_late,
                {
                    /// The `multi` is sent, but Keeper applies it only later (K12): to the committer it is lost.
                    late_copy = ops;
                    throw Coordination::Exception(Coordination::Error::ZCONNECTIONLOSS, "Injected late copy of M-PATCH");
                });
            }
            if (!missing_feature)
                code = catalogTryMulti(CatalogWriteId::MPatch, *zookeeper, ops, responses);
        }
        catch (const Coordination::Exception & e)
        {
            if (!Coordination::isHardwareError(e.code))
                throw;
            LOG_INFO(log, "Unknown outcome of the commit {} of blobset {}: {}", request.commit_id, request.blobset.id(), e.message());
            outcome_unknown = true;
            ++unknown_outcomes;
            continue;
        }

        /// Not sent, but a lost copy of an earlier attempt may have applied: the abandonment decides.
        if (missing_feature)
            return failDefinitively(ErrorCodes::SUPPORT_IS_DISABLED,
                missingKeeperFeatureMessage(catalogWriteName(CatalogWriteId::MPatch), *missing_feature));

        if (code == Coordination::Error::ZOK)
        {
            /// The group ends at its last part node (`path_created` of the last operation).
            const auto & created = dynamic_cast<const Coordination::CreateResponse &>(*responses.back()).path_created;
            const String prefix = request.paths.log() + "/";
            if (!created.starts_with(prefix))
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Keeper created the log entry {} outside of {}", created, request.paths.log());
            return resultApplied(CatalogPaths::parseLogEntrySequence(std::string_view(created).substr(prefix.size())));
        }

        const size_t failed = zkutil::getFailedOpIndex(code, responses);
        const String failed_path = ops.at(failed)->getPath();
        const UInt64 position = request.basis.position;
        switch (op_kinds.at(failed))
        {
            case OpKind::CommitBlobset:
                /// A lost copy applied, or GC abandoned the attempt: decided by reading the guard (section 3.6).
                if (code == Coordination::Error::ZBADVERSION || code == Coordination::Error::ZNONODE)
                {
                    outcome_unknown = true;
                    continue;
                }
                break;
            case OpKind::RemoveAttempt:
                throw Exception(ErrorCodes::LOGICAL_ERROR, "The attempt node {} of a `writing` blobset is missing: {}", failed_path, code);
            case OpKind::MutationFenceCheck:
                if (code == Coordination::Error::ZBADVERSION)
                    return conflicted(fmt::format("a mutation or a layout-changing ALTER was committed after position {}", position));
                if (code == Coordination::Error::ZNONODE)
                    return failDefinitively(ErrorCodes::ABORTED, fmt::format("{} does not exist: the table is being purged", failed_path));
                break;
            case OpKind::LayoutCheck:
                if (code == Coordination::Error::ZBADVERSION)
                    return conflicted(fmt::format("a layout-changing ALTER was committed after position {}", position));
                if (code == Coordination::Error::ZNONODE)
                    return failDefinitively(ErrorCodes::ABORTED, fmt::format("{} does not exist: the table is being purged", failed_path));
                break;
            case OpKind::RangeFenceCheck:
                /// `ZNODEEXISTS` is the failure of a check of an absent fence: the first range drop created it.
                if (code == Coordination::Error::ZBADVERSION || code == Coordination::Error::ZNODEEXISTS)
                    return conflicted(fmt::format("a range drop was committed after position {} ({})", position, failed_path));
                if (code == Coordination::Error::ZNONODE)
                    return failDefinitively(ErrorCodes::ABORTED, fmt::format("{} does not exist: the table is being purged", failed_path));
                break;
            case OpKind::PatchFenceBump:
                if (code == Coordination::Error::ZBADVERSION || code == Coordination::Error::ZNODEEXISTS)
                    return conflicted(fmt::format("another lightweight update was committed after position {} ({})", position, failed_path));
                if (code == Coordination::Error::ZNONODE)
                    return failDefinitively(ErrorCodes::ABORTED, fmt::format("{} does not exist: the table is being purged", failed_path));
                break;
            case OpKind::PartRecord:
                if (code == Coordination::Error::ZNONODE)
                    return failDefinitively(ErrorCodes::ABORTED, fmt::format("{} does not exist: the table is being purged", request.paths.parts()));
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot create the part record {}: {} (a collision of part UUIDs)", failed_path, code);
            case OpKind::PartReference:
                /// `b` is committed by operation 1 of the same `multi`, so `refs` exists.
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot create the reference {}: {}", failed_path, code);
            case OpKind::LogHeader:
            case OpKind::LogPartNode:
                if (code == Coordination::Error::ZNONODE)
                    return failDefinitively(ErrorCodes::ABORTED, fmt::format("{} does not exist: the table was purged", request.paths.log()));
                break;
        }
        throw zkutil::KeeperException::fromPath(code, failed_path);
    }
}

}
