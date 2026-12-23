#include <Storages/MergeTree/SharedCatalog/OperationCommit.h>

#include <Storages/MergeTree/SharedCatalog/CatalogKeeper.h>
#include <Storages/MergeTree/SharedCatalog/CatalogLogTailer.h>
#include <Storages/MergeTree/SharedCatalog/DropCommit.h>
#include <Storages/MergeTree/SharedCatalog/InsertCommit.h>
#include <Storages/MergeTree/SharedCatalog/MultiStepOperation.h>

#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/SetWithMemoryTracking.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/logger_useful.h>
#include <Common/scope_guard_safe.h>
#include <Core/UUID.h>

#include <algorithm>
#include <ctime>

namespace DB::FailPoints
{
    extern const char scmt_m_op_commit_attach_late[];
    extern const char scmt_m_op_commit_replace_late[];
}

namespace DB::ErrorCodes
{
    extern const int ABORTED;
    extern const int LOGICAL_ERROR;
    extern const int SCMT_OPERATION_ABANDONED;
    extern const int SUPPORT_IS_DISABLED;
    extern const int UNKNOWN_STATUS_OF_TRANSACTION;
}

namespace DB::SharedCatalog
{

OperationCommit::OperationCommit(
    OperationCommitRequest request_,
    MultiStepOperation & operation_,
    ZooKeeperGetter get_zookeeper_,
    CatalogLogTailer & tailer_,
    size_t max_retries_)
    : request(std::move(request_))
    , operation(operation_)
    , write_id(request.replace ? CatalogWriteId::MOpCommitReplace : CatalogWriteId::MOpCommitAttach)
    , get_zookeeper(std::move(get_zookeeper_))
    , tailer(tailer_)
    , max_retries(max_retries_)
    , log(getLogger("SharedCatalogOperationCommit"))
{
    if (request.replace && request.partitions.empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "REPLACE PARTITION FROM names at least one target partition");
    if (!request.replace && request.parts.empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "ATTACH PARTITION FROM commits at least one part");
    if (operation.currentRecord().kind != (request.replace ? OperationKind::Replace : OperationKind::Attach))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Operation {} is not an attach or replace of the source table", operation.id());
    for (const auto & part : request.parts)
    {
        if (part.kind != CatalogPartKind::Regular || part.has_explicit_range)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Part {} of PARTITION FROM is not a regular part without a block range", part.part_uuid);
        if (part.blobsets.empty())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Part {} of PARTITION FROM lists no blobset", part.part_uuid);
        if (request.copied_blobset
            && std::find(part.blobsets.begin(), part.blobsets.end(), request.copied_blobset->id()) == part.blobsets.end())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Part {} of a tenant copy does not list its committing blobset {}",
                part.part_uuid, request.copied_blobset->id());
    }
}

void OperationCommit::buildOps(const ZooKeeperWithFaultInjection & zookeeper)
{
    ops.clear();
    op_kinds.clear();
    new_fence_versions.clear();
    const auto add = [&](Coordination::RequestPtr op, OpKind kind)
    {
        ops.emplace_back(std::move(op));
        op_kinds.push_back(kind);
    };

    /// 1. The guard.
    add(operation.commitGuard(), OpKind::OperationGuard);

    /// 2. A copy across tenants of one Keeper cluster.
    if (request.copied_blobset)
    {
        const auto & blobset = *request.copied_blobset;
        add(zkutil::makeSetRequest(CatalogPaths::blobsetPath(request.root, blobset.id()), blobset.recordWithState(BlobsetState::Committed), 0),
            OpKind::CommitBlobset);
        add(zkutil::makeRemoveRequest(CatalogPaths::nodeAttemptPath(request.root, request.owner_node, blobset.id()), -1), OpKind::RemoveAttempt);
    }

    /// 3. `LAYOUT-CHECK`.
    add(zkutil::makeCheckRequest(request.paths.layoutVersion(), static_cast<int32_t>(request.basis.layout_version)), OpKind::LayoutCheck);

    SetWithMemoryTracking<String> partition_set;
    if (request.replace)
    {
        for (const auto & partition_id : request.partitions)
            partition_set.insert(partition_id);
    }
    else
    {
        for (const auto & part : request.parts)
            partition_set.insert(part.partition_id);
    }
    const VectorWithMemoryTracking<String> partitions(partition_set.begin(), partition_set.end());

    /// 4. `FENCE-CHECK` or `FENCE-BUMP`.
    Coordination::Requests fence_ops;
    if (request.replace)
    {
        appendFenceBump(fence_ops, request.paths, request.basis, partitions, new_fence_versions);
        for (auto & op : fence_ops)
            add(std::move(op), OpKind::RangeFenceBump);
    }
    else
    {
        appendFenceCheck(fence_ops, zookeeper, request.paths, request.basis, partitions);
        for (auto & op : fence_ops)
            add(std::move(op), OpKind::RangeFenceCheck);
    }

    /// 5. `ADD-PART`.
    for (const auto & part : request.parts)
    {
        CatalogPartStateRecord state_record;
        state_record.blobsets = part.blobsets;
        add(zkutil::makeCreateRequest(request.paths.part(part.part_uuid), state_record.serialize(), zkutil::CreateMode::Persistent), OpKind::PartRecord);
        for (const auto & source : part.blobsets)
            add(zkutil::makeCreateRequest(CatalogPaths::blobsetRefPath(request.root, source, toString(part.part_uuid)), "", zkutil::CreateMode::Persistent),
                OpKind::PartReference);
    }

    /// 6. The group.
    CatalogLogHeader header;
    header.part_count = request.parts.size();
    header.commit_id = request.commit_id;
    header.issuer_node = request.owner_node;
    header.issuer_incarnation = request.owner_incarnation;
    header.basis = request.basis.position;
    header.wall_time_sec = static_cast<UInt64>(::time(nullptr));
    header.attach_table = request.source_table;
    header.attach_operation = request.operation_id;
    if (request.copied_blobset)
        header.committing_blobset = request.copied_blobset->id();
    if (request.replace)
    {
        header.type = CatalogLogGroupType::DropRange;
        header.fence_versions = new_fence_versions;
    }
    else
    {
        header.type = CatalogLogGroupType::Attach;
        header.attach_source = CatalogAttachSource::Operation;
    }
    add(zkutil::makeCreateRequest(request.paths.logEntryPrefix(), header.serialize(), zkutil::CreateMode::PersistentSequential), OpKind::LogHeader);
    for (const auto & part : request.parts)
        add(zkutil::makeCreateRequest(request.paths.logEntryPrefix(), part.serialize(), zkutil::CreateMode::PersistentSequential), OpKind::LogPartNode);
}

OperationCommitResult OperationCommit::resultApplied(UInt64 position) const
{
    return OperationCommitResult{
        .position = position, .attempts = attempts, .unknown_outcomes = unknown_outcomes, .new_bases = new_bases};
}

OperationCommitResult OperationCommit::resultFromApplier()
{
    const auto status = tailer.syncAndApplyToTip();
    const auto position = tailer.lookupRegisteredCommit(request.commit_id);
    if (!position)
        throw Exception(ErrorCodes::UNKNOWN_STATUS_OF_TRANSACTION,
            "The final commit of operation {} applied, but the catalog log applier did not find its group (applier status {})",
            operation.id(), static_cast<int>(status));
    return resultApplied(*position);
}

OperationCommitResult OperationCommit::failDefinitively(int code, const String & message)
{
    if (request.copied_blobset
        && !InsertCommit::abandonOwn(get_zookeeper, request.root, *request.copied_blobset, message, max_retries, log))
    {
        LOG_INFO(log, "Blobset {} is `committed`: a lost copy of the final commit of operation {} applied",
            request.copied_blobset->id(), operation.id());
        if (!operation.resolveCommitGuard())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Blobset {} is `committed`, but operation {} is not committed",
                request.copied_blobset->id(), operation.id());
        return resultFromApplier();
    }
    throw Exception(code, "{}", message);
}

OperationCommitResult OperationCommit::run()
{
    tailer.registerCommitId(request.commit_id);
    SCOPE_EXIT_SAFE(tailer.unregisterCommitId(request.commit_id));

    auto result = commit();
    if (late_copy)
    {
        Coordination::Responses late_responses;
        const auto late_code = catalogTryMulti(write_id, *get_zookeeper(), *late_copy, late_responses);
        if (late_code == Coordination::Error::ZOK)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "The late copy of the commit {} applied after the commit was resolved", request.commit_id);
        LOG_INFO(log, "The late copy of the commit {} failed as expected: {} on {}",
            request.commit_id, late_code, (*late_copy)[zkutil::getFailedOpIndex(late_code, late_responses)]->getPath());
    }
    return result;
}

OperationCommitResult OperationCommit::commit()
{
    bool outcome_unknown = false;
    for (size_t iteration = 0;; ++iteration)
    {
        if (iteration > max_retries)
            return failDefinitively(ErrorCodes::ABORTED, fmt::format(
                "The final commit of operation {} did not succeed after {} attempts", operation.id(), iteration));

        Coordination::Error code = Coordination::Error::ZOK;
        Coordination::Responses responses;
        std::optional<KeeperFeatureFlag> missing_feature;
        try
        {
            if (outcome_unknown)
            {
                if (operation.resolveCommitGuard())
                    return resultFromApplier();
                outcome_unknown = false;
            }

            auto zookeeper = get_zookeeper();
            if (ops.empty())
                buildOps(*zookeeper);
            ++attempts;
            missing_feature = findMissingKeeperFeature(*zookeeper, ops);
            if (!missing_feature && attempts == 1)
            {
                const auto lose = [&]
                {
                    late_copy = ops;
                    throw Coordination::Exception(Coordination::Error::ZCONNECTIONLOSS, "Injected late copy of a PARTITION FROM commit");
                };
                if (request.replace)
                    fiu_do_on(FailPoints::scmt_m_op_commit_replace_late, { lose(); });
                else
                    fiu_do_on(FailPoints::scmt_m_op_commit_attach_late, { lose(); });
            }
            if (!missing_feature)
                code = catalogTryMulti(write_id, *zookeeper, ops, responses);
        }
        catch (const Coordination::Exception & e)
        {
            if (!Coordination::isHardwareError(e.code))
                throw;
            LOG_INFO(log, "Unknown outcome of the final commit of operation {}: {}", operation.id(), e.message());
            outcome_unknown = true;
            ++unknown_outcomes;
            continue;
        }

        if (missing_feature)
            return failDefinitively(ErrorCodes::SUPPORT_IS_DISABLED, missingKeeperFeatureMessage(catalogWriteName(write_id), *missing_feature));

        if (code == Coordination::Error::ZOK)
        {
            operation.commitApplied(dynamic_cast<const Coordination::SetResponse &>(*responses.front()).stat.version);
            const auto & created = dynamic_cast<const Coordination::CreateResponse &>(*responses.back()).path_created;
            const String prefix = request.paths.log() + "/";
            if (!created.starts_with(prefix))
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Keeper created the log entry {} outside of {}", created, request.paths.log());
            return resultApplied(CatalogPaths::parseLogEntrySequence(std::string_view(created).substr(prefix.size())));
        }

        const size_t failed = zkutil::getFailedOpIndex(code, responses);
        const String failed_path = ops.at(failed)->getPath();
        const bool is_missing = code == Coordination::Error::ZNONODE;
        switch (op_kinds.at(failed))
        {
            case OpKind::OperationGuard:
                if (code == Coordination::Error::ZBADVERSION || is_missing)
                {
                    outcome_unknown = true;
                    continue;
                }
                break;
            case OpKind::CommitBlobset:
                if (code == Coordination::Error::ZBADVERSION || is_missing)
                    throw Exception(ErrorCodes::ABORTED, "Blobset {} was abandoned, the copy of operation {} was not applied",
                        request.copied_blobset->id(), operation.id());
                break;
            case OpKind::RemoveAttempt:
                throw Exception(ErrorCodes::LOGICAL_ERROR, "The attempt node {} of a `writing` blobset is missing: {}", failed_path, code);
            case OpKind::LayoutCheck:
            case OpKind::RangeFenceCheck:
            case OpKind::RangeFenceBump:
                if (code == Coordination::Error::ZBADVERSION || code == Coordination::Error::ZNODEEXISTS)
                {
                    /// Protocol section 9.4: a conflict on the target; re-validate and retry on a new basis.
                    tailer.syncAndApplyToTip();
                    const auto basis = tailer.commitBasis();
                    if (!basis)
                        return failDefinitively(ErrorCodes::ABORTED, "The catalog of the target table is not applied");
                    request.basis = *basis;
                    ops.clear();
                    ++new_bases;
                    continue;
                }
                break;
            case OpKind::PartRecord:
                if (!is_missing)
                    throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot create the part record {}: {} (a collision of part UUIDs)", failed_path, code);
                break;
            case OpKind::PartReference:
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Protocol violation: cannot create the reference {}: {}", failed_path, code);
            case OpKind::LogHeader:
            case OpKind::LogPartNode:
                break;
        }
        if (is_missing)
            return failDefinitively(ErrorCodes::ABORTED, fmt::format("{} does not exist: the table is being purged", failed_path));
        throw zkutil::KeeperException::fromPath(code, failed_path);
    }
}

}
