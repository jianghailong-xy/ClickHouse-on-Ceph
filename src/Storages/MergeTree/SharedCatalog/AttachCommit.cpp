#include <Storages/MergeTree/SharedCatalog/AttachCommit.h>

#include <Storages/MergeTree/SharedCatalog/CatalogBackup.h>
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
    extern const char scmt_m_attach_copy_late[];
    extern const char scmt_m_restore_attach_late[];
}

namespace DB::ErrorCodes
{
    extern const int ABORTED;
    extern const int BACKUP_NOT_FOUND;
    extern const int LOGICAL_ERROR;
    extern const int SUPPORT_IS_DISABLED;
    extern const int UNKNOWN_STATUS_OF_TRANSACTION;
}

namespace DB::SharedCatalog
{

AttachCommit::AttachCommit(
    AttachCommitRequest request_, MultiStepOperation & operation_, UInt64 batch_, ZooKeeperGetter get_zookeeper_, CatalogLogTailer & tailer_, size_t max_retries_)
    : request(std::move(request_))
    , operation(operation_)
    , batch(batch_)
    , write_id(request.in_place_backup ? CatalogWriteId::MRestoreAttach : CatalogWriteId::MAttachCopy)
    , get_zookeeper(std::move(get_zookeeper_))
    , tailer(tailer_)
    , max_retries(max_retries_)
    , log(getLogger("SharedCatalogAttachCommit"))
{
    const auto kind = operation.currentRecord().kind;
    if ((kind != OperationKind::Restore && kind != OperationKind::Copy) || operation.tablePaths().root != request.paths.root)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Operation {} is not a restore or a copy of `{}`", operation.id(), request.paths.root);
    if (kind == OperationKind::Restore && request.replace)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "A restore does not replace a partition");
    if (request.replace == request.partitions.empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "REPLACE PARTITION FROM names its target partitions, other commits do not");
    if (request.parts.empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "A batch of a restore or an attach copy commits at least one part");
    for (const auto & part : request.parts)
    {
        /// Patch parts are never attached (protocol section 5.1).
        if (part.kind != CatalogPartKind::Regular || part.has_explicit_range)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Part {} of a restore or a copy is not a regular part without a block range", part.part_uuid);
        if (std::find(part.blobsets.begin(), part.blobsets.end(), request.blobset.id()) == part.blobsets.end())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Part {} of a restore or a copy does not list its committing blobset {}", part.part_uuid, request.blobset.id());
        if (!request.in_place_backup && part.blobsets.size() != 1)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Part {} of a copying restore or a copy refers to {} blobsets", part.part_uuid, part.blobsets.size());
    }
}

void AttachCommit::buildOps(const ZooKeeperWithFaultInjection & zookeeper)
{
    const auto & blobset = request.blobset;
    const auto add = [&](Coordination::RequestPtr op, OpKind kind)
    {
        ops.emplace_back(std::move(op));
        op_kinds.push_back(kind);
    };
    ops.clear();
    op_kinds.clear();
    new_fence_versions.clear();

    /// 1. The guard. 2. The backup is active.
    add(isCopy() ? operation.commitGuard() : operation.batchGuard(batch), OpKind::OperationGuard);
    if (request.in_place_backup)
        add(zkutil::makeCheckRequest(CatalogPaths::backupPath(request.root, request.in_place_backup->id), request.in_place_backup->version), OpKind::BackupCheck);

    /// 3. `COMMIT-BLOBSET(b')`.
    add(zkutil::makeSetRequest(CatalogPaths::blobsetPath(request.root, blobset.id()), blobset.recordWithState(BlobsetState::Committed), 0), OpKind::CommitBlobset);
    add(zkutil::makeRemoveRequest(CatalogPaths::nodeAttemptPath(request.root, request.owner_node, blobset.id()), -1), OpKind::RemoveAttempt);

    /// 4. `LAYOUT-CHECK`. 5. `FENCE-CHECK(Q)` or `FENCE-BUMP(Q)`.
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
    Coordination::Requests fence_ops;
    if (request.replace)
    {
        const VectorWithMemoryTracking<String> partitions(partition_set.begin(), partition_set.end());
        appendFenceBump(fence_ops, request.paths, request.basis, partitions, new_fence_versions);
        for (auto & op : fence_ops)
            add(std::move(op), OpKind::RangeFenceBump);
    }
    else
    {
        appendFenceCheck(fence_ops, zookeeper, request.paths, request.basis, {partition_set.begin(), partition_set.end()});
        for (auto & op : fence_ops)
            add(std::move(op), OpKind::RangeFenceCheck);
    }

    /// 6. `ADD-PART(u, blobsets)`.
    for (const auto & part : request.parts)
    {
        CatalogPartStateRecord state_record;
        state_record.blobsets = part.blobsets;
        add(zkutil::makeCreateRequest(request.paths.part(part.part_uuid), state_record.serialize(), zkutil::CreateMode::Persistent), OpKind::PartRecord);
        for (const auto & source : part.blobsets)
            add(zkutil::makeCreateRequest(CatalogPaths::blobsetRefPath(request.root, source, toString(part.part_uuid)), "", zkutil::CreateMode::Persistent),
                OpKind::PartReference);
    }

    /// 7. `GROUP(ATTACH {source}; u, ...)` or `GROUP(DROP_RANGE ...)`.
    CatalogLogHeader header;
    header.part_count = request.parts.size();
    header.commit_id = request.commit_id;
    header.issuer_node = request.owner_node;
    header.issuer_incarnation = request.owner_incarnation;
    header.basis = request.basis.position;
    header.wall_time_sec = static_cast<UInt64>(::time(nullptr));
    header.committing_blobset = blobset.id();
    if (request.replace)
    {
        header.type = CatalogLogGroupType::DropRange;
        /// Without the source: the header names only an operation of the same Keeper cluster.
        header.fence_versions = new_fence_versions;
    }
    else
    {
        header.type = CatalogLogGroupType::Attach;
        if (request.in_place_backup)
        {
            header.attach_source = CatalogAttachSource::Backup;
            header.attach_backup = request.in_place_backup->id;
        }
        else
        {
            header.attach_source = CatalogAttachSource::Copy;
            header.attach_table = request.copied_table;
        }
    }
    add(zkutil::makeCreateRequest(request.paths.logEntryPrefix(), header.serialize(), zkutil::CreateMode::PersistentSequential), OpKind::LogHeader);
    for (const auto & part : request.parts)
        add(zkutil::makeCreateRequest(request.paths.logEntryPrefix(), part.serialize(), zkutil::CreateMode::PersistentSequential), OpKind::LogPartNode);
}

AttachCommitResult AttachCommit::resultApplied(UInt64 position) const
{
    return AttachCommitResult{.position = position, .attempts = attempts, .unknown_outcomes = unknown_outcomes};
}

AttachCommitResult AttachCommit::resultFromApplier()
{
    /// Protocol section 3.6, step 4.
    const auto status = tailer.syncAndApplyToTip();
    const auto position = tailer.lookupRegisteredCommit(request.commit_id);
    if (!position)
        throw Exception(ErrorCodes::UNKNOWN_STATUS_OF_TRANSACTION,
            "Batch {} of the restore {} applied, but the catalog log applier did not find its group (applier status {})",
            batch, operation.id(), static_cast<int>(status));
    return resultApplied(*position);
}

AttachCommitResult AttachCommit::failDefinitively(int code, const String & message)
{
    /// `M-ABANDON-OWN` makes an unknown outcome definitive too: no copy of the commit applies after it.
    if (InsertCommit::abandonOwn(get_zookeeper, request.root, request.blobset, message, max_retries, log))
        throw Exception(code, "{}", message);

    LOG_INFO(log, "Blobset {} is `committed`: a lost copy of the commit of operation {} applied", request.blobset.id(), operation.id());
    if (auto result = resolveOutcome())
        return *result;
    throw Exception(ErrorCodes::LOGICAL_ERROR, "Blobset {} is `committed`, but operation {} did not record the commit", request.blobset.id(), operation.id());
}

bool AttachCommit::isCopy() const
{
    return operation.currentRecord().kind == OperationKind::Copy;
}

std::optional<AttachCommitResult> AttachCommit::resolveOutcome()
{
    if (!isCopy())
        return operation.resolveBatchGuard() ? std::make_optional(resultFromApplier()) : std::nullopt;

    const auto applied = operation.tryResolveCommitGuard();
    if (applied)
        return *applied ? std::make_optional(resultFromApplier()) : std::nullopt;

    /// As in `OperationCommit::resolveOutcome`: no copy of the commit applies any more, so the log decides.
    if (const auto status = tailer.syncAndApplyToTip(); status != CatalogTailerStatus::Running)
        throw Exception(ErrorCodes::UNKNOWN_STATUS_OF_TRANSACTION,
            "GC abandoned operation {}, and the outcome of its commit is unknown: the catalog of the target table is not applied "
            "(applier status {})", operation.id(), static_cast<int>(status));
    const auto position = tailer.lookupRegisteredCommit(request.commit_id);
    if (!position)
        operation.throwCommitAbandoned();
    operation.commitAppliedAndAbandoned();
    return resultApplied(*position);
}

AttachCommitResult AttachCommit::run()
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

AttachCommitResult AttachCommit::commit()
{
    bool outcome_unknown = false;
    for (size_t iteration = 0;; ++iteration)
    {
        if (iteration > max_retries)
            return failDefinitively(ErrorCodes::ABORTED, fmt::format(
                "The commit of batch {} of the restore {} did not succeed after {} attempts", batch, operation.id(), iteration));

        Coordination::Error code = Coordination::Error::ZOK;
        Coordination::Responses responses;
        std::optional<KeeperFeatureFlag> missing_feature;
        try
        {
            if (outcome_unknown)
            {
                /// Throws `SCMT_OPERATION_ABANDONED` if GC abandoned the operation; the blobset is then abandoned by its owner.
                if (auto result = resolveOutcome())
                    return *result;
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
                    /// The `multi` is sent, but Keeper applies it only later (K12): to the committer it is lost.
                    late_copy = ops;
                    throw Coordination::Exception(Coordination::Error::ZCONNECTIONLOSS, "Injected late copy of a commit of restored parts");
                };
                if (request.in_place_backup)
                    fiu_do_on(FailPoints::scmt_m_restore_attach_late, { lose(); });
                else
                    fiu_do_on(FailPoints::scmt_m_attach_copy_late, { lose(); });
            }
            if (!missing_feature)
                code = catalogTryMulti(write_id, *zookeeper, ops, responses);
        }
        catch (const Coordination::Exception & e)
        {
            if (!Coordination::isHardwareError(e.code))
                throw;
            LOG_INFO(log, "Unknown outcome of batch {} of the restore {}: {}", batch, operation.id(), e.message());
            outcome_unknown = true;
            ++unknown_outcomes;
            continue;
        }

        if (missing_feature)
            return failDefinitively(ErrorCodes::SUPPORT_IS_DISABLED, missingKeeperFeatureMessage(catalogWriteName(write_id), *missing_feature));

        if (code == Coordination::Error::ZOK)
        {
            if (isCopy())
                operation.commitApplied(dynamic_cast<const Coordination::SetResponse &>(*responses.front()).stat.version);
            else
                operation.batchApplied(dynamic_cast<const Coordination::SetResponse &>(*responses.front()).stat.version);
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
        const bool is_missing = code == Coordination::Error::ZNONODE;
        switch (op_kinds.at(failed))
        {
            case OpKind::OperationGuard:
                /// A lost copy applied, or GC abandoned the operation.
                if (code == Coordination::Error::ZBADVERSION || is_missing)
                {
                    outcome_unknown = true;
                    continue;
                }
                break;
            case OpKind::BackupCheck:
                if (code == Coordination::Error::ZBADVERSION || is_missing)
                    return failDefinitively(ErrorCodes::BACKUP_NOT_FOUND, fmt::format("The in-place backup {} was deleted during its restore", request.in_place_backup->id));
                break;
            case OpKind::CommitBlobset:
                /// The guard of the operation passed, so this commit did not apply before.
                if (code == Coordination::Error::ZBADVERSION || is_missing)
                    throw Exception(ErrorCodes::ABORTED, "Blobset {} was abandoned, batch {} of the restore {} was not applied", request.blobset.id(), batch, operation.id());
                break;
            case OpKind::RemoveAttempt:
                throw Exception(ErrorCodes::LOGICAL_ERROR, "The attempt node {} of a `writing` blobset is missing: {}", failed_path, code);
            case OpKind::LayoutCheck:
                if (code == Coordination::Error::ZBADVERSION)
                    return failDefinitively(ErrorCodes::ABORTED, fmt::format(
                        "A layout-changing ALTER of the table was committed after position {}, during the {}", position, isCopy() ? "copy" : "restore"));
                break;
            case OpKind::RangeFenceCheck:
            case OpKind::RangeFenceBump:
                /// `ZNODEEXISTS` is the failure on an absent fence: the first range drop created it.
                if (code == Coordination::Error::ZBADVERSION || code == Coordination::Error::ZNODEEXISTS)
                {
                    if (!isCopy())
                        return failDefinitively(ErrorCodes::ABORTED, fmt::format(
                            "A partition or the whole table was dropped or truncated after position {}, during the restore ({})", position, failed_path));
                    /// The parts of a copy do not depend on what was dropped: retry on a new basis (protocol section 9.4). Its
                    /// `LAYOUT-CHECK` keeps the version the parts were written with.
                    tailer.syncAndApplyToTip();
                    const auto basis = tailer.commitBasis();
                    if (!basis)
                        return failDefinitively(ErrorCodes::ABORTED, "The catalog of the target table is not applied");
                    if (basis->layout_version != request.basis.layout_version)
                        return failDefinitively(ErrorCodes::ABORTED, fmt::format(
                            "A layout-changing ALTER of the table was committed after position {}, during the copy", position));
                    request.basis = *basis;
                    ops.clear();
                    continue;
                }
                break;
            case OpKind::PartRecord:
                if (!is_missing)
                    throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot create the part record {}: {} (a collision of part UUIDs)", failed_path, code);
                break;
            case OpKind::PartReference:
                /// `b'` is committed by operation 3, and the active backup references the others.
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
