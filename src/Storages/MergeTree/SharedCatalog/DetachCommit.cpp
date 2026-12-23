#include <Storages/MergeTree/SharedCatalog/DetachCommit.h>

#include <Storages/MergeTree/SharedCatalog/CatalogKeeper.h>
#include <Storages/MergeTree/SharedCatalog/CatalogLogTailer.h>
#include <Storages/MergeTree/SharedCatalog/DropCommit.h>
#include <Storages/MergeTree/SharedCatalog/PatchCommit.h>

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
#include <limits>

namespace DB::FailPoints
{
    extern const char scmt_m_detach_late[];
    extern const char scmt_m_drop_detached_late[];
    extern const char scmt_m_attach_detached_late[];
    extern const char scmt_detach_after_basis[];
}

namespace DB::ErrorCodes
{
    extern const int ABORTED;
    extern const int LOGICAL_ERROR;
    extern const int SUPPORT_IS_DISABLED;
    extern const int TABLE_IS_READ_ONLY;
    extern const int UNKNOWN_STATUS_OF_TRANSACTION;
}

namespace DB::SharedCatalog
{

namespace
{

/// Every conflict is a commit of someone else that changed a part of the command, a fence, or the layout.
constexpr size_t MAX_NEW_BASES = 100;

/// The versions of `T/parts/{u}` (protocol section 4.2): 0 is `active`, 1 is `detached`.
constexpr int32_t ACTIVE_VERSION = 0;
constexpr int32_t DETACHED_VERSION = 1;

CatalogWriteId writeIdOf(DetachCommitRequest::Kind kind)
{
    switch (kind)
    {
        case DetachCommitRequest::Kind::Detach: return CatalogWriteId::MDetach;
        case DetachCommitRequest::Kind::DropDetached: return CatalogWriteId::MDropDetached;
        case DetachCommitRequest::Kind::AttachDetached: return CatalogWriteId::MAttachDetached;
    }
}

/// Validation of `M-DETACH` on the basis, as in `MergeTreeData::assertNoPatchesForParts`.
void checkNoUnappliedPatches(const CatalogState & state, const VectorWithMemoryTracking<CatalogPartRecord> & parts, const String & command)
{
    MapWithMemoryTracking<String, UInt64> min_versions;
    for (const auto & part : parts)
    {
        if (part.kind != CatalogPartKind::Regular)
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
                "Cannot execute command \"{}\": a patch part cannot be detached, because it could not be attached again. "
                "To apply the updates to the data, use `ALTER TABLE ... APPLY PATCHES`", command);
        auto [it, inserted] = min_versions.emplace(part.partition_id, part.data_version);
        if (!inserted)
            it->second = std::min(it->second, part.data_version);
    }

    MapWithMemoryTracking<String, size_t> unapplied;
    for (const auto & [_, patch] : state.activeParts())
    {
        if (patch.kind != CatalogPartKind::Patch)
            continue;
        const auto it = min_versions.find(basePartitionIdOf(patch));
        if (it != min_versions.end() && patch.data_version > it->second)
            ++unapplied[it->first];
    }
    if (!unapplied.empty())
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
            "Cannot execute command \"{}\" because there are {} unapplied patch parts for partition {}. "
            "Run `ALTER TABLE ... APPLY PATCHES` first",
            command, unapplied.begin()->second, unapplied.begin()->first);
}

}

DetachCommit::DetachCommit(DetachCommitRequest request_, ZooKeeperGetter get_zookeeper_, CatalogLogTailer & tailer_, size_t max_retries_)
    : request(std::move(request_))
    , paths(request.table_root)
    , get_zookeeper(std::move(get_zookeeper_))
    , tailer(tailer_)
    , max_retries(max_retries_)
    , write_id(writeIdOf(request.kind))
    , log(getLogger("SharedCatalogDetachCommit"))
{
    if (!request.select || request.max_parts == 0)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "A commit on detached parts needs a choice of parts and a batch size");
}

DetachCommit::~DetachCommit() = default;

void DetachCommit::add(Coordination::RequestPtr op, OpKind kind)
{
    ops.emplace_back(std::move(op));
    op_kinds.push_back(kind);
}

void DetachCommit::addAll(Coordination::Requests && requests, OpKind kind)
{
    for (auto & op : requests)
        add(std::move(op), kind);
}

void DetachCommit::buildOnTip(const ZooKeeperWithFaultInjection & zookeeper)
{
    const auto status = tailer.syncAndApplyToTip();
    if (status != CatalogTailerStatus::Running)
        throw Exception(ErrorCodes::TABLE_IS_READ_ONLY, "The catalog log of {} is not applied (status {})", paths.root, static_cast<int>(status));
    const auto state = tailer.stateSnapshot();
    if (!state.hasPosition() || state.metadata().empty())
        throw Exception(ErrorCodes::TABLE_IS_READ_ONLY, "The catalog of {} has no `CREATE_TABLE` group applied", paths.root);

    ops.clear();
    op_kinds.clear();
    parts.clear();
    new_parts.clear();
    remaining = 0;
    basis_position = *state.position();

    const bool detach = request.kind == DetachCommitRequest::Kind::Detach;
    SetWithMemoryTracking<UUID> seen;
    for (const auto & part_uuid : request.select(state))
    {
        const auto * record = detach ? state.findActivePart(part_uuid) : state.findDetachedPart(part_uuid);
        if (!record || !seen.insert(part_uuid).second)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "The part {} chosen for {} is not {} at position {}, or is chosen twice",
                part_uuid, catalogWriteName(write_id), detach ? "active" : "detached", basis_position);
        parts.push_back(*record);
    }
    if (parts.empty())
        return;

    /// Every part of the command is checked, not only those of this batch: a command that will be refused changes nothing.
    if (detach)
        checkNoUnappliedPatches(state, parts, request.command);
    if (request.kind == DetachCommitRequest::Kind::AttachDetached)
    {
        for (const auto & part : parts)
            if (part.layout_version < state.lastConversionLayout())
                throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
                    "Cannot attach the detached part {} ({}_{}_{}_{}): it was detached before an `ALTER` that converts the data of the "
                    "table, and an attached part is not converted (the layout version of the part is {}, that of the conversion is {}). "
                    "Insert its data again, or drop it with `DROP DETACHED PART`",
                    part.part_uuid, part.partition_id, part.min_block, part.max_block, part.level,
                    part.layout_version, state.lastConversionLayout());
    }

    if (parts.size() > request.max_parts)
    {
        remaining = parts.size() - request.max_parts;
        parts.erase(parts.begin() + request.max_parts, parts.end());
    }

    CatalogLogHeader header;
    header.commit_id = request.commit_id;
    header.issuer_node = request.issuer_node;
    header.issuer_incarnation = request.issuer_incarnation;
    header.basis = basis_position;
    header.wall_time_sec = static_cast<UInt64>(::time(nullptr));

    /// 1. The records of the parts; the first one is the guard. A record is set at most once and never created again.
    for (const auto & part : parts)
    {
        if (detach)
        {
            const CatalogPartStateRecord detached{.detached = true, .blobsets = part.blobsets};
            add(zkutil::makeSetRequest(paths.part(part.part_uuid), detached.serialize(), ACTIVE_VERSION), OpKind::SourceRecord);
        }
        else
        {
            add(zkutil::makeRemoveRequest(paths.part(part.part_uuid), DETACHED_VERSION), OpKind::SourceRecord);
        }
    }

    switch (request.kind)
    {
        case DetachCommitRequest::Kind::Detach:
            buildDetach(state, zookeeper, header);
            break;
        case DetachCommitRequest::Kind::DropDetached:
            header.type = CatalogLogGroupType::DropDetached;
            for (const auto & part : parts)
                header.part_uuids.push_back(part.part_uuid);
            break;
        case DetachCommitRequest::Kind::AttachDetached:
            buildAttach(state, header);
            break;
    }

    /// The group; nothing else of the `multi` creates anything under `T/log`.
    header.part_count = new_parts.size();
    add(zkutil::makeCreateRequest(paths.logEntryPrefix(), header.serialize(), zkutil::CreateMode::PersistentSequential), OpKind::LogEntry);
    for (const auto & part : new_parts)
        add(zkutil::makeCreateRequest(paths.logEntryPrefix(), part.serialize(), zkutil::CreateMode::PersistentSequential), OpKind::LogEntry);
}

void DetachCommit::buildDetach(const CatalogState & state, const ZooKeeperWithFaultInjection & zookeeper, CatalogLogHeader & header)
{
    header.type = CatalogLogGroupType::Detach;
    SetWithMemoryTracking<String> partition_set;
    for (const auto & part : parts)
    {
        header.part_uuids.push_back(part.part_uuid);
        partition_set.insert(part.partition_id);
    }
    const VectorWithMemoryTracking<String> partitions(partition_set.begin(), partition_set.end());
    const auto basis = state.commitBasis();

    /// 2. `FENCE-CHECK(Q)`. 3. `PATCH-FENCE-BUMP(Q)`.
    Coordination::Requests requests;
    appendFenceCheck(requests, zookeeper, paths, basis, partitions);
    addAll(std::move(requests), OpKind::FenceCheck);
    requests = {};
    appendPatchFenceBump(requests, paths, basis, partitions, header.fence_versions);
    addAll(std::move(requests), OpKind::PatchFenceBump);
}

void DetachCommit::buildAttach(const CatalogState & state, CatalogLogHeader & header)
{
    header.type = CatalogLogGroupType::Attach;
    header.attach_source = CatalogAttachSource::Detached;

    /// 2. `LAYOUT-CHECK`.
    add(zkutil::makeCheckRequest(paths.layoutVersion(), static_cast<int32_t>(state.layoutVersion())), OpKind::LayoutCheck);

    /// 3. `ADD-PART(u_i, B_i)`.
    for (const auto & part : parts)
    {
        header.detached_sources.push_back(part.part_uuid);

        CatalogPartRecord new_part = part;
        new_part.part_uuid = attached_uuids.try_emplace(part.part_uuid, UUIDHelpers::generateV4()).first->second;
        new_part.manifest_part_uuid = part.manifestPartUUID();
        /// The block range and the data version follow from the sequence number of the part node.
        new_part.has_explicit_range = false;
        new_part.min_block = 0;
        new_part.max_block = 0;
        new_part.data_version = 0;
        new_part.level = request.keep_level ? part.level : 0;

        CatalogPartStateRecord state_record;
        state_record.blobsets = part.blobsets;
        add(zkutil::makeCreateRequest(paths.part(new_part.part_uuid), state_record.serialize(), zkutil::CreateMode::Persistent), OpKind::PartRecord);
        for (const auto & blobset : part.blobsets)
            add(zkutil::makeCreateRequest(
                    CatalogPaths::blobsetRefPath(request.root, blobset, toString(new_part.part_uuid)), "", zkutil::CreateMode::Persistent),
                OpKind::PartReference);
        new_parts.push_back(std::move(new_part));
    }
}

bool DetachCommit::isGuardUnchanged(ZooKeeperWithFaultInjection & zookeeper) const
{
    const String guard_path = ops.front()->getPath();
    zookeeper.sync(guard_path);
    Coordination::Stat stat;
    return zookeeper.exists(guard_path, &stat)
        && stat.version == (request.kind == DetachCommitRequest::Kind::Detach ? ACTIVE_VERSION : DETACHED_VERSION);
}

std::optional<UInt64> DetachCommit::lookupInLog()
{
    /// The commit ID was registered before the first `multi` was sent, so the applier reports its header if it applied
    /// it since then; after `sync`, it has applied the log to its tip.
    const auto status = tailer.syncAndApplyToTip();
    if (auto position = tailer.lookupRegisteredCommit(request.commit_id))
        return position;
    if (status != CatalogTailerStatus::Running)
        throw Exception(ErrorCodes::UNKNOWN_STATUS_OF_TRANSACTION,
            "The outcome of {} {} is unknown: the catalog log of {} is not applied (status {}); it may have applied",
            catalogWriteName(write_id), request.commit_id, paths.root, static_cast<int>(status));
    return std::nullopt;
}

DetachCommitResult DetachCommit::resultApplied(std::optional<UInt64> position, bool by_log) const
{
    DetachCommitResult result;
    result.position = position;
    result.basis = basis_position;
    result.parts = parts;
    result.attached_parts = new_parts;
    /// The part nodes are the last entries of the group.
    if (position)
        for (size_t i = 0; i < result.attached_parts.size(); ++i)
        {
            auto & part = result.attached_parts[i];
            part.deriveFromSequence(*position - result.attached_parts.size() + 1 + i, part.level);
        }
    result.remaining = remaining;
    result.attempts = attempts;
    result.unknown_outcomes = unknown_outcomes;
    result.new_bases = new_bases;
    result.resolved_by_log = by_log;
    return result;
}

void DetachCommit::loseIfRequested()
{
    /// The `multi` is sent, but Keeper applies it only later (K12): to the committer it is lost.
    const auto lose = [&]
    {
        late_copy = ops;
        throw Coordination::Exception(Coordination::Error::ZCONNECTIONLOSS, "Injected late copy of a commit on detached parts");
    };
    switch (request.kind)
    {
        case DetachCommitRequest::Kind::Detach:
            fiu_do_on(FailPoints::scmt_m_detach_late, { lose(); });
            break;
        case DetachCommitRequest::Kind::DropDetached:
            fiu_do_on(FailPoints::scmt_m_drop_detached_late, { lose(); });
            break;
        case DetachCommitRequest::Kind::AttachDetached:
            fiu_do_on(FailPoints::scmt_m_attach_detached_late, { lose(); });
            break;
    }
}

DetachCommitResult DetachCommit::run()
{
    tailer.registerCommitId(request.commit_id);
    SCOPE_EXIT_SAFE(tailer.unregisterCommitId(request.commit_id));

    /// Set after an unknown outcome until the guard is read (protocol section 3.6, step 1).
    bool outcome_unknown = false;
    /// Set once any outcome was unknown: a later conflict is checked against the log before it is taken as a conflict.
    bool lost_copy_possible = false;
    /// The next iteration asks the log whether a lost copy applied (step 4), before anything else.
    bool check_log = false;
    /// The next iteration chooses the parts and builds the `multi` on a new basis before sending it.
    bool need_new_basis = true;

    size_t keeper_errors = 0;
    std::optional<DetachCommitResult> result;
    while (!result)
    {
        if (keeper_errors > max_retries || new_bases > MAX_NEW_BASES)
            throw Exception(outcome_unknown || check_log ? ErrorCodes::UNKNOWN_STATUS_OF_TRANSACTION : ErrorCodes::ABORTED,
                "{} {} on {} did not complete after {} Keeper errors and {} conflicts with other commits{}",
                catalogWriteName(write_id), request.commit_id, paths.root, keeper_errors, new_bases,
                outcome_unknown || check_log ? "; its outcome is unknown and it may still apply" : "");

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
                    /// Step 2: not applied, but it still can be; issue the identical `multi` again.
                    LOG_INFO(log, "{} {} did not apply yet, re-issuing it", catalogWriteName(write_id), request.commit_id);
                }
                else
                {
                    /// Step 4: the lost copy can no longer apply; the log decides whether it did. Otherwise another commit
                    /// changed the state of the part.
                    check_log = true;
                    need_new_basis = true;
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

            if (need_new_basis)
            {
                buildOnTip(*zookeeper);
                need_new_basis = false;
                if (ops.empty())
                {
                    result = resultApplied(std::nullopt, /*by_log=*/ false);
                    break;
                }
                /// The basis is taken; another node may commit before the `multi` is sent (a lagging committer).
                FailPointInjection::pauseFailPoint(FailPoints::scmt_detach_after_basis);
            }

            ++attempts;
            sent = true;
            if (!lost_copy_possible)
                loseIfRequested();
            code = catalogTryMulti(write_id, *zookeeper, ops, responses);
        }
        catch (const Coordination::Exception & e)
        {
            if (!Coordination::isHardwareError(e.code))
                throw;
            ++keeper_errors;
            if (sent)
            {
                LOG_INFO(log, "Unknown outcome of {} {}: {}", catalogWriteName(write_id), request.commit_id, e.message());
                outcome_unknown = true;
                lost_copy_possible = true;
                ++unknown_outcomes;
            }
            else
            {
                /// A read failed: the step is repeated with the flags it left.
                LOG_INFO(log, "Keeper error before {} {}: {}", catalogWriteName(write_id), request.commit_id, e.message());
            }
            continue;
        }

        if (code == Coordination::Error::ZOK)
        {
            /// The group ends at its last node (`path_created` of the last operation).
            const auto & created = dynamic_cast<const Coordination::CreateResponse &>(*responses.back()).path_created;
            const String prefix = paths.log() + "/";
            if (!created.starts_with(prefix))
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Keeper created the log entry {} outside of {}", created, paths.log());
            result = resultApplied(CatalogPaths::parseLogEntrySequence(std::string_view(created).substr(prefix.size())), /*by_log=*/ false);
            break;
        }

        const size_t failed = zkutil::getFailedOpIndex(code, responses);
        const String failed_path = ops.at(failed)->getPath();
        const bool is_missing = code == Coordination::Error::ZNONODE;
        const bool is_bad_version = code == Coordination::Error::ZBADVERSION;
        const bool is_existing = code == Coordination::Error::ZNODEEXISTS;
        bool conflict = false;
        switch (op_kinds.at(failed))
        {
            case OpKind::SourceRecord:
                /// The part was merged, dropped, detached, attached, or collected after a range drop.
                conflict = is_missing || is_bad_version;
                break;
            case OpKind::FenceCheck:
            case OpKind::PatchFenceBump:
                /// A range drop, or a lightweight update, after the basis. `ZNODEEXISTS`: the first one of the partition.
                conflict = is_existing || is_bad_version;
                break;
            case OpKind::LayoutCheck:
                /// A layout-changing `ALTER` after the basis: the parts are checked against it on a new basis.
                conflict = is_bad_version;
                break;
            case OpKind::PartRecord:
                if (is_existing)
                    throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot create the part record {}: {} (a collision of part UUIDs)", failed_path, code);
                break;
            case OpKind::PartReference:
                /// `R3` holds through operation 1, which removes a record that lists the blobset.
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Protocol violation: cannot create the reference {}: {}", failed_path, code);
            case OpKind::LogEntry:
                break;
        }
        if (!conflict)
        {
            /// `ZNONODE` on a node the table always has: the table is being purged (protocol section 3.5).
            if (is_missing)
                throw Exception(ErrorCodes::ABORTED, "{} does not exist: the table is being purged", failed_path);
            throw zkutil::KeeperException::fromPath(code, failed_path);
        }

        /// After an unknown outcome, the conflict may be our own lost copy: the failing operation is in it too, so it can no
        /// longer apply, and the log decides whether it did (protocol section 3.6, steps 2 and 4).
        check_log = lost_copy_possible;
        need_new_basis = true;
        ++new_bases;
        LOG_INFO(log, "{} {} conflicts with a commit after its basis {} on {} ({}), retrying on a new basis",
            catalogWriteName(write_id), request.commit_id, basis_position, failed_path, code);
    }

    if (late_copy)
        sendLateCopy(write_id, *get_zookeeper(), *late_copy, request.commit_id, log);
    return *result;
}

}
