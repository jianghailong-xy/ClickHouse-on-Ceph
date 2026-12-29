#include <Storages/MergeTree/SharedCatalog/InsertCommit.h>

#include <Storages/MergeTree/SharedCatalog/CatalogKeeper.h>
#include <Storages/MergeTree/SharedCatalog/CatalogLogTailer.h>
#include <Storages/MergeTree/SharedCatalog/CatalogState.h>

#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/logger_useful.h>
#include <Common/scope_guard_safe.h>
#include <Core/UUID.h>
#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <Storages/InsertMetadataOutdatedException.h>

#include <algorithm>
#include <ctime>

namespace DB::FailPoints
{
    extern const char scmt_insert_commit_before_multi[];
    extern const char scmt_insert_commit_lose_response[];
    extern const char scmt_insert_commit_before_resolve[];
    extern const char scmt_insert_dedup_conflict[];
}

namespace DB::ErrorCodes
{
    extern const int ABORTED;
    extern const int LOGICAL_ERROR;
    extern const int SUPPORT_IS_DISABLED;
    extern const int TABLE_SIZE_LIMIT_EXCEEDED;
    extern const int UNKNOWN_FORMAT_VERSION;
    extern const int UNKNOWN_STATUS_OF_INSERT;
}

namespace DB::SharedCatalog
{

namespace
{

String serializeDedupNode(const UUID & blobset, const UUID & part)
{
    WriteBufferFromOwnString out;
    writeChar(static_cast<char>(CATALOG_FORMAT_VERSION), out);
    writeBinaryLittleEndian(UUIDHelpers::getHighBytes(blobset), out);
    writeBinaryLittleEndian(UUIDHelpers::getLowBytes(blobset), out);
    writeBinaryLittleEndian(UUIDHelpers::getHighBytes(part), out);
    writeBinaryLittleEndian(UUIDHelpers::getLowBytes(part), out);
    return out.str();
}

/// The blobset of a node written by `serializeDedupNode`.
UUID parseBlobsetOfDedupNode(const String & data)
{
    ReadBufferFromString in(data);
    char version = 0;
    readChar(version, in);
    if (static_cast<UInt8>(version) != CATALOG_FORMAT_VERSION)
        throw Exception(ErrorCodes::UNKNOWN_FORMAT_VERSION, "Unsupported format version {} of a deduplication node", static_cast<UInt32>(static_cast<UInt8>(version)));
    UInt64 high = 0;
    UInt64 low = 0;
    readBinaryLittleEndian(high, in);
    readBinaryLittleEndian(low, in);
    UUID blobset;
    UUIDHelpers::getHighBytes(blobset) = high;
    UUIDHelpers::getLowBytes(blobset) = low;
    return blobset;
}

UInt64 sequenceOfCreated(const CatalogTablePaths & paths, const Coordination::Response & response)
{
    const auto & created = dynamic_cast<const Coordination::CreateResponse &>(response).path_created;
    const String prefix = paths.log() + "/";
    if (!created.starts_with(prefix))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Keeper created the log entry {} outside of {}", created, paths.log());
    return CatalogPaths::parseLogEntrySequence(std::string_view(created).substr(prefix.size()));
}

}

InsertCommit::InsertCommit(
    InsertCommitRequest request_, ZooKeeperGetter get_zookeeper_, CatalogLogTailer & tailer_, size_t max_retries_, SizeLimitCheck check_size_limits_,
    PartRewriter rewrite_part_)
    : request(std::move(request_))
    , get_zookeeper(std::move(get_zookeeper_))
    , tailer(tailer_)
    , max_retries(max_retries_)
    , check_size_limits(std::move(check_size_limits_))
    , rewrite_part(std::move(rewrite_part_))
    , log(getLogger("SharedCatalogInsertCommit"))
{
    for (const auto & part : request.parts)
        if (part.record.has_explicit_range)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "A part of an insert gets its block number from its part node, not an explicit range");
    remaining.reserve(request.parts.size());
    versions.resize(request.parts.size());
    for (size_t i = 0; i < request.parts.size(); ++i)
    {
        remaining.push_back(i);
        versions[i].push_back(request.parts[i].record.part_uuid);
    }
    dropped.resize(request.parts.size());
}

InsertCommit::~InsertCommit() = default;

void InsertCommit::buildOps()
{
    ops.clear();
    op_kinds.clear();
    const auto & blobset = request.blobset;
    const auto add = [&](Coordination::RequestPtr op, OpKind kind, size_t part = 0)
    {
        ops.emplace_back(std::move(op));
        op_kinds.push_back({kind, part});
    };

    /// 1. `COMMIT-BLOBSET(b)`, the one-shot guard (protocol sections 3.4, 3.6).
    add(zkutil::makeSetRequest(CatalogPaths::blobsetPath(request.root, blobset.id()), blobset.recordWithState(BlobsetState::Committed), 0), OpKind::CommitBlobset);
    add(zkutil::makeRemoveRequest(CatalogPaths::nodeAttemptPath(request.root, request.owner_node, blobset.id()), -1), OpKind::RemoveAttempt);

    /// 2. Deduplication: the partition's node if absent, then one node per hash.
    SetWithMemoryTracking<String> dedup_partitions;
    for (size_t index : remaining)
    {
        const auto & part = request.parts[index];
        if (part.dedup_hashes.empty())
            continue;
        if (dedup_partitions.insert(part.record.partition_id).second)
            add(zkutil::makeCreateRequest(request.paths.dedupPartition(part.record.partition_id), "", zkutil::CreateMode::Persistent, /*ignore_if_exists=*/ true),
                OpKind::DedupPartition, index);
        for (const auto & hash : part.dedup_hashes)
            add(zkutil::makeCreateRequest(request.paths.dedupEntry(part.record.partition_id, hash), serializeDedupNode(blobset.id(), part.record.part_uuid), zkutil::CreateMode::Persistent),
                OpKind::DedupHash, index);
    }

    /// 3. `LAYOUT-CHECK`.
    add(zkutil::makeCheckRequest(request.paths.layoutVersion(), static_cast<int32_t>(request.layout_version)), OpKind::LayoutCheck);

    /// 4. `ADD-PART(u, {b})` for every part.
    CatalogPartStateRecord state_record;
    state_record.blobsets.push_back(blobset.id());
    const String state_data = state_record.serialize();
    for (size_t index : remaining)
    {
        const auto & uuid = request.parts[index].record.part_uuid;
        add(zkutil::makeCreateRequest(request.paths.part(uuid), state_data, zkutil::CreateMode::Persistent), OpKind::PartRecord, index);
        add(zkutil::makeCreateRequest(CatalogPaths::blobsetRefPath(request.root, blobset.id(), toString(uuid)), "", zkutil::CreateMode::Persistent),
            OpKind::PartReference, index);
    }

    /// 5. `GROUP(ADD_PARTS {blobset: b}; u_1, ..., u_k)`: nothing else of the `multi` creates anything under `T/log`.
    CatalogLogHeader header;
    header.type = CatalogLogGroupType::AddParts;
    header.part_count = remaining.size();
    header.commit_id = request.commit_id;
    header.issuer_node = request.owner_node;
    header.issuer_incarnation = request.owner_incarnation;
    header.basis = request.basis_position;
    header.wall_time_sec = static_cast<UInt64>(::time(nullptr));
    header.committing_blobset = blobset.id();
    add(zkutil::makeCreateRequest(request.paths.logEntryPrefix(), header.serialize(), zkutil::CreateMode::PersistentSequential), OpKind::LogHeader);
    for (size_t index : remaining)
        add(zkutil::makeCreateRequest(request.paths.logEntryPrefix(), request.parts[index].record.serialize(), zkutil::CreateMode::PersistentSequential),
            OpKind::LogPartNode, index);
}

InsertCommitResult InsertCommit::makeResult() const
{
    InsertCommitResult result;
    result.parts.resize(request.parts.size());
    for (size_t i = 0; i < dropped.size(); ++i)
        if (dropped[i])
            result.parts[i].outcome = *dropped[i];
    result.duplicated_blobsets.assign(duplicated_blobsets.begin(), duplicated_blobsets.end());
    result.attempts = attempts;
    result.unknown_outcomes = unknown_outcomes;
    return result;
}

InsertCommitResult InsertCommit::resultFromResponses(const Coordination::Responses & responses) const
{
    InsertCommitResult result = makeResult();
    UInt64 end = 0;
    for (size_t i = 0; i < op_kinds.size(); ++i)
    {
        if (op_kinds[i].kind == OpKind::LogHeader)
        {
            end = std::max(end, sequenceOfCreated(request.paths, *responses[i]));
        }
        else if (op_kinds[i].kind == OpKind::LogPartNode)
        {
            /// The block number is `2 · seq` of the part's own node, from `path_created` (design section 5.4).
            const UInt64 sequence = sequenceOfCreated(request.paths, *responses[i]);
            const size_t part = op_kinds[i].part;
            result.parts[part] = {InsertCommitPartOutcome::Committed, 2 * sequence, versions[part].size() - 1};
            end = std::max(end, sequence);
        }
    }
    result.position = end;
    return result;
}

InsertCommitResult InsertCommit::resultFromApplier()
{
    /// Section 3.6, step 4: after a `sync`, the applier applies the log to its tip, and it reports the header with the
    /// registered `commit_id` if the group was applied since the registration.
    const auto status = tailer.syncAndApplyToTip();
    const auto applied_commit = tailer.findRegisteredCommit(request.commit_id, ErrorCodes::UNKNOWN_STATUS_OF_INSERT);
    if (!applied_commit)
        throw Exception(ErrorCodes::UNKNOWN_STATUS_OF_INSERT,
            "The commit {} of blobset {} applied, but the catalog log applier did not find its group (applier status {}): "
            "the outcome of the insert is unknown",
            request.commit_id, request.blobset.id(), static_cast<int>(status));

    InsertCommitResult result = makeResult();
    result.position = applied_commit->position;

    /// The applied group is the copy of the `multi` that applied; its parts and block numbers were captured by the applier
    /// when the group was applied (with the same block numbers as `path_created` would have given), before any later merge,
    /// drop or `DETACH` could remove them from the active set.
    /// That copy can hold parts that were dropped or rewritten since: its outcome was unknown, a later copy found a duplicate, and
    /// then the hashes were removed (by the window cleanup or a range drop) before the first copy arrived.
    for (size_t i = 0; i < request.parts.size(); ++i)
    {
        bool is_committed = false;
        for (size_t version = 0; version < versions[i].size() && !is_committed; ++version)
        {
            const auto it = applied_commit->added_parts.find(versions[i][version]);
            if (it == applied_commit->added_parts.end())
                continue;
            result.parts[i] = {InsertCommitPartOutcome::Committed, it->second, version};
            is_committed = true;
        }
        if (!is_committed && !dropped[i])
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "Part {} of the applied commit {} was neither committed in the group at position {} nor deduplicated",
                request.parts[i].record.part_uuid, request.commit_id, applied_commit->position);
    }
    return result;
}

InsertCommit::GuardState InsertCommit::readGuard(ZooKeeperWithFaultInjection & zookeeper) const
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

InsertCommit::Duplicates InsertCommit::readDuplicates(ZooKeeperWithFaultInjection & zookeeper) const
{
    /// Protocol section 7.1, operation 2: call `sync`, read which of the commit's hashes exist.
    zookeeper.sync(request.paths.dedup());
    Duplicates duplicates;
    duplicates.hashes.resize(remaining.size());
    /// A flush of asynchronous inserts can have thousands of hashes. `callback(i, data)` is called for every node that exists.
    const auto read_existing = [&](const std::vector<std::string> & node_paths, const auto & callback)
    {
        constexpr size_t batch_size = 1000;
        for (size_t begin = 0; begin < node_paths.size(); begin += batch_size)
        {
            const std::vector<std::string> batch(node_paths.begin() + begin, node_paths.begin() + std::min(node_paths.size(), begin + batch_size));
            auto responses = zookeeper.tryGet(batch);
            for (size_t i = 0; i < batch.size(); ++i)
            {
                if (responses[i].error == Coordination::Error::ZOK)
                    callback(begin + i, responses[i].data);
                else if (responses[i].error != Coordination::Error::ZNONODE)
                    throw zkutil::KeeperException::fromPath(responses[i].error, batch[i]);
            }
        }
    };

    struct Hash
    {
        size_t remaining_index;
        const String & hash;
    };
    VectorWithMemoryTracking<Hash> hashes;
    std::vector<std::string> hash_paths;
    for (size_t i = 0; i < remaining.size(); ++i)
    {
        const auto & part = request.parts[remaining[i]];
        for (const auto & hash : part.dedup_hashes)
        {
            hashes.push_back({i, hash});
            hash_paths.push_back(request.paths.dedupEntry(part.record.partition_id, hash));
        }
    }
    SetWithMemoryTracking<UUID> originals;
    read_existing(hash_paths, [&](size_t i, const String & data)
    {
        duplicates.hashes[hashes[i].remaining_index].push_back(hashes[i].hash);
        originals.insert(parseBlobsetOfDedupNode(data));
    });

    /// The parts of a blobset that is `deleting` or gone were merged, and GC removed them in a later round than the one in which
    /// they were committed: a restore of Keeper to a point before their commit fails the regression checks (protocol section 8.11).
    const VectorWithMemoryTracking<UUID> original_ids(originals.begin(), originals.end());
    std::vector<std::string> original_paths;
    for (const auto & original : original_ids)
        original_paths.push_back(CatalogPaths::blobsetPath(request.root, original));
    read_existing(original_paths, [&](size_t i, const String & data)
    {
        if (Blobset::parseState(data) == BlobsetState::Committed)
            duplicates.blobsets.insert(original_ids[i]);
    });
    return duplicates;
}

bool InsertCommit::removeDuplicates(const Duplicates & duplicates)
{
    /// Drop every part whose hashes all exist, and rewrite the parts of which some exist. The rest is retried with the same blobset,
    /// which is still `writing`.
    bool found = false;
    VectorWithMemoryTracking<size_t> rest;
    for (size_t i = 0; i < remaining.size(); ++i)
    {
        const size_t index = remaining[i];
        auto & part = request.parts[index];
        const auto & existing = duplicates.hashes[i];
        if (existing.empty())
        {
            rest.push_back(index);
            continue;
        }
        found = true;
        if (existing.size() == part.dedup_hashes.size())
        {
            LOG_INFO(log, "Part {} of partition {} is a duplicate, dropping it from the commit {}", part.record.part_uuid, part.record.partition_id, request.commit_id);
            dropped[index] = InsertCommitPartOutcome::Deduplicated;
            continue;
        }
        if (!rewrite_part)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Part {} has {} of {} deduplication hashes in the catalog, but it cannot be rewritten",
                part.record.part_uuid, existing.size(), part.dedup_hashes.size());

        auto rewritten = rewrite_part(index, existing);
        if (!rewritten)
        {
            LOG_INFO(log, "Part {} of partition {} is empty without {} duplicated sub-inserts, dropping it from the commit {}",
                part.record.part_uuid, part.record.partition_id, existing.size(), request.commit_id);
            dropped[index] = InsertCommitPartOutcome::Empty;
            continue;
        }
        if (rewritten->dedup_hashes.size() >= part.dedup_hashes.size() || rewritten->record.partition_id != part.record.partition_id
            || rewritten->record.has_explicit_range)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Part {} was rewritten without {} of {} sub-inserts to part {} of partition {} with {} sub-inserts",
                part.record.part_uuid, existing.size(), part.dedup_hashes.size(), rewritten->record.part_uuid, rewritten->record.partition_id,
                rewritten->dedup_hashes.size());
        LOG_INFO(log, "Part {} of partition {} has {} duplicated sub-inserts of {}, the commit {} continues with part {}",
            part.record.part_uuid, part.record.partition_id, existing.size(), part.dedup_hashes.size(), request.commit_id, rewritten->record.part_uuid);
        part = std::move(*rewritten);
        versions[index].push_back(part.record.part_uuid);
        rest.push_back(index);
    }
    duplicated_blobsets.insert(duplicates.blobsets.begin(), duplicates.blobsets.end());
    remaining = std::move(rest);
    return found;
}

InsertCommitResult InsertCommit::finishWithoutCommit()
{
    if (!abandonOwn(get_zookeeper, request.root, request.blobset, "deduplicated", max_retries, log))
        return resultFromApplier();
    return makeResult();
}

bool InsertCommit::abandonOwn(
    const ZooKeeperGetter & get_zookeeper,
    const String & root,
    const Blobset & blobset,
    const String & reason,
    size_t max_retries,
    LoggerPtr log,
    int unknown_status_error_code)
{
    const String path = CatalogPaths::blobsetPath(root, blobset.id());
    Coordination::Requests abandon_ops;
    abandon_ops.emplace_back(zkutil::makeSetRequest(path, blobset.recordWithState(BlobsetState::Abandoned, reason), 0));
    abandon_ops.emplace_back(zkutil::makeRemoveRequest(CatalogPaths::blobsetRefsPath(root, blobset.id()), -1));

    for (size_t attempt = 0;; ++attempt)
    {
        try
        {
            auto zookeeper = get_zookeeper();
            Coordination::Responses responses;
            const auto code = catalogTryMulti(CatalogWriteId::MAbandonOwn, *zookeeper, abandon_ops, responses);
            if (code == Coordination::Error::ZOK)
            {
                LOG_INFO(log, "Abandoned blobset {}: {}", blobset.id(), reason);
                return true;
            }
            if (code == Coordination::Error::ZNOTEMPTY)
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Blobset {} is `writing` but its `refs` container is not empty", blobset.id());
            if (code != Coordination::Error::ZBADVERSION && code != Coordination::Error::ZNONODE)
                throw zkutil::KeeperException::fromPath(code, path);

            /// `ZBADVERSION` on the guard: the commit applied, or GC abandoned the blobset already (section 8.3).
            zookeeper->sync(path);
            String data;
            Coordination::Stat stat;
            if (!zookeeper->tryGet(path, data, &stat))
                return true; /// GC abandoned it and removed it.
            const auto state = Blobset::parseState(data);
            if (state == BlobsetState::Abandoned)
                return true;
            if (state == BlobsetState::Committed || state == BlobsetState::Deleting)
                return false;
            /// Still `writing` at version 0: the failure was on `refs`; retry.
        }
        catch (const Coordination::Exception & e)
        {
            if (!Coordination::isHardwareError(e.code) || attempt >= max_retries)
                throw;
            /// Unknown outcome: the re-issue is resolved by the same reading of the guard (section 3.7).
            LOG_INFO(log, "Unknown outcome of abandoning blobset {}: {}", blobset.id(), e.message());
        }
        if (attempt >= max_retries)
            throw Exception(
                unknown_status_error_code ? unknown_status_error_code : ErrorCodes::UNKNOWN_STATUS_OF_INSERT,
                "Cannot abandon blobset {} after {} attempts", blobset.id(), attempt + 1);
    }
}

std::optional<InsertCommitResult> InsertCommit::abandonOrFindApplied(const String & message)
{
    if (abandonOwn(get_zookeeper, request.root, request.blobset, message, max_retries, log))
        return std::nullopt;

    /// A lost copy of the commit applied before the abandonment: the commit succeeded after all.
    LOG_INFO(log, "Blobset {} is `committed`: a lost copy of the commit {} applied", request.blobset.id(), request.commit_id);
    return resultFromApplier();
}

InsertCommitResult InsertCommit::failDefinitively(int code, const String & message)
{
    if (auto applied = abandonOrFindApplied(message))
        return std::move(*applied);
    throw Exception(code, "{}", message);
}

std::optional<String> InsertCommit::findExceededSizeLimit()
{
    if (!check_size_limits)
        return std::nullopt;
    auto reason = check_size_limits(remaining);
    if (!reason || std::ranges::all_of(remaining, [this](size_t index) { return request.parts[index].dedup_hashes.empty(); }))
        return reason;

    std::optional<Duplicates> duplicates;
    for (size_t attempt = 0; !duplicates; ++attempt)
    {
        try
        {
            duplicates = readDuplicates(*get_zookeeper());
        }
        catch (const Coordination::Exception & e)
        {
            /// Only reads: read the hashes again.
            if (!Coordination::isHardwareError(e.code) || attempt >= max_retries)
                throw;
            LOG_INFO(log, "Cannot read the deduplication hashes of the commit {}: {}", request.commit_id, e.message());
        }
    }
    if (!removeDuplicates(*duplicates))
        return reason;
    if (remaining.empty())
        return std::nullopt;
    return check_size_limits(remaining);
}

InsertCommitResult InsertCommit::run()
{
    tailer.registerCommitId(request.commit_id);
    SCOPE_EXIT_SAFE(tailer.unregisterCommitId(request.commit_id));

    if (const auto reason = findExceededSizeLimit())
        return failDefinitively(ErrorCodes::TABLE_SIZE_LIMIT_EXCEEDED, *reason);
    if (remaining.empty() && !request.parts.empty())
        return finishWithoutCommit();

    buildOps();
    /// Set after an unknown outcome until the guard is read (protocol section 3.6, step 1).
    bool outcome_unknown = false;
    /// An attempt that found duplicates is not a failure: the next one commits less. They end when nothing remains.
    size_t max_attempts = max_retries;

    for (size_t iteration = 0;; ++iteration)
    {
        if (iteration > max_attempts)
        {
            /// `M-ABANDON-OWN` makes an unknown outcome definitive (protocol section 8.3): if it finds the blobset
            /// `committed`, a lost copy applied, and the applier still knows the registered `commit_id`. If the
            /// abandonment cannot be completed either, it raises `UNKNOWN_STATUS_OF_INSERT`.
            return failDefinitively(ErrorCodes::ABORTED, fmt::format(
                "The commit {} of blobset {} did not succeed after {} attempts{}; retry the INSERT", request.commit_id, request.blobset.id(),
                iteration, outcome_unknown ? " (the last outcome was unknown, the abandonment made it definitive)" : ""));
        }

        Coordination::Error code = Coordination::Error::ZOK;
        Coordination::Responses responses;
        std::optional<KeeperFeatureFlag> missing_feature;
        try
        {
            if (outcome_unknown)
                FailPointInjection::pauseFailPoint(FailPoints::scmt_insert_commit_before_resolve);
            auto zookeeper = get_zookeeper();
            if (outcome_unknown)
            {
                switch (readGuard(*zookeeper))
                {
                    case GuardState::Unchanged:
                        /// Step 2: not applied, but it still can be; issue the identical `multi` again.
                        LOG_INFO(log, "The commit {} of blobset {} did not apply yet, re-issuing it", request.commit_id, request.blobset.id());
                        break;
                    case GuardState::Applied:
                        /// Step 3: `committed` or `deleting` means applied.
                        return resultFromApplier();
                    case GuardState::Abandoned:
                        /// Step 3: `abandoned` means not applied, definitively (GC abandoned the attempt).
                        throw Exception(ErrorCodes::ABORTED,
                            "Blobset {} was abandoned, the insert was not applied; retry the INSERT", request.blobset.id());
                    case GuardState::Missing:
                        /// Step 4: the blobset is gone; the log decides.
                        if (tailer.syncAndApplyToTip() == CatalogTailerStatus::Running
                            && !tailer.lookupRegisteredCommit(request.commit_id, ErrorCodes::UNKNOWN_STATUS_OF_INSERT))
                            throw Exception(ErrorCodes::ABORTED,
                                "Blobset {} was abandoned and removed, the insert was not applied; retry the INSERT", request.blobset.id());
                        return resultFromApplier();
                }
                outcome_unknown = false;
            }

            ++attempts;
            fiu_do_on(FailPoints::scmt_insert_dedup_conflict,
            {
                /// Pre-create a conflicting dedup node so `M-INSERT` hits `ZNODEEXISTS` on op 2 (P0.8 section 3.1).
                for (size_t index : remaining)
                {
                    const auto & part = request.parts[index];
                    if (!part.dedup_hashes.empty())
                    {
                        auto raw = zookeeper->getKeeper();
                        if (raw)
                        {
                            raw->createIfNotExists(request.paths.dedupPartition(part.record.partition_id), "");
                            raw->tryCreate(
                                request.paths.dedupEntry(part.record.partition_id, part.dedup_hashes.front()),
                                serializeDedupNode(UUIDHelpers::generateV4(), UUIDHelpers::generateV4()),
                                zkutil::CreateMode::Persistent);
                        }
                        break;
                    }
                }
            });
            fiu_do_on(FailPoints::scmt_insert_commit_before_multi, { throw Coordination::Exception(Coordination::Error::ZCONNECTIONLOSS); });
            missing_feature = findMissingKeeperFeature(*zookeeper, ops);
            if (!missing_feature)
                code = catalogTryMulti(CatalogWriteId::MInsert, *zookeeper, ops, responses);
            fiu_do_on(FailPoints::scmt_insert_commit_lose_response,
            {
                /// The `multi` applied, but its response is lost (K12).
                if (!missing_feature && code == Coordination::Error::ZOK)
                    throw Coordination::Exception(Coordination::Error::ZCONNECTIONLOSS);
            });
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

        /// This attempt was not sent and no retry can succeed, but a lost copy of an earlier attempt, sent in a session
        /// with a Keeper that has the feature, may have applied: the abandonment decides.
        if (missing_feature)
            return failDefinitively(ErrorCodes::SUPPORT_IS_DISABLED,
                missingKeeperFeatureMessage(catalogWriteName(CatalogWriteId::MInsert), *missing_feature));

        if (code == Coordination::Error::ZOK)
            return resultFromResponses(responses);

        const size_t failed = zkutil::getFailedOpIndex(code, responses);
        const auto & op = op_kinds.at(failed);
        const String failed_path = ops[failed]->getPath();
        switch (op.kind)
        {
            case OpKind::CommitBlobset:
                /// `ZBADVERSION`: a retry after an unknown outcome whose lost copy applied, or GC abandoned the attempt;
                /// `ZNONODE`: GC removed the abandoned blobset. Both are decided by reading the guard (section 3.6).
                if (code == Coordination::Error::ZBADVERSION || code == Coordination::Error::ZNONODE)
                {
                    outcome_unknown = true;
                    continue;
                }
                break;
            case OpKind::RemoveAttempt:
                /// The attempt node exists while the blobset is `writing`, and the guard passed.
                throw Exception(ErrorCodes::LOGICAL_ERROR, "The attempt node {} of a `writing` blobset is missing: {}", failed_path, code);
            case OpKind::DedupHash:
                if (code == Coordination::Error::ZNODEEXISTS)
                {
                    Duplicates duplicates;
                    try
                    {
                        duplicates = readDuplicates(*get_zookeeper());
                    }
                    catch (const Coordination::Exception & e)
                    {
                        /// The `multi` failed, so it did not apply; read the hashes again on the next attempt.
                        if (!Coordination::isHardwareError(e.code))
                            throw;
                        continue;
                    }
                    if (!removeDuplicates(duplicates))
                    {
                        /// The node that failed was removed meanwhile by the dedup cleanup: retry unchanged.
                        LOG_INFO(log, "No duplicate found after a conflict of the commit {}, retrying", request.commit_id);
                        continue;
                    }
                    ++max_attempts;
                    /// The owner abandons the attempt's blobset and reports the block as deduplicated.
                    if (remaining.empty())
                        return finishWithoutCommit();
                    buildOps();
                    continue;
                }
                [[fallthrough]];
            case OpKind::DedupPartition:
                if (code == Coordination::Error::ZNONODE)
                    return failDefinitively(ErrorCodes::ABORTED, fmt::format("{} does not exist: the table is being purged", request.paths.dedup()));
                break;
            case OpKind::LayoutCheck:
                if (code == Coordination::Error::ZBADVERSION)
                {
                    const String message = fmt::format(
                        "A layout-changing ALTER committed after layout version {} that the parts were written with; retry the INSERT",
                        request.layout_version);
                    if (auto applied = abandonOrFindApplied(message))
                        return std::move(*applied);
                    /// The blobset is `abandoned`, so no copy of the `multi` can apply any more: a repetition cannot duplicate the rows.
                    throw InsertMetadataOutdatedException(ErrorCodes::ABORTED, "{}", message);
                }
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
