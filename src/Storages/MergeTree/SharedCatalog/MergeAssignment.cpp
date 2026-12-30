#include <Storages/MergeTree/SharedCatalog/MergeAssignment.h>

#include <Storages/MergeTree/SharedCatalog/CatalogKeeper.h>

#include <Common/Exception.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/logger_useful.h>
#include <Core/UUID.h>
#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>

#include <fmt/format.h>

#include <algorithm>
#include <limits>

namespace DB::ErrorCodes
{
    extern const int ABORTED;
    extern const int CORRUPTED_DATA;
    extern const int LOGICAL_ERROR;
}

namespace DB::SharedCatalog
{

namespace
{

/// 2: `patches`, `result data version`, and the type `DROP_PATCHES` (work item `P2.8`).
/// 3: the types `DROP_EMPTY_PARTS` and `DROP_EXPIRED_PARTS`; the latter was a `TTL` of merge type `TTLDrop` (work item `P5.7`).
constexpr UInt64 ASSIGNMENT_FORMAT_VERSION = 3;
constexpr std::string_view ASSIGNMENT_PREFIX = "assignment-";
/// Bounds the re-reads of `releaseMergeClaim` when the records keep changing under it (each change is a commit, a
/// reassignment, a cancellation, or GC, so a few rounds always suffice).
constexpr size_t MAX_RELEASE_ROUNDS = 16;

MergeAssignmentType parseType(const String & value)
{
    if (value == "MERGE")
        return MergeAssignmentType::Merge;
    if (value == "MUTATE")
        return MergeAssignmentType::Mutate;
    if (value == "TTL")
        return MergeAssignmentType::Ttl;
    if (value == "DROP_PATCHES")
        return MergeAssignmentType::DropPatches;
    if (value == "DROP_EMPTY_PARTS")
        return MergeAssignmentType::DropEmptyParts;
    if (value == "DROP_EXPIRED_PARTS")
        return MergeAssignmentType::DropExpiredParts;
    throw Exception(ErrorCodes::CORRUPTED_DATA, "Unknown merge assignment type `{}`", value);
}

MergeType parseMergeType(UInt64 value)
{
    if (value < static_cast<UInt64>(MergeType::Regular) || value > static_cast<UInt64>(MergeType::TTLGroupBy))
        throw Exception(ErrorCodes::CORRUPTED_DATA, "Unknown merge type {} in a merge assignment", value);
    return static_cast<MergeType>(value);
}

/// `key: value\n` with the value escaped (`\t`, `\n`, `\\`), so every field is one line.
void writeField(WriteBuffer & out, std::string_view key, const String & value)
{
    writeString(key, out);
    writeString(": ", out);
    writeEscapedString(value, out);
    writeChar('\n', out);
}

void writeField(WriteBuffer & out, std::string_view key, UInt64 value)
{
    writeField(out, key, DB::toString(value));
}

String readField(ReadBuffer & in, std::string_view key)
{
    assertString(String(key), in);
    assertString(": ", in);
    String value;
    readEscapedString(value, in);
    assertChar('\n', in);
    return value;
}

UInt64 readUInt(ReadBuffer & in, std::string_view key)
{
    const String value = readField(in, key);
    UInt64 result = 0;
    if (!tryParse(result, value))
        throw Exception(ErrorCodes::CORRUPTED_DATA, "Malformed value `{}` of `{}` in a merge assignment", value, key);
    return result;
}

bool readBool(ReadBuffer & in, std::string_view key)
{
    const UInt64 value = readUInt(in, key);
    if (value > 1)
        throw Exception(ErrorCodes::CORRUPTED_DATA, "Malformed value {} of `{}` in a merge assignment", value, key);
    return value == 1;
}

UUID readUUIDField(ReadBuffer & in, std::string_view key)
{
    const String value = readField(in, key);
    UUID result;
    if (!tryParse(result, value))
        throw Exception(ErrorCodes::CORRUPTED_DATA, "Malformed UUID `{}` of `{}` in a merge assignment", value, key);
    return result;
}

constexpr std::string_view NONE = "none";

Coordination::RequestPtr checkedFence(const Coordination::RequestPtr & scheduler_fence)
{
    if (!scheduler_fence)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "A write of the scheduler needs its leader fence (`SCHED-FENCE`)");
    return scheduler_fence;
}

/// The reaction to a failed `multi` whose operation 0 is `SCHED-FENCE` and operation 1 the versioned write of the
/// assignment: the fence means the leadership is lost (`ABORTED`), operation 1 with `ZBADVERSION` or `ZNONODE` a change
/// meanwhile (false). Anything else propagates.
bool handleScheduledWriteFailure(
    std::string_view write, Coordination::Error code, const Coordination::Responses & responses, const Coordination::Requests & ops)
{
    if (Coordination::isHardwareError(code))
        throw zkutil::KeeperException::fromPath(code, ops.at(1)->getPath());
    const size_t failed = zkutil::getFailedOpIndex(code, responses);
    if (failed == 0)
        throw Exception(ErrorCodes::ABORTED, "{} failed on `SCHED-FENCE` ({}): this node lost the scheduler leadership", write, ops[0]->getPath());
    const auto error = responses[failed]->error;
    if (failed == 1 && (error == Coordination::Error::ZBADVERSION || error == Coordination::Error::ZNONODE))
        return false;
    throw zkutil::KeeperException::fromPath(error, ops[failed]->getPath());
}

}

std::string_view toString(MergeAssignmentType type)
{
    switch (type)
    {
        case MergeAssignmentType::Merge: return "MERGE";
        case MergeAssignmentType::Mutate: return "MUTATE";
        case MergeAssignmentType::Ttl: return "TTL";
        case MergeAssignmentType::DropPatches: return "DROP_PATCHES";
        case MergeAssignmentType::DropEmptyParts: return "DROP_EMPTY_PARTS";
        case MergeAssignmentType::DropExpiredParts: return "DROP_EXPIRED_PARTS";
    }
}

String MergeAssignment::serialize() const
{
    WriteBufferFromOwnString out;
    writeField(out, "format version", ASSIGNMENT_FORMAT_VERSION);
    writeField(out, "type", String(toString(type)));
    writeField(out, "merge type", static_cast<UInt64>(merge_type));
    writeField(out, "partition", partition_id);
    writeField(out, "base partition", base_partition_id);
    /// Reserved, always 0. It was the bucket of the parts while a bucket was to be a partition (design section 7.1).
    writeField(out, "bucket", 0);
    writeField(out, "result", result_part_name);
    writeField(out, "sources", source_parts.size());
    for (const auto & source : source_parts)
        writeField(out, "source", DB::toString(source));
    writeField(out, "patches", applied_patches.size());
    for (const auto & patch : applied_patches)
        writeField(out, "patch", DB::toString(patch));
    writeField(out, "result data version", result_data_version);
    writeField(out, "basis position", basis_position);
    writeField(out, "metadata version", metadata_version);
    writeField(out, "range fence", range_fence_version ? DB::toString(*range_fence_version) : String(NONE));
    writeField(out, "table fence", table_fence_version);
    writeField(out, "layout version", layout_version);
    writeField(out, "mutation version", mutation_version);
    writeField(out, "priority", priority);
    writeField(out, "estimated bytes", estimated_bytes);
    writeField(out, "estimated rows", estimated_rows);
    writeField(out, "final", final ? 1 : 0);
    writeField(out, "deduplicate", deduplicate ? 1 : 0);
    writeField(out, "deduplicate by", deduplicate_by_columns.size());
    for (const auto & column : deduplicate_by_columns)
        writeField(out, "column", column);
    writeField(out, "cleanup", cleanup ? 1 : 0);
    if (owner)
    {
        writeField(out, "owner node", owner->node);
        writeField(out, "owner incarnation", owner->incarnation);
        writeField(out, "owner process", owner->process);
        writeField(out, "owner attempt", owner_attempt);
    }
    else
    {
        writeField(out, "owner node", String(NONE));
    }
    writeField(out, "blobset", blobset ? DB::toString(*blobset) : String(NONE));
    writeField(out, "attempts", attempts);
    writeField(out, "last exception", last_exception);
    writeField(out, "not before", not_before_ms);
    return out.str();
}

MergeAssignment MergeAssignment::parse(std::string_view data)
{
    try
    {
        ReadBufferFromMemory in(data.data(), data.size());
        MergeAssignment result;
        const UInt64 format = readUInt(in, "format version");
        if (format != ASSIGNMENT_FORMAT_VERSION)
            throw Exception(ErrorCodes::CORRUPTED_DATA, "Unsupported format version {} of a merge assignment", format);
        result.type = parseType(readField(in, "type"));
        result.merge_type = parseMergeType(readUInt(in, "merge type"));
        result.partition_id = readField(in, "partition");
        result.base_partition_id = readField(in, "base partition");
        if (const UInt64 reserved = readUInt(in, "bucket"))
            throw Exception(ErrorCodes::CORRUPTED_DATA, "The reserved field `bucket` of a merge assignment is {}, not 0", reserved);
        result.result_part_name = readField(in, "result");
        const UInt64 sources = readUInt(in, "sources");
        if (sources == 0 || sources > data.size())
            throw Exception(ErrorCodes::CORRUPTED_DATA, "Malformed number of sources {} of a merge assignment", sources);
        result.source_parts.reserve(sources);
        for (UInt64 i = 0; i < sources; ++i)
            result.source_parts.push_back(readUUIDField(in, "source"));
        const UInt64 patches = readUInt(in, "patches");
        if (patches > data.size())
            throw Exception(ErrorCodes::CORRUPTED_DATA, "Malformed number of patches {} of a merge assignment", patches);
        result.applied_patches.reserve(patches);
        for (UInt64 i = 0; i < patches; ++i)
            result.applied_patches.push_back(readUUIDField(in, "patch"));
        result.result_data_version = readUInt(in, "result data version");
        result.basis_position = readUInt(in, "basis position");
        result.metadata_version = readUInt(in, "metadata version");
        if (const String fence = readField(in, "range fence"); fence != NONE)
        {
            UInt64 version = 0;
            if (!tryParse(version, fence))
                throw Exception(ErrorCodes::CORRUPTED_DATA, "Malformed range fence `{}` of a merge assignment", fence);
            result.range_fence_version = version;
        }
        result.table_fence_version = readUInt(in, "table fence");
        result.layout_version = readUInt(in, "layout version");
        result.mutation_version = readUInt(in, "mutation version");
        result.priority = readUInt(in, "priority");
        result.estimated_bytes = readUInt(in, "estimated bytes");
        result.estimated_rows = readUInt(in, "estimated rows");
        result.final = readBool(in, "final");
        result.deduplicate = readBool(in, "deduplicate");
        const UInt64 columns = readUInt(in, "deduplicate by");
        if (columns > data.size())
            throw Exception(ErrorCodes::CORRUPTED_DATA, "Malformed number of columns {} of a merge assignment", columns);
        for (UInt64 i = 0; i < columns; ++i)
            result.deduplicate_by_columns.push_back(readField(in, "column"));
        result.cleanup = readBool(in, "cleanup");
        if (String node = readField(in, "owner node"); node != NONE)
        {
            NodeOwner owner;
            owner.node = std::move(node);
            owner.incarnation = readUInt(in, "owner incarnation");
            owner.process = readField(in, "owner process");
            result.owner_attempt = readUInt(in, "owner attempt");
            if (owner.node.empty() || owner.incarnation == 0 || owner.process.empty())
                throw Exception(ErrorCodes::CORRUPTED_DATA, "Malformed owner of a merge assignment");
            result.owner = std::move(owner);
        }
        if (const String blobset = readField(in, "blobset"); blobset != NONE)
        {
            UUID uuid;
            if (!tryParse(uuid, blobset))
                throw Exception(ErrorCodes::CORRUPTED_DATA, "Malformed blobset `{}` of a merge assignment", blobset);
            result.blobset = uuid;
        }
        /// A claim has a blobset unless the assignment writes no data (`writesNoData`).
        if (result.blobset && (!result.owner || result.writesNoData()))
            throw Exception(ErrorCodes::CORRUPTED_DATA, "A merge assignment has a blobset without an owner, or one for an assignment that writes no data");
        if (result.owner && !result.blobset && !result.writesNoData())
            throw Exception(ErrorCodes::CORRUPTED_DATA, "A merge assignment that writes data has an owner without a blobset");
        result.attempts = readUInt(in, "attempts");
        result.last_exception = readField(in, "last exception");
        result.not_before_ms = readUInt(in, "not before");
        if (!in.eof())
            throw Exception(ErrorCodes::CORRUPTED_DATA, "Trailing data after a merge assignment");
        return result;
    }
    catch (const Exception & e)
    {
        if (e.code() == ErrorCodes::CORRUPTED_DATA)
            throw;
        throw Exception(ErrorCodes::CORRUPTED_DATA, "Malformed merge assignment: {}", e.message());
    }
}

void MergeAssignment::setBasis(const CatalogState & state)
{
    if (!state.hasPosition())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "A merge assignment needs an applied catalog state with a position");
    if (base_partition_id.empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "A merge assignment needs its base partition before its basis");
    basis_position = *state.position();
    metadata_version = state.metadataVersion();
    layout_version = state.layoutVersion();
    table_fence_version = state.tableFenceVersion();
    range_fence_version = state.rangeFenceVersion(base_partition_id);
}

CatalogCommitBasis MergeAssignment::commitBasis() const
{
    CatalogCommitBasis basis;
    basis.position = basis_position;
    basis.metadata_version = metadata_version;
    basis.layout_version = layout_version;
    basis.table_fence_version = table_fence_version;
    if (range_fence_version)
        basis.range_fences.emplace(base_partition_id, *range_fence_version);
    return basis;
}

bool MergeAssignment::isOwnedBy(const NodeOwner & process) const
{
    return owner && owner->node == process.node && owner->incarnation == process.incarnation && owner->process == process.process;
}

UInt64 mergeFailureBackoffMs(UInt64 attempts, UInt64 initial_ms, UInt64 max_ms)
{
    if (initial_ms == 0 || max_ms == 0)
        return 0;
    if (attempts == 0)
        attempts = 1;
    UInt64 delay = initial_ms;
    for (UInt64 i = 1; i < attempts; ++i)
    {
        if (delay >= max_ms / 2)
            return max_ms;
        delay *= 2;
    }
    return std::min(delay, max_ms);
}

UInt64 mergeFailureNotBeforeMs(UInt64 attempts, UInt64 now_ms, UInt64 initial_ms, UInt64 max_ms)
{
    return now_ms + mergeFailureBackoffMs(attempts, initial_ms, max_ms);
}

std::optional<UInt64> parseAssignmentSequence(std::string_view name)
{
    if (!name.starts_with(ASSIGNMENT_PREFIX))
        return std::nullopt;
    const auto digits = name.substr(ASSIGNMENT_PREFIX.size());
    if (digits.empty() || !std::all_of(digits.begin(), digits.end(), [](char c) { return c >= '0' && c <= '9'; }))
        return std::nullopt;
    UInt64 result = 0;
    if (!tryParse(result, String(digits)))
        return std::nullopt;
    return result;
}

UInt64 QueuedMergeAssignment::sequence() const
{
    const auto parsed = parseAssignmentSequence(name);
    if (!parsed)
        throw Exception(ErrorCodes::CORRUPTED_DATA, "Malformed merge assignment name `{}`", name);
    return *parsed;
}

void MergeQueueUsage::add(const MergeAssignment & assignment)
{
    sources.insert(assignment.source_parts.begin(), assignment.source_parts.end());
    applied_patches.insert(assignment.applied_patches.begin(), assignment.applied_patches.end());
    if (assignment.result_data_version)
        result_data_versions[assignment.base_partition_id].insert(assignment.result_data_version);
}

QueuedMergeAssignments listMergeQueue(ZooKeeperWithFaultInjection & zk, const CatalogTablePaths & paths, int32_t * queue_version)
{
    const String queue = paths.mergeQueue();
    zk.sync(queue);
    /// The children and the version of the node are read at once.
    Coordination::Stat queue_stat;
    Strings names = zk.getChildren(queue, &queue_stat);
    if (queue_version)
        *queue_version = queue_stat.version;

    VectorWithMemoryTracking<std::pair<UInt64, String>> ordered;
    ordered.reserve(names.size());
    for (auto & name : names)
    {
        const auto sequence = parseAssignmentSequence(name);
        if (!sequence)
            throw Exception(ErrorCodes::CORRUPTED_DATA, "Malformed merge assignment name `{}` in `{}`", name, queue);
        ordered.emplace_back(*sequence, std::move(name));
    }
    std::sort(ordered.begin(), ordered.end());

    QueuedMergeAssignments result;
    result.reserve(ordered.size());
    for (auto & [_, name] : ordered)
    {
        String data;
        Coordination::Stat stat;
        if (!zk.tryGet(queue + "/" + name, data, &stat))
            continue;
        result.push_back(QueuedMergeAssignment{.name = std::move(name), .version = stat.version, .assignment = MergeAssignment::parse(data)});
    }
    return result;
}

std::optional<QueuedMergeAssignment> readMergeAssignment(ZooKeeperWithFaultInjection & zk, const CatalogTablePaths & paths, const String & name)
{
    const String path = paths.mergeQueue() + "/" + name;
    zk.sync(path);
    String data;
    Coordination::Stat stat;
    if (!zk.tryGet(path, data, &stat))
        return std::nullopt;
    return QueuedMergeAssignment{.name = name, .version = stat.version, .assignment = MergeAssignment::parse(data)};
}

std::optional<Strings> assignMerges(
    ZooKeeperWithFaultInjection & zk,
    const CatalogTablePaths & paths,
    const Coordination::RequestPtr & scheduler_fence,
    int32_t queue_version,
    const VectorWithMemoryTracking<MergeAssignment> & assignments)
{
    if (assignments.empty())
        return Strings{};

    /// Protocol section 11.5, `M-ASSIGN`: 1. `SCHED-FENCE`; 2. `set T/merges/queue v<q>`; 3. `create-seq
    /// T/merges/queue/assignment- {...}` for each.
    constexpr size_t num_guards = 2;
    Coordination::Requests ops;
    ops.push_back(checkedFence(scheduler_fence));
    ops.push_back(zkutil::makeSetRequest(paths.mergeQueue(), "", queue_version));
    for (const auto & assignment : assignments)
    {
        if (assignment.owner || assignment.blobset || assignment.source_parts.empty())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "A new merge assignment must have sources and no owner");
        ops.push_back(zkutil::makeCreateRequest(paths.assignmentPrefix(), assignment.serialize(), zkutil::CreateMode::PersistentSequential));
    }

    Coordination::Responses responses;
    const auto code = catalogTryMulti(CatalogWriteId::MAssign, zk, ops, responses);
    if (code != Coordination::Error::ZOK)
    {
        if (Coordination::isHardwareError(code))
            throw zkutil::KeeperException::fromPath(code, paths.mergeQueue());
        const size_t failed = zkutil::getFailedOpIndex(code, responses);
        if (failed == 0)
            throw Exception(ErrorCodes::ABORTED, "M-ASSIGN failed on `SCHED-FENCE` ({}): this node lost the scheduler leadership", ops[0]->getPath());
        if (failed == 1 && code == Coordination::Error::ZBADVERSION)
            return std::nullopt;
        throw zkutil::KeeperException::fromPath(responses[failed]->error, ops[failed]->getPath());
    }

    Strings names;
    names.reserve(assignments.size());
    for (size_t i = num_guards; i < responses.size(); ++i)
    {
        const auto & created = dynamic_cast<const Coordination::CreateResponse &>(*responses[i]).path_created;
        names.push_back(created.substr(created.rfind('/') + 1));
    }
    return names;
}

bool cancelMergeAssignment(
    ZooKeeperWithFaultInjection & zk,
    const CatalogTablePaths & paths,
    const Coordination::RequestPtr & scheduler_fence,
    const QueuedMergeAssignment & queued)
{
    /// Protocol section 11.5, `M-CANCEL`: 1. `SCHED-FENCE`; 2. `remove T/merges/queue/{a} v{x}`.
    Coordination::Requests ops;
    ops.push_back(checkedFence(scheduler_fence));
    ops.push_back(zkutil::makeRemoveRequest(paths.mergeQueue() + "/" + queued.name, queued.version));
    Coordination::Responses responses;
    const auto code = catalogTryMulti(CatalogWriteId::MCancel, zk, ops, responses);
    if (code == Coordination::Error::ZOK)
        return true;
    return handleScheduledWriteFailure("M-CANCEL", code, responses, ops);
}

bool reassignMergeAssignment(
    ZooKeeperWithFaultInjection & zk,
    const CatalogTablePaths & paths,
    const Coordination::RequestPtr & scheduler_fence,
    const QueuedMergeAssignment & queued)
{
    if (!queued.assignment.owner)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "M-REASSIGN of the unclaimed merge assignment {}", queued.name);

    /// Protocol section 11.5, `M-REASSIGN`: 1. `SCHED-FENCE`; 2. `set T/merges/queue/{a} v{x} {owner: none, attempts + 1}`.
    MergeAssignment reassigned = queued.assignment;
    reassigned.owner.reset();
    reassigned.owner_attempt = 0;
    reassigned.blobset.reset();
    ++reassigned.attempts;
    reassigned.last_exception = fmt::format("The owner `{}` (incarnation {}) is dead", queued.assignment.owner->node, queued.assignment.owner->incarnation);

    Coordination::Requests ops;
    ops.push_back(checkedFence(scheduler_fence));
    ops.push_back(zkutil::makeSetRequest(paths.mergeQueue() + "/" + queued.name, reassigned.serialize(), queued.version));
    Coordination::Responses responses;
    const auto code = catalogTryMulti(CatalogWriteId::MReassign, zk, ops, responses);
    if (code == Coordination::Error::ZOK)
        return true;
    return handleScheduledWriteFailure("M-REASSIGN", code, responses, ops);
}

std::optional<MergeClaim> claimMergeAssignment(
    const std::function<ZooKeeperWithFaultInjectionPtr()> & get_zookeeper,
    const String & root,
    const CatalogTablePaths & paths,
    const NodeRegistry & registry,
    const UUID & table_uuid,
    const String & storage,
    const String & blob_namespace,
    const QueuedMergeAssignment & queued,
    size_t max_retries,
    LoggerPtr log)
{
    if (queued.assignment.owner)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "M-CLAIM of the merge assignment {} that is claimed already", queued.name);

    const String path = paths.mergeQueue() + "/" + queued.name;

    /// Tracked from before the claim is sent (protocol section 8.3): the claim, and the attempt of its blobset. An
    /// assignment that writes no data (`writesNoData`) is claimed without a blobset (protocol section 11.5).
    auto claim_tracking = registry.ownRecords()->trackClaim(paths.root, queued.name);
    const bool writes_data = !queued.assignment.writesNoData();
    std::optional<Blobset::Intent> intent;
    if (writes_data)
        intent.emplace(Blobset::prepareIntent(root, registry, table_uuid, "merge", storage, blob_namespace));

    MergeAssignment claimed = queued.assignment;
    claimed.owner = registry.owner();
    claimed.owner_attempt = queued.assignment.attempts + 1;
    if (intent)
        claimed.blobset = intent->id;

    /// Protocol section 11.5, `M-CLAIM`: 1. `set T/merges/queue/{a} v{x} {owner, blobset: b}`; 2. `M-INTENT(b)`.
    Coordination::Requests ops;
    ops.push_back(zkutil::makeSetRequest(path, claimed.serialize(), queued.version));
    if (intent)
    {
        for (const auto & op : intent->ops)
            ops.push_back(op);
    }

    const auto applied_blobset = [&]() -> std::optional<Blobset>
    {
        if (!intent)
            return std::nullopt;
        return Blobset::fromAppliedIntent(std::move(*intent));
    };

    const auto give_up_unknown = [&]
    {
        /// A lost claim may still apply: nobody tracks it any more, and the self-cleanup releases it.
        if (intent)
            intent->tracking.reset();
        claim_tracking.reset();
        registry.ownRecords()->notifyUnknownOutcome();
    };

    bool outcome_unknown = false;
    for (size_t attempt = 0;; ++attempt)
    {
        ZooKeeperWithFaultInjectionPtr zk;
        try
        {
            zk = get_zookeeper();
            if (outcome_unknown)
            {
                /// Protocol section 3.7: read the assignment after `sync`.
                const auto current = readMergeAssignment(*zk, paths, queued.name);
                if (current && current->assignment.isOwnedBy(registry.owner()) && current->assignment.blobset == claimed.blobset
                    && current->assignment.owner_attempt == claimed.owner_attempt)
                {
                    LOG_DEBUG(log, "M-CLAIM of {} applied with its response lost", queued.name);
                    return MergeClaim{
                        .table_root = paths.root,
                        .name = queued.name,
                        .version = current->version,
                        .assignment = std::move(claimed),
                        .blobset = applied_blobset(),
                        .tracking = std::move(claim_tracking)};
                }
                if (!current || current->version != queued.version)
                    return std::nullopt;
                /// The version is unchanged: not applied; the identical `multi` is issued again.
            }

            Coordination::Responses responses;
            const auto code = catalogTryMulti(CatalogWriteId::MClaim, *zk, ops, responses);
            if (code == Coordination::Error::ZOK)
            {
                const auto & set_response = dynamic_cast<const Coordination::SetResponse &>(*responses.at(0));
                return MergeClaim{
                    .table_root = paths.root,
                    .name = queued.name,
                    .version = set_response.stat.version,
                    .assignment = std::move(claimed),
                    .blobset = applied_blobset(),
                    .tracking = std::move(claim_tracking)};
            }
            if (Coordination::isHardwareError(code))
                throw zkutil::KeeperException::fromPath(code, path);

            const size_t failed = zkutil::getFailedOpIndex(code, responses);
            const auto error = responses[failed]->error;
            /// 1, `ZBADVERSION` or `ZNONODE`: claimed by another worker, reassigned, or cancelled; skip it.
            if (failed == 0 && (error == Coordination::Error::ZBADVERSION || error == Coordination::Error::ZNONODE))
                return std::nullopt;
            /// Anything else is definitive and not applied (the `multi` is atomic); the handles untrack both records.
            throw zkutil::KeeperException::fromPath(error, ops[failed]->getPath());
        }
        catch (const Coordination::Exception & e)
        {
            if (!Coordination::isHardwareError(e.code))
                throw;
            outcome_unknown = true;
            if (attempt >= max_retries)
            {
                give_up_unknown();
                throw;
            }
            LOG_INFO(log, "M-CLAIM of {} failed with a hardware error (attempt {}), resolving: {}", queued.name, attempt + 1, e.message());
        }
        catch (...)
        {
            if (outcome_unknown)
                give_up_unknown();
            throw;
        }
    }
}

MergeReleaseResult releaseMergeClaim(
    ZooKeeperWithFaultInjection & zk,
    const String & root,
    const CatalogTablePaths & paths,
    const String & name,
    const NodeOwner & owner,
    const std::optional<UUID> & blobset,
    const String & exception,
    UInt64 not_before_ms)
{
    const String assignment_path = paths.mergeQueue() + "/" + name;
    /// None for a claim of an assignment that writes no data: only operation 1.
    const String blobset_path = blobset ? CatalogPaths::blobsetPath(root, *blobset) : String{};

    for (size_t round = 0; round < MAX_RELEASE_ROUNDS; ++round)
    {
        Coordination::Requests ops;

        /// Operation 1, while the assignment still names this claim.
        zk.sync(assignment_path);
        String data;
        Coordination::Stat stat;
        if (zk.tryGet(assignment_path, data, &stat))
        {
            auto assignment = MergeAssignment::parse(data);
            if (assignment.isOwnedBy(owner) && assignment.blobset == blobset)
            {
                assignment.owner.reset();
                assignment.owner_attempt = 0;
                assignment.blobset.reset();
                ++assignment.attempts;
                assignment.last_exception = exception;
                assignment.not_before_ms = not_before_ms;
                ops.push_back(zkutil::makeSetRequest(assignment_path, assignment.serialize(), stat.version));
            }
        }

        /// Operation 2, `M-ABANDON-OWN(b)` (protocol section 8.3), while `b` is `writing`.
        const bool has_assignment_op = !ops.empty();
        String blobset_data;
        Coordination::Stat blobset_stat;
        if (blobset && zk.tryGet(blobset_path, blobset_data, &blobset_stat) && Blobset::parseState(blobset_data) == BlobsetState::Writing)
        {
            if (blobset_stat.version != 0)
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Protocol violation: `writing` blobset {} has version {}", *blobset, blobset_stat.version);
            ops.push_back(zkutil::makeSetRequest(blobset_path, BlobsetRecord::withState(blobset_data, BlobsetState::Abandoned, exception), 0));
            ops.push_back(zkutil::makeRemoveRequest(CatalogPaths::blobsetRefsPath(root, *blobset), -1));
        }

        if (ops.empty())
            return MergeReleaseResult::Nothing;

        Coordination::Responses responses;
        const auto code = catalogTryMulti(
            has_assignment_op ? CatalogWriteId::MRelease : CatalogWriteId::MAbandonOwn, zk, ops, responses);
        if (code == Coordination::Error::ZOK)
            return MergeReleaseResult::Released;
        if (Coordination::isHardwareError(code))
            throw zkutil::KeeperException::fromPath(code, assignment_path);

        const size_t failed = zkutil::getFailedOpIndex(code, responses);
        const auto error = responses[failed]->error;
        const bool is_refs_remove = blobset && ops[failed]->getPath() == CatalogPaths::blobsetRefsPath(root, *blobset);
        if (is_refs_remove && error == Coordination::Error::ZNOTEMPTY)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Protocol violation: the `writing` blobset {} has references", *blobset);
        /// A versioned part failed: the assignment or the blobset changed meanwhile. Read both again and issue what is left.
        if (error != Coordination::Error::ZBADVERSION && error != Coordination::Error::ZNONODE)
            throw zkutil::KeeperException::fromPath(error, ops[failed]->getPath());
    }
    throw Exception(ErrorCodes::ABORTED, "M-RELEASE of merge assignment {} did not converge: its records keep changing", name);
}

MergeReleaseResult releaseMergeClaimWithRetries(
    const std::function<ZooKeeperWithFaultInjectionPtr()> & get_zookeeper,
    const String & root,
    const CatalogTablePaths & paths,
    const String & name,
    const NodeOwner & owner,
    const std::optional<UUID> & blobset,
    const String & exception,
    UInt64 not_before_ms,
    size_t max_retries,
    LoggerPtr log)
{
    for (size_t attempt = 0;; ++attempt)
    {
        try
        {
            auto zk = get_zookeeper();
            return releaseMergeClaim(*zk, root, paths, name, owner, blobset, exception, not_before_ms);
        }
        catch (const Coordination::Exception & e)
        {
            if (!Coordination::isHardwareError(e.code) || attempt >= max_retries)
                throw;
            LOG_INFO(log, "M-RELEASE of {} failed with a hardware error (attempt {}), reading again: {}", name, attempt + 1, e.message());
        }
    }
}

}
