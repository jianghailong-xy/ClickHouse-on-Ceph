#include <Storages/MergeTree/SharedCatalog/MultiStepOperation.h>

#include <Storages/MergeTree/SharedCatalog/CatalogKeeper.h>
#include <Storages/MergeTree/SharedCatalog/CatalogBackup.h>
#include <Storages/MergeTree/SharedCatalog/CatalogLogEntry.h>
#include <Storages/MergeTree/SharedCatalog/CatalogRecordIO.h>
#include <Storages/MergeTree/SharedCatalog/CatalogState.h>
#include <Storages/MergeTree/SharedCatalog/ReaderRegistration.h>

#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/logger_useful.h>
#include <Common/thread_local_rng.h>
#include <Core/UUID.h>
#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <base/sleep.h>

#include <random>

namespace DB
{
namespace ErrorCodes
{
    extern const int ABORTED;
    extern const int CORRUPTED_DATA;
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
    extern const int SCMT_OPERATION_ABANDONED;
    extern const int SCMT_TABLE_NOT_SERVED;
    extern const int TABLE_IS_DROPPED;
}

namespace FailPoints
{
    extern const char scmt_op_after_pin[];
    extern const char scmt_op_after_ref_batch_k[];
    extern const char scmt_op_between_release_steps[];
}
}

namespace DB::SharedCatalog
{

namespace
{

bool isOperationKind(char c)
{
    switch (c)
    {
        case static_cast<char>(OperationKind::Attach):
        case static_cast<char>(OperationKind::Replace):
        case static_cast<char>(OperationKind::Move):
        case static_cast<char>(OperationKind::Backup):
        case static_cast<char>(OperationKind::Restore):
        case static_cast<char>(OperationKind::Copy):
            return true;
        default:
            return false;
    }
}

bool isOperationState(char c)
{
    return c == static_cast<char>(OperationState::Running) || c == static_cast<char>(OperationState::Committed)
        || c == static_cast<char>(OperationState::Abandoned);
}

bool sameOwner(const NodeOwner & a, const NodeOwner & b)
{
    return a.node == b.node && a.incarnation == b.incarnation && a.process == b.process;
}

void checkOwner(const NodeOwner & owner, const OwnRecordTrackerPtr & own_records)
{
    if (owner.node.empty() || owner.incarnation == 0 || owner.process.empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "A multi-step operation needs a registered owner (node, incarnation, process)");
    if (!own_records)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "A multi-step operation needs the record tracker of its owner's process");
}

}

bool isPinningOperationKind(OperationKind kind)
{
    return kind == OperationKind::Attach || kind == OperationKind::Replace || kind == OperationKind::Move || kind == OperationKind::Backup;
}

bool OperationRecord::operator==(const OperationRecord & other) const
{
    return kind == other.kind && state == other.state && sameOwner(owner, other.owner) && pinned == other.pinned
        && target_table == other.target_table && target_partitions == other.target_partitions && backup_id == other.backup_id
        && batch == other.batch && reason == other.reason;
}

String OperationRecord::serialize() const
{
    WriteBufferFromOwnString out;
    writeChar(static_cast<char>(CATALOG_FORMAT_VERSION), out);
    writeChar(static_cast<char>(kind), out);
    writeChar(static_cast<char>(state), out);
    writeStringBinary(owner.node, out);
    writeVarUInt(owner.incarnation, out);
    writeStringBinary(owner.process, out);
    if (isPinningOperationKind(kind))
        writeVarUInt(pinned, out);
    writeCatalogUUID(target_table, out);
    writeVarUInt(target_partitions.size(), out);
    for (const auto & partition : target_partitions)
        writeStringBinary(partition, out);
    writeStringBinary(backup_id, out);
    writeVarUInt(batch, out);
    if (state == OperationState::Abandoned)
        writeStringBinary(reason, out);
    return out.str();
}

OperationRecord OperationRecord::parse(std::string_view data)
{
    return parseCatalogRecord(data, "operation record", [&](ReadBuffer & in)
    {
        OperationRecord result;
        char kind_byte = 0;
        char state_byte = 0;
        readChar(kind_byte, in);
        readChar(state_byte, in);
        if (!isOperationKind(kind_byte))
            throw Exception(ErrorCodes::CORRUPTED_DATA, "Unknown operation kind `{}`", kind_byte);
        if (!isOperationState(state_byte))
            throw Exception(ErrorCodes::CORRUPTED_DATA, "Unknown operation state `{}`", state_byte);
        result.kind = static_cast<OperationKind>(kind_byte);
        result.state = static_cast<OperationState>(state_byte);
        readStringBinary(result.owner.node, in);
        readVarUInt(result.owner.incarnation, in);
        readStringBinary(result.owner.process, in);
        if (isPinningOperationKind(result.kind))
            readVarUInt(result.pinned, in);
        result.target_table = readCatalogUUID(in);
        UInt64 count = 0;
        readVarUInt(count, in);
        /// Every partition takes at least one byte: reject a count larger than the rest before allocating.
        if (count > in.available())
            throw Exception(ErrorCodes::CORRUPTED_DATA, "Operation record lists {} partitions in {} bytes", count, in.available());
        result.target_partitions.resize(count);
        for (auto & partition : result.target_partitions)
            readStringBinary(partition, in);
        readStringBinary(result.backup_id, in);
        readVarUInt(result.batch, in);
        if (result.state == OperationState::Abandoned)
            readStringBinary(result.reason, in);
        return result;
    });
}

String BlobsetListRecord::serialize() const
{
    WriteBufferFromOwnString out;
    writeChar(static_cast<char>(CATALOG_FORMAT_VERSION), out);
    writeVarUInt(blobsets.size(), out);
    for (const auto & blobset : blobsets)
        writeCatalogUUID(blobset, out);
    return out.str();
}

BlobsetListRecord BlobsetListRecord::parse(std::string_view data)
{
    return parseCatalogRecord(data, "blobset list", [&](ReadBuffer & in)
    {
        BlobsetListRecord result;
        UInt64 count = 0;
        readVarUInt(count, in);
        if (count > in.available() / 16)
            throw Exception(ErrorCodes::CORRUPTED_DATA, "Blobset list of {} blobsets in {} bytes", count, in.available());
        result.blobsets.reserve(count);
        for (UInt64 i = 0; i < count; ++i)
            result.blobsets.push_back(readCatalogUUID(in));
        return result;
    });
}

std::optional<UInt64> parseOperationPin(const String & op_id, const String & data)
{
    OperationRecord record;
    try
    {
        record = OperationRecord::parse(data);
    }
    catch (Exception & e)
    {
        e.addMessage("while reading the pin of operation {}", op_id);
        throw;
    }
    if (!record.pins())
        return std::nullopt;
    return record.pinned;
}

String operationRefId(const String & op_id)
{
    return "op-" + op_id;
}

String operationReleaseId(const String & op_id, UInt64 batch)
{
    return op_id + "-" + std::to_string(batch);
}

MultiStepOperation::MultiStepOperation(
    String root_,
    const UUID & table_uuid_,
    String op_id_,
    ZooKeeperGetter get_zookeeper_,
    MultiStepOperationSettings settings_,
    LoggerPtr log_)
    : root(std::move(root_))
    , table_uuid(table_uuid_)
    , paths(CatalogPaths::tablePath(root, table_uuid))
    , op_id(std::move(op_id_))
    , get_zookeeper(std::move(get_zookeeper_))
    , settings(std::move(settings_))
    , log(std::move(log_))
{
    if (settings.max_blobsets_per_batch == 0)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "max_blobsets_per_batch of a multi-step operation must be positive");
}

std::unique_ptr<MultiStepOperation> MultiStepOperation::pin(
    String root,
    const UUID & table_uuid,
    PinRequest request,
    ZooKeeperGetter get_zookeeper,
    MultiStepOperationSettings settings,
    LoggerPtr log)
{
    if (!isPinningOperationKind(request.kind))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Operation kind `{}` does not pin its table", static_cast<char>(request.kind));
    checkOwner(request.owner, request.own_records);

    std::unique_ptr<MultiStepOperation> operation(new MultiStepOperation(
        std::move(root), table_uuid, toString(UUIDHelpers::generateV4()), std::move(get_zookeeper), std::move(settings), std::move(log)));
    /// Tracked from before `M-OP-PIN` is sent (protocol section 8.3).
    operation->tracking = request.own_records->trackOperation(operation->paths.root, operation->op_id);
    try
    {
        operation->doPin(request);
    }
    catch (...)
    {
        /// The owner gives up on this operation ID. If the outcome of the pin is unknown, it may apply later with nobody
        /// tracking it: ask for a self-cleanup once it is untracked.
        const bool definitive = currentExceptionIsDefinitiveKeeperError();
        operation.reset();
        if (!definitive)
            request.own_records->notifyUnknownOutcome();
        throw;
    }
    return operation;
}

std::unique_ptr<MultiStepOperation> MultiStepOperation::start(
    String root,
    const UUID & table_uuid,
    StartRequest request,
    ZooKeeperGetter get_zookeeper,
    MultiStepOperationSettings settings,
    LoggerPtr log)
{
    if (isPinningOperationKind(request.kind))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "An operation of kind `{}` pins its table: it starts with M-OP-PIN", static_cast<char>(request.kind));
    checkOwner(request.owner, request.own_records);

    std::unique_ptr<MultiStepOperation> operation(new MultiStepOperation(
        std::move(root), table_uuid, toString(UUIDHelpers::generateV4()), std::move(get_zookeeper), std::move(settings), std::move(log)));
    operation->tracking = request.own_records->trackOperation(operation->paths.root, operation->op_id);
    try
    {
        operation->doStart(request);
    }
    catch (...)
    {
        const bool definitive = currentExceptionIsDefinitiveKeeperError();
        operation.reset();
        if (!definitive)
            request.own_records->notifyUnknownOutcome();
        throw;
    }
    return operation;
}

void MultiStepOperation::doStart(const StartRequest & request)
{
    record.kind = request.kind;
    record.state = OperationState::Running;
    record.owner = request.owner;
    record.backup_id = request.backup_id;

    for (size_t attempt = 0;; ++attempt)
    {
        auto zk = get_zookeeper();
        Coordination::Requests ops;
        ops.emplace_back(zkutil::makeCreateRequest(path(), record.serialize(), zkutil::CreateMode::Persistent));
        Coordination::Responses responses;
        Coordination::Error code = Coordination::Error::ZOK;
        try
        {
            code = catalogTryMulti(CatalogWriteId::MOpStart, *zk, ops, responses);
        }
        catch (const zkutil::KeeperException & e)
        {
            if (!Coordination::isHardwareError(e.code) || attempt >= settings.max_retries)
                throw;
            LOG_INFO(log, "Unknown outcome of M-OP-START of operation {} of `{}` (attempt {}), retrying with a new operation ID: {}",
                op_id, paths.root, attempt + 1, e.message());
            /// The `create` is not a guard: it succeeds again after GC abandoned the operation and removed its record.
            replaceLostOperationId(*request.own_records);
            continue;
        }
        if (code == Coordination::Error::ZOK)
        {
            record_version = 0;
            LOG_DEBUG(log, "Started multi-step operation {} of `{}`", op_id, paths.root);
            return;
        }
        if (code == Coordination::Error::ZNONODE)
            throw Exception(ErrorCodes::TABLE_IS_DROPPED, "Table `{}` is being purged: `{}` does not exist", paths.root, paths.ops());
        if (code == Coordination::Error::ZNODEEXISTS)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Protocol violation: operation ID {} of `{}` exists already", op_id, paths.root);
        throw zkutil::KeeperException::fromPath(code, path());
    }
}

void MultiStepOperation::replaceLostOperationId(OwnRecordTracker & own_records)
{
    String new_id = toString(UUIDHelpers::generateV4());
    /// Tracked from before the next write is sent, as the first ID (protocol section 8.3).
    auto new_tracking = own_records.trackOperation(paths.root, new_id);
    op_id = std::move(new_id);
    /// Untracks the old ID: the self-cleanup abandons its record if the lost write applied, or applies later.
    tracking = std::move(new_tracking);
    own_records.notifyUnknownOutcome();
}

MultiStepOperation::~MultiStepOperation()
{
    if (record_version < 0 || is_finished || record.state == OperationState::Abandoned)
        return;
    try
    {
        abandon("the owner ended the operation without finishing it");
    }
    catch (...)
    {
        tryLogCurrentException(log, fmt::format("Cannot abandon multi-step operation {} of `{}`; GC abandons it once its owner is dead", op_id, paths.root));
    }
}

std::optional<std::pair<OperationRecord, int32_t>> MultiStepOperation::readRecord(ZooKeeperWithFaultInjection & zk) const
{
    zk.sync(path());
    String data;
    Coordination::Stat stat;
    if (!zk.tryGet(path(), data, &stat))
        return std::nullopt;
    return std::make_pair(OperationRecord::parse(data), stat.version);
}

void MultiStepOperation::throwAbandoned(const char * write, const std::optional<std::pair<OperationRecord, int32_t>> & current)
{
    String found = "the record is gone";
    if (current)
        found = fmt::format("the record is `{}` at version {}{}", static_cast<char>(current->first.state), current->second,
            current->first.reason.empty() ? String() : ", reason: " + current->first.reason);
    /// The operation is over for its owner: nothing to abandon in the destructor.
    record.state = OperationState::Abandoned;
    throw Exception(ErrorCodes::SCMT_OPERATION_ABANDONED,
        "Multi-step operation {} of `{}` was abandoned (by GC or its owner): {} failed on the operation version {} ({}); "
        "GC cleans it up",
        op_id, paths.root, write, record_version, found);
}

void MultiStepOperation::doPin(const PinRequest & request)
{
    record.kind = request.kind;
    record.state = OperationState::Running;
    record.owner = request.owner;
    record.target_table = request.target_table;
    record.target_partitions = request.target_partitions;
    record.backup_id = request.backup_id;
    if (request.in_place_backup.has_value() != !request.backup_id.empty() || (request.in_place_backup && request.kind != OperationKind::Backup))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Only the operation of an in-place backup names a backup, and it needs its record");
    /// The indices of the versioned same-value `set`s in `issued`.
    const size_t horizon_index = request.in_place_backup ? 4 : 2;
    const size_t snapshot_index = horizon_index + 1;

    /// The write whose outcome is unknown; it is re-issued identically until its outcome is known (protocol section 3.7). New
    /// values are never written with the ID of an operation that a lost copy may have created.
    Coordination::Requests issued;
    bool lost = false;
    /// `issued` was sent before and its outcome was unknown.
    bool reissued = false;
    for (size_t attempt = 0;; ++attempt)
    {
        auto zk = get_zookeeper();
        try
        {
            if (lost)
            {
                reissued = true;
                /// The guard is the `create` of a new operation ID: the record exists means applied.
                if (auto current = readRecord(*zk))
                {
                    if (!sameOwner(current->first.owner, record.owner) || current->first.kind != record.kind)
                        throw Exception(ErrorCodes::LOGICAL_ERROR, "Protocol violation: operation record {} of another owner", path());
                    if (current->first.state != OperationState::Running)
                        throwAbandoned("M-OP-PIN", current);
                    record = current->first;
                    record_version = current->second;
                    LOG_DEBUG(log, "Adopted the pin of multi-step operation {} of `{}` at {} after an unknown outcome", op_id, paths.root, record.pinned);
                    break;
                }
            }
            else
            {
                zk->sync(paths.root);
                String snapshot_data;
                String horizon_data;
                Coordination::Stat snapshot_stat;
                Coordination::Stat horizon_stat;
                if (!zk->tryGet(paths.snapshot(), snapshot_data, &snapshot_stat) || !zk->tryGet(paths.gcHorizon(), horizon_data, &horizon_stat))
                    throw Exception(ErrorCodes::TABLE_IS_DROPPED, "Table `{}` is being purged: `snapshot` or `gc_horizon` is missing", paths.root);
                const auto pointer = CatalogSnapshotPointer::parse(snapshot_data);
                const auto horizon = CatalogGcHorizonRecord::parse(horizon_data);
                if (request.applied_position + 1 < pointer.truncated_below)
                    throw Exception(ErrorCodes::SCMT_TABLE_NOT_SERVED,
                        "The applied position {} of `{}` is below truncated_below {}: the node loads the snapshot before it pins an operation",
                        request.applied_position, paths.root, pointer.truncated_below);

                record.pinned = std::max(request.applied_position, horizon.position);
                reissued = false;
                issued.clear();
                issued.emplace_back(zkutil::makeCreateRequest(path(), record.serialize(), zkutil::CreateMode::Persistent));
                issued.emplace_back(zkutil::makeCreateRequest(paths.opBatches(op_id), "", zkutil::CreateMode::Persistent));
                if (request.in_place_backup)
                {
                    /// The record of the backup exists from the pin on, so that GC finds the references that
                    /// `M-OP-BACKUP-CONVERT` moves to it, whenever the owner dies (protocol section 9.6).
                    CatalogBackupRecord backup = *request.in_place_backup;
                    backup.state = CatalogBackupState::Writing;
                    backup.owner = record.owner;
                    backup.op_id = op_id;
                    issued.emplace_back(zkutil::makeCreateRequest(
                        CatalogPaths::backupPath(root, record.backup_id), backup.serialize(), zkutil::CreateMode::Persistent));
                    issued.emplace_back(zkutil::makeCreateRequest(
                        CatalogPaths::backupBatchesPath(root, record.backup_id), "", zkutil::CreateMode::Persistent));
                }
                chassert(issued.size() == horizon_index);
                issued.emplace_back(zkutil::makeSetRequest(paths.gcHorizon(), horizon_data, horizon_stat.version));
                issued.emplace_back(zkutil::makeSetRequest(paths.snapshot(), snapshot_data, snapshot_stat.version));
                issued.emplace_back(zkutil::makeCheckRequest(paths.log(), -1));
            }

            Coordination::Responses responses;
            lost = true;
            const auto code = catalogTryMulti(CatalogWriteId::MOpPin, *zk, issued, responses);
            lost = false;
            if (code == Coordination::Error::ZOK)
            {
                record_version = 0;
                LOG_DEBUG(log, "Pinned multi-step operation {} of `{}` at {}", op_id, paths.root, record.pinned);
                break;
            }

            const size_t failed = zkutil::getFailedOpIndex(code, responses);
            const auto error = responses[failed]->error;
            if (failed == 0 && error == Coordination::Error::ZNODEEXISTS)
            {
                /// The lost write applied between our read and the re-issue: read it again and adopt it.
                if (reissued && attempt < settings.max_retries)
                {
                    lost = true;
                    continue;
                }
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Protocol violation: operation ID {} of `{}` exists already", op_id, paths.root);
            }
            if ((failed == horizon_index || failed == snapshot_index) && error == Coordination::Error::ZBADVERSION)
            {
                /// A horizon advance, truncation, publication or another registration in between; the write cannot apply
                /// any more. Re-read and retry with random jitter (design section 5.9).
                if (reissued)
                {
                    /// The lost copy may have applied before, and GC may have abandoned the operation and removed its records.
                    /// A late `M-GC-OP-CLEANUP` for it would match a new record with the same ID.
                    if (request.in_place_backup)
                        throw Exception(ErrorCodes::ABORTED,
                            "The connection to Keeper was lost while the operation {} of the in-place backup {} of `{}` was started, and the "
                            "operation may have been abandoned since; nothing was backed up, retry the `BACKUP`",
                            op_id, record.backup_id, paths.root);
                    replaceLostOperationId(*request.own_records);
                }
                if (attempt >= settings.max_retries)
                    throw zkutil::KeeperException::fromPath(error, issued[failed]->getPath());
                if (settings.pin_retry_jitter_ms)
                    sleepForMilliseconds(std::uniform_int_distribution<UInt64>(0, settings.pin_retry_jitter_ms)(thread_local_rng));
                continue;
            }
            if (error == Coordination::Error::ZNONODE)
                throw Exception(ErrorCodes::TABLE_IS_DROPPED,
                    "Table `{}` is being purged: M-OP-PIN failed on `{}` ({})", paths.root, issued[failed]->getPath(), error);
            throw zkutil::KeeperException::fromPath(error, issued[failed]->getPath());
        }
        catch (const zkutil::KeeperException & e)
        {
            if (!Coordination::isHardwareError(e.code) || attempt >= settings.max_retries)
                throw;
            LOG_INFO(log, "Unknown outcome or failed read of M-OP-PIN of operation {} of `{}` (attempt {}): {}", op_id, paths.root, attempt + 1, e.message());
        }
    }

    /// Fault-injection plan section 3.4: the owner stops (or is killed) after the pin.
    FailPointInjection::pauseFailPoint(FailPoints::scmt_op_after_pin);
}

void MultiStepOperation::checkSourcePosition(UInt64 applied_position) const
{
    if (applied_position < record.pinned)
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "Multi-step operation {} of `{}` takes its source parts at position {}, below its pin {} (serving gate, protocol section 9.2)",
            op_id, paths.root, applied_position, record.pinned);
}

std::optional<Coordination::RequestPtr> MultiStepOperation::sourceLogGuard() const
{
    if (!source_log_entry)
        return std::nullopt;
    Coordination::Stat stat{-1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1};
    stat.czxid = source_log_entry->czxid;
    stat.ctime = source_log_entry->ctime;
    return zkutil::makeCheckRequest(paths.logEntry(source_log_entry->position), -1, false, stat);
}

size_t MultiStepOperation::reference(
    const VectorWithMemoryTracking<UUID> & blobsets, std::optional<CatalogLogEntryIdentity> source_entry)
{
    if (record_version < 0 || is_finished || record.state != OperationState::Running)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Multi-step operation {} of `{}` references blobsets while not running", op_id, paths.root);
    if (source_entry)
        source_log_entry = std::move(source_entry);

    VectorWithMemoryTracking<UUID> fresh;
    SetWithMemoryTracking<UUID> seen;
    for (const auto & blobset : blobsets)
        if (!referenced.contains(blobset) && seen.insert(blobset).second)
            fresh.push_back(blobset);

    const String ref_id = operationRefId(op_id);
    for (size_t begin = 0; begin < fresh.size(); begin += settings.max_blobsets_per_batch)
    {
        const size_t end = std::min(fresh.size(), begin + settings.max_blobsets_per_batch);
        VectorWithMemoryTracking<UUID> batch_blobsets(fresh.begin() + begin, fresh.begin() + end);
        const UInt64 batch = next_batch;
        const String batch_data = BlobsetListRecord{batch_blobsets}.serialize();

        bool lost = false;
        for (size_t attempt = 0;; ++attempt)
        {
            auto zk = get_zookeeper();
            /// After an unknown outcome the creates are re-issued as `create-if-absent` (design section 5.7): the lost
            /// `multi` may have applied, and the operation version guards both.
            if (lost && !zk->isFeatureEnabled(KeeperFeatureFlag::CREATE_IF_NOT_EXISTS))
                throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                    "Keeper does not support CREATE_IF_NOT_EXISTS, which M-OP-REF of operation {} needs to resolve an unknown outcome", op_id);

            Coordination::Requests ops;
            ops.emplace_back(zkutil::makeCheckRequest(path(), record_version));
            const bool has_source_log_guard = source_log_entry.has_value();
            if (auto guard = sourceLogGuard())
                ops.emplace_back(std::move(*guard));
            ops.emplace_back(zkutil::makeCreateRequest(paths.opBatch(op_id, batch), batch_data, zkutil::CreateMode::Persistent, lost));
            for (const auto & blobset : batch_blobsets)
                ops.emplace_back(zkutil::makeCreateRequest(CatalogPaths::blobsetRefPath(root, blobset, ref_id), "", zkutil::CreateMode::Persistent, lost));

            Coordination::Responses responses;
            Coordination::Error code = Coordination::Error::ZOK;
            try
            {
                code = catalogTryMulti(CatalogWriteId::MOpRef, *zk, ops, responses);
            }
            catch (const zkutil::KeeperException & e)
            {
                if (!Coordination::isHardwareError(e.code) || attempt >= settings.max_retries)
                    throw;
                LOG_INFO(log, "Unknown outcome of M-OP-REF batch {} of operation {} (attempt {}): {}", batch, op_id, attempt + 1, e.message());
                lost = true;
                continue;
            }
            if (code == Coordination::Error::ZOK)
                break;

            const size_t failed = zkutil::getFailedOpIndex(code, responses);
            const auto error = responses[failed]->error;
            if (failed == 0)
            {
                std::optional<std::pair<OperationRecord, int32_t>> current;
                try
                {
                    current = readRecord(*zk);
                }
                catch (const zkutil::KeeperException & e)
                {
                    if (!Coordination::isHardwareError(e.code))
                        throw;
                }
                throwAbandoned("M-OP-REF", current);
            }
            if (has_source_log_guard && failed == 1
                && (error == Coordination::Error::ZBADVERSION || error == Coordination::Error::ZNONODE))
            {
                throw Exception(ErrorCodes::ABORTED,
                    "The source catalog log entry at position {} of multi-step operation {} is not the one in Keeper: "
                    "Keeper was restored from an older state; the operation stops and the command can be retried",
                    source_log_entry->position, op_id);
            }
            if (error == Coordination::Error::ZNONODE)
                throw Exception(ErrorCodes::LOGICAL_ERROR,
                    "Protocol violation (R3 for operations): M-OP-REF of operation {} of `{}` failed with ZNONODE on `{}` while the "
                    "operation version held; the pin should have kept the blobset referenced",
                    op_id, paths.root, ops[failed]->getPath());
            if (error == Coordination::Error::ZNODEEXISTS)
                throw Exception(ErrorCodes::LOGICAL_ERROR,
                    "Protocol violation: M-OP-REF of operation {} of `{}` found `{}` already", op_id, paths.root, ops[failed]->getPath());
            throw zkutil::KeeperException::fromPath(error, ops[failed]->getPath());
        }

        for (const auto & blobset : batch_blobsets)
            referenced.insert(blobset);
        batches.emplace(batch, std::move(batch_blobsets));
        ++next_batch;

        if (batch == settings.pause_after_ref_batch)
            FailPointInjection::pauseFailPoint(FailPoints::scmt_op_after_ref_batch_k);
    }
    return fresh.size();
}

Coordination::RequestPtr MultiStepOperation::commitGuard() const
{
    if (record_version < 0 || record.state != OperationState::Running)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The final commit of multi-step operation {} needs a running operation", op_id);
    OperationRecord committed = record;
    committed.state = OperationState::Committed;
    return zkutil::makeSetRequest(path(), committed.serialize(), record_version);
}

void MultiStepOperation::commitApplied(int32_t new_version)
{
    if (new_version != record_version + 1)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The final commit of operation {} wrote version {}, expected {}", op_id, new_version, record_version + 1);
    record.state = OperationState::Committed;
    record_version = new_version;
}

std::optional<bool> MultiStepOperation::commitGuardApplied(const std::optional<std::pair<OperationRecord, int32_t>> & current)
{
    OperationRecord committed = record;
    committed.state = OperationState::Committed;
    if (current && current->first == committed && current->second == record_version + 1)
    {
        commitApplied(current->second);
        return true;
    }
    if (current && current->first == record && current->second == record_version)
        return false;
    return std::nullopt;
}

bool MultiStepOperation::resolveCommitGuard()
{
    auto zk = get_zookeeper();
    const auto current = readRecord(*zk);
    if (const auto applied = commitGuardApplied(current))
        return *applied;
    throwAbandoned("the final commit", current);
}

std::optional<bool> MultiStepOperation::tryResolveCommitGuard()
{
    auto zk = get_zookeeper();
    return commitGuardApplied(readRecord(*zk));
}

void MultiStepOperation::commitAppliedAndAbandoned()
{
    if (record_version < 0 || record.state != OperationState::Running)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The final commit of multi-step operation {} needs a running operation", op_id);
    record.state = OperationState::Abandoned;
}

void MultiStepOperation::throwCommitAbandoned()
{
    /// Nothing to abandon in the destructor.
    record.state = OperationState::Abandoned;
    throw Exception(ErrorCodes::SCMT_OPERATION_ABANDONED,
        "The multi-step operation {} of `{}` was abandoned before its final commit applied; nothing was committed", op_id, paths.root);
}

bool MultiStepOperation::resolveBackupActivation()
{
    auto zk = get_zookeeper();
    const auto current = readRecord(*zk);
    if (const auto applied = commitGuardApplied(current))
        return *applied;

    /// GC abandoned the operation, before the activation or after it, and no copy of the activation can apply any more: the
    /// record of the backup tells which (protocol section 3.7).
    const String backup_path = CatalogPaths::backupPath(root, record.backup_id);
    zk->sync(backup_path);
    String data;
    if (!zk->tryGet(backup_path, data) || CatalogBackupRecord::parse(data).state != CatalogBackupState::Active)
        throwAbandoned("M-BACKUP-ACTIVATE", current);
    record.state = OperationState::Abandoned;
    return true;
}

Coordination::RequestPtr MultiStepOperation::batchGuard(UInt64 batch) const
{
    if (isPinningOperationKind(record.kind) || record_version < 0 || is_finished || record.state != OperationState::Running)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "A batch of operation {} needs a running operation that does not pin", op_id);
    if (batch != record.batch + 1)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Operation {} commits batch {} after batch {}", op_id, batch, record.batch);
    OperationRecord target = record;
    target.batch = batch;
    return zkutil::makeSetRequest(path(), target.serialize(), record_version);
}

void MultiStepOperation::batchApplied(int32_t new_version)
{
    if (new_version != record_version + 1)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Batch {} of operation {} wrote version {}, expected {}",
            record.batch + 1, op_id, new_version, record_version + 1);
    ++record.batch;
    record_version = new_version;
}

bool MultiStepOperation::resolveBatchGuard()
{
    auto zk = get_zookeeper();
    auto current = readRecord(*zk);
    OperationRecord target = record;
    ++target.batch;
    if (current && current->first == target && current->second == record_version + 1)
    {
        batchApplied(current->second);
        return true;
    }
    if (current && current->first == record && current->second == record_version)
        return false;
    throwAbandoned("the commit of a batch", current);
}

void MultiStepOperation::finishBatches()
{
    const bool copy_committed = record.kind == OperationKind::Copy && record.state == OperationState::Committed;
    const bool restore_running = record.kind == OperationKind::Restore && record.state == OperationState::Running;
    if (isPinningOperationKind(record.kind) || record_version < 0 || is_finished || !(copy_committed || restore_running))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "M-OP-FINISH of operation {} without batches needs a running restore or a committed copy", op_id);
    /// Every batch is committed: if GC abandoned the operation meanwhile, it removes the record, and nothing is lost.
    if (!finish())
        LOG_INFO(log, "GC abandoned the operation {} of `{}` after its last batch and took over its cleanup", op_id, paths.root);
}

void MultiStepOperation::convertToBackup()
{
    if (record.kind != OperationKind::Backup || record.backup_id.empty() || record_version < 0 || is_finished || record.state != OperationState::Running)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "M-OP-BACKUP-CONVERT of operation {} needs the running operation of an in-place backup", op_id);

    const String op_ref = operationRefId(op_id);
    const String backup_ref = backupRefId(record.backup_id);
    for (const auto & [batch, blobsets] : batches)
    {
        const String batch_path = paths.opBatch(op_id, batch);
        const String backup_batch_path = CatalogPaths::backupBatchPath(root, record.backup_id, batch);

        Coordination::Requests ops;
        ops.emplace_back(zkutil::makeCheckRequest(path(), record_version));
        if (auto guard = sourceLogGuard())
            ops.emplace_back(std::move(*guard));
        ops.emplace_back(zkutil::makeCreateRequest(backup_batch_path, BlobsetListRecord{blobsets}.serialize(), zkutil::CreateMode::Persistent));
        for (const auto & blobset : blobsets)
        {
            /// R3: the reference of the operation, which this `multi` removes, keeps the blobset until the new one exists.
            ops.emplace_back(zkutil::makeCreateRequest(CatalogPaths::blobsetRefPath(root, blobset, backup_ref), "", zkutil::CreateMode::Persistent));
            ops.emplace_back(zkutil::makeRemoveRequest(CatalogPaths::blobsetRefPath(root, blobset, op_ref), -1));
        }
        ops.emplace_back(zkutil::makeRemoveRequest(batch_path, -1));

        /// Whether the batch belongs to the backup. The record is read last: at our version, GC did not touch the batches before.
        const auto is_converted = [&](ZooKeeperWithFaultInjection & zk)
        {
            zk.sync(path());
            const bool is_own = zk.exists(batch_path);
            const bool is_of_backup = zk.exists(backup_batch_path);
            const auto current = readRecord(zk);
            if (!current || current->second != record_version)
                throwAbandoned("M-OP-BACKUP-CONVERT", current);
            if (!is_own && !is_of_backup)
                throw Exception(ErrorCodes::LOGICAL_ERROR,
                    "Protocol violation: batch {} of the running operation {} is neither its own nor of backup {}", batch, op_id, record.backup_id);
            /// Both exist if a late copy of `M-OP-REF` created the batch again after its conversion (protocol section 9.7):
            /// `activateBackup` releases it.
            return is_of_backup;
        };

        /// The outcome of an earlier attempt is unknown.
        bool lost = false;
        for (size_t attempt = 0;; ++attempt)
        {
            auto zk = get_zookeeper();
            try
            {
                if (lost && is_converted(*zk))
                    break;
                const bool reissued = lost;
                lost = true;
                Coordination::Responses responses;
                const auto code = catalogTryMulti(CatalogWriteId::MOpBackupConvert, *zk, ops, responses);
                if (code == Coordination::Error::ZOK)
                    break;
                const size_t failed = zkutil::getFailedOpIndex(code, responses);
                /// The operation was abandoned, or a lost copy applied just before this one.
                if ((failed == 0 || reissued) && is_converted(*zk))
                    break;
                if (source_log_entry && failed == 1)
                    throw Exception(ErrorCodes::ABORTED,
                        "The source catalog log of multi-step operation {} was replaced by a Keeper restore; the backup stops", op_id);
                throw Exception(ErrorCodes::LOGICAL_ERROR,
                    "Protocol violation: M-OP-BACKUP-CONVERT of batch {} of operation {} failed on `{}` ({})",
                    batch, op_id, ops[failed]->getPath(), responses[failed]->error);
            }
            catch (const zkutil::KeeperException & e)
            {
                if (!Coordination::isHardwareError(e.code) || attempt >= settings.max_retries)
                    throw;
                LOG_INFO(log, "Unknown outcome of M-OP-BACKUP-CONVERT of batch {} of operation {} (attempt {}): {}", batch, op_id, attempt + 1, e.message());
            }
        }
    }
    batches.clear();
}

void MultiStepOperation::activateBackup(const CatalogBackupRecord & backup)
{
    if (record.kind != OperationKind::Backup || record.backup_id.empty() || !batches.empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "M-BACKUP-ACTIVATE of operation {} needs an in-place backup that holds its references", op_id);

    CatalogBackupRecord active = backup;
    active.state = CatalogBackupState::Active;
    active.owner = record.owner;
    active.op_id = op_id;

    Coordination::Requests ops;
    ops.emplace_back(commitGuard());
    if (auto guard = sourceLogGuard())
        ops.emplace_back(std::move(*guard));
    ops.emplace_back(zkutil::makeSetRequest(CatalogPaths::backupPath(root, record.backup_id), active.serialize(), 0));

    bool lost = false;
    for (size_t attempt = 0;; ++attempt)
    {
        try
        {
            if (lost && resolveBackupActivation())
                break;
            auto zk = get_zookeeper();
            Coordination::Responses responses;
            lost = true;
            const auto code = catalogTryMulti(CatalogWriteId::MBackupActivate, *zk, ops, responses);
            if (code == Coordination::Error::ZOK)
            {
                commitApplied(dynamic_cast<const Coordination::SetResponse &>(*responses.at(0)).stat.version);
                break;
            }
            const size_t failed = zkutil::getFailedOpIndex(code, responses);
            /// The operation was abandoned, or a lost copy applied just before this one.
            if (failed == 0 && resolveBackupActivation())
                break;
            if (source_log_entry && failed == 1)
                throw Exception(ErrorCodes::ABORTED,
                    "The source catalog log of multi-step operation {} was replaced by a Keeper restore; the backup stops", op_id);
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "Protocol violation: M-BACKUP-ACTIVATE of operation {} failed on `{}` ({}) while the operation was running",
                op_id, ops[failed]->getPath(), responses[failed]->error);
        }
        catch (const zkutil::KeeperException & e)
        {
            if (!Coordination::isHardwareError(e.code) || attempt >= settings.max_retries)
                throw;
            LOG_INFO(log, "Unknown outcome of M-BACKUP-ACTIVATE of operation {} (attempt {}): {}", op_id, attempt + 1, e.message());
        }
    }

    if (record.state == OperationState::Abandoned)
    {
        LOG_INFO(log, "GC abandoned the operation {} of `{}` after it activated the backup {}, and took over its cleanup", op_id, paths.root, record.backup_id);
        return;
    }

    /// The backup is active and does not depend on the operation any more: if the record cannot be removed now, the
    /// destructor abandons it and GC removes it, without the backup (protocol section 9.6). A late copy of `M-OP-REF` can have
    /// created converted batches again: they are released first. No copy applies after the activation, which changed the version.
    try
    {
        releaseAndFinish();
    }
    catch (...)
    {
        tryLogCurrentException(log, fmt::format("Cannot finish operation {} of the active backup {}", op_id, record.backup_id));
    }
}

MultiStepOperation::SetStateOutcome MultiStepOperation::setState(CatalogWriteId write_id, const OperationRecord & target)
{
    bool lost = false;
    for (size_t attempt = 0;; ++attempt)
    {
        auto zk = get_zookeeper();
        try
        {
            /// The guard is the record's version (protocol section 3.7): our state at `w + 1` means applied, the record
            /// unchanged at `w` means not applied, anything else means someone else (GC) changed it. Returns nullopt for
            /// "not applied, re-issue".
            auto resolve = [&]() -> std::optional<SetStateOutcome>
            {
                auto current = readRecord(*zk);
                if (current && current->first == target && current->second == record_version + 1)
                {
                    record = target;
                    record_version = current->second;
                    return SetStateOutcome{.applied = true, .current = {}};
                }
                if (current && current->second == record_version)
                    return std::nullopt;
                return SetStateOutcome{.applied = false, .current = std::move(current)};
            };

            if (lost)
            {
                if (auto resolved = resolve())
                    return std::move(*resolved);
            }

            Coordination::Requests ops;
            ops.emplace_back(zkutil::makeSetRequest(path(), target.serialize(), record_version));
            Coordination::Responses responses;
            lost = true;
            const auto code = catalogTryMulti(write_id, *zk, ops, responses);
            lost = false;
            if (code == Coordination::Error::ZOK)
            {
                record = target;
                record_version = dynamic_cast<const Coordination::SetResponse &>(*responses.at(0)).stat.version;
                return SetStateOutcome{.applied = true, .current = {}};
            }
            if (code != Coordination::Error::ZBADVERSION && code != Coordination::Error::ZNONODE)
                throw zkutil::KeeperException::fromPath(code, path());
            /// A `ZBADVERSION` is resolved the same way, never by assuming that GC abandoned the operation.
            if (auto resolved = resolve())
                return std::move(*resolved);
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Operation record {} failed a versioned set at its own version {}", path(), record_version);
        }
        catch (const zkutil::KeeperException & e)
        {
            if (!Coordination::isHardwareError(e.code) || attempt >= settings.max_retries)
                throw;
            LOG_INFO(log, "Unknown outcome of {} of operation {} (attempt {}): {}", catalogWriteName(write_id), op_id, attempt + 1, e.message());
        }
    }
}

void MultiStepOperation::markDone()
{
    if (record_version < 0 || record.state != OperationState::Running)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "M-OP-DONE of multi-step operation {} needs a running operation", op_id);
    OperationRecord target = record;
    target.state = OperationState::Committed;
    auto outcome = setState(CatalogWriteId::MOpDone, target);
    if (!outcome.applied)
        throwAbandoned("M-OP-DONE", outcome.current);
}

bool MultiStepOperation::abandon(const String & reason)
{
    if (record_version < 0)
        return false;
    if (record.state == OperationState::Abandoned)
        return true;
    if (is_finished)
        return true;

    for (size_t attempt = 0;; ++attempt)
    {
        OperationRecord target = record;
        target.state = OperationState::Abandoned;
        target.reason = reason;
        auto outcome = setState(CatalogWriteId::MOpAbandonOwn, target);
        const auto & current = outcome.current;
        if (outcome.applied || !current || current->first.state == OperationState::Abandoned)
        {
            /// Abandoned by us or by GC, or already cleaned up by GC.
            record.state = OperationState::Abandoned;
            LOG_INFO(log, "Abandoned multi-step operation {} of `{}`: {}", op_id, paths.root, reason);
            return true;
        }
        /// Our own final commit, or the commit of a batch of a restore, applied with its response lost: abandon the
        /// operation at its new version. GC then releases its references, as for a committed operation of a dead owner
        /// (protocol section 9.6).
        const bool lost_batch = !isPinningOperationKind(record.kind) && current->first.state == OperationState::Running
            && current->first.batch > record.batch;
        if ((current->first.state == OperationState::Committed || lost_batch) && sameOwner(current->first.owner, record.owner)
            && current->second > record_version && attempt < settings.max_retries)
        {
            record = current->first;
            record_version = current->second;
            continue;
        }
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "Protocol violation: operation record {} is `{}` at version {} while its owner expected version {}",
            path(), static_cast<char>(current->first.state), current->second, record_version);
    }
}

bool MultiStepOperation::releaseBatch(UInt64 batch, const VectorWithMemoryTracking<UUID> & blobsets)
{
    const String batch_path = paths.opBatch(op_id, batch);
    const String release_path = CatalogPaths::gcReleasedPath(root, operationReleaseId(op_id, batch));
    const String ref_id = operationRefId(op_id);
    for (size_t attempt = 0;; ++attempt)
    {
        auto zk = get_zookeeper();
        try
        {
            /// Read what still exists (protocol section 3.7). The batch record and its references are removed together.
            zk->sync(path());
            Coordination::Stat stat;
            if (!zk->exists(path(), &stat) || stat.version != record_version)
                return false;
            if (!zk->exists(batch_path))
                return true;

            Coordination::Requests ops;
            ops.emplace_back(zkutil::makeCheckRequest(path(), record_version));
            for (const auto & blobset : blobsets)
                ops.emplace_back(zkutil::makeRemoveRequest(CatalogPaths::blobsetRefPath(root, blobset, ref_id), -1));
            ops.emplace_back(zkutil::makeRemoveRequest(batch_path, -1));
            ops.emplace_back(zkutil::makeCreateRequest(release_path, BlobsetListRecord{blobsets}.serialize(), zkutil::CreateMode::Persistent));

            Coordination::Responses responses;
            const auto code = catalogTryMulti(CatalogWriteId::MOpRelease, *zk, ops, responses);
            if (code == Coordination::Error::ZOK)
                return true;
            const size_t failed = zkutil::getFailedOpIndex(code, responses);
            /// The operation version moved: GC abandoned the committed operation; the next read decides.
            if (failed == 0 && attempt < settings.max_retries)
                continue;
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "Protocol violation: M-OP-RELEASE of batch {} of operation {} failed on `{}` ({}); only the owner and GC remove these nodes",
                batch, op_id, ops[failed]->getPath(), responses[failed]->error);
        }
        catch (const zkutil::KeeperException & e)
        {
            if (!Coordination::isHardwareError(e.code) || attempt >= settings.max_retries)
                throw;
            LOG_INFO(log, "Unknown outcome of M-OP-RELEASE of batch {} of operation {} (attempt {}): {}", batch, op_id, attempt + 1, e.message());
        }
    }
}

bool MultiStepOperation::finish()
{
    bool lost = false;
    for (size_t attempt = 0;; ++attempt)
    {
        auto zk = get_zookeeper();
        try
        {
            auto current = readRecord(*zk);
            if (!current)
            {
                /// Our earlier `M-OP-FINISH` applied with its response lost, or GC took over after abandoning the
                /// committed operation; the pin is released either way.
                is_finished = true;
                return lost;
            }
            if (current->second != record_version)
            {
                is_finished = true;
                return false;
            }

            Coordination::Requests ops;
            if (zk->exists(paths.opBatches(op_id)))
                ops.emplace_back(zkutil::makeRemoveRequest(paths.opBatches(op_id), -1));
            ops.emplace_back(zkutil::makeRemoveRequest(path(), record_version));

            Coordination::Responses responses;
            lost = true;
            const auto code = catalogTryMulti(CatalogWriteId::MOpFinish, *zk, ops, responses);
            lost = false;
            if (code == Coordination::Error::ZOK)
            {
                is_finished = true;
                LOG_DEBUG(log, "Finished multi-step operation {} of `{}`", op_id, paths.root);
                return true;
            }
            const size_t failed = zkutil::getFailedOpIndex(code, responses);
            if (responses[failed]->error == Coordination::Error::ZNOTEMPTY)
                throw Exception(ErrorCodes::LOGICAL_ERROR,
                    "Protocol violation: M-OP-FINISH of operation {} found `{}` not empty", op_id, ops[failed]->getPath());
            if (attempt >= settings.max_retries)
                throw zkutil::KeeperException::fromPath(responses[failed]->error, ops[failed]->getPath());
            /// `ZNONODE` or `ZBADVERSION`: GC took over meanwhile; the next read decides.
        }
        catch (const zkutil::KeeperException & e)
        {
            if (!Coordination::isHardwareError(e.code) || attempt >= settings.max_retries)
                throw;
            LOG_INFO(log, "Unknown outcome of M-OP-FINISH of operation {} (attempt {}): {}", op_id, attempt + 1, e.message());
        }
    }
}

bool MultiStepOperation::releaseAndFinish()
{
    if (record_version < 0 || record.state != OperationState::Committed || is_finished)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "M-OP-RELEASE of multi-step operation {} needs a committed operation", op_id);

    /// The batches are listed from Keeper, so a batch whose `M-OP-REF` had an unknown outcome is released too.
    MapWithMemoryTracking<UInt64, VectorWithMemoryTracking<UUID>> to_release;
    for (size_t attempt = 0;; ++attempt)
    {
        auto zk = get_zookeeper();
        try
        {
            zk->sync(paths.opBatches(op_id));
            Strings names;
            const auto code = zk->tryGetChildren(paths.opBatches(op_id), names);
            if (code == Coordination::Error::ZNONODE)
            {
                is_finished = true;
                return false;
            }
            if (code != Coordination::Error::ZOK)
                throw zkutil::KeeperException::fromPath(code, paths.opBatches(op_id));
            for (const auto & name : names)
            {
                UInt64 batch = 0;
                if (!tryParse(batch, name) || std::to_string(batch) != name)
                    throw Exception(ErrorCodes::CORRUPTED_DATA, "Unexpected child `{}` of {}", name, paths.opBatches(op_id));
                String data;
                if (zk->tryGet(paths.opBatch(op_id, batch), data))
                    to_release.emplace(batch, BlobsetListRecord::parse(data).blobsets);
            }
            break;
        }
        catch (const zkutil::KeeperException & e)
        {
            if (!Coordination::isHardwareError(e.code) || attempt >= settings.max_retries)
                throw;
        }
    }

    for (const auto & [batch, blobsets] : to_release)
    {
        if (!releaseBatch(batch, blobsets))
        {
            LOG_INFO(log, "GC abandoned the committed operation {} of `{}` and took over its cleanup", op_id, paths.root);
            is_finished = true;
            return false;
        }
    }

    /// Fault-injection plan section 3.4: between `M-OP-RELEASE` and `M-OP-FINISH`.
    FailPointInjection::pauseFailPoint(FailPoints::scmt_op_between_release_steps);

    return finish();
}

}
