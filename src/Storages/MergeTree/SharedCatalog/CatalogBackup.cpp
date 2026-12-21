#include <Storages/MergeTree/SharedCatalog/CatalogBackup.h>

#include <Storages/MergeTree/SharedCatalog/CatalogKeeper.h>
#include <Storages/MergeTree/SharedCatalog/CatalogPaths.h>
#include <Storages/MergeTree/SharedCatalog/CatalogRecordIO.h>
#include <Storages/MergeTree/SharedCatalog/MultiStepOperation.h>

#include <Common/Exception.h>
#include <Common/SetWithMemoryTracking.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/logger_useful.h>
#include <IO/WriteBufferFromString.h>

namespace DB
{
namespace ErrorCodes
{
    extern const int BACKUP_NOT_FOUND;
    extern const int BAD_ARGUMENTS;
    extern const int CONCURRENT_ACCESS_NOT_SUPPORTED;
    extern const int CORRUPTED_DATA;
    extern const int LOGICAL_ERROR;
}
}

namespace DB::SharedCatalog
{

namespace
{

bool isBackupState(char c)
{
    return c == static_cast<char>(CatalogBackupState::Writing) || c == static_cast<char>(CatalogBackupState::Active)
        || c == static_cast<char>(CatalogBackupState::Deleting);
}

}

String CatalogBackupRecord::serialize() const
{
    WriteBufferFromOwnString out;
    writeChar(static_cast<char>(CATALOG_FORMAT_VERSION), out);
    writeChar(static_cast<char>(state), out);
    writeStringBinary(owner.node, out);
    writeVarUInt(owner.incarnation, out);
    writeStringBinary(owner.process, out);
    writeStringBinary(op_id, out);
    writeCatalogUUID(table, out);
    writeCatalogUUID(backup_uuid, out);
    writeStringBinary(backup_id, out);
    writeVarUInt(create_time_sec, out);
    return out.str();
}

CatalogBackupRecord CatalogBackupRecord::parse(std::string_view data)
{
    return parseCatalogRecord(data, "backup record", [&](ReadBuffer & in)
    {
        CatalogBackupRecord result;
        char state_byte = 0;
        readChar(state_byte, in);
        if (!isBackupState(state_byte))
            throw Exception(ErrorCodes::CORRUPTED_DATA, "Unknown backup state `{}`", state_byte);
        result.state = static_cast<CatalogBackupState>(state_byte);
        readStringBinary(result.owner.node, in);
        readVarUInt(result.owner.incarnation, in);
        readStringBinary(result.owner.process, in);
        readStringBinary(result.op_id, in);
        result.table = readCatalogUUID(in);
        result.backup_uuid = readCatalogUUID(in);
        readStringBinary(result.backup_id, in);
        readVarUInt(result.create_time_sec, in);
        return result;
    });
}

String CatalogBackupRecord::idOf(const UUID & backup_uuid, const UUID & table)
{
    return toString(backup_uuid) + "-" + toString(table);
}

String backupRefId(const String & id)
{
    return "backup-" + id;
}

String backupReleaseId(const String & id, UInt64 batch)
{
    return "backup-" + id + "-" + std::to_string(batch);
}

CatalogBackupDeletion::CatalogBackupDeletion(
    String root_, ZooKeeperGetter get_zookeeper_, Sender sender_, size_t max_retries_, LoggerPtr log_)
    : root(std::move(root_))
    , get_zookeeper(std::move(get_zookeeper_))
    , sender(std::move(sender_))
    , max_retries(max_retries_)
    , log(std::move(log_))
{
}

template <typename F>
auto CatalogBackupDeletion::retryUnknown(const char * what, F && step) const
{
    for (size_t attempt = 0;; ++attempt)
    {
        try
        {
            return step();
        }
        catch (const Coordination::Exception & e)
        {
            if (!Coordination::isHardwareError(e.code) || attempt >= max_retries)
                throw;
            /// Unknown outcome (protocol section 3.7): the step reads the state after `sync` and issues what is missing.
            LOG_INFO(log, "Unknown outcome of {} (attempt {}), reading the state again: {}", what, attempt + 1, e.message());
        }
    }
}

std::optional<int32_t> CatalogBackupDeletion::markDeleting(const String & id) const
{
    const String path = CatalogPaths::backupPath(root, id);
    return retryUnknown("M-BACKUP-DELETE", [&]() -> std::optional<int32_t>
    {
        for (size_t retry = 0;; ++retry)
        {
            auto zk = get_zookeeper();
            zk->sync(path);
            String data;
            Coordination::Stat stat;
            if (!zk->tryGet(path, data, &stat))
                return std::nullopt;
            auto record = CatalogBackupRecord::parse(data);
            if (record.state == CatalogBackupState::Deleting)
                return stat.version;

            record.state = CatalogBackupState::Deleting;
            Coordination::Requests ops;
            ops.emplace_back(zkutil::makeSetRequest(path, record.serialize(), stat.version));
            size_t failed = 0;
            const auto code = sender(CatalogWriteId::MBackupDelete, ops, failed);
            /// After a success too: the version of the record in state `deleting` is read.
            if (code == Coordination::Error::ZOK)
                continue;
            if ((code == Coordination::Error::ZBADVERSION || code == Coordination::Error::ZNONODE) && retry < max_retries)
                continue;
            throw zkutil::KeeperException::fromPath(code, path);
        }
    });
}

void CatalogBackupDeletion::releaseBatch(const String & id, UInt64 batch, int32_t version) const
{
    const String path = CatalogPaths::backupPath(root, id);
    const String batch_path = CatalogPaths::backupBatchPath(root, id, batch);
    const String ref_id = backupRefId(id);
    retryUnknown("M-BACKUP-RELEASE", [&]
    {
        for (size_t retry = 0;; ++retry)
        {
            auto zk = get_zookeeper();
            zk->sync(batch_path);
            String data;
            /// The batch record is removed together with its references: another process released it already.
            if (!zk->tryGet(batch_path, data))
                return;
            const auto blobsets = BlobsetListRecord::parse(data).blobsets;

            Coordination::Requests ops;
            ops.emplace_back(zkutil::makeCheckRequest(path, version));
            for (const auto & blobset : blobsets)
                ops.emplace_back(zkutil::makeRemoveRequest(CatalogPaths::blobsetRefPath(root, blobset, ref_id), -1));
            ops.emplace_back(zkutil::makeRemoveRequest(batch_path, -1));
            ops.emplace_back(zkutil::makeCreateRequest(
                CatalogPaths::gcReleasedPath(root, backupReleaseId(id, batch)), BlobsetListRecord{blobsets}.serialize(), zkutil::CreateMode::Persistent));

            size_t failed = 0;
            const auto code = sender(CatalogWriteId::MBackupRelease, ops, failed);
            if (code == Coordination::Error::ZOK)
                return;
            if (code == Coordination::Error::ZNONODE && retry < max_retries)
                continue;
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "Protocol violation: M-BACKUP-RELEASE of batch {} of backup {} failed on `{}` ({})", batch, id, ops[failed]->getPath(), code);
        }
    });
}

void CatalogBackupDeletion::finish(const String & id, int32_t version) const
{
    const String path = CatalogPaths::backupPath(root, id);
    const String batches_path = CatalogPaths::backupBatchesPath(root, id);
    retryUnknown("M-BACKUP-FINISH", [&]
    {
        for (size_t retry = 0;; ++retry)
        {
            auto zk = get_zookeeper();
            zk->sync(path);
            if (!zk->exists(path))
                return;
            Coordination::Requests ops;
            ops.emplace_back(zkutil::makeRemoveRequest(batches_path, -1));
            ops.emplace_back(zkutil::makeRemoveRequest(path, version));
            size_t failed = 0;
            const auto code = sender(CatalogWriteId::MBackupFinish, ops, failed);
            if (code == Coordination::Error::ZOK)
                return;
            if (code == Coordination::Error::ZNONODE && retry < max_retries)
                continue;
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "Protocol violation: M-BACKUP-FINISH of backup {} failed on `{}` ({})", id, ops[failed]->getPath(), code);
        }
    });
}

bool CatalogBackupDeletion::run(const String & id) const
{
    const auto version = markDeleting(id);
    if (!version)
        return false;

    const String batches_path = CatalogPaths::backupBatchesPath(root, id);
    const Strings names = retryUnknown("reading the batches of a backup", [&]
    {
        auto zk = get_zookeeper();
        zk->sync(batches_path);
        Strings result;
        const auto code = zk->tryGetChildren(batches_path, result);
        if (code != Coordination::Error::ZOK && code != Coordination::Error::ZNONODE)
            throw zkutil::KeeperException::fromPath(code, batches_path);
        return result;
    });
    for (const auto & name : names)
    {
        UInt64 batch = 0;
        if (!tryParse(batch, name) || std::to_string(batch) != name)
            throw Exception(ErrorCodes::CORRUPTED_DATA, "Unexpected child `{}` of {}", name, batches_path);
        releaseBatch(id, batch, *version);
    }
    finish(id, *version);
    LOG_INFO(log, "Deleted the in-place backup {}", id);
    return true;
}

size_t dropCatalogBackups(
    const String & root,
    const CatalogBackupDeletion::ZooKeeperGetter & get_zookeeper,
    const String & backup_id_or_uuid,
    size_t max_retries,
    LoggerPtr log)
{
    const String backups_path = root + "/backups";
    VectorWithMemoryTracking<std::pair<String, CatalogBackupRecord>> found;
    SetWithMemoryTracking<UUID> backup_uuids;
    for (size_t attempt = 0;; ++attempt)
    {
        try
        {
            found.clear();
            backup_uuids.clear();
            auto zk = get_zookeeper();
            zk->sync(backups_path);
            Strings ids;
            const auto code = zk->tryGetChildren(backups_path, ids);
            if (code != Coordination::Error::ZOK && code != Coordination::Error::ZNONODE)
                throw zkutil::KeeperException::fromPath(code, backups_path);
            for (const auto & id : ids)
            {
                String data;
                if (!zk->tryGet(CatalogPaths::backupPath(root, id), data))
                    continue;
                auto record = CatalogBackupRecord::parse(data);
                if (record.backup_id != backup_id_or_uuid && toString(record.backup_uuid) != backup_id_or_uuid)
                    continue;
                backup_uuids.insert(record.backup_uuid);
                found.emplace_back(id, std::move(record));
            }
            break;
        }
        catch (const Coordination::Exception & e)
        {
            if (!Coordination::isHardwareError(e.code) || attempt >= max_retries)
                throw;
        }
    }

    if (found.empty())
        throw Exception(ErrorCodes::BACKUP_NOT_FOUND, "There is no in-place backup `{}` in the shared catalog `{}`", backup_id_or_uuid, root);
    if (backup_uuids.size() > 1)
    {
        String uuids;
        for (const auto & uuid : backup_uuids)
            uuids += (uuids.empty() ? "" : ", ") + toString(uuid);
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Several in-place backups have the ID `{}`; name one of them by its UUID: {}", backup_id_or_uuid, uuids);
    }
    for (const auto & [id, record] : found)
        if (record.state == CatalogBackupState::Writing)
            throw Exception(ErrorCodes::CONCURRENT_ACCESS_NOT_SUPPORTED,
                "The in-place backup `{}` is being written by node `{}`: cancel the `BACKUP` query first. The backup of a query that failed is deleted by GC",
                backup_id_or_uuid, record.owner.node);

    CatalogBackupDeletion deletion(root, get_zookeeper,
        [&](CatalogWriteId write_id, const Coordination::Requests & ops, size_t & failed)
        {
            Coordination::Responses responses;
            const auto code = catalogTryMulti(write_id, *get_zookeeper(), ops, responses);
            if (code == Coordination::Error::ZOK)
                return code;
            failed = zkutil::getFailedOpIndex(code, responses);
            return responses[failed]->error;
        },
        max_retries, log);
    for (const auto & [id, _] : found)
        deletion.run(id);
    return found.size();
}

String InPlaceBackupManifest::serialize() const
{
    WriteBufferFromOwnString out;
    writeChar(static_cast<char>(CATALOG_FORMAT_VERSION), out);
    writeStringBinary(id, out);
    writeCatalogUUID(table, out);
    writeVarUInt(position, out);
    writeStringBinary(disk_name, out);
    writeStringBinary(objects_namespace, out);
    writeVarUInt(parts.size(), out);
    for (const auto & part : parts)
        writeStringBinary(part.serialize(), out);
    return out.str();
}

InPlaceBackupManifest InPlaceBackupManifest::parse(std::string_view data)
{
    return parseCatalogRecord(data, "manifest of an in-place backup", [&](ReadBuffer & in)
    {
        InPlaceBackupManifest result;
        readStringBinary(result.id, in);
        result.table = readCatalogUUID(in);
        readVarUInt(result.position, in);
        readStringBinary(result.disk_name, in);
        readStringBinary(result.objects_namespace, in);
        UInt64 count = 0;
        readVarUInt(count, in);
        if (count > in.available())
            throw Exception(ErrorCodes::CORRUPTED_DATA, "The manifest of an in-place backup lists {} parts in {} bytes", count, in.available());
        result.parts.reserve(count);
        for (UInt64 i = 0; i < count; ++i)
        {
            String part;
            readStringBinary(part, in);
            result.parts.push_back(CatalogPartRecord::parse(part));
        }
        return result;
    });
}

}
