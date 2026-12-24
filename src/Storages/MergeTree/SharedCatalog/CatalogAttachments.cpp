#include <Storages/MergeTree/SharedCatalog/CatalogAttachments.h>

#include <Databases/DatabaseReplicated.h>
#include <Storages/MergeTree/SharedCatalog/CatalogKeeper.h>
#include <Storages/MergeTree/SharedCatalog/CatalogState.h>

#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/escapeForFileName.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/logger_useful.h>
#include <Core/UUID.h>

#include <fmt/format.h>

#include <algorithm>

namespace DB::FailPoints
{
    extern const char scmt_register_attachment_after_basis[];
}

namespace DB::ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int UNKNOWN_DATABASE;
    extern const int UNKNOWN_TABLE;
}

namespace DB::SharedCatalog::CatalogAttachments
{

namespace
{

constexpr char ATTACHMENT_FORMAT_VERSION = static_cast<char>(CATALOG_FORMAT_VERSION);

String attachmentData()
{
    return String(1, ATTACHMENT_FORMAT_VERSION);
}

void checkOwner(const String & owner)
{
    if (owner.empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "A shared catalog attachment owner is empty");
}

template <typename F>
void retryHardwareErrors(const ZooKeeperGetter & get_zookeeper, size_t max_retries, LoggerPtr log, const char * what, F && step)
{
    for (size_t attempt = 0;; ++attempt)
    {
        try
        {
            step(*get_zookeeper());
            return;
        }
        catch (const Coordination::Exception & e)
        {
            if (!Coordination::isHardwareError(e.code) || attempt >= max_retries)
                throw;
            LOG_INFO(log, "Unknown outcome of {} (attempt {}), reading the attachment and drop state again: {}",
                what, attempt + 1, e.message());
        }
    }
}

[[noreturn]] void throwMultiError(
    Coordination::Error code,
    const Coordination::Requests & ops,
    const Coordination::Responses & responses,
    const String & fallback_path)
{
    if (!responses.empty())
    {
        const size_t failed = zkutil::getFailedOpIndex(code, responses);
        if (failed < ops.size())
            throw zkutil::KeeperException::fromPath(code, ops[failed]->getPath());
    }
    throw zkutil::KeeperException::fromPath(code, fallback_path);
}

enum class DropOutcome
{
    Done,
    NoRegistry,     /// the catalog predates the attachment registry: nothing is written
    AnotherCleanupFinished,
};

}

String containerPath(const String & table_root)
{
    return table_root + "/attachments";
}

String ownerPath(const String & table_root, const String & owner)
{
    return containerPath(table_root) + "/" + escapeForFileName(owner);
}

String replicatedDatabaseOwner(const String & zookeeper_name, const String & zookeeper_path)
{
    return fmt::format("replicated:{}:{}", zookeeper_name, zookeeper_path);
}

String databaseOwner(const IDatabase & database)
{
    if (const auto * replicated = dynamic_cast<const DatabaseReplicated *>(&database))
        return replicatedDatabaseOwner(replicated->getZooKeeperName(), replicated->getZooKeeperPath());
    return "database:" + toString(database.getUUID());
}

void registerAttachment(
    const ZooKeeperGetter & get_zookeeper,
    const CatalogTablePaths & paths,
    const String & owner,
    const std::function<bool()> & can_register,
    size_t max_retries,
    LoggerPtr log)
{
    auto component_guard = Coordination::setCurrentComponent("SharedCatalog::CatalogAttachments::registerAttachment");
    checkOwner(owner);
    const String container = containerPath(paths.root);
    const String own_path = ownerPath(paths.root, owner);

    retryHardwareErrors(get_zookeeper, max_retries, log, "M-TABLE-CREATE attachment", [&](ZooKeeperWithFaultInjection & zk)
    {
        for (;;)
        {
            zk.sync(container);
            String container_data;
            Coordination::Stat container_stat;
            if (!zk.tryGet(container, container_data, &container_stat))
            {
                LOG_INFO(log, "The catalog {} predates the attachment registry: no owner is registered", paths.root);
                return;
            }
            String dropped_data;
            Coordination::Stat dropped_stat;
            const bool has_dropped = zk.tryGet(paths.dropped(), dropped_data, &dropped_stat);
            if (has_dropped && CatalogDroppedRecord::parse(dropped_data).state != CatalogTableDropState::Live)
                throw Exception(ErrorCodes::UNKNOWN_TABLE,
                    "Cannot attach table to catalog {}: its drop state is not live", paths.root);
            if (zk.exists(own_path))
                return;
            FailPointInjection::pauseFailPoint(FailPoints::scmt_register_attachment_after_basis);
            if (can_register && !can_register())
                throw Exception(ErrorCodes::UNKNOWN_DATABASE,
                    "Cannot attach table to catalog {}: the replica of its database was removed from Keeper, another replica has cancelled "
                    "the query, or the database is restored while another replica of it is active ({})", paths.root, owner);

            Coordination::Requests ops;
            ops.emplace_back(zkutil::makeSetRequest(container, container_data, container_stat.version));
            ops.emplace_back(zkutil::makeCreateRequest(own_path, attachmentData(), zkutil::CreateMode::Persistent));
            if (has_dropped)
                ops.emplace_back(zkutil::makeCheckRequest(paths.dropped(), dropped_stat.version));
            else
                ops.emplace_back(zkutil::makeCheckRequest(paths.dropped(), -1, /*not_exists=*/ true));

            Coordination::Responses responses;
            const auto code = catalogTryMulti(CatalogWriteId::MTableCreate, zk, ops, responses);
            if (code == Coordination::Error::ZOK)
                return;
            if (code == Coordination::Error::ZNODEEXISTS && !responses.empty()
                && zkutil::getFailedOpIndex(code, responses) == 1)
                return;
            if (code == Coordination::Error::ZNODEEXISTS || code == Coordination::Error::ZBADVERSION
                || code == Coordination::Error::ZNONODE)
                continue;
            throwMultiError(code, ops, responses, own_path);
        }
    });
}

void checkAttachment(
    const ZooKeeperGetter & get_zookeeper,
    const CatalogTablePaths & paths,
    const String & owner,
    size_t max_retries,
    LoggerPtr log)
{
    auto component_guard = Coordination::setCurrentComponent("SharedCatalog::CatalogAttachments::checkAttachment");
    checkOwner(owner);
    const String container = containerPath(paths.root);

    retryHardwareErrors(get_zookeeper, max_retries, log, "the check of an attachment", [&](ZooKeeperWithFaultInjection & zk)
    {
        zk.sync(container);
        if (!zk.exists(container))
        {
            LOG_INFO(log, "The catalog {} predates the attachment registry: no owner is checked", paths.root);
            return;
        }
        String dropped_data;
        if (zk.tryGet(paths.dropped(), dropped_data) && CatalogDroppedRecord::parse(dropped_data).state != CatalogTableDropState::Live)
            throw Exception(ErrorCodes::UNKNOWN_TABLE, "Cannot attach table to catalog {}: its drop state is not live", paths.root);
        if (!zk.exists(ownerPath(paths.root, owner)))
            throw Exception(ErrorCodes::UNKNOWN_TABLE,
                "The database of the table is not attached to catalog {}: the table was dropped, or the last replica of the database was "
                "removed, while this server did not run ({}). Another database may still use the catalog. If the database was removed by "
                "mistake, restore it with SYSTEM RESTORE DATABASE REPLICA", paths.root, owner);
    });
}

void moveAttachment(
    const ZooKeeperGetter & get_zookeeper,
    const CatalogTablePaths & paths,
    const String & from_owner,
    const String & to_owner,
    size_t max_retries,
    LoggerPtr log)
{
    auto component_guard = Coordination::setCurrentComponent("SharedCatalog::CatalogAttachments::moveAttachment");
    checkOwner(from_owner);
    checkOwner(to_owner);
    if (from_owner == to_owner)
        return;

    const String container = containerPath(paths.root);
    const String from_path = ownerPath(paths.root, from_owner);
    const String to_path = ownerPath(paths.root, to_owner);
    retryHardwareErrors(get_zookeeper, max_retries, log, "M-TABLE-CREATE attachment move", [&](ZooKeeperWithFaultInjection & zk)
    {
        for (;;)
        {
            zk.sync(container);
            Strings owners;
            Coordination::Stat container_stat;
            const auto list_code = zk.tryGetChildren(container, owners, &container_stat);
            if (list_code == Coordination::Error::ZNONODE)
            {
                LOG_INFO(log, "The catalog {} predates the attachment registry: no owner is moved", paths.root);
                return;
            }
            if (list_code != Coordination::Error::ZOK)
                throw zkutil::KeeperException::fromPath(list_code, container);

            String dropped_data;
            Coordination::Stat dropped_stat;
            const bool has_dropped = zk.tryGet(paths.dropped(), dropped_data, &dropped_stat);
            if (has_dropped && CatalogDroppedRecord::parse(dropped_data).state != CatalogTableDropState::Live)
                throw Exception(ErrorCodes::UNKNOWN_TABLE, "Cannot move an attachment of catalog {}: its drop state is not live", paths.root);

            const bool from_exists = std::ranges::find(owners, escapeForFileName(from_owner)) != owners.end();
            const bool to_exists = std::ranges::find(owners, escapeForFileName(to_owner)) != owners.end();
            if (!from_exists && to_exists)
                return;
            if (!from_exists)
                throw Exception(ErrorCodes::UNKNOWN_TABLE, "Cannot move attachment {} of catalog {}: the source owner is not registered",
                    from_owner, paths.root);

            Coordination::Requests ops;
            ops.emplace_back(zkutil::makeSetRequest(container, "", container_stat.version));
            if (!to_exists)
                ops.emplace_back(zkutil::makeCreateRequest(to_path, attachmentData(), zkutil::CreateMode::Persistent));
            ops.emplace_back(zkutil::makeRemoveRequest(from_path, -1));
            if (has_dropped)
                ops.emplace_back(zkutil::makeCheckRequest(paths.dropped(), dropped_stat.version));
            else
                ops.emplace_back(zkutil::makeCheckRequest(paths.dropped(), -1, /*not_exists=*/ true));

            Coordination::Responses responses;
            const auto code = catalogTryMulti(CatalogWriteId::MTableCreate, zk, ops, responses);
            if (code == Coordination::Error::ZOK)
                return;
            if (code == Coordination::Error::ZNODEEXISTS || code == Coordination::Error::ZBADVERSION
                || code == Coordination::Error::ZNONODE)
                continue;
            throwMultiError(code, ops, responses, from_path);
        }
    });
}

namespace
{

/// `is_still_dropped` is given by the cleanup of a dropped database only, see `dropAttachmentOfDroppedDatabase`.
DropOutcome dropAttachment(
    const ZooKeeperGetter & get_zookeeper,
    const CatalogTablePaths & paths,
    const String & owner,
    const String & entry,
    const std::function<bool()> & is_still_dropped,
    size_t max_retries,
    LoggerPtr log)
{
    checkOwner(owner);
    const String container = containerPath(paths.root);
    const String own_name = escapeForFileName(owner);
    const String own_path = ownerPath(paths.root, owner);
    auto outcome = DropOutcome::Done;

    retryHardwareErrors(get_zookeeper, max_retries, log, "M-TABLE-DROP attachment", [&](ZooKeeperWithFaultInjection & zk)
    {
        for (;;)
        {
            zk.sync(container);
            Strings owners;
            Coordination::Stat container_stat;
            const auto list_code = zk.tryGetChildren(container, owners, &container_stat);
            if (list_code == Coordination::Error::ZNONODE)
            {
                outcome = DropOutcome::NoRegistry;
                return;
            }
            if (list_code != Coordination::Error::ZOK)
                throw zkutil::KeeperException::fromPath(list_code, container);
            if (is_still_dropped && !is_still_dropped())
            {
                outcome = DropOutcome::AnotherCleanupFinished;
                return;
            }

            const bool own_exists = std::ranges::find(owners, own_name) != owners.end();
            const bool another_owner_exists = std::ranges::any_of(owners, [&](const String & name) { return name != own_name; });
            if (another_owner_exists)
            {
                /// The version changes also if there is nothing to remove: a registration of the same owner, by a node that
                /// does not know of this drop yet, may have read it, and nobody would remove the owner after this drop.
                Coordination::Requests ops;
                ops.emplace_back(zkutil::makeSetRequest(container, "", container_stat.version));
                if (own_exists)
                    ops.emplace_back(zkutil::makeRemoveRequest(own_path, -1));
                Coordination::Responses responses;
                const auto code = catalogTryMulti(CatalogWriteId::MTableDrop, zk, ops, responses);
                if (code == Coordination::Error::ZOK)
                {
                    LOG_INFO(log, "{} attachment {} of catalog {}; another database still uses it, so it stays live",
                        own_exists ? "Removed" : "There is no", owner, paths.root);
                    return;
                }
                if (code == Coordination::Error::ZBADVERSION || code == Coordination::Error::ZNONODE)
                    continue;
                throwMultiError(code, ops, responses, own_path);
            }

            String dropped_data;
            Coordination::Stat dropped_stat;
            const bool has_dropped = zk.tryGet(paths.dropped(), dropped_data, &dropped_stat);
            const CatalogDroppedRecord record{CatalogTableDropState::Dropped, entry};
            bool mark_dropped = true;
            if (has_dropped)
            {
                const auto current = CatalogDroppedRecord::parse(dropped_data);
                if (current.state == CatalogTableDropState::Purging)
                    return;
                if (current.state == CatalogTableDropState::Dropped && (entry.empty() || !TableLifecycle::entryIsNewer(current.entry, entry)))
                    return;
                if (current.state == CatalogTableDropState::Live && !TableLifecycle::entryIsNewer(current.entry, entry))
                {
                    LOG_WARNING(log, "Not marking catalog {} dropped for DDL entry '{}': it is live by DDL entry '{}', "
                        "which is not older", paths.root, entry, current.entry);
                    /// A dropped database must not leave its owner behind, also not one whose registration is in flight:
                    /// a new database at its path would own the catalog without having registered.
                    if (!is_still_dropped)
                        return;
                    mark_dropped = false;
                }
            }

            Coordination::Requests ops;
            ops.emplace_back(zkutil::makeSetRequest(container, "", container_stat.version));
            if (own_exists)
                ops.emplace_back(zkutil::makeRemoveRequest(own_path, -1));
            if (!mark_dropped)
                ops.emplace_back(zkutil::makeCheckRequest(paths.dropped(), dropped_stat.version));
            else if (has_dropped)
                ops.emplace_back(zkutil::makeSetRequest(paths.dropped(), record.serialize(), dropped_stat.version));
            else
                ops.emplace_back(zkutil::makeCreateRequest(paths.dropped(), record.serialize(), zkutil::CreateMode::Persistent));

            Coordination::Responses responses;
            const auto code = catalogTryMulti(CatalogWriteId::MTableDrop, zk, ops, responses);
            if (code == Coordination::Error::ZOK)
                return;
            if (code == Coordination::Error::ZNODEEXISTS || code == Coordination::Error::ZBADVERSION
                || code == Coordination::Error::ZNONODE)
                continue;
            throwMultiError(code, ops, responses, paths.dropped());
        }
    });

    return outcome;
}

}

void dropAttachmentAndMarkDropped(
    const ZooKeeperGetter & get_zookeeper,
    const CatalogTablePaths & paths,
    const String & owner,
    const String & entry,
    size_t max_retries,
    LoggerPtr log)
{
    auto component_guard = Coordination::setCurrentComponent("SharedCatalog::CatalogAttachments::dropAttachmentAndMarkDropped");
    if (dropAttachment(get_zookeeper, paths, owner, entry, /*is_still_dropped=*/ {}, max_retries, log) == DropOutcome::NoRegistry)
        TableLifecycle::markDropped(get_zookeeper, paths, entry, max_retries, log);
}

bool dropAttachmentOfDroppedDatabase(
    const ZooKeeperGetter & get_zookeeper,
    const CatalogTablePaths & paths,
    const String & owner,
    const std::function<bool()> & is_still_dropped,
    size_t max_retries,
    LoggerPtr log)
{
    auto component_guard = Coordination::setCurrentComponent("SharedCatalog::CatalogAttachments::dropAttachmentOfDroppedDatabase");
    const auto outcome = dropAttachment(get_zookeeper, paths, owner, /*entry=*/ "", is_still_dropped, max_retries, log);
    if (outcome == DropOutcome::NoRegistry)
        LOG_WARNING(log, "Not marking catalog {} dropped by database cleanup: it does not exist, or predates the attachment registry", paths.root);
    return outcome != DropOutcome::AnotherCleanupFinished;
}

}
