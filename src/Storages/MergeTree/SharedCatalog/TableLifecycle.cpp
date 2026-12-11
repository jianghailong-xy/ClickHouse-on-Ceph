#include <Storages/MergeTree/SharedCatalog/TableLifecycle.h>

#include <Storages/MergeTree/SharedCatalog/CatalogKeeper.h>
#include <Storages/MergeTree/SharedCatalog/CatalogState.h>

#include <Common/Exception.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/logger_useful.h>

namespace DB::ErrorCodes
{
    extern const int UNKNOWN_TABLE;
}

namespace DB::SharedCatalog::TableLifecycle
{

namespace
{

std::optional<UInt64> parseEntrySequence(std::string_view entry)
{
    return CatalogPaths::tryParseSequentialName("query-", entry);
}

/// Runs `step` again after a Keeper hardware error: it reads `T/dropped` after `sync`, which resolves the outcome.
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
            LOG_INFO(log, "Unknown outcome of {} (attempt {}), reading `dropped` again: {}", what, attempt + 1, e.message());
        }
    }
}

}

bool entryIsNewer(std::string_view current, std::string_view entry)
{
    if (entry.empty() || current.empty())
        return true;
    const auto current_sequence = parseEntrySequence(current);
    const auto entry_sequence = parseEntrySequence(entry);
    if (!current_sequence || !entry_sequence)
        return true;
    return *current_sequence < *entry_sequence;
}

void markDropped(const ZooKeeperGetter & get_zookeeper, const CatalogTablePaths & paths, const String & entry, size_t max_retries, LoggerPtr log)
{
    retryHardwareErrors(get_zookeeper, max_retries, log, "M-TABLE-DROP", [&](ZooKeeperWithFaultInjection & zk)
    {
        for (;;)
        {
            zk.sync(paths.dropped());
            String data;
            Coordination::Stat stat;
            const CatalogDroppedRecord record{CatalogTableDropState::Dropped, entry};
            if (!zk.tryGet(paths.dropped(), data, &stat))
            {
                if (!zk.exists(paths.root))
                {
                    LOG_INFO(log, "The catalog {} no longer exists: nothing to mark dropped", paths.root);
                    return;
                }
                Coordination::Requests ops;
                ops.emplace_back(zkutil::makeCreateRequest(paths.dropped(), record.serialize(), zkutil::CreateMode::Persistent));
                Coordination::Responses responses;
                const auto code = catalogTryMulti(CatalogWriteId::MTableDrop, zk, ops, responses);
                if (code == Coordination::Error::ZOK)
                    return;
                /// `ZNODEEXISTS`: another node wrote it meanwhile; `ZNONODE`: the subtree was purged meanwhile.
                if (code == Coordination::Error::ZNODEEXISTS || code == Coordination::Error::ZNONODE)
                    continue;
                throw zkutil::KeeperException::fromPath(code, paths.dropped());
            }

            const auto current = CatalogDroppedRecord::parse(data);
            if (current.state == CatalogTableDropState::Purging)
                return;
            /// Already dropped: only a newer DDL entry re-tags the state. Live: unless a newer `UNDROP` applied.
            if (current.state == CatalogTableDropState::Dropped && (entry.empty() || !entryIsNewer(current.entry, entry)))
                return;
            if (current.state == CatalogTableDropState::Live && !entryIsNewer(current.entry, entry))
                return;

            Coordination::Requests ops;
            ops.emplace_back(zkutil::makeSetRequest(paths.dropped(), record.serialize(), stat.version));
            Coordination::Responses responses;
            const auto code = catalogTryMulti(CatalogWriteId::MTableDrop, zk, ops, responses);
            if (code == Coordination::Error::ZOK)
                return;
            if (code == Coordination::Error::ZBADVERSION || code == Coordination::Error::ZNONODE)
                continue;
            throw zkutil::KeeperException::fromPath(code, paths.dropped());
        }
    });
}

void markUndropped(const ZooKeeperGetter & get_zookeeper, const CatalogTablePaths & paths, const String & entry, size_t max_retries, LoggerPtr log)
{
    retryHardwareErrors(get_zookeeper, max_retries, log, "M-TABLE-UNDROP", [&](ZooKeeperWithFaultInjection & zk)
    {
        for (;;)
        {
            zk.sync(paths.dropped());
            String data;
            Coordination::Stat stat;
            if (!zk.tryGet(paths.dropped(), data, &stat))
            {
                if (!zk.exists(paths.root))
                    throw Exception(ErrorCodes::UNKNOWN_TABLE,
                        "Cannot UNDROP: the catalog {} of the table was purged by GC", paths.root);
                /// Never marked dropped (a node that had not executed the `DROP` yet): nothing to undo.
                return;
            }

            const auto current = CatalogDroppedRecord::parse(data);
            if (current.state == CatalogTableDropState::Purging)
                throw Exception(ErrorCodes::UNKNOWN_TABLE,
                    "Cannot UNDROP: GC is purging the catalog {} of the table", paths.root);
            if (current.state == CatalogTableDropState::Live || !entryIsNewer(current.entry, entry))
                return;

            Coordination::Requests ops;
            ops.emplace_back(zkutil::makeSetRequest(paths.dropped(), CatalogDroppedRecord{CatalogTableDropState::Live, entry}.serialize(), stat.version));
            Coordination::Responses responses;
            const auto code = catalogTryMulti(CatalogWriteId::MTableUndrop, zk, ops, responses);
            if (code == Coordination::Error::ZOK)
                return;
            /// Another node wrote it, or GC started the purge, meanwhile: decide again.
            if (code == Coordination::Error::ZBADVERSION)
                continue;
            if (code == Coordination::Error::ZNONODE)
                throw Exception(ErrorCodes::UNKNOWN_TABLE, "Cannot UNDROP: the catalog {} of the table was purged by GC", paths.root);
            throw zkutil::KeeperException::fromPath(code, paths.dropped());
        }
    });
}

}
