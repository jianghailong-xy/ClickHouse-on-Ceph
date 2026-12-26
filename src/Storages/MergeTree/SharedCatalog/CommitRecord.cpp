#include <Storages/MergeTree/SharedCatalog/CommitRecord.h>

#include <Storages/MergeTree/SharedCatalog/Blobset.h>
#include <Storages/MergeTree/SharedCatalog/CatalogPaths.h>

#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/logger_useful.h>
#include <Core/UUID.h>

namespace DB
{
namespace ErrorCodes
{
    extern const int FAULT_INJECTED;
}

namespace FailPoints
{
    extern const char scmt_commit_record_before_write[];
    extern const char scmt_commit_record_write_error[];
}
}

namespace DB::SharedCatalog
{

namespace
{

/// Within this time since before the commit, the Keeper servers cannot have been stopped, given an older state and started again
/// (protocol section 8.11). Only for a slower commit the blobsets are read again.
constexpr UInt64 KEEPER_CANNOT_BE_RESTORED_WITHIN_MS = 1000;

String commitRecordKey(const UUID & blobset)
{
    return "commits/" + toString(blobset);
}

}

CommitRecorder::CommitRecorder(
    ICatalogMetaStore & meta_store_, String root_, ZooKeeperGetter get_zookeeper_, size_t max_retries_, int unknown_status_error_code_)
    : meta_store(meta_store_)
    , root(std::move(root_))
    , get_zookeeper(std::move(get_zookeeper_))
    , max_retries(max_retries_)
    , unknown_status_error_code(unknown_status_error_code_)
    , log(getLogger("SharedCatalogCommitRecorder"))
{
}

bool CommitRecorder::exists(ICatalogMetaStore & meta_store, const UUID & blobset)
{
    return meta_store.size(commitRecordKey(blobset)).has_value();
}

void CommitRecorder::remove(ICatalogMetaStore & meta_store, const UUID & blobset)
{
    meta_store.removeKeys({commitRecordKey(blobset)});
}

void CommitRecorder::record(const VectorWithMemoryTracking<UUID> & blobsets)
{
    if (blobsets.empty())
        return;

    FailPointInjection::pauseFailPoint(FailPoints::scmt_commit_record_before_write);

    for (const auto & blobset : blobsets)
    {
        try
        {
            fiu_do_on(FailPoints::scmt_commit_record_write_error,
            {
                throw Exception(ErrorCodes::FAULT_INJECTED, "Injected failure of the write of a commit record");
            });
            /// It may exist: the repetition of an insert records the commit of the first one again.
            meta_store.putIfAbsent(commitRecordKey(blobset), "format version: 1\nroot: " + root + "\n");
        }
        catch (...)
        {
            throw Exception(unknown_status_error_code,
                "Blobset {} was committed to the catalog, but its commit record was not written, so a restore of Keeper could lose the data: {}",
                blobset, getCurrentExceptionMessage(/*with_stacktrace=*/ false));
        }
    }

    if (since_before_commit.elapsedMilliseconds() >= KEEPER_CANNOT_BE_RESTORED_WITHIN_MS)
        confirm(blobsets);
}

void CommitRecorder::confirm(const VectorWithMemoryTracking<UUID> & blobsets) const
{
    for (const auto & blobset : blobsets)
    {
        const String path = CatalogPaths::blobsetPath(root, blobset);
        String data;
        bool found = false;
        for (size_t attempt = 0;; ++attempt)
        {
            try
            {
                const auto zookeeper = get_zookeeper();
                zookeeper->sync(path);
                found = zookeeper->tryGet(path, data);
                break;
            }
            catch (const Coordination::Exception & e)
            {
                if (!Coordination::isHardwareError(e.code))
                    throw;
                if (attempt >= max_retries)
                    throw Exception(unknown_status_error_code,
                        "Blobset {} was committed to the catalog, but it could not be read again after its commit record was written: {}",
                        blobset, e.message());
                LOG_INFO(log, "Reading blobset {} again after a failure of Keeper: {}", blobset, e.message());
            }
        }

        /// A blobset that is gone may have been merged and collected, or abandoned and deleted after a restore of Keeper. Nothing
        /// tells which, so the outcome is unknown.
        const auto state = found ? std::optional(Blobset::parseState(data)) : std::nullopt;
        if (state != BlobsetState::Committed && state != BlobsetState::Deleting)
            throw Exception(unknown_status_error_code,
                "Blobset {} was committed to the catalog, but {}: Keeper was restored from an older state, or the commit took too long. "
                "The outcome is unknown",
                blobset, found ? fmt::format("its state is `{}` now", static_cast<char>(*state)) : "it does not exist any more");
    }
}

}
