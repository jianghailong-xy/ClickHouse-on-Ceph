#include <Storages/MergeTree/SharedCatalog/FaultInjectingObjectStorage.h>

#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Disks/DiskObjectStorage/ObjectStorages/ObjectStorageIterator.h>
#include <Disks/DiskObjectStorage/ObjectStorages/Rados/RadosException.h>
#include <IO/ReadBufferFromFileBase.h>
#include <IO/ReadBufferFromFileDecorator.h>
#include <IO/SwapHelper.h>
#include <IO/WriteBufferFromFileDecorator.h>

#include <algorithm>

namespace DB
{

namespace ErrorCodes
{
    extern const int ABORTED;
    extern const int FILE_DOESNT_EXIST;
    extern const int MEMORY_LIMIT_EXCEEDED;
    extern const int QUERY_WAS_CANCELLED;
    extern const int SCMT_BLOB_MISSING;
}

namespace FailPoints
{
    extern const char scmt_object_storage_write_error[];
    extern const char scmt_object_storage_write_lost_reply[];
    extern const char scmt_object_storage_read_error[];
    extern const char scmt_object_storage_delete_error[];
    extern const char scmt_object_storage_list_omit_recent[];
}

}

namespace DB::SharedCatalog
{

namespace
{

/// The objects that GC writes for itself (`GcMetaState`, `OrphanScanner`). A round in the background writes them at any time,
/// so it would consume a `ONCE` failpoint that a test armed for its own operation.
bool isGcState(const String & path)
{
    return path.contains("scmt/meta/gc_state/") || path.contains("scmt/meta/tombstones/") || path.contains("scmt/meta/orphans/");
}

/// Called while an exception of a read of `object` is handled. If the object does not exist, throws the retryable
/// `SCMT_BLOB_MISSING` instead (design section 5.6: a blob missing on read raises a retryable exception and never
/// marks a part broken). Otherwise, or if the existence cannot be checked, rethrows the original exception.
[[noreturn]] void rethrowReadError(const IObjectStorage & storage, const StoredObject & object)
{
    const auto original = std::current_exception();
    bool stripe_missing = false;
    try
    {
        throw;
    }
    catch (const RadosException & e)
    {
        /// A stripe of the blob does not exist. `exists` would only look at the head, which has the first stripe.
        stripe_missing = e.code() == ErrorCodes::FILE_DOESNT_EXIST;
    }
    catch (const Exception & e)
    {
        /// Not an error of the object: nothing to check.
        if (e.code() == ErrorCodes::MEMORY_LIMIT_EXCEEDED || e.code() == ErrorCodes::QUERY_WAS_CANCELLED)
            throw;
    }
    catch (...) // NOLINT(bugprone-empty-catch): every other error is checked below
    {
    }

    bool exists = true;
    try
    {
        exists = !stripe_missing && storage.exists(object);
    }
    catch (...)
    {
        /// The existence is unknown: report the read error as it is, never guess that the blob is missing.
        std::rethrow_exception(original);
    }
    if (exists)
        std::rethrow_exception(original);

    throw Exception(ErrorCodes::SCMT_BLOB_MISSING,
        "Blob {} does not exist in the object storage: its part was removed from the catalog and collected after this "
        "query started, or the object storage lost it. The part is not marked broken; retry the query. The read failed with: {}",
        object.remote_path, getExceptionMessage(original, /*with_stacktrace=*/ false));
}

/// Translates the read errors of a blob that does not exist (see `rethrowReadError`), for reads that fail after the
/// object was opened.
class MissingBlobCheckingReadBuffer final : public ReadBufferFromFileDecorator
{
public:
    MissingBlobCheckingReadBuffer(
        std::unique_ptr<ReadBufferFromFileBase> impl_,
        ObjectStoragePtr storage_,
        StoredObject object_,
        bool use_external_buffer_)
        : ReadBufferFromFileDecorator(std::move(impl_), object_.local_path)
        , storage(std::move(storage_))
        , object(std::move(object_))
        , use_external_buffer(use_external_buffer_)
    {
    }

    bool supportsExternalBufferMode() const override
    {
        return use_external_buffer && impl->supportsExternalBufferMode();
    }

    bool nextImpl() override
    {
        try
        {
            return ReadBufferFromFileDecorator::nextImpl();
        }
        catch (...)
        {
            rethrowReadError(*storage, object);
        }
    }

    off_t seek(off_t off, int whence) override
    {
        try
        {
            return ReadBufferFromFileDecorator::seek(off, whence);
        }
        catch (...)
        {
            rethrowReadError(*storage, object);
        }
    }

    size_t readBigAt(char * to, size_t n, size_t offset, const std::function<bool(size_t)> & progress_callback) const override
    {
        try
        {
            return ReadBufferFromFileDecorator::readBigAt(to, n, offset, progress_callback);
        }
        catch (...)
        {
            rethrowReadError(*storage, object);
        }
    }

    size_t getFileOffsetOfBufferEnd() const override { return impl->getFileOffsetOfBufferEnd(); }
    bool supportsRightBoundedReads() const override { return impl->supportsRightBoundedReads(); }
    bool checkIfActuallySeekable() override { return impl->checkIfActuallySeekable(); }
    String getInfoForLog() override { return impl->getInfoForLog(); }
    bool isSeekCheap() override { return impl->isSeekCheap(); }
    bool isContentCached(size_t offset, size_t size) override { return impl->isContentCached(offset, size); }
    bool isRangeCachedLocally(size_t offset, size_t size) const override { return impl->isRangeCachedLocally(offset, size); }

    void setReadUntilPosition(size_t position) override
    {
        try
        {
            SwapHelper swap(*this, *impl);
            impl->setReadUntilPosition(position);
        }
        catch (...)
        {
            rethrowReadError(*storage, object);
        }
    }

    void setReadUntilEnd() override
    {
        try
        {
            SwapHelper swap(*this, *impl);
            impl->setReadUntilEnd();
        }
        catch (...)
        {
            rethrowReadError(*storage, object);
        }
    }

private:
    const ObjectStoragePtr storage;
    const StoredObject object;
    const bool use_external_buffer;
};

class LostReplyWriteBuffer final : public WriteBufferFromFileDecorator
{
public:
    LostReplyWriteBuffer(std::unique_ptr<WriteBuffer> impl_, String path_)
        : WriteBufferFromFileDecorator(std::move(impl_))
        , path(std::move(path_))
    {
    }

private:
    void finalizeImpl() override
    {
        WriteBufferFromFileDecorator::finalizeImpl();
        if (isGcState(path))
            return;
        fiu_do_on(FailPoints::scmt_object_storage_write_lost_reply,
        {
            throw Exception(ErrorCodes::ABORTED, "Injected object storage lost write reply after persisting {}", path);
        });
    }

    String path;
};

class FilteringObjectStorageIterator final : public IObjectStorageIterator
{
public:
    FilteringObjectStorageIterator(ObjectStorageIteratorPtr inner_, std::function<bool(const std::string &)> omit_)
        : inner(std::move(inner_))
        , omit(std::move(omit_))
    {
        advance();
    }

    void next() override
    {
        inner->next();
        advance();
    }

    bool isValid() override { return inner->isValid(); }

    RelativePathWithMetadataPtr current() override { return inner->current(); }

    std::optional<RelativePathsWithMetadata> getCurrentBatchAndScheduleNext() override
    {
        while (auto batch = inner->getCurrentBatchAndScheduleNext())
        {
            std::erase_if(*batch, [&](const auto & entry) { return omit(entry->getPath()); });
            if (!batch->empty())
                return batch;
        }
        return std::nullopt;
    }

    size_t getAccumulatedSize() const override { return inner->getAccumulatedSize(); }

private:
    void nextBatch() override
    {
        while (inner->isValid())
            inner->next();
    }

    RelativePathsWithMetadata currentBatch() override
    {
        RelativePathsWithMetadata result;
        while (inner->isValid())
        {
            result.push_back(inner->current());
            inner->next();
            advance();
        }
        return result;
    }

    void advance()
    {
        while (inner->isValid() && omit(inner->current()->getPath()))
            inner->next();
    }

    ObjectStorageIteratorPtr inner;
    std::function<bool(const std::string &)> omit;
};

}

FaultInjectingObjectStorage::FaultInjectingObjectStorage(ObjectStoragePtr underlying_)
    : underlying(std::move(underlying_))
{
}

void FaultInjectingObjectStorage::clearRecentWrites()
{
    std::lock_guard lock(recent_mutex);
    recent_writes.clear();
}

bool FaultInjectingObjectStorage::isOmittedFromListing(const std::string & path) const
{
    bool omit_recent = false;
    fiu_do_on(FailPoints::scmt_object_storage_list_omit_recent, { omit_recent = true; });
    if (!omit_recent)
        return false;
    std::lock_guard lock(recent_mutex);
    return recent_writes.contains(path);
}

void FaultInjectingObjectStorage::listObjects(const std::string & path, RelativePathsWithMetadata & children, size_t max_keys) const
{
    underlying->listObjects(path, children, max_keys);
    bool omit_recent = false;
    fiu_do_on(FailPoints::scmt_object_storage_list_omit_recent, { omit_recent = true; });
    if (!omit_recent)
        return;

    std::lock_guard lock(recent_mutex);
    std::erase_if(children, [&](const auto & entry) { return recent_writes.contains(entry->getPath()); });
}

ObjectStorageIteratorPtr FaultInjectingObjectStorage::iterate(
    const std::string & path_prefix,
    size_t max_keys,
    bool with_tags,
    const std::optional<std::string> & start_after) const
{
    auto inner = underlying->iterate(path_prefix, max_keys, with_tags, start_after);
    bool omit_recent = false;
    fiu_do_on(FailPoints::scmt_object_storage_list_omit_recent, { omit_recent = true; });
    if (!omit_recent)
        return inner;

    return std::make_shared<FilteringObjectStorageIterator>(
        std::move(inner),
        [this](const std::string & entry_path) { return isOmittedFromListing(entry_path); });
}

std::unique_ptr<ReadBufferFromFileBase> FaultInjectingObjectStorage::readObject(
    const StoredObject & object,
    const ReadSettings & read_settings,
    std::optional<size_t> read_hint,
    bool use_external_buffer,
    bool restrict_seek) const
{
    if (!isGcState(object.remote_path))
    {
        fiu_do_on(FailPoints::scmt_object_storage_read_error,
        {
            throw Exception(ErrorCodes::ABORTED, "Injected object storage read error for {}", object.remote_path);
        });
    }
    std::unique_ptr<ReadBufferFromFileBase> impl;
    try
    {
        impl = underlying->readObject(object, read_settings, read_hint, use_external_buffer, restrict_seek);
    }
    catch (...)
    {
        rethrowReadError(*underlying, object);
    }
    return std::make_unique<MissingBlobCheckingReadBuffer>(std::move(impl), underlying, object, use_external_buffer);
}

void FaultInjectingObjectStorage::prepareRead(
    ObjectStoragePtr storage,
    const StoredObjects & objects,
    const ReadSettings & read_settings,
    std::optional<size_t> read_hint,
    ReadPipeline & pipeline) const
{
    underlying->prepareRead(std::move(storage), objects, read_settings, read_hint, pipeline);
}

std::unique_ptr<WriteBufferFromFileBase> FaultInjectingObjectStorage::writeObject(
    const StoredObject & object,
    WriteMode mode,
    std::optional<ObjectAttributes> attributes,
    size_t buf_size,
    const WriteSettings & write_settings)
{
    if (!isGcState(object.remote_path))
    {
        fiu_do_on(FailPoints::scmt_object_storage_write_error,
        {
            throw Exception(ErrorCodes::ABORTED, "Injected object storage write error for {}", object.remote_path);
        });
    }

    auto out = underlying->writeObject(object, mode, std::move(attributes), buf_size, write_settings);

    bool track_recent = false;
    fiu_do_on(FailPoints::scmt_object_storage_list_omit_recent, { track_recent = true; });
    if (track_recent)
    {
        std::lock_guard lock(recent_mutex);
        recent_writes.insert(object.remote_path);
        const String prefix = underlying->getCommonKeyPrefix();
        if (!prefix.empty())
            recent_writes.insert((std::filesystem::path(prefix) / object.remote_path).lexically_normal().string());
    }

    /// Always wrap with `LostReplyWriteBuffer` only when a failpoint is registered, to keep the hot path zero-overhead.
    if (FailPointInjection::hasAnyFailPointBeenRegistered())
        return std::make_unique<LostReplyWriteBuffer>(std::move(out), object.remote_path);
    return out;
}

void FaultInjectingObjectStorage::removeObjectIfExists(const StoredObject & object)
{
    fiu_do_on(FailPoints::scmt_object_storage_delete_error,
    {
        throw Exception(ErrorCodes::ABORTED, "Injected object storage delete error for {}", object.remote_path);
    });
    for (auto storage = underlying; storage; storage = storage->getUnderlying())
        storage->removeObjectIfExists(object);
}

void FaultInjectingObjectStorage::removeObjectsIfExist(const StoredObjects & objects, StoredObjects * successful_objects)
{
    fiu_do_on(FailPoints::scmt_object_storage_delete_error,
    {
        throw Exception(ErrorCodes::ABORTED, "Injected object storage batch delete error");
    });
    /// `CachedObjectStorage::removeObjectsIfExist` only evicts the local cache and marks every object
    /// successful; pass `successful_objects` only to the innermost backing storage layer.
    for (auto storage = underlying; storage; storage = storage->getUnderlying())
    {
        auto next = storage->getUnderlying();
        storage->removeObjectsIfExist(objects, next ? nullptr : successful_objects);
    }
}

ObjectStoragePtr unwrapUnderlyingObjectStorage(ObjectStoragePtr storage)
{
    while (storage)
    {
        auto next = storage->getUnderlying();
        if (!next)
            break;
        storage = std::move(next);
    }
    return storage;
}

}
