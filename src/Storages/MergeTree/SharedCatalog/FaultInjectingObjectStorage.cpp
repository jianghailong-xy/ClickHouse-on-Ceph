#include <Storages/MergeTree/SharedCatalog/FaultInjectingObjectStorage.h>

#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Disks/DiskObjectStorage/ObjectStorages/ObjectStorageIterator.h>
#include <IO/ReadBufferFromFileBase.h>
#include <IO/WriteBufferFromFileDecorator.h>

#include <algorithm>

namespace DB
{

namespace ErrorCodes
{
    extern const int ABORTED;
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
    fiu_do_on(FailPoints::scmt_object_storage_read_error,
    {
        throw Exception(ErrorCodes::ABORTED, "Injected object storage read error for {}", object.remote_path);
    });
    return underlying->readObject(object, read_settings, read_hint, use_external_buffer, restrict_seek);
}

std::unique_ptr<WriteBufferFromFileBase> FaultInjectingObjectStorage::writeObject(
    const StoredObject & object,
    WriteMode mode,
    std::optional<ObjectAttributes> attributes,
    size_t buf_size,
    const WriteSettings & write_settings)
{
    fiu_do_on(FailPoints::scmt_object_storage_write_error,
    {
        throw Exception(ErrorCodes::ABORTED, "Injected object storage write error for {}", object.remote_path);
    });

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
    underlying->removeObjectIfExists(object);
}

void FaultInjectingObjectStorage::removeObjectsIfExist(const StoredObjects & objects, StoredObjects * successful_objects)
{
    fiu_do_on(FailPoints::scmt_object_storage_delete_error,
    {
        throw Exception(ErrorCodes::ABORTED, "Injected object storage batch delete error");
    });
    underlying->removeObjectsIfExist(objects, successful_objects);
}

}
