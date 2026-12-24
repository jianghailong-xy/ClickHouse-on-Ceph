#include <Storages/MergeTree/SharedCatalog/ObjectListing.h>

#include <Common/Exception.h>
#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage.h>
#include <Storages/MergeTree/SharedCatalog/FaultInjectingObjectStorage.h>

#include <algorithm>

namespace DB::ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
}

namespace DB::SharedCatalog
{

namespace
{

ListedObject toListedObject(const RelativePathWithMetadataPtr & entry)
{
    if (!entry->metadata || !entry->metadata->is_last_modified_known)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The listing has no modification time of `{}`", entry->getPath());
    return {entry->getPath(), static_cast<Int64>(entry->metadata->last_modified.epochMicroseconds() / 1000)};
}

}

VectorWithMemoryTracking<ListedObject>
listObjectsAfter(const ObjectStoragePtr & storage, const String & prefix, const String & start_after, size_t limit)
{
    const auto raw = unwrapUnderlyingObjectStorage(storage);
    VectorWithMemoryTracking<ListedObject> result;

    if (raw->getType() == ObjectStorageType::Local)
    {
        RelativePathsWithMetadata entries;
        raw->listObjects(prefix, entries, 0);
        for (const auto & entry : entries)
        {
            /// `LocalObjectStorage` stages an object that it creates exclusively next to its place.
            if (entry->getPath() > start_after && !entry->getPath().contains("/.tmp_"))
                result.push_back(toListedObject(entry));
        }
        std::ranges::sort(result, {}, &ListedObject::key);
        if (result.size() > limit)
            result.resize(limit);
        return result;
    }

    if (raw->getType() != ObjectStorageType::S3)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Listing the objects of {} in pages is not supported", raw->getName());

    String token;
    while (result.size() < limit)
    {
        const size_t max_keys = std::min<size_t>(limit - result.size(), 1000);
        auto page = raw->listObjectsSingleLevel(prefix, /*delimiter=*/ "", max_keys, /*with_tags=*/ false, start_after, token);
        for (const auto & entry : page.objects)
            result.push_back(toListedObject(entry));
        if (!page.is_truncated)
            break;
        token = std::move(page.next_continuation_token);
    }
    return result;
}

}
