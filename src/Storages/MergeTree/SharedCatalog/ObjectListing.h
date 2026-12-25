#pragma once

#include <Common/VectorWithMemoryTracking.h>
#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage_fwd.h>
#include <base/types.h>

#include <optional>

namespace DB::SharedCatalog
{

struct ListedObject
{
    String key;
    /// The clock of the object storage; on RADOS, of the client that wrote the object. Unset if it was not asked for.
    std::optional<Int64> last_modified_ms;
};

/// The objects whose key starts with `prefix` and is above `start_after`, in the order of their keys, at most `limit` of
/// them; fewer mean that there are no more. A caller that goes on after the last key sees every object that exists during
/// the whole listing, and keeps nothing open in between. For `Local`, `prefix` is a directory, and every page lists it
/// again. Throws `NOT_IMPLEMENTED` for storages other than `S3` and `Local`.
VectorWithMemoryTracking<ListedObject>
listObjectsAfter(const ObjectStoragePtr & storage, const String & prefix, const String & start_after, size_t limit);

}
