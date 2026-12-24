#pragma once

#include <Storages/MergeTree/SharedCatalog/ObjectListing.h>
#include <Storages/MergeTree/SharedCatalog/PartManifestStorePlain.h>
#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage_fwd.h>

namespace DB::SharedCatalog
{

using CatalogMap = MapWithMemoryTracking<String, String>;

class ICatalogMetaStore : public IPlainObjectStore
{
public:
    /// Atomic exclusive creation of an omap manifest on RADOS.
    virtual bool mapCreate(const String & key, const CatalogMap & entries, const String & payload) = 0;
    virtual void mapAppend(const String & key, const CatalogMap & entries) = 0;
    virtual CatalogMap mapRead(const String & key, const std::optional<VectorWithMemoryTracking<String>> & keys) = 0;
    /// Removes a keyed map with all its entries (GC removes the journal of a blobset, design section 5.6). Removing a
    /// map that does not exist is not an error. Returns the number of chunks or objects removed.
    virtual size_t mapRemove(const String & key) = 0;
    /// The keys of all objects below `directory`, at any depth, in no particular order. An object that is created or removed
    /// meanwhile may be missing. GC finds the snapshot objects of a table with it (design section 5.8).
    virtual VectorWithMemoryTracking<String> listKeys(const String & directory) = 0;
    /// The objects below `directory` with a key above `start_after`, in the order of their keys, at most `limit` of them; fewer
    /// mean that there are no more (`listObjectsAfter`).
    virtual VectorWithMemoryTracking<ListedObject> listPage(const String & directory, const String & start_after, size_t limit) = 0;
    /// Removes objects; a missing one is not an error.
    virtual void removeKeys(const VectorWithMemoryTracking<String> & keys) = 0;
    /// Names the place of the objects: two meta stores with the same identity are the same one.
    virtual String identity() const = 0;
    /// The value under `key` never decreases, whoever writes it and in whatever order.
    virtual void raiseMonotonic(const String & key, UInt64 value) = 0;
    virtual std::optional<UInt64> readMonotonic(const String & key) = 0;
};

/// Uses the configured object storage for both S3 and local blob storage.
std::shared_ptr<ICatalogMetaStore> createPlainCatalogMetaStore(ObjectStoragePtr storage, const String & catalog_root);

}
