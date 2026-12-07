#pragma once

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
    virtual void raiseMonotonic(const String & key, UInt64 value) = 0;
    virtual std::optional<UInt64> readMonotonic(const String & key) = 0;
};

/// Uses the configured object storage for both S3 and local blob storage.
std::shared_ptr<ICatalogMetaStore> createPlainCatalogMetaStore(ObjectStoragePtr storage, const String & catalog_root);

}
