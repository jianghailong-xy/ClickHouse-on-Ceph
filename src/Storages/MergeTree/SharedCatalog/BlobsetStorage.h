#pragma once

#include <Storages/MergeTree/SharedCatalog/ICatalogMetaStore.h>
#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage_fwd.h>

#include <memory>

namespace DB::SharedCatalog
{

class RadosGcPools;

/// Where the objects of a blobset are, for GC: the object storage of the disk named in the blobset record, and the meta store
/// with its journal and manifests (design sections 5.3, 5.15).
struct BlobsetStorage
{
    ObjectStoragePtr object_storage;
    std::shared_ptr<ICatalogMetaStore> meta_store;
    /// Of a `rados` disk: its pools, with the objects of all tenants, and the RADOS namespace of the disk in them. The orphan scan
    /// walks the pools instead of `object_storage` and `meta_store`.
    std::shared_ptr<RadosGcPools> pools = nullptr;
    String pools_namespace = {};
};

}
