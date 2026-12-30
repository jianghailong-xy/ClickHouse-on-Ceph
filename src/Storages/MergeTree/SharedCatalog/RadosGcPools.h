#pragma once

#include <Disks/DiskObjectStorage/ObjectStorages/Rados/RadosObjectStorage.h>
#include <Storages/MergeTree/SharedCatalog/ICatalogMetaStore.h>

#include <memory>

namespace DB::SharedCatalog
{

/// The data pool and the meta pool of a `rados` disk as the garbage collection sees them (work item `P3.2`; design sections 4.6, 4.10,
/// 5.6): with its own cephx user, and in the namespaces of all tenants. The orphan scan walks each pool once for all tables, because a
/// namespace is only a filter: the listing of one tenant walks the objects of all of them. Thread-safe.
class RadosGcPools
{
public:
    enum class Pool : UInt8
    {
        Data,
        Meta,
    };

    /// `cluster_` is a connection of the GC user.
    RadosGcPools(RadosClusterPtr cluster_, String data_pool_, String meta_pool_, size_t max_inflight_ops_);

    /// Two objects with the same identity are the same pools.
    const String & identity() const { return pools_identity; }

    /// How many slices of about `objects_per_slice` objects the pool has now, at least 1. A walk keeps the number that it began with.
    UInt64 sliceCount(Pool pool, UInt64 objects_per_slice) const;

    /// Every RADOS object of the slices from `first_slice` to `first_slice + count - 1` of `slice_count`, in all namespaces, one vector per
    /// slice: heads and stripes of blobs alike. The slices are listed in parallel.
    VectorWithMemoryTracking<VectorWithMemoryTracking<RadosListedObject>>
    listSlices(Pool pool, UInt64 first_slice, size_t count, UInt64 slice_count) const;

    /// The meta store of the tenant with the namespace `nspace`.
    std::shared_ptr<ICatalogMetaStore> metaStore(const String & nspace) const;

    /// Removes RADOS objects of the data pool by their names, so a blob whose head was never written is removed stripe by stripe.
    /// A missing object is not an error.
    void removeRawObjects(const String & nspace, const VectorWithMemoryTracking<String> & names) const;

    /// Of the objects `keys` of the meta pool, removes those that were last written before `before_ms`, by the clock of the client that wrote
    /// them. Returns their number.
    size_t removeMetaObjectsWrittenBefore(const String & nspace, const VectorWithMemoryTracking<String> & keys, Int64 before_ms) const;

private:
    const RadosClusterPtr cluster;
    const String data_pool;
    const String meta_pool;
    const size_t max_inflight_ops;
    const String pools_identity;
};

/// The pools of `storage`, which must be the object storage of GC (`RadosObjectStorage::getGcObjectStorage`).
std::shared_ptr<RadosGcPools> createRadosGcPools(const RadosObjectStorage & storage);

}
