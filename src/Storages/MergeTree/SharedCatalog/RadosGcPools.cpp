#include <Storages/MergeTree/SharedCatalog/RadosGcPools.h>

#include <Storages/MergeTree/SharedCatalog/CatalogMetaStoreRados.h>

#include <Disks/DiskObjectStorage/ObjectStorages/Rados/RadosMetaObjects.h>
#include <Common/CurrentMetrics.h>
#include <Common/Exception.h>
#include <Common/ThreadPool.h>

#include <algorithm>

namespace DB::ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

namespace DB::SharedCatalog
{

namespace
{

/// Objects per request of a listing.
constexpr size_t LIST_BATCH = 1000;
constexpr UInt64 MAX_SLICES = 1 << 20;

}

RadosGcPools::RadosGcPools(RadosClusterPtr cluster_, String data_pool_, String meta_pool_, size_t max_inflight_ops_)
    : cluster(std::move(cluster_))
    , data_pool(std::move(data_pool_))
    , meta_pool(std::move(meta_pool_))
    , max_inflight_ops(max_inflight_ops_)
    , pools_identity(fmt::format("rados://{}/{}+{}", cluster->getFSID(), data_pool, meta_pool))
{
}

UInt64 RadosGcPools::sliceCount(Pool pool, UInt64 objects_per_slice) const
{
    const UInt64 objects = cluster->getPoolObjectCount(cluster->getIoCtx(pool == Pool::Data ? data_pool : meta_pool, LIBRADOS_ALL_NSPACES));
    return std::clamp<UInt64>(objects / objects_per_slice + (objects % objects_per_slice != 0), 1, MAX_SLICES);
}

VectorWithMemoryTracking<VectorWithMemoryTracking<RadosListedObject>>
RadosGcPools::listSlices(Pool pool, UInt64 first_slice, size_t count, UInt64 slice_count) const
{
    const String & pool_name = pool == Pool::Data ? data_pool : meta_pool;
    const auto ioctx = cluster->getIoCtx(pool_name, LIBRADOS_ALL_NSPACES);
    const String description = fmt::format("rados://{}/{}/<all namespaces>", cluster->getFSID(), pool_name);

    VectorWithMemoryTracking<VectorWithMemoryTracking<RadosListedObject>> result(count);
    const auto list = [&](size_t i)
    {
        RadosObjectLister lister(cluster, ioctx, first_slice + i, slice_count, description);
        while (lister.nextBatch(result[i], LIST_BATCH))
        {
        }
    };
    if (count == 1)
    {
        list(0);
        return result;
    }

    /// Declared after everything that its jobs use.
    ThreadPool threads(CurrentMetrics::end(), CurrentMetrics::end(), CurrentMetrics::end(), count);
    for (size_t i = 0; i < count; ++i)
        threads.scheduleOrThrowOnError([&list, i] { list(i); });
    threads.wait();
    return result;
}

std::shared_ptr<ICatalogMetaStore> RadosGcPools::metaStore(const String & nspace) const
{
    return createRadosCatalogMetaStore(cluster, {.pool = meta_pool, .nspace = nspace, .max_inflight_ops = max_inflight_ops});
}

void RadosGcPools::removeRawObjects(const String & nspace, const VectorWithMemoryTracking<String> & names) const
{
    /// With the size 0, a removal is one request, for exactly the RADOS object of that name.
    VectorWithMemoryTracking<RadosStripedObjects::Removal> removals;
    removals.reserve(names.size());
    for (const auto & name : names)
        removals.push_back({name, 0});
    const RadosStripedObjects objects(
        cluster, cluster->getIoCtx(data_pool, nspace), /*stripe_size_=*/ 1, fmt::format("rados://{}/{}/{}", cluster->getFSID(), data_pool, nspace));
    objects.remove(removals, max_inflight_ops, [](size_t) {});
}

size_t RadosGcPools::removeMetaObjectsWrittenBefore(
    const String & nspace, const VectorWithMemoryTracking<String> & keys, Int64 before_ms) const
{
    const RadosMetaObjects objects(
        cluster, cluster->getIoCtx(meta_pool, nspace), fmt::format("rados://{}/{}/{}", cluster->getFSID(), meta_pool, nspace));
    VectorWithMemoryTracking<String> old;
    for (const auto & key : keys)
        if (const auto written_ms = objects.lastModifiedMilliseconds(key); written_ms && *written_ms < before_ms)
            old.push_back(key);
    metaStore(nspace)->removeKeys(old);
    return old.size();
}

std::shared_ptr<RadosGcPools> createRadosGcPools(const RadosObjectStorage & storage)
{
    if (!storage.isForGc())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The pools of the disk `{}` for GC need the cephx user of GC", storage.getDiskName());
    const auto & settings = storage.getSettings();
    return std::make_shared<RadosGcPools>(
        storage.getStripedObjects().getCluster(), settings.data_pool, settings.meta_pool, settings.max_inflight_ops);
}

}
