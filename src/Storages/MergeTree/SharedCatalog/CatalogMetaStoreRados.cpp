#include <Storages/MergeTree/SharedCatalog/CatalogMetaStoreRados.h>

#include <Storages/MergeTree/SharedCatalog/FaultInjectingObjectStorage.h>

#include <Common/Exception.h>
#include <Disks/DiskObjectStorage/ObjectStorages/Rados/RadosMetaObjects.h>
#include <Disks/DiskObjectStorage/ObjectStorages/Rados/RadosObjectStorage.h>
#include <IO/ReadHelpers.h>

#include <algorithm>

namespace DB::ErrorCodes
{
    extern const int ACCESS_DENIED;
    extern const int BAD_ARGUMENTS;
    extern const int CANNOT_READ_ALL_DATA;
    extern const int CORRUPTED_DATA;
    extern const int FILE_DOESNT_EXIST;
    extern const int TABLE_IS_READ_ONLY;
}

namespace DB::SharedCatalog
{
namespace
{

constexpr auto MONOTONIC_ENTRY = "value";

/// Objects per request of a listing.
constexpr size_t LIST_BATCH = 1000;
/// A page of a listing walks at least one slice of the pool.
constexpr UInt64 MAX_SLICES = 1 << 20;

class CatalogMetaStoreRados final : public ICatalogMetaStore
{
public:
    CatalogMetaStoreRados(std::shared_ptr<RadosCluster> cluster_, RadosCatalogMetaStoreSettings settings_)
        : settings(std::move(settings_))
        , objects(
            cluster_, cluster_->getIoCtx(settings.pool, settings.nspace),
            fmt::format("rados://{}/{}/{}", cluster_->getFSID(), settings.pool, settings.nspace))
        /// Used for removals only: an object of the meta store is one RADOS object, so the stripe size does not matter.
        , removals(cluster_, objects.getIoCtx(), /*stripe_size_=*/ 1, objects.getDescription())
    {
    }

    bool putIfAbsent(const String & key, const String & bytes) override { return createIndexed(key, bytes, {}); }

    std::optional<UInt64> size(const String & key) override { return objects.size(key); }

    std::optional<String> get(const String & key) override
    {
        const auto length = objects.size(key);
        if (!length)
            return {};
        return objects.read(key, 0, *length);
    }

    String getRange(const String & key, UInt64 offset, UInt64 length) override
    {
        const auto object_size = objects.size(key);
        if (!object_size)
            throw Exception(ErrorCodes::FILE_DOESNT_EXIST, "Missing catalog object {}", key);
        if (offset > *object_size || length > *object_size - offset)
            throw Exception(ErrorCodes::CANNOT_READ_ALL_DATA, "Range outside catalog object {}", key);
        return objects.read(key, offset, length);
    }

    bool remove(const String & key) override
    {
        checkRemovable(key);
        const bool removed = objects.remove(key);
        if (const auto indexed = Indexed::tryParse(key))
            objects.removeOmapEntries(indexed->index, {indexed->name});
        return removed;
    }

    bool hasNativeMaps() const override { return true; }

    bool mapCreate(const String & key, const CatalogMap & entries, const String & payload) override { return createIndexed(key, payload, entries); }

    void mapAppend(const String & key, const CatalogMap & entries) override
    {
        checkWritable();
        objects.setOmap(key, entries);
    }

    CatalogMap mapRead(const String & key, const std::optional<VectorWithMemoryTracking<String>> & keys) override
    {
        auto entries = keys ? objects.getOmapByNames(key, *keys) : objects.getOmap(key);
        return entries ? std::move(*entries) : CatalogMap{};
    }

    size_t mapRemove(const String & key) override { return remove(key) ? 1 : 0; }

    VectorWithMemoryTracking<String> listKeys(const String & directory) override
    {
        VectorWithMemoryTracking<String> keys;
        if (Indexed::isIndex(directory))
        {
            for (const auto & [name, _] : mapRead(directory, std::nullopt))
                keys.push_back(directory + "/" + name);
            return keys;
        }
        String cursor;
        do
        {
            auto page = listPage(directory, cursor, LIST_BATCH, /*with_time=*/ false);
            for (auto & object : page.objects)
                keys.push_back(std::move(object.key));
            cursor = std::move(page.next);
        } while (!cursor.empty());
        return keys;
    }

    ListedPage listPage(const String & directory, const String & cursor, size_t limit, bool with_time) override
    {
        if (limit == 0)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "A page of the listing of `{}` must have a positive size", directory);

        /// The slices divide the hash space, not the PGs, so a cursor also stays valid when the number of PGs changes.
        UInt64 slice = 0;
        UInt64 slice_count = 0;
        if (cursor.empty())
        {
            const UInt64 pool_objects = objects.getCluster()->getPoolObjectCount(objects.getIoCtx());
            slice_count = std::clamp<UInt64>(pool_objects / limit + (pool_objects % limit != 0), 1, MAX_SLICES);
        }
        else
        {
            const auto separator = cursor.find('/');
            if (separator == String::npos || !tryParse(slice, std::string_view(cursor).substr(0, separator))
                || !tryParse(slice_count, std::string_view(cursor).substr(separator + 1)) || slice >= slice_count)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid cursor `{}` of a listing of `{}`", cursor, directory);
        }

        ListedPage page;
        const String prefix = directory + "/";
        RadosObjectLister lister(objects.getCluster(), objects.getIoCtx(), slice, slice_count, objects.getDescription());
        VectorWithMemoryTracking<RadosListedObject> batch;
        while (lister.nextBatch(batch, LIST_BATCH))
        {
            page.walked += batch.size();
            for (auto & object : batch)
                if (object.key.starts_with(prefix))
                    page.objects.push_back({std::move(object.key), {}});
            batch.clear();
        }
        if (with_time)
        {
            for (auto & object : page.objects)
                object.last_modified_ms = objects.lastModifiedMilliseconds(object.key);
            /// Removed since the listing.
            std::erase_if(page.objects, [](const auto & object) { return !object.last_modified_ms; });
        }
        if (slice + 1 < slice_count)
            page.next = fmt::format("{}/{}", slice + 1, slice_count);
        return page;
    }

    void removeKeys(const VectorWithMemoryTracking<String> & keys) override
    {
        if (keys.empty())
            return;
        checkRemovable(keys.front());
        VectorWithMemoryTracking<RadosStripedObjects::Removal> to_remove;
        MapWithMemoryTracking<String, VectorWithMemoryTracking<String>> index_entries;
        to_remove.reserve(keys.size());
        for (const auto & key : keys)
        {
            /// With a known size of one stripe, the removal is one request.
            to_remove.push_back({key, 0});
            if (auto indexed = Indexed::tryParse(key))
                index_entries[indexed->index].push_back(std::move(indexed->name));
        }
        removals.remove(to_remove, settings.max_inflight_ops, [](size_t) {});
        for (const auto & [index, names] : index_entries)
            objects.removeOmapEntries(index, names);
    }

    size_t removeDirectory(const String & directory) override
    {
        const auto keys = listKeys(directory);
        removeKeys(keys);
        if (Indexed::isIndex(directory))
            objects.remove(directory);
        return keys.size();
    }

    String identity() const override { return objects.getDescription(); }

    void raiseMonotonic(const String & key, UInt64 value) override
    {
        checkWritable();
        /// Of the same length, so the values compare as their text.
        objects.raiseOmapEntry(key, MONOTONIC_ENTRY, fmt::format("{:020}", value));
    }

    std::optional<UInt64> readMonotonic(const String & key) override
    {
        const auto entries = objects.getOmapByNames(key, {MONOTONIC_ENTRY});
        if (!entries)
            return {};
        const auto it = entries->find(MONOTONIC_ENTRY);
        UInt64 value = 0;
        if (it == entries->end() || !tryParse(value, it->second) || fmt::format("{:020}", value) != it->second)
            throw Exception(ErrorCodes::CORRUPTED_DATA, "Invalid value in catalog object {}", key);
        return value;
    }

private:
    /// An object that has an entry in an index: `snapshots/{table_uuid}/{name}`.
    struct Indexed
    {
        String index;
        String name;

        static constexpr std::string_view directory = "snapshots/";

        static std::optional<Indexed> tryParse(const String & key)
        {
            if (!key.starts_with(directory))
                return {};
            const auto end = key.find('/', directory.size());
            if (end == String::npos || end + 1 == key.size())
                return {};
            return Indexed{key.substr(0, end), key.substr(end + 1)};
        }

        static bool isIndex(const String & key)
        {
            return key.starts_with(directory) && key.size() > directory.size() && key.find('/', directory.size()) == String::npos;
        }
    };

    void checkWritable() const
    {
        if (settings.read_only)
            throw Exception(ErrorCodes::TABLE_IS_READ_ONLY, "The catalog objects in {} are read-only for this disk", objects.getDescription());
    }

    void checkRemovable(const String & key) const
    {
        checkWritable();
        if (!settings.allow_removals)
            throw Exception(ErrorCodes::ACCESS_DENIED,
                "The catalog object `{}` in {} can be removed only by the garbage collection", key, objects.getDescription());
    }

    bool createIndexed(const String & key, const String & payload, const CatalogMap & entries)
    {
        checkWritable();
        if (const auto indexed = Indexed::tryParse(key))
            objects.setOmap(indexed->index, {{indexed->name, ""}});
        return objects.create(key, payload, entries);
    }

    const RadosCatalogMetaStoreSettings settings;
    const RadosMetaObjects objects;
    const RadosStripedObjects removals;
};

}

std::shared_ptr<ICatalogMetaStore> createRadosCatalogMetaStore(std::shared_ptr<RadosCluster> cluster, RadosCatalogMetaStoreSettings settings)
{
    return std::make_shared<CatalogMetaStoreRados>(std::move(cluster), std::move(settings));
}

std::shared_ptr<ICatalogMetaStore> createCatalogMetaStore(ObjectStoragePtr storage, const String & catalog_root, bool for_operator)
{
    const auto raw = unwrapUnderlyingObjectStorage(storage);
    if (const auto * rados = dynamic_cast<const RadosObjectStorage *>(raw.get()))
    {
        /// Opens the meta pool, so a disk without `meta_pool` fails here.
        rados->getMetaIoCtx();
        const auto & disk = rados->getSettings();
        return createRadosCatalogMetaStore(rados->getStripedObjects().getCluster(), {
            .pool = disk.meta_pool,
            .nspace = disk.getNamespace(),
            .max_inflight_ops = disk.max_inflight_ops,
            .read_only = disk.read_only,
            .allow_removals = for_operator || rados->isForGc()});
    }
    return createPlainCatalogMetaStore(std::move(storage), catalog_root);
}

}
