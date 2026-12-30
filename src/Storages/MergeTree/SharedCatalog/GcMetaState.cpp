#include <Storages/MergeTree/SharedCatalog/GcMetaState.h>

#include <Common/Exception.h>
#include <Common/escapeForFileName.h>
#include <Core/UUID.h>
#include <IO/WriteHelpers.h>

#include <algorithm>

namespace DB::ErrorCodes
{
    extern const int FILE_DOESNT_EXIST;
}

namespace DB::SharedCatalog
{

namespace
{

constexpr size_t LIST_PAGE = 1000;

}

GcMetaState::GcMetaState(std::shared_ptr<ICatalogMetaStore> store_, const String & catalog_root_)
    : store(std::move(store_))
    , catalog_root(catalog_root_)
    , state_directory("gc_state/" + escapeForFileName(catalog_root))
    , cluster_id_key(state_directory + "/cluster_id")
    , tombstones_directory("tombstones/" + escapeForFileName(catalog_root))
    , orphans_directory("orphans/" + escapeForFileName(catalog_root))
{
}

String GcMetaState::getOrCreateClusterId(const String & current)
{
    const String & key = cluster_id_key;
    if (auto stored = store->get(key))
        return *stored;
    if (store->putIfAbsent(key, current))
        return current;
    auto stored = store->get(key);
    if (!stored)
        throw Exception(ErrorCodes::FILE_DOESNT_EXIST, "The object `{}` disappeared", key);
    return *stored;
}

std::optional<String> GcMetaState::clusterId()
{
    return store->get(cluster_id_key);
}

std::optional<UInt64> GcMetaState::generation()
{
    return store->readMonotonic(state_directory + "/generation");
}

void GcMetaState::raiseGeneration(UInt64 value)
{
    store->raiseMonotonic(state_directory + "/generation", value);
}

String GcMetaState::tombstoneKey(Kind kind, const UUID & id) const
{
    String name = toString(id);
    std::erase(name, '-');
    return tombstones_directory + (kind == Kind::Blobset ? "/blobsets/" : "/tables/") + name;
}

void GcMetaState::writeTombstone(Kind kind, const UUID & id)
{
    /// It may exist: an earlier round wrote it and stopped before it removed the node.
    store->putIfAbsent(tombstoneKey(kind, id), "format version: 1\n");
}

bool GcMetaState::hasTombstone(Kind kind, const UUID & id)
{
    return store->size(tombstoneKey(kind, id)).has_value();
}

size_t GcMetaState::expireTombstones(Int64 before_ms, const std::function<void()> & check_stop)
{
    size_t expired = 0;
    String cursor;
    do
    {
        check_stop();
        auto page = store->listPage(tombstones_directory, cursor, LIST_PAGE, /*with_time=*/ true);
        VectorWithMemoryTracking<String> keys;
        for (const auto & object : page.objects)
            if (object.last_modified_ms.value() < before_ms)
                keys.push_back(object.key);
        store->removeKeys(keys);
        expired += keys.size();
        cursor = std::move(page.next);
    } while (!cursor.empty());
    return expired;
}

bool GcMetaState::ownsJournal(const UUID & blobset)
{
    /// Every entry of a journal has the catalog root of its writer as the value.
    const auto entries = store->mapRead("journals/" + toString(blobset), std::nullopt);
    return std::ranges::any_of(entries, [&](const auto & entry) { return entry.second == catalog_root; });
}

}
