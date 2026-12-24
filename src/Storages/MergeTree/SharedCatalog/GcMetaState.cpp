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
    , tombstones_directory("tombstones/" + escapeForFileName(catalog_root))
    , orphans_directory("orphans/" + escapeForFileName(catalog_root))
{
}

String GcMetaState::getOrCreateClusterId(const String & current)
{
    const String key = state_directory + "/cluster_id";
    if (auto stored = store->get(key))
        return *stored;
    if (store->putIfAbsent(key, current))
        return current;
    auto stored = store->get(key);
    if (!stored)
        throw Exception(ErrorCodes::FILE_DOESNT_EXIST, "The object `{}` disappeared", key);
    return *stored;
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
    String start_after;
    while (true)
    {
        check_stop();
        const auto page = store->listPage(tombstones_directory, start_after, LIST_PAGE);
        VectorWithMemoryTracking<String> keys;
        for (const auto & object : page)
            if (object.last_modified_ms < before_ms)
                keys.push_back(object.key);
        store->removeKeys(keys);
        expired += keys.size();
        if (page.size() < LIST_PAGE)
            return expired;
        start_after = page.back().key;
    }
}

bool GcMetaState::ownsJournal(const UUID & blobset)
{
    /// Every entry of a journal has the catalog root of its writer as the value.
    const auto entries = store->mapRead("journals/" + toString(blobset), std::nullopt);
    return std::ranges::any_of(entries, [&](const auto & entry) { return entry.second == catalog_root; });
}

}
