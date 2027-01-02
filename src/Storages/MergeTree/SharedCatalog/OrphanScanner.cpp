#include <Storages/MergeTree/SharedCatalog/OrphanScanner.h>

#include <Storages/MergeTree/SharedCatalog/CatalogLogEntry.h>
#include <Storages/MergeTree/SharedCatalog/CatalogPaths.h>
#include <Storages/MergeTree/SharedCatalog/ObjectListing.h>
#include <Storages/MergeTree/SharedCatalog/RadosGcPools.h>

#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/logger_useful.h>
#include <Core/UUID.h>
#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage.h>
#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>

#include <algorithm>
#include <array>

namespace DB
{
namespace ErrorCodes
{
    extern const int CORRUPTED_DATA;
    extern const int LOGICAL_ERROR;
    extern const int UNKNOWN_FORMAT_VERSION;
}

namespace FailPoints
{
    extern const char scmt_gc_orphan_fraction_trip[];
    extern const char scmt_gc_orphan_scan_between_list_and_recheck[];
}
}

namespace DB::SharedCatalog
{

namespace
{
constexpr std::string_view PROBES = "probes";
}

/// An object that names its blobset or its table, or a probe of a meta store, which belongs to neither.
struct OrphanScanner::Object
{
    /// Where the object is: a blob in the object storage of the disk, everything else in the meta store.
    enum class Place : char
    {
        Blob = 'B',
        Meta = 'M',
    };

    /// The name of the tenant in `Storage::tenants`.
    String tenant;
    Place place = Place::Blob;
    /// In the pools of a `rados` disk, the name of a RADOS object: also of a stripe.
    String key;
    GcMetaState::Kind kind = GcMetaState::Kind::Blobset;
    UUID id;
    /// `probes/<uuid>`: the object with which `createCatalogMetaStore` checks an S3 storage. It lives for one check and holds no
    /// data, so an old one was left by a process that was killed, and there is no node or tombstone to look for.
    bool is_probe = false;

    /// Returns nothing for the key of an object that is not of a catalog, or does not name its owner.
    static std::optional<Object> tryParse(const String & tenant, Place place, const String & key)
    {
        std::string_view rest = key;
        /// The omap of a journal, and the index of the snapshots of a table, are one object of the RADOS layout.
        bool may_be_whole_map = false;
        Object object{.tenant = tenant, .place = place, .key = key, .kind = GcMetaState::Kind::Blobset, .id = UUIDHelpers::Nil, .is_probe = false};
        if (place == Place::Meta)
        {
            const size_t directory_end = rest.find('/');
            if (directory_end == std::string_view::npos)
                return {};
            const auto directory = rest.substr(0, directory_end);
            if (directory == "snapshots")
                object.kind = GcMetaState::Kind::Table;
            else if (directory == PROBES)
                object.is_probe = true;
            else if (directory != "manifests" && directory != "journals" && directory != "commits")
                return {};
            /// A commit record is always one object, named by the blobset, and a probe is one object too.
            may_be_whole_map = directory != "manifests";
            rest.remove_prefix(directory_end + 1);
        }

        /// `<uuid>/<name>`, or `<uuid>` for a map, with the text form in which the catalog writes a UUID.
        constexpr size_t uuid_length = 36;
        const bool is_whole_map = may_be_whole_map && rest.size() == uuid_length;
        if (object.is_probe && !is_whole_map)
            return {};
        if (!is_whole_map && (rest.size() < uuid_length + 2 || rest[uuid_length] != '/'))
            return {};
        const auto name = rest.substr(0, uuid_length);
        if (!DB::tryParse(object.id, name) || toString(object.id) != name)
            return {};
        return object;
    }

    /// Empty for a probe.
    String nodePath(const String & catalog_root) const
    {
        if (is_probe)
            return {};
        return kind == GcMetaState::Kind::Blobset ? CatalogPaths::blobsetPath(catalog_root, id) : CatalogPaths::tablePath(catalog_root, id);
    }
};

struct OrphanScanner::Scan
{
    /// What the scan found of one tenant.
    struct Found
    {
        /// Logical objects: the stripes of a blob are not counted.
        UInt64 objects_scanned = 0;
        VectorWithMemoryTracking<Object> candidates;
    };

    Int64 started_ms = 0;
    /// The position of the listing: the index in `LISTINGS` or `POOL_LISTINGS`, and the cursor of its next page (for blobs, the last key), or
    /// for pools its next slice.
    size_t listing = 0;
    String cursor;
    UInt64 slice = 0;
    /// Of the pool that is listed; 0 before its first slice.
    UInt64 slice_count = 0;
    /// The tenants that the scan covers: those known when it started.
    MapWithMemoryTracking<String, Found> tenants;
    size_t candidates = 0;
    UInt64 objects_of_other_catalogs = 0;
};

struct OrphanScanner::RecordedScan
{
    struct Chunk
    {
        String key;
        UInt64 candidates = 0;
    };

    String id;
    /// Keeper time.
    Int64 finished_ms = 0;
    bool done = false;
    VectorWithMemoryTracking<Chunk> chunks;
};

/// The objects of one namespace of the pools, or of a whole disk that is not on RADOS.
struct OrphanScanner::Tenant
{
    std::shared_ptr<ICatalogMetaStore> meta_store;
    /// Oldest first. The last one tells when the last scan finished.
    VectorWithMemoryTracking<RecordedScan> recorded;
};

/// What one scan covers.
struct OrphanScanner::Storage
{
    /// Null for pools.
    ObjectStoragePtr object_storage;
    std::shared_ptr<RadosGcPools> pools;
    bool loaded = false;
    /// By RADOS namespace; a disk that is not on RADOS has one, with an empty name.
    MapWithMemoryTracking<String, Tenant> tenants;
    std::optional<Scan> scan;
};

namespace
{

/// The objects listed and checked at once.
constexpr size_t PAGE = 10'000;
/// The candidates in one object of the meta store.
constexpr size_t CANDIDATES_PER_CHUNK = 10'000;
constexpr auto DONE = "done";

/// What a scan lists, in this order. The blobs are in the object storage of the disk, the rest in the meta store.
constexpr std::array<std::string_view, 6> LISTINGS{"", "manifests", "journals", "commits", "snapshots", PROBES};

/// The walks of a scan over pools. A walk over the meta pool sees all its directories at once. The last one begins after the candidates
/// were recorded, and removes the tombstones that have served.
enum class PoolListing : uint8_t
{
    Blobs,
    Meta,
    Tombstones,
};
constexpr size_t POOL_LISTINGS = 3;

/// The blob that a RADOS object of the data pool is a part of: the name without the number of the stripe.
std::string_view logicalKey(const String & key)
{
    return RadosStripedObjects::isHeadKey(key) ? std::string_view(key) : std::string_view(key).substr(0, key.rfind('.'));
}

String scanId(Int64 finished_ms, UInt64 generation)
{
    return fmt::format("{:020}-{}", finished_ms, generation);
}

Int64 finishedOfScanId(const String & id)
{
    Int64 finished_ms = 0;
    if (id.size() < 22 || id[20] != '-' || !tryParse(finished_ms, std::string_view(id).substr(0, 20)))
        throw Exception(ErrorCodes::CORRUPTED_DATA, "Invalid name `{}` of an orphan scan", id);
    return finished_ms;
}

}

OrphanScanner::OrphanScanner(String root_, OrphanScannerSettings settings_, LoggerPtr log_)
    : root(std::move(root_)), settings(settings_), log(std::move(log_))
{
}

OrphanScanner::~OrphanScanner() = default;

void OrphanScanner::reset()
{
    storages_by_identity.clear();
}

void OrphanScanner::run(const VectorWithMemoryTracking<BlobsetStorage> & storages, const Round & round, OrphanScannerStats & stats)
{
    if (settings.scan_interval_ms <= 0)
        return;

    const auto & first = storages.at(0);
    auto & known = storages_by_identity[first.pools ? first.pools->identity() : first.meta_store->identity()];
    if (!known)
    {
        known = std::make_unique<Storage>();
        known->pools = first.pools;
        if (!first.pools)
            known->object_storage = first.object_storage;
    }
    auto & storage = *known;
    /// A tenant that appears later has no record of a scan: only a leader that used its meta store before could have written one, and the
    /// first round of this leader found those (`loadPools`).
    for (const auto & disk : storages)
        storage.tenants[disk.pools_namespace].meta_store = disk.meta_store;

    if (!storage.loaded)
    {
        if (storage.pools)
            loadPools(storage, round);
        else
        {
            auto & tenant = storage.tenants.at("");
            loadRecordedScans(tenant, tenant.meta_store->listKeys(GcMetaState(tenant.meta_store, root).orphansDirectory()));
        }
        storage.loaded = true;
    }

    for (const auto & [name, _] : storage.tenants)
        deleteCandidates(storage, name, round, stats);

    if (!storage.scan && isScanDue(storage, round))
    {
        storage.scan.emplace().started_ms = round.clock_ms;
        for (const auto & [name, _] : storage.tenants)
            storage.scan->tenants[name];
    }
    if (storage.scan)
    {
        if (storage.pools)
            scanPools(storage, round, stats);
        else
            scanPlain(storage, round, stats);
    }

    for (const auto & [_, tenant] : storage.tenants)
        for (const auto & recorded : tenant.recorded)
            for (const auto & chunk : recorded.chunks)
                stats.candidates += chunk.candidates;
}

bool OrphanScanner::isScanDue(const Storage & storage, const Round & round) const
{
    return std::ranges::any_of(storage.tenants, [&](const auto & item)
    {
        const auto & recorded = item.second.recorded;
        return recorded.empty() || round.clock_ms - recorded.back().finished_ms >= settings.scan_interval_ms;
    });
}

/// Finds the tenants of this catalog, and the scans that former leaders recorded, with one walk over the meta pool.
void OrphanScanner::loadPools(Storage & storage, const Round & round)
{
    /// The names of the keys are the same in every namespace.
    const GcMetaState names(storage.tenants.begin()->second.meta_store, root);
    const String recorded_prefix = names.orphansDirectory() + "/";
    SetWithMemoryTracking<String> used_by_gc;
    MapWithMemoryTracking<String, VectorWithMemoryTracking<String>> recorded_keys;

    const UInt64 slice_count = storage.pools->sliceCount(RadosGcPools::Pool::Meta, settings.objects_per_slice);
    for (UInt64 slice = 0; slice < slice_count; slice += settings.listing_threads)
    {
        round.check_stop();
        const size_t count = std::min<UInt64>(settings.listing_threads, slice_count - slice);
        for (auto & objects : storage.pools->listSlices(RadosGcPools::Pool::Meta, slice, count, slice_count))
        {
            for (auto & object : objects)
            {
                if (object.key == names.clusterIdKey())
                    used_by_gc.insert(object.nspace);
                else if (object.key.starts_with(recorded_prefix))
                    recorded_keys[object.nspace].push_back(std::move(object.key));
            }
        }
    }

    for (const auto & nspace : used_by_gc)
    {
        if (storage.tenants.contains(nspace))
            continue;
        const auto meta_store = storage.pools->metaStore(nspace);
        /// Catalogs in different Keeper clusters can have the same root and share the pools.
        if (GcMetaState(meta_store, root).clusterId() != round.cluster_id)
        {
            LOG_INFO(log, "The orphan scan leaves out the namespace `{}` of {}: it belongs to another catalog", nspace, storage.pools->identity());
            continue;
        }
        storage.tenants[nspace].meta_store = meta_store;
    }

    for (auto & [name, tenant] : storage.tenants)
    {
        round.use_meta_store(tenant.meta_store);
        loadRecordedScans(tenant, recorded_keys[name]);
    }
}

void OrphanScanner::loadRecordedScans(Tenant & tenant, const VectorWithMemoryTracking<String> & keys)
{
    tenant.recorded.clear();
    GcMetaState state(tenant.meta_store, root);
    MapWithMemoryTracking<String, RecordedScan> scans;
    const String prefix = state.orphansDirectory() + "/";
    for (const auto & key : keys)
    {
        const auto name_begin = key.rfind('/') + 1;
        if (name_begin <= prefix.size())
            throw Exception(ErrorCodes::CORRUPTED_DATA, "Unexpected object `{}` among the orphan scans", key);
        const String id = key.substr(prefix.size(), name_begin - 1 - prefix.size());
        const String name = key.substr(name_begin);
        auto & recorded = scans[id];
        recorded.id = id;
        recorded.finished_ms = finishedOfScanId(id);
        if (name == DONE)
        {
            recorded.done = true;
            continue;
        }
        /// `<n>-<number of candidates>`.
        UInt64 candidates = 0;
        const auto dash = name.find('-');
        if (dash == String::npos || !tryParse(candidates, std::string_view(name).substr(dash + 1)))
            throw Exception(ErrorCodes::CORRUPTED_DATA, "Invalid name `{}` of a list of orphan candidates", key);
        recorded.chunks.push_back({key, candidates});
    }

    for (auto & [id, recorded] : scans)
    {
        /// A leader stopped while it recorded the candidates: the next scan finds them again.
        if (!recorded.done)
        {
            VectorWithMemoryTracking<String> unfinished;
            for (const auto & chunk : recorded.chunks)
                unfinished.push_back(chunk.key);
            state.metaStore().removeKeys(unfinished);
            continue;
        }
        tenant.recorded.push_back(std::move(recorded));
    }
}

void OrphanScanner::deleteCandidates(Storage & storage, const String & tenant_name, const Round & round, OrphanScannerStats & stats)
{
    auto & tenant = storage.tenants.at(tenant_name);
    GcMetaState state(tenant.meta_store, root);
    for (auto & recorded : tenant.recorded)
    {
        if (recorded.chunks.empty() || round.clock_ms - recorded.finished_ms < settings.grace_ms)
            continue;
        round.use_meta_store(tenant.meta_store);

        while (!recorded.chunks.empty())
        {
            const auto & chunk = recorded.chunks.back();
            MapWithMemoryTracking<String, VectorWithMemoryTracking<Object>> by_node;
            /// Without the object, a former leader has deleted the candidates.
            if (const auto bytes = state.metaStore().get(chunk.key))
            {
                ReadBufferFromString in(*bytes);
                char version = 0;
                readChar(version, in);
                if (static_cast<UInt8>(version) != CATALOG_FORMAT_VERSION)
                    throw Exception(ErrorCodes::UNKNOWN_FORMAT_VERSION, "Unsupported format of the orphan candidates `{}`", chunk.key);
                while (!in.eof())
                {
                    char place = 0;
                    String key;
                    readChar(place, in);
                    readStringBinary(key, in);
                    if (place != static_cast<char>(Object::Place::Blob) && place != static_cast<char>(Object::Place::Meta))
                        throw Exception(ErrorCodes::CORRUPTED_DATA, "Unknown place of a candidate in `{}`", chunk.key);
                    auto object = Object::tryParse(tenant_name, static_cast<Object::Place>(place), key);
                    if (!object)
                        throw Exception(ErrorCodes::CORRUPTED_DATA, "The candidate `{}` in `{}` names no blobset", key, chunk.key);
                    by_node[object->nodePath(root)].push_back(std::move(*object));
                }
            }

            for (auto it = by_node.begin(); it != by_node.end();)
            {
                round.check_stop();
                std::vector<String> paths;
                VectorWithMemoryTracking<String> blobs;
                VectorWithMemoryTracking<String> keys;
                for (; it != by_node.end() && paths.size() < settings.delete_batch; ++it)
                {
                    if (!it->first.empty())
                        paths.push_back(it->first);
                    for (const auto & object : it->second)
                    {
                        if (object.place == Object::Place::Blob)
                            blobs.push_back(object.key);
                        else
                            keys.push_back(object.key);
                    }
                }

                /// For probes it only checks that this round still leads.
                round.recheck(paths);

                if (storage.pools)
                    storage.pools->removeRawObjects(tenant_name, blobs);
                else
                    for (size_t begin = 0; begin < blobs.size(); begin += settings.delete_batch)
                        storage.object_storage->removeObjectsIfExist(
                            StoredObjects(blobs.begin() + begin, blobs.begin() + std::min(blobs.size(), begin + settings.delete_batch)));
                state.metaStore().removeKeys(keys);
                stats.objects_deleted += blobs.size() + keys.size();
                LOG_INFO(log, "Deleted {} orphaned objects of {} deleted blobsets and tables", blobs.size() + keys.size(), paths.size());
            }

            state.metaStore().remove(chunk.key);
            recorded.chunks.pop_back();
        }
    }

    /// The last record stays, because it tells when the next scan is due.
    while (tenant.recorded.size() > 1 && tenant.recorded.front().chunks.empty())
    {
        round.use_meta_store(tenant.meta_store);
        state.metaStore().remove(state.orphansDirectory() + "/" + tenant.recorded.front().id + "/" + DONE);
        tenant.recorded.erase(tenant.recorded.begin());
    }
}

void OrphanScanner::scanPlain(Storage & storage, const Round & round, OrphanScannerStats & stats)
{
    auto & current = *storage.scan;
    const auto & meta_store = storage.tenants.at("").meta_store;
    /// The keys of blobs are relative to the bucket for `S3`, and to the directory of the disk for `Local`.
    String blob_prefix = storage.object_storage->getType() == ObjectStorageType::Local ? storage.object_storage->getCommonKeyPrefix() : "";
    if (!blob_prefix.empty() && !blob_prefix.ends_with('/'))
        blob_prefix += '/';

    UInt64 listed = 0;
    while (current.listing < LISTINGS.size())
    {
        if (listed >= settings.objects_per_round)
        {
            stats.has_more = true;
            return;
        }
        round.check_stop();

        const bool blobs = current.listing == 0;
        const size_t limit = std::min<UInt64>(PAGE, settings.objects_per_round - listed);
        ListedPage page;
        if (blobs)
        {
            page.objects = listObjectsAfter(storage.object_storage, blob_prefix, current.cursor, limit);
            if (page.objects.size() >= limit)
                page.next = page.objects.back().key;
            page.walked = page.objects.size();
        }
        else
            page = meta_store->listPage(String(LISTINGS[current.listing]), current.cursor, limit, /*with_time=*/ false);
        listed += page.walked;

        FailPointInjection::pauseFailPoint(FailPoints::scmt_gc_orphan_scan_between_list_and_recheck);

        VectorWithMemoryTracking<Object> objects;
        for (const auto & entry : page.objects)
        {
            if (blobs && !entry.key.starts_with(blob_prefix))
                throw Exception(ErrorCodes::LOGICAL_ERROR, "The listing of `{}` has the object `{}`", blob_prefix, entry.key);
            const String key = blobs ? entry.key.substr(blob_prefix.size()) : entry.key;
            if (auto object = Object::tryParse("", blobs ? Object::Place::Blob : Object::Place::Meta, key))
                objects.push_back(std::move(*object));
        }
        classify(storage, std::move(objects), round, stats);

        if (page.next.empty())
            ++current.listing;
        current.cursor = std::move(page.next);
    }
    finish(storage, round, stats);

    /// The scan that ended looked at every object that a zombie wrote before it started, so tombstones older than it have served.
    const Int64 expire_before = std::min(current.started_ms, round.clock_ms - settings.tombstone_lifetime_ms);
    storage.scan.reset();
    stats.tombstones_expired += GcMetaState(meta_store, root).expireTombstones(expire_before, round.check_stop);
}

void OrphanScanner::scanPools(Storage & storage, const Round & round, OrphanScannerStats & stats)
{
    auto & current = *storage.scan;
    const auto & pools = *storage.pools;
    const String tombstones_prefix = GcMetaState(storage.tenants.begin()->second.meta_store, root).tombstonesDirectory() + "/";
    /// As in `scanPlain`.
    const Int64 expire_before = std::min(current.started_ms, round.clock_ms - settings.tombstone_lifetime_ms);

    UInt64 listed = 0;
    while (current.listing < POOL_LISTINGS)
    {
        const auto listing = static_cast<PoolListing>(current.listing);
        if (current.slice_count > 0 && current.slice == current.slice_count)
        {
            if (listing == PoolListing::Meta)
                finish(storage, round, stats);
            ++current.listing;
            current.slice = 0;
            current.slice_count = 0;
            continue;
        }
        if (listed >= settings.objects_per_round)
        {
            stats.has_more = true;
            return;
        }
        round.check_stop();

        const auto pool = listing == PoolListing::Blobs ? RadosGcPools::Pool::Data : RadosGcPools::Pool::Meta;
        /// The size of a slice does not depend on what is left for this round. Otherwise a walk that begins at the end of a round would have as
        /// many slices as objects.
        if (current.slice_count == 0)
            current.slice_count = pools.sliceCount(pool, settings.objects_per_slice);
        const size_t count = std::min<UInt64>(settings.listing_threads, current.slice_count - current.slice);
        const auto slices = pools.listSlices(pool, current.slice, count, current.slice_count);

        if (listing != PoolListing::Tombstones)
            FailPointInjection::pauseFailPoint(FailPoints::scmt_gc_orphan_scan_between_list_and_recheck);

        VectorWithMemoryTracking<Object> objects;
        MapWithMemoryTracking<String, VectorWithMemoryTracking<String>> tombstones;
        for (const auto & slice : slices)
        {
            /// An empty slice is a request too.
            listed += std::max<size_t>(slice.size(), 1);
            for (const auto & entry : slice)
            {
                const bool ours = current.tenants.contains(entry.nspace);
                if (listing == PoolListing::Tombstones)
                {
                    if (ours && entry.key.starts_with(tombstones_prefix))
                        tombstones[entry.nspace].push_back(entry.key);
                    continue;
                }
                auto object = Object::tryParse(
                    entry.nspace, listing == PoolListing::Blobs ? Object::Place::Blob : Object::Place::Meta, entry.key);
                if (!object)
                    continue;
                if (ours)
                    objects.push_back(std::move(*object));
                else
                    ++current.objects_of_other_catalogs;
            }
        }
        classify(storage, std::move(objects), round, stats);
        for (const auto & [name, keys] : tombstones)
        {
            round.check_stop();
            round.use_meta_store(storage.tenants.at(name).meta_store);
            stats.tombstones_expired += pools.removeMetaObjectsWrittenBefore(name, keys, expire_before);
        }

        current.slice += count;
    }
    storage.scan.reset();
}

void OrphanScanner::classify(
    Storage & storage, VectorWithMemoryTracking<Object> objects, const Round & round, OrphanScannerStats & stats)
{
    auto & current = *storage.scan;
    stats.objects_scanned += objects.size();

    const auto add_candidate = [&](Object object)
    {
        auto & candidates = current.tenants.at(object.tenant).candidates;
        candidates.push_back(std::move(object));
        ++current.candidates;
        if (current.candidates > settings.max_count)
            round.latch("orphan_count", fmt::format("The orphan scan found more than {} orphaned objects", settings.max_count));
    };

    /// By tenant and node: the objects of one blobset are in one namespace.
    MapWithMemoryTracking<std::pair<String, String>, VectorWithMemoryTracking<Object>> by_node;
    for (auto & object : objects)
    {
        if (!storage.pools || object.place == Object::Place::Meta || RadosStripedObjects::isHeadKey(object.key))
            ++current.tenants.at(object.tenant).objects_scanned;
        /// A probe that is still in use is gone long before `orphan_grace` has passed.
        if (object.is_probe)
            add_candidate(std::move(object));
        else
        {
            std::pair key(object.tenant, object.nodePath(root));
            by_node[std::move(key)].push_back(std::move(object));
        }
    }
    if (by_node.empty())
        return;

    std::vector<String> paths;
    paths.reserve(by_node.size());
    for (const auto & [key, _] : by_node)
        paths.push_back(key.second);
    /// After the listing: the node of a blobset is created before its first object.
    const auto exists = round.exists(paths);

    size_t position = 0;
    for (auto & [key, orphans] : by_node)
    {
        if (exists.at(position++))
            continue;
        round.check_stop();

        const auto & meta_store = storage.tenants.at(key.first).meta_store;
        /// Before its tombstones are believed.
        round.use_meta_store(meta_store);
        GcMetaState state(meta_store, root);
        const auto kind = orphans.front().kind;
        const UUID id = orphans.front().id;
        /// After the check of the node: GC writes the tombstone before it removes the node.
        if (state.hasTombstone(kind, id))
        {
            for (auto & orphan : orphans)
                add_candidate(std::move(orphan));
            continue;
        }

        if (kind == GcMetaState::Kind::Blobset && state.ownsJournal(id))
            round.latch("lost_blobset", fmt::format(
                "The object `{}` belongs to blobset {} of this catalog root, which GC did not delete and Keeper does not have: "
                "Keeper was restored from an older state or replaced", orphans.front().key, id));

        stats.objects_unattributed += orphans.size();
        LOG_DEBUG(log, "Object `{}` has neither a node nor a tombstone, and no journal of this catalog root: not deleted", orphans.front().key);
    }
}

void OrphanScanner::finish(Storage & storage, const Round & round, OrphanScannerStats & stats)
{
    auto & current = *storage.scan;

    /// Of every tenant, before anything is recorded: many objects of the others do not hide what happened to one.
    for (const auto & [name, found] : current.tenants)
    {
        /// The stripes of one blob count once, as a blob does on the other storages.
        SetWithMemoryTracking<std::pair<Object::Place, std::string_view>> logical;
        for (const auto & object : found.candidates)
            logical.emplace(object.place, storage.pools && object.place == Object::Place::Blob ? logicalKey(object.key) : object.key);
        bool too_many = logical.size() > settings.fraction_min_count
            && static_cast<double>(logical.size()) > settings.max_fraction * static_cast<double>(found.objects_scanned);
        fiu_do_on(FailPoints::scmt_gc_orphan_fraction_trip, { too_many = true; });
        if (too_many)
            round.latch("orphan_fraction", fmt::format(
                "The orphan scan found {} orphaned objects among {}{}, more than the fraction {}",
                logical.size(), found.objects_scanned, name.empty() ? "" : fmt::format(" of the namespace `{}`", name), settings.max_fraction));
    }

    UInt64 objects_scanned = 0;
    for (const auto & [name, found] : current.tenants)
    {
        auto & tenant = storage.tenants.at(name);
        round.use_meta_store(tenant.meta_store);
        const auto & candidates = found.candidates;
        auto & store = *tenant.meta_store;

        RecordedScan recorded;
        recorded.id = scanId(round.clock_ms, round.generation);
        recorded.finished_ms = round.clock_ms;
        recorded.done = true;
        const String directory = GcMetaState(tenant.meta_store, root).orphansDirectory() + "/" + recorded.id + "/";
        for (size_t begin = 0; begin < candidates.size(); begin += CANDIDATES_PER_CHUNK)
        {
            round.check_stop();
            const size_t end = std::min(candidates.size(), begin + CANDIDATES_PER_CHUNK);
            WriteBufferFromOwnString out;
            writeChar(static_cast<char>(CATALOG_FORMAT_VERSION), out);
            for (size_t i = begin; i < end; ++i)
            {
                writeChar(static_cast<char>(candidates[i].place), out);
                writeStringBinary(candidates[i].key, out);
            }
            const String key = fmt::format("{}{}-{}", directory, begin / CANDIDATES_PER_CHUNK, end - begin);
            if (!store.putIfAbsent(key, out.str()))
                throw Exception(ErrorCodes::LOGICAL_ERROR, "The orphan candidates `{}` exist already", key);
            recorded.chunks.push_back({key, end - begin});
        }
        /// Without this object the candidates are not used.
        store.putIfAbsent(directory + DONE, fmt::format(
            "format version: 1\nstarted: {}\nobjects: {}\ncandidates: {}\n", current.started_ms, found.objects_scanned, candidates.size()));
        tenant.recorded.push_back(std::move(recorded));
        objects_scanned += found.objects_scanned;
    }

    LOG_INFO(log, "Orphan scan done: {} objects of {} tenants, {} candidates, {} objects of other catalogs",
        objects_scanned, current.tenants.size(), current.candidates, current.objects_of_other_catalogs);
    ++stats.scans_finished;
    /// The walk over the tombstones does not need them.
    for (auto & [_, found] : current.tenants)
        found = {};
}

}
