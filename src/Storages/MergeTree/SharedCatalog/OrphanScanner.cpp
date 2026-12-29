#include <Storages/MergeTree/SharedCatalog/OrphanScanner.h>

#include <Storages/MergeTree/SharedCatalog/CatalogLogEntry.h>
#include <Storages/MergeTree/SharedCatalog/CatalogPaths.h>
#include <Storages/MergeTree/SharedCatalog/ObjectListing.h>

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

    Place place = Place::Blob;
    String key;
    GcMetaState::Kind kind = GcMetaState::Kind::Blobset;
    UUID id;
    /// `probes/<uuid>`: the object with which `createCatalogMetaStore` checks an S3 storage. It lives for one check and holds no
    /// data, so an old one was left by a process that was killed, and there is no node or tombstone to look for.
    bool is_probe = false;

    /// Returns nothing for the key of an object that is not of a catalog, or does not name its owner.
    static std::optional<Object> tryParse(Place place, const String & key)
    {
        std::string_view rest = key;
        /// The omap of a journal, and the index of the snapshots of a table, are one object of the RADOS layout.
        bool may_be_whole_map = false;
        Object object{.place = place, .key = key, .kind = GcMetaState::Kind::Blobset, .id = UUIDHelpers::Nil, .is_probe = false};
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
    Int64 started_ms = 0;
    /// The position of the listing: the index in `LISTINGS`, and the cursor of its next page (for blobs, the last key).
    size_t listing = 0;
    String cursor;
    UInt64 objects_scanned = 0;
    VectorWithMemoryTracking<Object> candidates;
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

struct OrphanScanner::Disk
{
    bool loaded = false;
    std::optional<Scan> scan;
    /// Oldest first. The last one tells when the last scan finished.
    VectorWithMemoryTracking<RecordedScan> recorded;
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
    disks.clear();
}

void OrphanScanner::run(
    const ObjectStoragePtr & object_storage, const std::shared_ptr<ICatalogMetaStore> & meta_store, const Round & round, OrphanScannerStats & stats)
{
    if (settings.scan_interval_ms <= 0)
        return;

    auto & known = disks[meta_store->identity()];
    if (!known)
        known = std::make_unique<Disk>();
    auto & disk = *known;
    GcMetaState state(meta_store, root);
    if (!disk.loaded)
        loadRecordedScans(disk, state);
    deleteCandidates(disk, state, object_storage, round, stats);
    scan(disk, state, object_storage, round, stats);
    for (const auto & recorded : disk.recorded)
        for (const auto & chunk : recorded.chunks)
            stats.candidates += chunk.candidates;
}

void OrphanScanner::loadRecordedScans(Disk & disk, GcMetaState & state)
{
    disk.recorded.clear();
    MapWithMemoryTracking<String, RecordedScan> scans;
    const String prefix = state.orphansDirectory() + "/";
    VectorWithMemoryTracking<String> keys = state.metaStore().listKeys(state.orphansDirectory());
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
        disk.recorded.push_back(std::move(recorded));
    }
    disk.loaded = true;
}

void OrphanScanner::deleteCandidates(
    Disk & disk, GcMetaState & state, const ObjectStoragePtr & object_storage, const Round & round, OrphanScannerStats & stats)
{
    for (auto & recorded : disk.recorded)
    {
        if (round.clock_ms - recorded.finished_ms < settings.grace_ms)
            continue;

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
                    auto object = Object::tryParse(static_cast<Object::Place>(place), key);
                    if (!object)
                        throw Exception(ErrorCodes::CORRUPTED_DATA, "The candidate `{}` in `{}` names no blobset", key, chunk.key);
                    by_node[object->nodePath(root)].push_back(std::move(*object));
                }
            }

            for (auto it = by_node.begin(); it != by_node.end();)
            {
                round.check_stop();
                std::vector<String> paths;
                StoredObjects blobs;
                VectorWithMemoryTracking<String> keys;
                for (; it != by_node.end() && paths.size() < settings.delete_batch; ++it)
                {
                    if (!it->first.empty())
                        paths.push_back(it->first);
                    for (const auto & object : it->second)
                    {
                        if (object.place == Object::Place::Blob)
                            blobs.emplace_back(object.key);
                        else
                            keys.push_back(object.key);
                    }
                }

                /// For probes it only checks that this round still leads.
                round.recheck(paths);

                for (size_t begin = 0; begin < blobs.size(); begin += settings.delete_batch)
                    object_storage->removeObjectsIfExist(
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
    while (disk.recorded.size() > 1 && disk.recorded.front().chunks.empty())
    {
        state.metaStore().remove(state.orphansDirectory() + "/" + disk.recorded.front().id + "/" + DONE);
        disk.recorded.erase(disk.recorded.begin());
    }
}

void OrphanScanner::scan(
    Disk & disk, GcMetaState & state, const ObjectStoragePtr & object_storage, const Round & round, OrphanScannerStats & stats)
{
    if (!disk.scan)
    {
        if (!disk.recorded.empty() && round.clock_ms - disk.recorded.back().finished_ms < settings.scan_interval_ms)
            return;
        disk.scan.emplace().started_ms = round.clock_ms;
    }

    auto & current = *disk.scan;
    /// The keys of blobs are relative to the bucket for `S3`, and to the directory of the disk for `Local`.
    String blob_prefix = object_storage->getType() == ObjectStorageType::Local ? object_storage->getCommonKeyPrefix() : "";
    if (!blob_prefix.empty() && !blob_prefix.ends_with('/'))
        blob_prefix += '/';

    UInt64 listed = 0;
    while (current.listing < LISTINGS.size())
    {
        if (listed >= settings.objects_per_round)
            return;
        round.check_stop();

        /// The meta store of RADOS makes no probes, and a listing there walks over the whole pool.
        if (LISTINGS[current.listing] == PROBES && state.metaStore().hasNativeMaps())
        {
            ++current.listing;
            continue;
        }

        const bool blobs = current.listing == 0;
        /// A data pool has no ordered listing, and every tenant's listing walks over the whole pool. Until the scan of whole pools
        /// (work item `P3.2`), orphaned blobs of a `rados` disk stay, and nothing is deleted that a listing did not show.
        if (blobs && object_storage->getType() == ObjectStorageType::Rados)
        {
            ++current.listing;
            continue;
        }
        const size_t limit = std::min<UInt64>(PAGE, settings.objects_per_round - listed);
        ListedPage page;
        if (blobs)
        {
            page.objects = listObjectsAfter(object_storage, blob_prefix, current.cursor, limit);
            if (page.objects.size() >= limit)
                page.next = page.objects.back().key;
            page.walked = page.objects.size();
        }
        else
            page = state.metaStore().listPage(String(LISTINGS[current.listing]), current.cursor, limit, /*with_time=*/ false);
        listed += page.walked;

        FailPointInjection::pauseFailPoint(FailPoints::scmt_gc_orphan_scan_between_list_and_recheck);

        VectorWithMemoryTracking<Object> objects;
        for (const auto & entry : page.objects)
        {
            if (blobs && !entry.key.starts_with(blob_prefix))
                throw Exception(ErrorCodes::LOGICAL_ERROR, "The listing of `{}` has the object `{}`", blob_prefix, entry.key);
            const String key = blobs ? entry.key.substr(blob_prefix.size()) : entry.key;
            if (auto object = Object::tryParse(blobs ? Object::Place::Blob : Object::Place::Meta, key))
                objects.push_back(std::move(*object));
        }
        classify(current, state, std::move(objects), round, stats);

        if (page.next.empty())
            ++current.listing;
        current.cursor = std::move(page.next);
    }
    finish(disk, state, round, stats);
}

void OrphanScanner::classify(
    Scan & current, GcMetaState & state, VectorWithMemoryTracking<Object> objects, const Round & round, OrphanScannerStats & stats)
{
    current.objects_scanned += objects.size();
    stats.objects_scanned += objects.size();

    const auto check_count = [&]
    {
        if (current.candidates.size() > settings.max_count)
            round.latch("orphan_count", fmt::format("The orphan scan found more than {} orphaned objects", settings.max_count));
    };

    MapWithMemoryTracking<String, VectorWithMemoryTracking<Object>> by_node;
    for (auto & object : objects)
    {
        /// A probe that is still in use is gone long before `orphan_grace` has passed.
        if (object.is_probe)
            current.candidates.push_back(std::move(object));
        else
            by_node[object.nodePath(root)].push_back(std::move(object));
    }
    check_count();
    if (by_node.empty())
        return;

    std::vector<String> paths;
    paths.reserve(by_node.size());
    for (const auto & [path, _] : by_node)
        paths.push_back(path);
    /// After the listing: the node of a blobset is created before its first object.
    const auto exists = round.exists(paths);

    for (size_t i = 0; i < paths.size(); ++i)
    {
        if (exists.at(i))
            continue;
        round.check_stop();

        auto & orphans = by_node.at(paths[i]);
        const auto kind = orphans.front().kind;
        const UUID id = orphans.front().id;
        /// After the check of the node: GC writes the tombstone before it removes the node.
        if (state.hasTombstone(kind, id))
        {
            std::ranges::move(orphans, std::back_inserter(current.candidates));
            check_count();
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

void OrphanScanner::finish(Disk & disk, GcMetaState & state, const Round & round, OrphanScannerStats & stats)
{
    auto & current = *disk.scan;
    const auto & candidates = current.candidates;

    bool too_many = candidates.size() > settings.fraction_min_count
        && static_cast<double>(candidates.size()) > settings.max_fraction * static_cast<double>(current.objects_scanned);
    fiu_do_on(FailPoints::scmt_gc_orphan_fraction_trip, { too_many = true; });
    if (too_many)
        round.latch("orphan_fraction", fmt::format(
            "The orphan scan found {} orphaned objects among {}, more than the fraction {}",
            candidates.size(), current.objects_scanned, settings.max_fraction));

    RecordedScan recorded;
    recorded.id = scanId(round.clock_ms, round.generation);
    recorded.finished_ms = round.clock_ms;
    recorded.done = true;
    const String directory = state.orphansDirectory() + "/" + recorded.id + "/";
    auto & store = state.metaStore();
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
        "format version: 1\nstarted: {}\nobjects: {}\ncandidates: {}\n", current.started_ms, current.objects_scanned, candidates.size()));

    LOG_INFO(log, "Orphan scan done: {} objects, {} candidates", current.objects_scanned, candidates.size());
    ++stats.scans_finished;
    const Int64 started_ms = current.started_ms;
    disk.recorded.push_back(std::move(recorded));
    disk.scan.reset();

    /// The scan that ended looked at every object that a zombie wrote before it started, so tombstones older than it have served.
    stats.tombstones_expired += state.expireTombstones(std::min(started_ms, round.clock_ms - settings.tombstone_lifetime_ms), round.check_stop);
}

}
