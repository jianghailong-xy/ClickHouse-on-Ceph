#include <Storages/MergeTree/SharedCatalog/CatalogChecker.h>

#include <Storages/MergeTree/SharedCatalog/Blobset.h>
#include <Storages/MergeTree/SharedCatalog/CatalogLogEntry.h>
#include <Storages/MergeTree/SharedCatalog/CatalogPaths.h>
#include <Storages/MergeTree/SharedCatalog/CatalogSnapshot.h>
#include <Storages/MergeTree/SharedCatalog/CatalogState.h>
#include <Storages/MergeTree/SharedCatalog/MultiStepOperation.h>
#include <Storages/MergeTree/SharedCatalog/ReaderRegistration.h>

#include <Common/Exception.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/SetWithMemoryTracking.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Core/UUID.h>
#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <IO/ReadBufferFromMemory.h>

#include <fmt/format.h>
#include <fmt/ranges.h>

#include <algorithm>

namespace DB::ErrorCodes
{
    extern const int ABORTED;
    extern const int CORRUPTED_DATA;
    extern const int LOGICAL_ERROR;
    extern const int UNKNOWN_FORMAT_VERSION;
    extern const int UNKNOWN_TABLE;
}

namespace DB::SharedCatalog
{

namespace
{

using Violations = VectorWithMemoryTracking<CatalogViolation>;

/// The children of `T` that the frozen layout defines (protocol section 4.1); nothing else is created there (rule 1 of
/// section 4.3).
constexpr std::string_view TABLE_CHILDREN[] = {
    "metadata", "layout_version", "mutation_fence", "table_fence", "log", "snapshot", "gc_horizon", "parts", "fences",
    "patch_fences", "dedup", "readers", "attachments", "ops", "bucket_map", "merges", "leaders", "dropped",
};

String blobsetStateName(BlobsetState state)
{
    switch (state)
    {
        case BlobsetState::Writing: return "writing";
        case BlobsetState::Committed: return "committed";
        case BlobsetState::Abandoned: return "abandoned";
        case BlobsetState::Deleting: return "deleting";
    }
    UNREACHABLE();
}

/// The Keeper data version that protocol section 4.2 assigns to a blobset state.
int32_t expectedBlobsetVersion(BlobsetState state)
{
    switch (state)
    {
        case BlobsetState::Writing: return 0;
        case BlobsetState::Committed: return 1;
        case BlobsetState::Abandoned: return 1;
        case BlobsetState::Deleting: return 2;
    }
    UNREACHABLE();
}

/// The text of `T/metadata`: the format version, then the metadata as a length-prefixed string.
String parseMetadataNode(const String & data, const String & path)
{
    ReadBufferFromString in(data);
    char format = 0;
    readChar(format, in);
    if (static_cast<UInt8>(format) != CATALOG_FORMAT_VERSION)
        throw Exception(ErrorCodes::UNKNOWN_FORMAT_VERSION, "Unknown format version {} of {}", static_cast<int>(format), path);
    String text;
    readStringBinary(text, in);
    if (!in.eof())
        throw Exception(ErrorCodes::CORRUPTED_DATA, "{} has trailing bytes", path);
    return text;
}

/// The table of an attempt entry `R/nodes/{n}/attempts/{b}`: the format version, then the table UUID.
UUID parseAttemptTable(const String & data, const String & path)
{
    if (data.empty() || static_cast<UInt8>(data[0]) != CATALOG_FORMAT_VERSION)
        throw Exception(ErrorCodes::UNKNOWN_FORMAT_VERSION, "Unknown format version of the attempt entry {}", path);
    if (data.size() != 1 + sizeof(UUID))
        throw Exception(ErrorCodes::CORRUPTED_DATA, "The attempt entry {} has {} bytes", path, data.size());
    /// The encoding of `writeCatalogUUID` in `Blobset.cpp`: the high, then the low 8 bytes, little-endian.
    ReadBufferFromMemory in(data.data() + 1, data.size() - 1);
    UInt64 high = 0;
    UInt64 low = 0;
    readBinaryLittleEndian(high, in);
    readBinaryLittleEndian(low, in);
    UUID table;
    UUIDHelpers::getHighBytes(table) = high;
    UUIDHelpers::getLowBytes(table) = low;
    return table;
}

String uuidListText(const VectorWithMemoryTracking<UUID> & uuids)
{
    String out = "[";
    for (size_t i = 0; i < uuids.size(); ++i)
    {
        if (i)
            out += ", ";
        out += toString(uuids[i]);
    }
    out += "]";
    return out;
}

/// One read of the catalog. Returns nullopt if the log changed while the state-against-tree comparisons ran, or if the
/// published snapshot was replaced while it was loaded.
class CatalogCheck
{
public:
    CatalogCheck(zkutil::ZooKeeper & zookeeper_, ICatalogMetaStore & meta_store_, const String & root_, const UUID & table_uuid_)
        : zk(zookeeper_)
        , meta_store(meta_store_)
        , root(root_)
        , table_uuid(table_uuid_)
        , paths(CatalogPaths::tablePath(root, table_uuid))
    {
    }

    std::optional<Violations> run();

private:
    void add(String invariant, String path, String found)
    {
        violations.push_back({std::move(invariant), std::move(path), std::move(found)});
    }

    /// `T/dropped` in the state `purging`: the purge removes the nodes and the snapshots of the table.
    void throwIfPurging();
    /// What `T/snapshot` alone shows. Returns false if the log is truncated and the pointer names no snapshot, so that there
    /// is no state to compare the tree with.
    bool checkSnapshotPointer();
    /// Loads the state of the published snapshot. Returns false if GC published another one meanwhile: it deletes the
    /// objects of old snapshots.
    bool loadSnapshot();
    /// Reads the log and applies the groups after `state`: the whole log, or what follows the snapshot of a truncated one.
    /// Returns false if the log is broken structurally (a gap, a stray node, a group without all its part nodes): the
    /// applied state then stops before the break, and comparing the tree with it would report consequences of that one
    /// violation.
    bool readLog();
    void checkTableChildren();
    void checkVersionedNodes();
    void checkPartRecords();
    void checkFences();
    void checkBlobsets();
    void checkPartReferences();
    void checkAttempts();
    void checkRemovedPartReferences();
    void checkReadersAndOperations();

    zkutil::ZooKeeper & zk;
    ICatalogMetaStore & meta_store;
    const String root;
    const UUID table_uuid;
    const CatalogTablePaths paths;

    Violations violations;
    CatalogSnapshotPointer snapshot;
    CatalogState state;

    /// `T/parts/{u}` as read: Keeper data version and the record.
    struct PartRecordRead
    {
        int32_t version = 0;
        CatalogPartStateRecord record;
    };
    MapWithMemoryTracking<UUID, PartRecordRead> part_records;
};

std::optional<Violations> CatalogCheck::run()
{
    Coordination::Stat log_stat;
    if (!zk.exists(paths.log(), &log_stat))
    {
        /// `T/log` is removed only by the purge of a dropped table, after its point of no return (rule 2 of section 4.3).
        throwIfPurging();
        add("I-LOG", paths.log(), "missing, and the table is not being purged");
        return violations;
    }

    throwIfPurging();

    /// After `log_stat`: the entries below a `truncated_below` that is raised later are deleted later, which changes the
    /// child version of `T/log` as a commit does.
    snapshot = CatalogSnapshotPointer::parse(zk.get(paths.snapshot()));
    const bool has_start = checkSnapshotPointer();
    if (has_start && snapshot.truncated_below > 0 && !loadSnapshot())
        return std::nullopt;

    checkTableChildren();

    const bool log_complete = has_start && readLog();
    if (log_complete)
    {
        checkVersionedNodes();
        checkPartRecords();
        checkFences();
    }

    /// The comparisons above read nodes that only a commit, which creates a group, changes (and records of collected
    /// parts, which the checks tolerate), and entries that truncation deletes: unchanged children of `T/log` mean they saw one state.
    Coordination::Stat log_stat_after;
    if (!zk.exists(paths.log(), &log_stat_after))
        throw Exception(ErrorCodes::UNKNOWN_TABLE, "The catalog {} was purged during the check", paths.root);
    if (log_stat_after.cversion != log_stat.cversion)
        return std::nullopt;

    /// The checks below do not depend on the log being unchanged: each re-reads before it reports.
    checkBlobsets();
    checkPartReferences();
    checkAttempts();
    if (log_complete)
        checkRemovedPartReferences();
    checkReadersAndOperations();
    return violations;
}

void CatalogCheck::throwIfPurging()
{
    String dropped_data;
    if (zk.tryGet(paths.dropped(), dropped_data) && CatalogDroppedRecord::parse(dropped_data).state == CatalogTableDropState::Purging)
        throw Exception(ErrorCodes::UNKNOWN_TABLE, "The catalog {} is being purged", paths.root);
}

bool CatalogCheck::checkSnapshotPointer()
{
    /// I-T1, the part a single node shows: the log is truncated at most up to the latest validated snapshot. The GC horizon
    /// is no bound of `truncated_below`: a long query holds the horizon, not the log (protocol section 10.2).
    if (snapshot.truncated_below > snapshot.position)
        add("I-T1", paths.snapshot(), fmt::format("truncated_below {} is above the snapshot position {}", snapshot.truncated_below, snapshot.position));

    if (!snapshot.root.empty() && snapshot.checksum)
        return true;
    /// `M-TABLE-CREATE` writes a pointer without a snapshot, and only `M-SNAPSHOT-PUBLISH` changes its position.
    if (!snapshot.root.empty() || snapshot.checksum || snapshot.position != 0 || snapshot.truncated_below != 0)
        add("I-T1", paths.snapshot(), fmt::format("position {} and truncated_below {} without the {} of a snapshot",
            snapshot.position, snapshot.truncated_below, snapshot.root.empty() ? "root" : "checksum"));
    return snapshot.truncated_below == 0;
}

bool CatalogCheck::loadSnapshot()
{
    try
    {
        state = loadCatalogSnapshotState(meta_store, table_uuid, snapshot.root);
    }
    catch (const Exception &)
    {
        /// GC deletes the objects of a snapshot only after it published a later one, and the purge of the table deletes all of
        /// them. Otherwise the published snapshot cannot be read.
        throwIfPurging();
        if (CatalogSnapshotPointer::parse(zk.get(paths.snapshot())).root != snapshot.root)
            return false;
        throw;
    }

    /// The objects agree with each other. That they are what GC published is what the pointer says.
    if (state.position() != snapshot.position)
        add("I-T1", paths.snapshot(), fmt::format("position {}, the snapshot `{}` is at position {}", snapshot.position, snapshot.root, *state.position()));
    else if (state.checksum() != *snapshot.checksum)
        add("I-T1", paths.snapshot(), fmt::format("the state in the snapshot `{}` does not have the checksum of the pointer", snapshot.root));
    return true;
}

void CatalogCheck::checkTableChildren()
{
    for (const auto & child : zk.getChildren(paths.root))
    {
        if (std::find(std::begin(TABLE_CHILDREN), std::end(TABLE_CHILDREN), child) == std::end(TABLE_CHILDREN))
            add("RULE-4.3-1", paths.root + "/" + child, "a node the frozen layout does not define");
    }
}

bool CatalogCheck::readLog()
{
    /// A commit after the `exists` of `run` changes the child version of `T/log`, and `run` reads again.
    const auto children = zk.getChildren(paths.log());

    VectorWithMemoryTracking<UInt64> sequences;
    sequences.reserve(children.size());
    for (const auto & child : children)
    {
        if (auto sequence = CatalogPaths::tryParseLogEntrySequence(child))
            sequences.push_back(*sequence);
        else
            add("I-LOG", paths.log() + "/" + child, "a node that is not a log entry `entry-<seq>`");
    }
    /// Sequence numbers, never names: beyond 10^10 the name order is not the numeric order (semantics K2).
    std::sort(sequences.begin(), sequences.end());

    std::vector<std::string> entry_paths;
    entry_paths.reserve(sequences.size());
    for (const auto sequence : sequences)
        entry_paths.push_back(paths.logEntry(sequence));
    auto responses = zk.tryGet(entry_paths);

    MapWithMemoryTracking<UInt64, String> entries;
    for (size_t i = 0; i < sequences.size(); ++i)
    {
        /// Entries are removed only by truncation and purge, which the bracket of `run` sees.
        if (responses[i].error == Coordination::Error::ZNONODE)
            continue;
        if (responses[i].error != Coordination::Error::ZOK)
            throw zkutil::KeeperException::fromPath(responses[i].error, entry_paths[i]);
        entries.emplace(sequences[i], std::move(responses[i].data));
    }

    /// The state of the snapshot ends here; the groups up to it are read, but not applied again.
    const std::optional<UInt64> loaded_position = state.position();
    UInt64 next = 0;
    if (loaded_position)
        next = std::min(snapshot.truncated_below, *loaded_position + 1);
    /// Entries below `truncated_below` are no violation: `M-TRUNCATE` announces the value before `M-LOG-DELETE` deletes them, and
    /// a later leader may do it (protocol section 10.2). They can be deleted at any time, so nothing is checked in them.
    auto it = entries.lower_bound(next);
    /// `truncated_below` is the end of a group: the first entry left can be the last part node of a truncated group.
    if (loaded_position && next <= *loaded_position && it != entries.end() && it->first == next
        && catalogLogEntryKind(it->second) == CatalogLogEntryKind::PartNode)
    {
        ++it;
        ++next;
    }

    /// With the whole log, a published snapshot is compared with the state the log gives at its position.
    bool snapshot_unseen = !loaded_position && snapshot.checksum;
    MapWithMemoryTracking<UUID, UInt64> commit_ids;
    while (it != entries.end())
    {
        const UInt64 sequence = it->first;
        const String entry_path = paths.logEntry(sequence);
        if (sequence != next)
        {
            add("I-LOG", entry_path, fmt::format("the log has no entries {} to {}: groups occupy consecutive sequence numbers", next, sequence - 1));
            return false;
        }
        if (catalogLogEntryKind(it->second) != CatalogLogEntryKind::Header)
        {
            add("I-LOG", entry_path, "a part node that follows no group header");
            return false;
        }
        const auto header = CatalogLogHeader::parse(it->second);
        if ((sequence == 0) != (header.type == CatalogLogGroupType::CreateTable))
        {
            add("I-LOG", entry_path, sequence == 0 ? "the first entry is not a `CREATE_TABLE` header" : "a `CREATE_TABLE` header after entry 0");
            return false;
        }

        VectorWithMemoryTracking<CatalogPartRecord> part_nodes;
        part_nodes.reserve(header.part_count);
        ++it;
        for (UInt64 i = 0; i < header.part_count; ++i, ++it)
        {
            const UInt64 part_sequence = sequence + 1 + i;
            if (it == entries.end() || it->first != part_sequence)
            {
                add("I-LOG", paths.logEntry(part_sequence),
                    fmt::format("missing: the group at {} has {} part nodes, a group is created by one `multi`", sequence, header.part_count));
                return false;
            }
            if (catalogLogEntryKind(it->second) != CatalogLogEntryKind::PartNode)
            {
                add("I-LOG", paths.logEntry(part_sequence),
                    fmt::format("a group header inside the group at {}, which has {} part nodes", sequence, header.part_count));
                return false;
            }
            part_nodes.push_back(CatalogPartRecord::parse(it->second));
        }

        /// Item 2 of the resolution oracle: at most one header per `commit_id`, every retry of a commit reuses it.
        if (auto [existing, inserted] = commit_ids.emplace(header.commit_id, sequence); !inserted)
            add("I-LOG", entry_path, fmt::format("commit_id {} is also the commit_id of the group at {}: the commit applied twice",
                toString(header.commit_id), existing->second));

        const UInt64 end = sequence + header.part_count;
        if (loaded_position && sequence <= *loaded_position)
        {
            if (end > *loaded_position)
            {
                add("I-T1", entry_path, fmt::format("the snapshot position {} is inside the group, which ends at {}", *loaded_position, end));
                return false;
            }
            next = end + 1;
            continue;
        }
        try
        {
            state.applyGroup(sequence, header, part_nodes);
        }
        catch (const Exception & e)
        {
            /// A defense-in-depth violation (protocol section 5.3): the group is skipped as every node skips it.
            if (e.code() != ErrorCodes::LOGICAL_ERROR || state.position() != end || state.skippedGroups().empty())
                throw;
            const auto & reason = state.skippedGroups().back().reason;
            add(invariantOfSkippedGroup(reason), entry_path, fmt::format("the group is skipped by every node: {}", reason));
        }
        next = end + 1;

        if (snapshot_unseen && end == snapshot.position)
        {
            snapshot_unseen = false;
            if (state.checksum() != *snapshot.checksum)
                add("I-T1", paths.snapshot(), fmt::format("the checksum is not that of the state of the log at the position {}", end));
        }
    }

    if (loaded_position && next <= *loaded_position)
    {
        add("I-LOG", paths.logEntry(next), fmt::format("missing: the log ends before the snapshot position {} and is truncated below {}",
            *loaded_position, snapshot.truncated_below));
        return false;
    }
    if (snapshot_unseen)
        add("I-T1", paths.snapshot(), fmt::format("no group of the log ends at the position {}", snapshot.position));
    if (!state.hasPosition())
    {
        add("I-LOG", paths.log(), "no `CREATE_TABLE` group at entry 0");
        return false;
    }
    return true;
}

void CatalogCheck::checkVersionedNodes()
{
    /// The data versions of protocol section 4.2 mirror the applied state: every commit checks them against its basis
    /// (I-BASIS), so a node whose version is not the applied one breaks the invariant that bumps it.
    const auto check_version = [&](const char * invariant, const String & path, UInt64 expected)
    {
        Coordination::Stat stat;
        if (!zk.exists(path, &stat))
            add(invariant, path, fmt::format("missing, the applied version is {}", expected));
        else if (static_cast<UInt64>(stat.version) != expected)
            add(invariant, path, fmt::format("data version {}, the applied version is {}", stat.version, expected));
    };
    check_version("I-FENCE", paths.tableFence(), state.tableFenceVersion());
    check_version("I-MUT", paths.mutationFence(), state.mutationFenceVersion());
    check_version("I-LAYOUT", paths.layoutVersion(), state.layoutVersion());

    /// `T/metadata` holds the full metadata of the latest `ALTER_METADATA` (or `CREATE_TABLE`) group, at its version.
    String metadata_data;
    Coordination::Stat metadata_stat;
    if (!zk.tryGet(paths.metadata(), metadata_data, &metadata_stat))
    {
        add("I-LOG", paths.metadata(), "missing");
    }
    else
    {
        if (static_cast<UInt64>(metadata_stat.version) != state.metadataVersion())
            add("I-LOG", paths.metadata(), fmt::format("data version {}, the applied metadata version is {}", metadata_stat.version, state.metadataVersion()));
        if (parseMetadataNode(metadata_data, paths.metadata()) != state.metadata())
            add("I-LOG", paths.metadata(), "the metadata differs from the applied metadata of the log");
    }

    /// I-LAYOUT: no part is written under a layout the table has not reached.
    const auto check_layout = [&](const CatalogPartRecord & part)
    {
        if (part.layout_version > state.layoutVersion())
            add("I-LAYOUT", paths.part(part.part_uuid),
                fmt::format("part layout version {} is above the table's layout version {}", part.layout_version, state.layoutVersion()));
    };
    for (const auto & [uuid, part] : state.activeParts())
        check_layout(part);
    for (const auto & [uuid, part] : state.detachedParts())
        check_layout(part);
}

void CatalogCheck::checkPartRecords()
{
    const auto names = zk.getChildren(paths.parts());
    std::vector<std::string> record_paths;
    VectorWithMemoryTracking<UUID> uuids;
    record_paths.reserve(names.size());
    uuids.reserve(names.size());
    for (const auto & name : names)
    {
        UUID uuid;
        if (!tryParse(uuid, name))
        {
            add("I-PART", paths.parts() + "/" + name, "a node whose name is not a part UUID");
            continue;
        }
        uuids.push_back(uuid);
        record_paths.push_back(paths.part(uuid));
    }
    auto responses = zk.tryGet(record_paths);
    for (size_t i = 0; i < uuids.size(); ++i)
    {
        /// GC collects the records of parts covered by a range drop without a group (`M-GC-COLLECT-PART`).
        if (responses[i].error == Coordination::Error::ZNONODE)
            continue;
        if (responses[i].error != Coordination::Error::ZOK)
            throw zkutil::KeeperException::fromPath(responses[i].error, record_paths[i]);
        part_records.emplace(uuids[i], PartRecordRead{responses[i].stat.version, CatalogPartStateRecord::parse(responses[i].data)});
    }

    for (const auto & [uuid, read] : part_records)
    {
        const String path = paths.part(uuid);
        if (read.version != 0 && read.version != 1)
        {
            add("I-PART", path, fmt::format("data version {}: a record is set at most once, from active (0) to detached (1)", read.version));
            continue;
        }
        if (read.record.detached != (read.version == 1))
            add("I-PART", path, fmt::format("data version {} with the state `{}` in its data", read.version, read.record.detached ? "detached" : "active"));

        const CatalogPartRecord * part = nullptr;
        if (read.version == 0)
        {
            part = state.findActivePart(uuid);
            if (!part)
            {
                const auto & removals = state.pendingRemovals();
                const auto removal = removals.find(uuid);
                if (removal == removals.end())
                    add("I-PART", path, state.findDetachedPart(uuid)
                        ? String("active (version 0), the part is detached in the applied state")
                        : String("active (version 0), the applied state does not have the part"));
                else if (!removal->second.covered_by_range_drop)
                    add("I-PART", path, fmt::format("active (version 0), the part was consumed at position {}", removal->second.removal_position));
                /// A part covered by a range drop keeps its record until GC collects it.
                else if (removal->second.blobsets != read.record.blobsets)
                    add("I-PART", path, fmt::format("blobsets {}, the log lists {}", uuidListText(read.record.blobsets), uuidListText(removal->second.blobsets)));
            }
        }
        else
        {
            part = state.findDetachedPart(uuid);
            if (!part)
                add("I-PART", path, "detached (version 1), the part is not detached in the applied state");
        }
        if (part && part->blobsets != read.record.blobsets)
            add("I-PART", path, fmt::format("blobsets {}, the log lists {}", uuidListText(read.record.blobsets), uuidListText(part->blobsets)));
    }

    for (const auto & [uuid, part] : state.activeParts())
        if (!part_records.contains(uuid))
            add("I-PART", paths.part(uuid), "missing, the part is active in the applied state");
    for (const auto & [uuid, part] : state.detachedParts())
        if (!part_records.contains(uuid))
            add("I-PART", paths.part(uuid), "missing, the part is detached in the applied state");
}

void CatalogCheck::checkFences()
{
    const auto check = [&](const char * invariant, const String & dir, const MapWithMemoryTracking<String, UInt64> & applied, auto path_of)
    {
        const auto names = zk.getChildren(dir);
        std::vector<std::string> fence_paths;
        fence_paths.reserve(names.size());
        for (const auto & name : names)
            fence_paths.push_back(dir + "/" + name);
        auto responses = zk.exists(fence_paths);
        SetWithMemoryTracking<String> seen;
        for (size_t i = 0; i < names.size(); ++i)
        {
            /// Fences are never removed while the table exists.
            if (responses[i].error != Coordination::Error::ZOK)
                throw zkutil::KeeperException::fromPath(responses[i].error, fence_paths[i]);
            seen.insert(names[i]);
            const auto version = static_cast<UInt64>(responses[i].stat.version);
            const auto it = applied.find(names[i]);
            if (it == applied.end())
                add(invariant, fence_paths[i], fmt::format("data version {}, no group of the log bumped the fence", version));
            else if (version != it->second)
                add(invariant, fence_paths[i], fmt::format("data version {}, the applied version is {}", version, it->second));
        }
        for (const auto & [partition_id, version] : applied)
            if (!seen.contains(partition_id))
                add(invariant, path_of(partition_id), fmt::format("missing, the applied version is {}", version));
    };
    check("I-FENCE", paths.fences(), state.rangeFences(), [&](const String & q) { return paths.fence(q); });
    check("I-PATCH", paths.patchFences(), state.patchFences(), [&](const String & q) { return paths.patchFence(q); });
}

void CatalogCheck::checkBlobsets()
{
    /// The blobsets of the table, and the blobsets of other tables its parts read from.
    SetWithMemoryTracking<UUID> referenced;
    for (const auto & [uuid, read] : part_records)
        referenced.insert(read.record.blobsets.begin(), read.record.blobsets.end());

    const String dir = root + "/blobsets";
    const auto names = zk.getChildren(dir);
    std::vector<std::string> blobset_paths;
    VectorWithMemoryTracking<UUID> uuids;
    blobset_paths.reserve(names.size());
    uuids.reserve(names.size());
    for (const auto & name : names)
    {
        UUID uuid;
        if (!tryParse(uuid, name))
            continue;
        uuids.push_back(uuid);
        blobset_paths.push_back(CatalogPaths::blobsetPath(root, uuid));
    }
    auto responses = zk.tryGet(blobset_paths);

    for (size_t i = 0; i < uuids.size(); ++i)
    {
        if (responses[i].error == Coordination::Error::ZNONODE)
            continue;
        if (responses[i].error != Coordination::Error::ZOK)
            throw zkutil::KeeperException::fromPath(responses[i].error, blobset_paths[i]);
        auto record = BlobsetRecord::parse(responses[i].data);
        if (record.table != table_uuid && !referenced.contains(uuids[i]))
            continue;

        const UUID & uuid = uuids[i];
        const String & path = blobset_paths[i];
        const String refs_path = CatalogPaths::blobsetRefsPath(root, uuid);
        const String attempt_path = CatalogPaths::nodeAttemptPath(root, record.owner.node, uuid);
        Coordination::Stat stat = responses[i].stat;

        /// The state, `refs` and the attempt entry are read in turn; a blobset that changed meanwhile is read again,
        /// so that only a combination that existed at one time is reported.
        for (size_t attempt = 0;; ++attempt)
        {
            const bool has_refs = zk.exists(refs_path);
            const bool has_attempt = zk.exists(attempt_path);
            String data_after;
            Coordination::Stat stat_after;
            if (!zk.tryGet(path, data_after, &stat_after))
                break;
            if (stat_after.mzxid != stat.mzxid)
            {
                if (attempt >= 10)
                    throw Exception(ErrorCodes::ABORTED, "The blobset {} changed during each of {} reads", path, attempt + 1);
                record = BlobsetRecord::parse(data_after);
                stat = stat_after;
                continue;
            }

            const auto state_name = blobsetStateName(record.state);
            if (stat.version != expectedBlobsetVersion(record.state))
                add("I-BS1", path, fmt::format("state `{}` at data version {}, expected {}", state_name, stat.version, expectedBlobsetVersion(record.state)));
            const bool refs_expected = record.state == BlobsetState::Writing || record.state == BlobsetState::Committed;
            if (has_refs != refs_expected)
                add("R1", refs_path, fmt::format("{} while the blobset is `{}`", has_refs ? "exists" : "missing", state_name));
            /// `M-INTENT` creates the attempt entry, the commit removes it (`COMMIT-BLOBSET`), an abandoned blobset keeps
            /// it until `M-GC-REMOVE-BLOBSET`.
            if (record.state == BlobsetState::Writing && !has_attempt)
                add("I-BS1", attempt_path, "missing while the blobset is `writing`: its owner's self-cleanup and GC cannot find it");
            if ((record.state == BlobsetState::Committed || record.state == BlobsetState::Deleting) && has_attempt)
                add("I-BS1", attempt_path, fmt::format("exists while the blobset is `{}`", state_name));
            break;
        }
    }
}

void CatalogCheck::checkPartReferences()
{
    /// R2: every blobset a record lists has the reference of the part. Only `M-GC-COLLECT-PART` removes a part
    /// reference, together with the record if it still exists: a missing reference is read again with the record.
    for (const auto & [uuid, read] : part_records)
    {
        std::vector<std::string> ref_paths;
        ref_paths.reserve(read.record.blobsets.size());
        for (const auto & blobset : read.record.blobsets)
            ref_paths.push_back(CatalogPaths::blobsetRefPath(root, blobset, toString(uuid)));
        auto responses = zk.exists(ref_paths);
        for (size_t i = 0; i < ref_paths.size(); ++i)
        {
            if (responses[i].error == Coordination::Error::ZOK)
                continue;
            if (responses[i].error != Coordination::Error::ZNONODE)
                throw zkutil::KeeperException::fromPath(responses[i].error, ref_paths[i]);
            if (!zk.exists(paths.part(uuid)) || zk.exists(ref_paths[i]))
                continue;
            add("R2", ref_paths[i], fmt::format("missing, the record {} lists the blobset", paths.part(uuid)));
        }
    }
}

void CatalogCheck::checkAttempts()
{
    const String nodes_dir = root + "/nodes";
    for (const auto & node_id : zk.getChildren(nodes_dir))
    {
        const String attempts_dir = CatalogPaths::nodeAttemptsPath(root, node_id);
        Strings attempts;
        if (zk.tryGetChildren(attempts_dir, attempts) != Coordination::Error::ZOK)
            continue;
        std::vector<std::string> attempt_paths;
        attempt_paths.reserve(attempts.size());
        for (const auto & attempt : attempts)
            attempt_paths.push_back(attempts_dir + "/" + attempt);
        auto responses = zk.tryGet(attempt_paths);
        for (size_t i = 0; i < attempts.size(); ++i)
        {
            if (responses[i].error == Coordination::Error::ZNONODE)
                continue;
            if (responses[i].error != Coordination::Error::ZOK)
                throw zkutil::KeeperException::fromPath(responses[i].error, attempt_paths[i]);
            if (parseAttemptTable(responses[i].data, attempt_paths[i]) != table_uuid)
                continue;
            UUID blobset_uuid;
            if (!tryParse(blobset_uuid, attempts[i]))
            {
                add("I-BS1", attempt_paths[i], "an attempt entry whose name is not a blobset UUID");
                continue;
            }
            /// `M-GC-REMOVE-BLOBSET` removes the blobset and its attempt entry in one `multi`: read the blobset, then the
            /// entry again.
            if (zk.exists(CatalogPaths::blobsetPath(root, blobset_uuid)) || !zk.exists(attempt_paths[i]))
                continue;
            add("I-BS1", attempt_paths[i], "an attempt entry without its blobset node");
        }
    }
}

void CatalogCheck::checkRemovedPartReferences()
{
    /// I-H2: GC removes the references of a removed part, and the record of a part covered by a range drop, only at a
    /// removal position `r <= H`. The references are read first and `H` after them: `H` never decreases, so a reference
    /// missing with `r` above that `H` was removed before its horizon.
    struct Missing
    {
        String path;
        String what;
        UInt64 removal_position;
    };
    VectorWithMemoryTracking<Missing> missing;
    for (const auto & [uuid, removed] : state.pendingRemovals())
    {
        std::vector<std::string> ref_paths;
        ref_paths.reserve(removed.blobsets.size());
        for (const auto & blobset : removed.blobsets)
            ref_paths.push_back(CatalogPaths::blobsetRefPath(root, blobset, toString(uuid)));
        auto responses = zk.exists(ref_paths);
        for (size_t i = 0; i < ref_paths.size(); ++i)
            if (responses[i].error == Coordination::Error::ZNONODE)
                missing.push_back({ref_paths[i], "the reference", removed.removal_position});
        if (removed.covered_by_range_drop && !zk.exists(paths.part(uuid)))
            missing.push_back({paths.part(uuid), "the record of a part covered by a range drop", removed.removal_position});
    }
    if (missing.empty())
        return;

    const UInt64 horizon = CatalogGcHorizonRecord::parse(zk.get(paths.gcHorizon())).position;
    for (const auto & item : missing)
        if (item.removal_position > horizon)
            add("I-H2", item.path, fmt::format("{} is collected, the part was removed at position {} above the GC horizon {}",
                item.what, item.removal_position, horizon));
}

void CatalogCheck::checkReadersAndOperations()
{
    /// I-H1: `H` first, then the pins. A reader registered later pins at least the later `H`, and no pin decreases.
    const UInt64 horizon = CatalogGcHorizonRecord::parse(zk.get(paths.gcHorizon())).position;
    const UInt64 truncated_below = snapshot.truncated_below;

    const auto readers = zk.getChildren(paths.readers());
    std::vector<std::string> reader_paths;
    reader_paths.reserve(readers.size());
    for (const auto & reader : readers)
        reader_paths.push_back(paths.reader(reader));
    auto reader_responses = zk.tryGet(reader_paths);
    for (size_t i = 0; i < readers.size(); ++i)
    {
        /// Ephemeral: a reader whose session ended meanwhile.
        if (reader_responses[i].error == Coordination::Error::ZNONODE)
            continue;
        if (reader_responses[i].error != Coordination::Error::ZOK)
            throw zkutil::KeeperException::fromPath(reader_responses[i].error, reader_paths[i]);
        const auto record = CatalogReaderRecord::parse(reader_responses[i].data);
        if (record.positions.pinned < horizon)
            add("I-H1", reader_paths[i], fmt::format("pinned {} is below the GC horizon {}", record.positions.pinned, horizon));
        if (truncated_below > record.positions.applied + 1)
            add("I-T1", reader_paths[i], fmt::format("applied {}, the log is truncated below {}", record.positions.applied, truncated_below));
    }

    const auto ops = zk.getChildren(paths.ops());
    std::vector<std::string> op_paths;
    op_paths.reserve(ops.size());
    for (const auto & op : ops)
        op_paths.push_back(paths.op(op));
    auto op_responses = zk.tryGet(op_paths);
    for (size_t i = 0; i < ops.size(); ++i)
    {
        if (op_responses[i].error == Coordination::Error::ZNONODE)
            continue;
        if (op_responses[i].error != Coordination::Error::ZOK)
            throw zkutil::KeeperException::fromPath(op_responses[i].error, op_paths[i]);
        const auto pin = parseOperationPin(ops[i], op_responses[i].data);
        if (!pin)
            continue;
        if (*pin < horizon)
            add("I-H1", op_paths[i], fmt::format("pinned {} is below the GC horizon {}", *pin, horizon));
        if (truncated_below > *pin + 1)
            add("I-T1", op_paths[i], fmt::format("pinned {}, the log is truncated below {}", *pin, truncated_below));
    }
}

}

String invariantOfSkippedGroup(const String & reason)
{
    const auto has = [&](std::string_view needle) { return reason.find(needle) != String::npos; };
    if (has("is not active") || has("is not detached") || has("already known") || has("duplicate part UUID")
        || (has("more than once") && !has("partition")))
        return "I-PART";
    if (has("PATCH") || has("patch fence"))
        return "I-PATCH";
    if (has("mutation_fence") || has("MUTATION"))
        return "I-MUT";
    if (has("layout"))
        return "I-LAYOUT";
    if (has("fence"))
        return "I-FENCE";
    return "I-LOG";
}

VectorWithMemoryTracking<CatalogViolation> checkCatalog(
    zkutil::ZooKeeper & zookeeper, ICatalogMetaStore & meta_store, const String & root, const UUID & table_uuid, size_t max_attempts)
{
    const String table_root = CatalogPaths::tablePath(root, table_uuid);
    /// Every read of the check sees at least what was committed before it started.
    zookeeper.sync(table_root);
    if (!zookeeper.exists(table_root))
        throw Exception(ErrorCodes::UNKNOWN_TABLE, "The table with UUID {} has no catalog under {}", table_uuid, table_root);

    for (size_t attempt = 0; attempt < max_attempts; ++attempt)
    {
        CatalogCheck check(zookeeper, meta_store, root, table_uuid);
        if (auto violations = check.run())
        {
            std::sort(violations->begin(), violations->end());
            return std::move(*violations);
        }
    }
    throw Exception(ErrorCodes::ABORTED, "The log or the snapshot of the catalog {} changed during each of {} reads", table_root, max_attempts);
}

}
