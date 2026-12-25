#pragma once

#include <Storages/MergeTree/SharedCatalog/CatalogState.h>
#include <Storages/MergeTree/SharedCatalog/ICatalogMetaStore.h>

#include <Common/MapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Core/UUID.h>

#include <optional>
#include <string_view>

/// Catalog snapshots in the meta store (work item `P1.17`; design section 5.8; protocol sections 5.4, 10.1).
///
/// A snapshot of a table at a position is a root object and one object per partition. The root holds everything of the
/// state that is not per partition, and the list of the partition objects with their checksums. A partition whose
/// content did not change since the previous snapshot is not written again: the root names the object of the snapshot
/// that wrote it. The pending-removal list (per partition) and the finished mutations (in the root) are carried too,
/// although they are not part of the shared state and of its checksum.
///
/// The objects of one attempt to write a snapshot are in their own directory
/// `snapshots/{table_uuid}/{position}-{gc_generation}/`: every GC round has its own generation, so an attempt never meets
/// the objects of another one. Only the pointer `T/snapshot` makes a snapshot exist: the objects of an attempt that was
/// not published are garbage, which `removeOldCatalogSnapshots` deletes once the pointer passed their position.
namespace DB::SharedCatalog
{

namespace CatalogSnapshotKeys
{
    /// The name of an attempt's directory, `<position>-<gc_generation>`.
    String directoryName(UInt64 position, UInt64 generation);
    /// The position in a directory name. Throws `CORRUPTED_DATA` for another name.
    UInt64 positionOfDirectory(std::string_view directory_name);

    /// `snapshots/{table_uuid}`: all snapshot objects of the table are below it.
    String table(const UUID & table_uuid);
    String root(const UUID & table_uuid, const String & directory_name);
    String partition(const UUID & table_uuid, const String & directory_name, const String & partition_id);
    /// The directory name in the key of an object below `table(table_uuid)`. Throws `CORRUPTED_DATA` for another key.
    String directoryNameOf(const UUID & table_uuid, const String & key);
}

/// The object of one partition. Partitions of patch parts have their own objects. In a store with maps (RADOS) it is a map with
/// an entry per part and per pending removal, and the checksum in the root is still that of `serialize`.
struct CatalogSnapshotPartition
{
    String partition_id;
    VectorWithMemoryTracking<CatalogPartRecord> active_parts;
    VectorWithMemoryTracking<CatalogPartRecord> detached_parts;
    VectorWithMemoryTracking<CatalogRemovedPart> pending_removals;

    String serialize(const UUID & table_uuid) const;
    static CatalogSnapshotPartition parse(std::string_view data, const UUID & table_uuid);

    bool operator==(const CatalogSnapshotPartition &) const = default;
};

/// The root object.
struct CatalogSnapshotRoot
{
    struct Partition
    {
        /// The attempt that wrote the object.
        String directory;
        /// `sipHash128` of `CatalogSnapshotPartition::serialize`.
        UInt128 checksum{};

        bool operator==(const Partition &) const = default;
    };

    /// Without parts and pending removals, which are in the objects of the partitions.
    CatalogSnapshotData data;
    MapWithMemoryTracking<String, Partition> partitions;
    /// The directories of the published snapshots before this one that are kept (`snapshot_retention`), newest first.
    VectorWithMemoryTracking<String> previous;

    String serialize(const UUID & table_uuid) const;
    static CatalogSnapshotRoot parse(std::string_view bytes, const UUID & table_uuid);

    bool operator==(const CatalogSnapshotRoot &) const = default;
};

/// A snapshot whose objects are written and validated, but that is not published yet.
struct WrittenCatalogSnapshot
{
    UInt64 position = 0;
    /// The key of the root object, for `T/snapshot`.
    String root;
    /// The checksum of the state at `position`.
    UInt128 checksum{};
    size_t partitions_written = 0;
    size_t partitions_reused = 0;
};

/// Writes the snapshot of `state` and validates it (protocol section 10.1, precondition): loads it back and compares it with
/// `state`. `published_root` is the root of the latest published snapshot, empty if there is none: the partitions that did
/// not change since then are referenced. Throws `CORRUPTED_DATA` if the loaded state differs.
WrittenCatalogSnapshot writeCatalogSnapshot(
    ICatalogMetaStore & store,
    const UUID & table_uuid,
    const CatalogState & state,
    UInt64 generation,
    const String & published_root,
    size_t retention);

/// Loads the snapshot that `pointer` names. Throws `FILE_DOESNT_EXIST` if an object is missing, and `CORRUPTED_DATA` if an
/// object or the checksum of the loaded state is not what the root and the pointer say (fail closed).
CatalogState loadCatalogSnapshot(ICatalogMetaStore & store, const UUID & table_uuid, const CatalogSnapshotPointer & pointer);

/// The state in the snapshot whose root object is `root_key`, validated against the checksums of its own objects only, not
/// against a pointer: for `SYSTEM CHECK SCMT CATALOG`, which reports a pointer that disagrees with its snapshot. Everything
/// else uses `loadCatalogSnapshot`. Throws as it does.
CatalogState loadCatalogSnapshotState(ICatalogMetaStore & store, const UUID & table_uuid, const String & root_key);

/// Deletes the objects at or below the position of the published snapshot `pointer` that neither it nor the `retention - 1`
/// snapshots before it use: older snapshots, and attempts that were not published. Objects above that position are not
/// touched, so a GC leader that lost its leadership deletes nothing of the snapshots its successor published: they refer
/// below that position only to objects that the snapshot `pointer` refers to. Returns the number of deleted objects.
size_t removeOldCatalogSnapshots(ICatalogMetaStore & store, const UUID & table_uuid, const CatalogSnapshotPointer & pointer, size_t retention);

/// Deletes every snapshot object of a purged table (`M-TABLE-PURGE`, protocol section 11.4, step 6).
size_t removeAllCatalogSnapshots(ICatalogMetaStore & store, const UUID & table_uuid);

}
