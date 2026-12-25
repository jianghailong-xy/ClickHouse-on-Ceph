#pragma once

#include <Disks/DiskObjectStorage/ObjectStorages/Rados/RadosObjectStorage.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>

#include <optional>

namespace DB
{

/// Small objects with a payload and an omap in one (pool, namespace) (design/clickhouse-on-ceph.md sections 4.3 and 5.15): the
/// primitives on which the meta store of the catalog engine is built. The pool must be replicated, because erasure-coded pools
/// have no omap.
///
/// Unlike `RadosStripedObjects`, an object is one RADOS object, written with one operation, so its payload must be below
/// `osd_max_write_size`. Writes and removals use `LIBRADOS_OPERATION_FULL_TRY`, so that a full pool fails them instead of
/// blocking them, and are issued again when they time out (`max_write_attempts`): an attempt that timed out may have been
/// applied, or may be applied later, which every operation here tolerates as its comment says. The requests are synchronous.
/// Thread-safe.
class RadosMetaObjects
{
public:
    using Omap = MapWithMemoryTracking<String, String>;

    RadosMetaObjects(RadosClusterPtr cluster_, rados_ioctx_t ioctx_, String description_);

    /// Creates the object with its payload and omap entries in one atomic operation, unless an object exists: then changes
    /// nothing and returns false. If an attempt timed out and the next one finds the object, its xattr `ch.id` tells
    /// whether the earlier attempt created it.
    bool create(const String & key, const String & payload, const Omap & entries = {}) const;

    /// The size of the payload, or nullopt if there is no object.
    std::optional<UInt64> size(const String & key) const;

    /// When the object was last changed, by the clock of the client that wrote it, or nullopt if there is no object.
    std::optional<Int64> lastModifiedMilliseconds(const String & key) const;

    /// Reads `length` bytes of the payload from `offset`. Throws `CANNOT_READ_ALL_DATA` if it is shorter, and `FILE_DOESNT_EXIST`
    /// if there is no object.
    String read(const String & key, UInt64 offset, UInt64 length) const;

    /// Returns false if there was no object. An attempt that timed out may still remove the object later, so a key must not be
    /// used again after its removal, unless losing the new object is harmless.
    bool remove(const String & key) const;

    /// Sets omap entries, and creates the object if it does not exist. Never reads them, so concurrent writers of different
    /// entries do not disturb each other. More entries than one operation takes (`max_entries_per_operation`,
    /// `max_bytes_per_operation`) are written by several operations, in the order of the names. Setting the same entries again
    /// changes nothing.
    void setOmap(const String & key, const Omap & entries) const;

    /// All omap entries, read in pages, or nullopt if there is no object. An entry that is set meanwhile may be missing.
    std::optional<Omap> getOmap(const String & key) const;

    /// The omap entries with the given names; missing ones are absent from the result. Nullopt if there is no object.
    std::optional<Omap> getOmapByNames(const String & key, const VectorWithMemoryTracking<String> & names) const;

    /// Removes omap entries. A missing entry or object is not an error, and the object stays, even without entries. As for
    /// `remove`, a name must not be used again.
    void removeOmapEntries(const String & key, const VectorWithMemoryTracking<String> & names) const;

    /// Sets the entry `name` to `value` if its current value is less, compared as byte strings (a missing one is less than
    /// every other), in one atomic operation (`rados_write_op_omap_cmp2`). So the value never decreases, whoever writes it and
    /// however late a write is applied. Returns false if the current value is not less.
    bool raiseOmapEntry(const String & key, const String & name, const String & value) const;

    const String & getDescription() const { return description; }
    const RadosClusterPtr & getCluster() const { return cluster; }
    rados_ioctx_t getIoCtx() const { return ioctx; }

    /// The bounds of one omap operation. An OSD returns at most `osd_max_omap_entries_per_request` (1024) entries per request.
    static constexpr size_t max_entries_per_operation = 1000;
    static constexpr size_t max_bytes_per_operation = 4 * 1024 * 1024;

private:
    [[noreturn]] void throwError(int code, const String & operation, const String & key) const;

    /// Fills a write operation with `fill`, executes it, and repeats that while it times out. `rc` is the last result. Returns
    /// the number of attempts that timed out before it.
    template <typename Fill>
    size_t write(ProfileEvents::Event requests, const String & key, int & rc, Fill && fill) const;

    /// Executes one read operation, which `add` fills, and adds the entries of its iterator to `result`. Returns the result of
    /// the operation.
    template <typename Add>
    int readOmap(const String & key, Omap & result, Add && add) const;

    std::optional<String> getObjectID(const String & key) const;

    RadosClusterPtr cluster;
    const RadosAPI & rados;
    rados_ioctx_t ioctx;
    const String description;
};

}
