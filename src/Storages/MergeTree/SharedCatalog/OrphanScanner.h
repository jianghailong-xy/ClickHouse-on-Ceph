#pragma once

#include <Storages/MergeTree/SharedCatalog/GcMetaState.h>
#include <Storages/MergeTree/SharedCatalog/ICatalogMetaStore.h>

#include <Common/Logger.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage_fwd.h>
#include <base/UUID.h>

#include <functional>
#include <memory>
#include <optional>
#include <vector>

namespace DB::SharedCatalog
{

struct OrphanScannerSettings
{
    /// The time between the end of a scan and the start of the next one, in Keeper time. 0: no scans.
    Int64 scan_interval_ms = 24 * 3600 * 1000;
    /// `orphan_grace`: how long a candidate waits before it is checked again and deleted, in Keeper time.
    Int64 grace_ms = 24 * 3600 * 1000;
    /// More candidates than this fraction of the scanned objects latch GC, once there are more than `fraction_min_count`: in
    /// a small storage a single zombie writer exceeds any fraction.
    double max_fraction = 0.01;
    UInt64 fraction_min_count = 1000;
    /// More candidates than this latch GC.
    UInt64 max_count = 1'000'000;
    /// The objects that one round looks at; the next round goes on from there.
    UInt64 objects_per_round = 100'000;
    /// How long GC remembers a deleted blobset. A zombie that writes even later latches GC, although nothing is lost.
    Int64 tombstone_lifetime_ms = 7LL * 24 * 3600 * 1000;
    /// Objects per delete request, and blobsets per `M-GC-ORPHAN-RECHECK`.
    size_t delete_batch = 100;
};

struct OrphanScannerStats
{
    UInt64 scans_finished = 0;
    UInt64 objects_scanned = 0;
    /// Objects recorded as orphans that wait for `orphan_grace`, of all scans.
    UInt64 candidates = 0;
    UInt64 objects_deleted = 0;
    /// Objects without a node, a tombstone, and a journal of this catalog root: never deleted.
    UInt64 objects_unattributed = 0;
    UInt64 tombstones_expired = 0;
};

/// Step 4 of the garbage collection (work item `P1.16`; design section 5.6; protocol section 8.9): finds and deletes the
/// objects that no blobset node leads to, which are those that a zombie wrote after GC had deleted its blobset.
///
/// The scan decides on the absence of Keeper state, and a Keeper that was restored from a backup has forgotten blobsets that
/// are committed. So the absence of a node is not enough: an object is an orphan only if GC left a tombstone of its
/// blobset (`GcMetaState`). A blobset of this catalog root without a node and without a tombstone was never deleted by GC,
/// so Keeper forgot it, and the scan latches GC instead of deleting anything.
///
/// The probes of `createCatalogMetaStore` (`probes/<uuid>`) are the exception: they belong to no blobset and hold no data. One
/// that is left was written by a process that was killed before it removed it, and is an orphan without a proof.
///
/// Two phases. A scan lists the objects of a disk (blobs, manifests, journals, commit records, snapshots, probes) in pages, over as many rounds as it
/// needs, and calls `sync` between the listing of a page and the check of its nodes: the node of a blobset is created
/// before its first object, so the check sees the node of every listed object that is in use. At its end it records the
/// candidates in the meta store. After `orphan_grace` a later round checks them again with `GC-FENCE`
/// (`M-GC-ORPHAN-RECHECK`) and deletes them.
///
/// The scanner belongs to one GC leader. A new leader reads the recorded candidates, and starts an unfinished scan again.
class OrphanScanner
{
public:
    /// What the round of the GC leader provides.
    struct Round
    {
        /// The Keeper time of the round.
        Int64 clock_ms = 0;
        UInt64 generation = 0;
        /// Calls `sync`, then tells for each path whether the node exists.
        std::function<std::vector<bool>(const std::vector<String> & paths)> exists;
        /// `M-GC-ORPHAN-RECHECK`: succeeds if the round still leads and none of the nodes exists, throws otherwise.
        std::function<void(const std::vector<String> & paths)> recheck;
        /// `M-GC-LATCH`; does not return.
        std::function<void(const String & reason, const String & details)> latch;
        /// Throws if the round has to stop.
        std::function<void()> check_stop;
    };

    OrphanScanner(String root_, OrphanScannerSettings settings_, LoggerPtr log_);
    ~OrphanScanner();

    /// Works on one disk: deletes the candidates whose grace has passed, then scans.
    void run(const ObjectStoragePtr & object_storage, const std::shared_ptr<ICatalogMetaStore> & meta_store, const Round & round, OrphanScannerStats & stats);

    /// Forgets the unfinished scans and what is recorded: another process may have led GC since the last round.
    void reset();

private:
    struct Object;
    struct Scan;
    struct RecordedScan;
    struct Disk;

    void loadRecordedScans(Disk & disk, GcMetaState & state);
    void deleteCandidates(Disk & disk, GcMetaState & state, const ObjectStoragePtr & object_storage, const Round & round, OrphanScannerStats & stats);
    void scan(Disk & disk, GcMetaState & state, const ObjectStoragePtr & object_storage, const Round & round, OrphanScannerStats & stats);
    void classify(Scan & current, GcMetaState & state, VectorWithMemoryTracking<Object> objects, const Round & round, OrphanScannerStats & stats);
    void finish(Disk & disk, GcMetaState & state, const Round & round, OrphanScannerStats & stats);

    const String root;
    const OrphanScannerSettings settings;
    const LoggerPtr log;

    /// By `ICatalogMetaStore::identity`.
    MapWithMemoryTracking<String, std::unique_ptr<Disk>> disks;
};

}
