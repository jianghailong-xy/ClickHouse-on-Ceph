#pragma once

#include <Storages/MergeTree/SharedCatalog/BlobsetStorage.h>
#include <Storages/MergeTree/SharedCatalog/GcMetaState.h>

#include <Common/Logger.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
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
    /// The pools of a `rados` disk are listed by slices of about so many objects, `listing_threads` of them at once.
    UInt64 objects_per_slice = 10'000;
    size_t listing_threads = 4;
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
    /// A scan stopped only because the round has looked at `objects_per_round` objects.
    bool has_more = false;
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
/// On a `rados` disk (work item `P3.2`), one scan covers the data pool and the meta pool for all tables and all tenants of the catalog root
/// that have their objects there (`RadosGcPools`), whichever disks they use: a listing of one namespace walks the whole pool anyway. The
/// tenants are the namespaces of the disks that GC uses, and every other namespace where GC of this very catalog (root and `cluster_id`) left
/// its state, for example of a tenant whose last table was dropped. The objects of other namespaces belong to other catalogs and are left alone.
/// The scan sees RADOS objects, so it also finds the stripes of a blob whose head was never written. Every tenant keeps its own record of
/// candidates in its own namespace.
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
        /// The content of `R/cluster_id`.
        String cluster_id;
        /// The regression checks, and the record of the generation, of the meta store of a tenant that no disk of this round led to. Called
        /// before anything in it is changed. Does not return if they latch GC.
        std::function<void(const std::shared_ptr<ICatalogMetaStore> & meta_store)> use_meta_store;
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

    /// Works on one disk, or on all disks with the same `BlobsetStorage::pools` at once: deletes the candidates whose grace has passed, then
    /// scans.
    void run(const VectorWithMemoryTracking<BlobsetStorage> & storages, const Round & round, OrphanScannerStats & stats);

    /// Forgets the unfinished scans and what is recorded: another process may have led GC since the last round.
    void reset();

private:
    struct Object;
    struct Scan;
    struct RecordedScan;
    struct Tenant;
    struct Storage;

    void loadPools(Storage & storage, const Round & round);
    /// `keys`: the objects below `orphans/{root}` of the tenant.
    void loadRecordedScans(Tenant & tenant, const VectorWithMemoryTracking<String> & keys);
    void deleteCandidates(Storage & storage, const String & tenant_name, const Round & round, OrphanScannerStats & stats);
    bool isScanDue(const Storage & storage, const Round & round) const;
    void scanPlain(Storage & storage, const Round & round, OrphanScannerStats & stats);
    void scanPools(Storage & storage, const Round & round, OrphanScannerStats & stats);
    void classify(Storage & storage, VectorWithMemoryTracking<Object> objects, const Round & round, OrphanScannerStats & stats);
    /// Records the candidates of the scan.
    void finish(Storage & storage, const Round & round, OrphanScannerStats & stats);

    const String root;
    const OrphanScannerSettings settings;
    const LoggerPtr log;

    /// By `RadosGcPools::identity`, or `ICatalogMetaStore::identity` for other disks.
    MapWithMemoryTracking<String, std::unique_ptr<Storage>> storages_by_identity;
};

}
