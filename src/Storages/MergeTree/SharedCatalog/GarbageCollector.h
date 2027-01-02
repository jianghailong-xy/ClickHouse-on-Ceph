#pragma once

#include <Storages/MergeTree/SharedCatalog/Blobset.h>
#include <Storages/MergeTree/SharedCatalog/BlobsetStorage.h>
#include <Storages/MergeTree/SharedCatalog/CatalogPaths.h>
#include <Storages/MergeTree/SharedCatalog/CatalogWriteId.h>
#include <Storages/MergeTree/SharedCatalog/ICatalogMetaStore.h>
#include <Storages/MergeTree/SharedCatalog/LeaderElection.h>
#include <Storages/MergeTree/SharedCatalog/NodeRegistry.h>
#include <Storages/MergeTree/SharedCatalog/OrphanScanner.h>
#include <Storages/MergeTree/SharedCatalog/TableDefinition.h>

#include <Common/Logger.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/SetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/ZooKeeper/ZooKeeperWithFaultInjection.h>
#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage_fwd.h>

#include <atomic>
#include <functional>
#include <memory>
#include <mutex>
#include <utility>
#include <vector>

namespace DB::SharedCatalog
{

class CatalogLogTailer;
class CatalogState;
enum class CatalogTailerStatus : UInt8;
struct CatalogLogEntryIdentity;
class GcTablePass;

/// Settings of the GC leader (server configuration `shared_catalog.gc.*`, design sections 5.6, 5.12, 5.16).
struct GarbageCollectorSettings
{
    /// The interval of background rounds. 0: no background rounds, only `SYSTEM SCMT GC`.
    UInt64 interval_ms = 30'000;
    /// `blobset_owner_timeout`: an owner whose heartbeat is older than this in Keeper time is dead (protocol section
    /// 8.4). Must exceed the clock offset between Keeper servers and the heartbeat interval by a wide margin. The default
    /// is that of the engine setting of the same name (design section 13, `P1.1`): GC acts on all tables of a root.
    Int64 blobset_owner_timeout_ms = 600'000;
    /// `old_parts_lifetime` in Keeper time (protocol section 8.6): a removed part is collected only when the group that
    /// removed it is older than this. Hygiene, not safety.
    Int64 old_parts_lifetime_ms = 480'000;
    /// The delay between `DROP TABLE` and the purge in Keeper time (`database_atomic_delay_before_drop_table_sec`,
    /// design section 5.12). `UNDROP` works until the purge starts.
    Int64 drop_delay_ms = 480'000;
    /// Attempts per write whose outcome is unknown (protocol section 3.7).
    size_t max_retries = 10;
    /// Keeper operations per `multi` of the removals in batches (`M-LOG-DELETE`, the subtree of a purged table).
    size_t remove_batch = 100;
    /// Objects per delete request.
    size_t object_delete_batch = 100;
    /// Independent part collections and blobset deletions in flight. Every worker uses the round's `GC-FENCE`.
    size_t collection_threads = 16;
    /// Parts collected in one pass over a table, including a table purge. A backlog continues in the next round.
    size_t max_parts_per_table = 10'000;
    /// A snapshot of a table is published once its log has this many entries after the previous one (design section 5.8).
    UInt64 snapshot_min_log_entries = 1000;
    /// `snapshot_retention`: how many published snapshots of a table are kept, with the latest one.
    size_t snapshot_retention = 3;
    /// Step 4, the orphan scan.
    OrphanScannerSettings orphans;
};

/// What one round did, for `SYSTEM SCMT GC` and the log.
struct GarbageCollectorRoundStats
{
    bool leader = false;
    /// `R/gc/latch` exists: found at the start of the round, or created by it.
    bool latched = false;
    UInt64 generation = 0;
    UInt64 tables = 0;
    /// Of these, the tables that the round left alone, because nothing changed since the last round found nothing to do.
    UInt64 tables_unchanged = 0;
    UInt64 horizons_advanced = 0;
    UInt64 parts_collected = 0;
    /// A table pass reached `max_parts_per_table` with more candidates left. The next background round starts immediately after progress.
    bool backlog = false;
    /// Wall time of the bounded collection pipeline: selection, part records and references, objects, nodes, and snapshot/truncation.
    UInt64 selection_ms = 0;
    UInt64 collect_ms = 0;
    UInt64 object_deletion_ms = 0;
    UInt64 node_removal_ms = 0;
    UInt64 snapshot_truncation_ms = 0;
    UInt64 preparation_ms = 0;
    UInt64 horizon_ms = 0;
    UInt64 global_cleanup_ms = 0;
    UInt64 orphan_scan_ms = 0;
    UInt64 round_ms = 0;
    UInt64 blobsets_deleted = 0;
    UInt64 blobsets_still_referenced = 0;
    UInt64 attempts_abandoned = 0;
    UInt64 objects_deleted = 0;
    UInt64 dedup_hashes_cleared = 0;
    /// Deduplication hashes outside of the deduplication window of their table (`M-DEDUP-CLEANUP`, `P1.10`).
    UInt64 dedup_hashes_expired = 0;
    /// Multi-step operations (`P1.20`): set `abandoned` by GC (`M-GC-OP-ABANDON`), removed after their cleanup
    /// (`M-GC-OP-CLEANUP`), their `op-<o>` references removed, and release records processed (`M-GC-RELEASED`).
    UInt64 operations_abandoned = 0;
    UInt64 operations_removed = 0;
    UInt64 operation_refs_released = 0;
    UInt64 released_records_processed = 0;
    /// In-place backups (`P5.5`) deleted by GC: backups that an abandoned operation left `writing`, and deletions that a
    /// process did not finish.
    UInt64 backups_deleted = 0;
    /// Snapshots (`P1.17`): `M-SNAPSHOT-PUBLISH`, the objects of older snapshots, `M-TRUNCATE` and `M-LOG-DELETE`.
    UInt64 snapshots_published = 0;
    UInt64 snapshot_objects_deleted = 0;
    UInt64 logs_truncated = 0;
    UInt64 log_entries_deleted = 0;
    UInt64 tables_purged = 0;
    OrphanScannerStats orphans;
    UInt64 errors = 0;

    /// An orphan scan that used up the budget of the round goes on at once too: a pool of many millions of objects takes hundreds of rounds,
    /// and with a pause after each of them a scan would last for hours. A scan that failed waits for the interval.
    bool shouldRunNextRoundImmediately() const { return ((backlog && parts_collected > 0) || orphans.has_more) && !latched; }

    String toString() const;
};

/// Resolves the `storage` (disk name) and `namespace` of a blobset record. Throws if the disk is not known on this
/// node or its namespace differs: GC then deletes nothing of that blobset (fail closed).
using BlobsetStorageResolver = std::function<BlobsetStorage(const String & storage, const String & objects_namespace)>;

/// The storage of the disk of a table, whose meta store has its snapshots, from the content of `T/metadata`: GC works without
/// the table object. Throws if the disk cannot be found.
using TableStorageResolver = std::function<BlobsetStorage(const String & table_metadata)>;

/// The window of a table from the content of `T/metadata`.
using DeduplicationWindowResolver = std::function<DeduplicationWindow(const String & table_metadata)>;

/// The GC leader of one Keeper cluster (work item `P1.15`; design sections 5.6, 5.9, 5.12, 5.16; protocol sections
/// 8.5–8.9, 9.6, 10.1, 10.2, 10.5, 11.2, 11.4, 11.6). Steps 1–3 of design section 5.6, snapshots and log truncation
/// (`P1.17`, design section 5.8), the orphan scan and the regression checks against the meta store (`P1.16`).
///
/// A round (`runRound`), on the leader only (`CatalogLeaderElection` under `R/leaders/gc`):
///  1. `sync`, then no round while `R/gc/latch` exists. Then the regression checks (`checkRegression`): Keeper must know everything
///     that GC recorded in the meta stores. If it does not, it was restored from an older state or replaced: `M-GC-LATCH`,
///     and nothing is deleted until an operator removes the latch.
///  2. `M-GC-GENERATION`, also recorded in the meta stores: the round's `gc_generation` version `w_gen`. From here every `multi` starts with `GC-FENCE`:
///     `check R/leaders/gc/<c>`, `check R/gc_generation v<w_gen>`, `check-absent R/gc/latch`. A failed fence ends the
///     round: the leader lost its candidate (a session loss), another round bumped the generation, or the latch is set.
///  3. `M-GC-CLOCK`: the round's Keeper time, the `mtime` of `R/gc/clock`, against which owner heartbeats, the age of
///     removing groups (`old_parts_lifetime`) and of `T/dropped` are measured. The local clock is never used.
///  4. Per table a pass (`GcTablePass`): the version of `T/readers` first; then every `multi` below also has `PASS-CHECK`, so a
///     round that goes on in a restored Keeper does not act on what it read of the table before the restore. `M-GC-PASS`
///     precedes the lists of the readers and operations, and the last log entry that GC applied is read with them: if it is
///     another one, GC latches. In the pass: the multi-step operations (`T/ops/*`, work item `P1.20`, protocol section 9.6): `M-GC-OP-ABANDON` for a
///     `running` or `committed` operation whose owner is dead in Keeper time, then `M-GC-OP-CLEANUP` of every
///     `abandoned` one (abandoned by GC or by its owner): per batch record, the removal of its `op-<o>` references with
///     the operation-version `check`, handing the blobsets to step 2 through `R/gc/released/<o>-<k>`, and finally the
///     record. Then `M-HORIZON-ADVANCE` through GC's own applier of the table's log, with the pins of the operations that
///     are not abandoned (`parseOperationPin`), then step 1 for a bounded set of parts removed
///     at or below the horizon (`M-GC-COLLECT-PART`, bounded batches of independent parts in parallel), step 2
///     (`M-GC-DELETE`, the objects of the journal, the journal, `M-GC-REMOVE-BLOBSET`) once for each of their blobsets,
///     and `M-DEDUP-CLEAR` for the partitions of parts covered by a range drop. Then a snapshot, if the log grew enough since the last one
///     (`M-SNAPSHOT-PUBLISH`), and the truncation of the log up to it (`M-TRUNCATE`, `M-LOG-DELETE`), and the removal of the
///     deduplication hashes outside of the window of the table (`M-DEDUP-CLEANUP`, work item `P1.10`). A table whose `T/dropped` is `purging`, or `dropped` for longer than
///     the drop delay, is purged instead (`M-TABLE-PURGE`).
///  5. Step 3: the attempts of every node (`R/nodes/*/attempts/*`): `M-GC-ABANDON` for a `writing` blobset whose
///     owner is dead in Keeper time, then the deletion of every `abandoned` blobset and its attempt entry.
///  6. `M-GC-RELEASED`: step 2 for the blobsets of every `R/gc/released/*` record, which is removed once each of them is
///     still referenced or deleted (protocol section 8.7).
///  7. Step 4: the orphan scan (`OrphanScanner`), which can latch GC too. The disks with the same pools of a Ceph cluster are scanned at once.
///
/// On a `rados` disk, everything here goes through the cephx user of GC (work item `P3.2`): `CatalogNode` gives the collector such storages only.
///
/// Before GC removes the node of a blobset or of a table, it leaves a tombstone in the meta store (`GcMetaState`).
///
/// Objects are deleted only of a blobset read as `deleting` or `abandoned`, which by R1 has no reference and can never
/// get one, and only keys that name that blobset. Every write's unknown outcome is resolved by reading the state after
/// `sync` and issuing what is still missing (protocol section 3.7); every step reads before it writes, so a new round
/// or a new leader resumes any step where it stopped.
class GarbageCollector
{
public:
    using ZooKeeperGetter = std::function<ZooKeeperWithFaultInjectionPtr()>;

    GarbageCollector(
        String root_,
        NodeOwner owner_,
        ZooKeeperGetter get_zookeeper_,
        BlobsetStorageResolver resolve_storage_,
        TableStorageResolver resolve_table_storage_,
        GarbageCollectorSettings settings_,
        LoggerPtr log_,
        DeduplicationWindowResolver resolve_deduplication_window_);
    ~GarbageCollector();

    /// One round. Rounds are serialized. Returns `leader = false` if this process is not the GC leader.
    ///
    /// `skip_unchanged_tables` (the background rounds): step 4 leaves out a table for which it would do nothing. That is
    /// known if the last pass over the table left nothing to do (`TableState::nothing_left`), and since then its log got no
    /// entry, it has no operation and it was not dropped. The regression checks still cover every table in every round. A
    /// table left out is only not collected, which is always safe; it gets a complete pass now and then all the same.
    GarbageCollectorRoundStats runRound(bool skip_unchanged_tables = false);

    /// The callback of the leader election's predecessor watch (a new election may make this process the leader).
    void setWakeCallback(std::function<void()> callback);

    /// Ends the running round before its next write, with `ABORTED`, and every later round. For the owner of the collector
    /// that is about to destroy it: a round over a large backlog takes minutes. The next leader resumes it.
    void requestStop() noexcept { stop_requested.store(true); }
    bool isStopRequested() const noexcept { return stop_requested.load(); }

    /// Removes the own candidate.
    void resign() noexcept;

    const GarbageCollectorSettings & getSettings() const { return settings; }

    /// Whether the last refresh of the election found this process the GC leader (`system.scmt_gc`, work item
    /// `P1.22`).
    bool isLeader() const { return election.isLeader(); }

private:
    struct Round;
    struct TableState;

    /// `GC-FENCE`.
    Coordination::Requests leaderFence(const Round & round) const;
    /// Leads every `multi` of the round: `GC-FENCE`, `PASS-CHECK` within a pass over a live table, or `PURGE-CHECK` within a purge.
    Coordination::Requests fence(const Round & round) const;
    /// Issues `ops` after `fence`. Returns the error and, on failure, the index in `ops` of the failing operation.
    /// Throws `ABORTED` if the fence failed or a stop was requested, and the Keeper exception of a hardware error.
    Coordination::Error fencedMulti(Round & round, CatalogWriteId write_id, const Coordination::Requests & ops, size_t & failed, Coordination::Responses * responses = nullptr);
    /// A release record can name tables whose passes completed independently: include every one of their `PASS-CHECK`s.
    Coordination::Error fencedMultiForTables(
        Round & round, const SetWithMemoryTracking<UUID> & table_uuids, CatalogWriteId write_id, const Coordination::Requests & ops, size_t & failed, Coordination::Responses * responses = nullptr);
    /// The last completed pass of a table, read once if a global cleanup step needs it after its own pass ended.
    const GcTablePass * tablePass(Round & round, const UUID & table_uuid);
    /// The shared flag stops queued workers and every later destructive step of the round.
    void stopRound(Round & round) const noexcept;
    void checkRoundRunning(Round & round) const;
    /// Throws `ABORTED` unless the round's fence still holds (read after `sync`).
    void checkFence(Round & round);
    /// Runs `step` again after a Keeper hardware error while the session is alive (the step reads the state again,
    /// which resolves the unknown outcome of its last write); rethrows when the session is gone or attempts run out.
    template <typename F>
    auto retryUnknown(Round & round, std::string_view what, F && step);

    /// `M-GC-LATCH` (protocol section 8.5), then throws `ABORTED`, which ends the round, also if the latch could not be created.
    [[noreturn]] void latch(Round & round, const String & reason, const String & details);

    /// The regression checks (protocol section 8.5): compares Keeper with the meta stores of all tables. Latches GC if Keeper
    /// lacks something that a meta store or this process knows. A table whose meta store cannot be checked is left out of
    /// the round.
    void checkRegression(Round & round, const VectorWithMemoryTracking<UUID> & table_uuids);
    /// Compares the `cluster_id` and the `gc_generation` of Keeper with those of the meta store, once per round. Everything that
    /// a round deletes is in a storage that went through here before. Throws if the meta store cannot be read.
    void useStorage(Round & round, const BlobsetStorage & storage);
    void useMetaStore(Round & round, const std::shared_ptr<ICatalogMetaStore> & meta_store);
    /// Records the generation of the round in the meta store, once per round.
    void recordGeneration(Round & round, const std::shared_ptr<ICatalogMetaStore> & meta_store);
    /// Reads, with one multi-read for many tables, the nodes that tell whether the log of a table still has the last entry
    /// that GC applied, and whether anything changed since: `Round::tables_with_known_log_end`, `Round::unchanged_tables`.
    void probeTables(Round & round, const VectorWithMemoryTracking<UUID> & table_uuids);
    /// Whether the log of the table has reached `position`.
    bool keeperKnowsPosition(Round & round, const CatalogTablePaths & paths, UInt64 position);

    /// Step 4.
    void scanForOrphans(Round & round);
    /// `M-GC-ORPHAN-RECHECK` (protocol section 8.9).
    void recheckOrphans(Round & round, const std::vector<String> & node_paths);

    void bumpGeneration(Round & round);
    void readClock(Round & round);

    /// Whether the round leaves the table out (`runRound`).
    bool canSkip(const Round & round, const UUID & table_uuid);
    void collectTable(Round & round, const UUID & table_uuid);
    /// The pass over a table that is not purged; `Round::pass` is set.
    void passOverTable(Round & round, const CatalogTablePaths & paths, const UUID & table_uuid);
    void collectRemovedParts(Round & round, const UUID & table_uuid, TableState & table, UInt64 horizon);
    /// Removes part records and references concurrently, then deletes each candidate blobset once. A part is returned
    /// only after all its blobsets reached a terminal or still-referenced state, as protocol section 8.10 requires.
    VectorWithMemoryTracking<UUID> collectParts(
        Round & round,
        const UUID & table_uuid,
        const CatalogTablePaths & paths,
        const MapWithMemoryTracking<UUID, VectorWithMemoryTracking<UUID>> & parts,
        bool purge);

    /// The storage of the disk of the table.
    const BlobsetStorage & tableStorage(Round & round, const CatalogTablePaths & paths, const UUID & table_uuid);
    /// The state in the latest published snapshot; an empty state if there is none. `entry`: the log entry at its position; not
    /// asked for by the purge, which may have removed it.
    CatalogState loadPublishedState(
        Round & round, const CatalogTablePaths & paths, const UUID & table_uuid, std::optional<CatalogLogEntryIdentity> * entry);
    /// Writes and validates the snapshot of `state`, `M-SNAPSHOT-PUBLISH` (protocol section 10.1), then deletes the snapshots
    /// older than the last `snapshot_retention`.
    void publishSnapshot(Round & round, const CatalogTablePaths & paths, const UUID & table_uuid, const CatalogState & state);
    /// Returns whether the log is truncated up to the latest snapshot: until the next snapshot there is nothing to truncate.
    bool snapshotAndTruncate(Round & round, const UUID & table_uuid, TableState & table);
    /// `M-LOG-DELETE` (protocol section 10.2) of the entries below `truncated_below`, which the pointer announces already.
    void deleteTruncatedEntries(Round & round, const CatalogTablePaths & paths, TableState & table, UInt64 truncated_below);
    std::vector<std::pair<UInt64, String>> listLogEntries(Round & round, const CatalogTablePaths & paths);
    void deleteLogEntries(Round & round, const std::vector<String> & entry_paths);
    /// `M-DEDUP-CLEANUP` (protocol section 11.6) of the table of the current pass.
    void cleanupDeduplication(Round & round, const CatalogTablePaths & paths, TableState & table);
    /// Removes the nodes in batches, each after `fence`; a node that is gone already is skipped. `lose_late_copy` tells whether the
    /// next `multi` is lost and arrives after the batch (fault-injection test plan, section 3.2). Returns how many it removed.
    size_t removeNodes(
        Round & round, CatalogWriteId write_id, const std::vector<String> & node_paths, const std::function<bool()> & lose_late_copy);

    using ItemErrors = MapWithMemoryTracking<UUID, std::exception_ptr>;
    struct BlobsetBatchResult
    {
        MapWithMemoryTracking<UUID, BlobsetRecord> records;
        ItemErrors errors;
    };

    /// `M-GC-COLLECT-PART`. `purge`: the table is purged; the record may be detached (version 1).
    void collectPart(Round & round, const CatalogTablePaths & paths, const UUID & part_uuid, const VectorWithMemoryTracking<UUID> & blobsets, bool purge);
    /// The same fenced write for independent parts in one batch, after `sync` on this worker's own session. Returns failures by part.
    ItemErrors collectPartBatch(
        Round & round, const CatalogTablePaths & paths, const MapWithMemoryTracking<UUID, VectorWithMemoryTracking<UUID>> & parts, bool purge);
    /// Step 2 for a candidate blobset: returns true if it is gone (deleted now or before), false if still referenced.
    bool deleteUnreferencedBlobset(Round & round, const UUID & blobset_uuid, UUID * table_uuid = nullptr);
    /// Step 2 for a batch of independent blobsets, with the plain `remove` of every `refs` container and failures isolated by blobset.
    BlobsetBatchResult deleteUnreferencedBlobsetObjects(Round & round, const VectorWithMemoryTracking<UUID> & blobset_uuids);
    /// Deletes the objects of the journal and the journal, then writes the blobset tombstone.
    void deleteBlobsetObjects(Round & round, const UUID & blobset_uuid, const BlobsetRecord & record, int32_t version);
    /// `M-GC-REMOVE-BLOBSET` for every record, after `sync` on this worker's own session. Returns failures by blobset.
    ItemErrors removeBlobsetNodes(Round & round, const MapWithMemoryTracking<UUID, BlobsetRecord> & records);
    /// Object and journal deletions and tombstones for every record, then one batch of node removals.
    void deleteBlobsetObjectsAndNodes(Round & round, const MapWithMemoryTracking<UUID, BlobsetRecord> & records);
    /// Deletes the objects of the journal, the journal, then `M-GC-REMOVE-BLOBSET`. `data` is the record read with
    /// `version` (2 for `deleting`, 1 for `abandoned`).
    void deleteBlobsetObjectsAndNode(Round & round, const UUID & blobset_uuid, const BlobsetRecord & record, int32_t version);

    /// Multi-step operations of a table (protocol section 9.6). `purge`: every operation is abandoned, whether or not
    /// its owner is alive (`M-TABLE-PURGE` step 3, protocol section 11.4), and errors propagate.
    void collectOperations(Round & round, const CatalogTablePaths & paths, bool purge);
    void collectOperation(Round & round, const CatalogTablePaths & paths, const String & op_id, bool purge);
    /// `M-GC-OP-CLEANUP` of an `abandoned` record read at version `abandoned_version`.
    void cleanupOperation(Round & round, const CatalogTablePaths & paths, const String & op_id, int32_t abandoned_version);
    /// Deletes the in-place backup `id` (protocol section 9.7) with `GC-FENCE`.
    void deleteBackup(Round & round, const String & id, const std::optional<UUID> & table_uuid = std::nullopt);
    /// Finishes the deletions of in-place backups that another process left in state `deleting`.
    void collectBackups(Round & round);
    /// `M-GC-RELEASED` (protocol section 8.7).
    void collectReleased(Round & round);

    void collectAttempts(Round & round);
    void collectAttempt(Round & round, const String & node_id, const String & attempt);

    /// `M-TABLE-PURGE` (protocol section 11.4). `dropped_stat` identifies the record read for step 1, or the already-purging record
    /// that this round resumes; a successful step 1 replaces it with the identity from its `SetResponse`.
    void purgeTable(Round & round, const UUID & table_uuid, const String & dropped_data, Coordination::Stat dropped_stat, bool already_purging);
    /// Step 2 of the purge: removes `T/log` and returns the final state of the table.
    CatalogState purgeLog(Round & round, const CatalogTablePaths & paths, const UUID & table_uuid);
    void applyLogEntries(Round & round, const std::vector<std::pair<UInt64, String>> & entries, CatalogState & state);
    void removeSubtree(Round & round, const String & path);

    void runLedRound(Round & round);

    BlobsetStorage resolveStorage(Round & round, const String & storage, const String & objects_namespace);

    const String root;
    const NodeOwner owner;
    const ZooKeeperGetter get_zookeeper;
    const BlobsetStorageResolver resolve_storage;
    const TableStorageResolver resolve_table_storage;
    const DeduplicationWindowResolver resolve_deduplication_window;
    const GarbageCollectorSettings settings;
    const LoggerPtr log;

    CatalogLeaderElection election;

    std::atomic<bool> stop_requested = false;

    std::mutex round_mutex;
    /// Workers serialize storage resolution and the regression bookkeeping it shares with the leader thread.
    std::mutex storage_mutex;
    /// GC's own appliers of the tables' logs, kept across rounds. Guarded by `round_mutex`.
    MapWithMemoryTracking<UUID, std::unique_ptr<TableState>> tables;
    /// The disk of a table never changes. Guarded by `round_mutex`.
    MapWithMemoryTracking<UUID, BlobsetStorage> table_storages;
    /// Parts of dropped tables that completed steps 4 and 5 of the purge. A round limit must not select them again.
    /// Guarded by `round_mutex`.
    MapWithMemoryTracking<UUID, SetWithMemoryTracking<UUID>> collected_purge_parts;
    MapWithMemoryTracking<UUID, UUID> purge_collection_cursors;
    /// The storages that the rounds of this process used, by the identity of the meta store: the orphan scan covers them.
    /// Guarded by `round_mutex` and `storage_mutex` while collection workers run.
    MapWithMemoryTracking<String, BlobsetStorage> known_storages;
    /// The value of the last `M-GC-GENERATION` of this process. Another value in Keeper means that another process led GC
    /// since, or that Keeper was restored. Guarded by `round_mutex`.
    std::optional<UInt64> last_generation;
    /// The generation before the first of the consecutive rounds of this process. Guarded by `round_mutex` and
    /// `storage_mutex` while collection workers run.
    UInt64 first_generation = 0;
    /// What the regression checks have compared with Keeper since `first_generation`: a meta store that cannot be read is
    /// compared later, with what Keeper had then. Guarded by `round_mutex` and `storage_mutex` while collection workers run.
    SetWithMemoryTracking<String> verified_stores;
    SetWithMemoryTracking<UUID> verified_tables;
    /// Guarded by `round_mutex`.
    OrphanScanner orphan_scanner;
};

}
