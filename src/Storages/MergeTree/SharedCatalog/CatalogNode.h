#pragma once

#include <Storages/MergeTree/SharedCatalog/GarbageCollector.h>
#include <Storages/MergeTree/SharedCatalog/NodeRegistry.h>
#include <Storages/MergeTree/SharedCatalog/OwnerSelfCleanup.h>

#include <Core/BackgroundSchedulePoolTaskHolder.h>
#include <Interpreters/Context_fwd.h>
#include <Common/CurrentMetrics.h>
#include <Common/Logger.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Common/ZooKeeper/ZooKeeperWithFaultInjection.h>

#include <atomic>
#include <ctime>
#include <functional>
#include <memory>
#include <optional>

namespace CurrentMetrics
{
    extern const Metric SharedCatalogMergeTreeGCLatched;
}

namespace DB::SharedCatalog
{

/// The catalog runtime of this server process (work item `P1.9`): the catalog root in Keeper, `M-BOOTSTRAP`
/// (protocol section 11.3), the node record with `M-NODE-START` and a periodic `M-NODE-HEARTBEAT` (protocol
/// section 11.1). Every `SharedCatalogMergeTree` table of the process shares one instance. On a server that is
/// eligible as the GC leader (`shared_catalog.gc_leader_eligible`), the server holds the instance until shutdown once
/// started (or at startup when the catalog root already exists in Keeper), so GC keeps running after the last table
/// is dropped and after a restart without tables. Otherwise it lives while a table uses it. A new instance starts with
/// a new process ID, as a process start does.
///
/// Server configuration:
///     <shared_catalog>
///         <root>/clickhouse/scmt</root>       <!-- the catalog root `R` -->
///         <node_id>host-9000</node_id>        <!-- unique per server; default: FQDN and TCP port -->
///         <reader_position_update_interval_ms>60000</reader_position_update_interval_ms>
///     </shared_catalog>
///
/// `reader_position_update_interval_ms` is the interval of the batched `M-READER-UPDATE` of protocol section 10.4.1
/// (the decision of `P0.7`; the default of 60 s is from `P0.9`), for all tables of the node.
///
/// The owner's self-cleanup (protocol section 8.3, the follow-up of `P1.9`; `OwnerSelfCleanup`) runs every
/// `self_cleanup_interval_ms` (default 60000; 0: only after an unknown outcome and on `SYSTEM SCMT SELF CLEANUP`), and
/// at once after every unknown outcome of `M-INTENT` or `M-OP-PIN` of this process:
///     <shared_catalog>
///         <self_cleanup_interval_ms>60000</self_cleanup_interval_ms>
///     </shared_catalog>
///
/// How often a table without work checks that it did not lose a Keeper watch (`WatchFallback.h`; default 60000). A table
/// without work sends nothing else to Keeper, so the interval sets the requests of idle tables (design section 6):
///     <shared_catalog>
///         <watch_fallback_interval_ms>60000</watch_fallback_interval_ms>
///     </shared_catalog>
///
/// The GC leader (work item `P1.15`, design section 5.16): a node with `gc_leader_eligible` (default: true in a server that has the
/// `gc_keyring` of all its `rados` disks with a meta pool, see `canLeadGarbageCollection`; false in `clickhouse-local`) is a candidate under `R/leaders/gc`, and the leader runs a GC round every
/// `gc.interval_ms`, or when `SYSTEM SCMT GC` asks for one:
///     <shared_catalog>
///         <gc_leader_eligible>true</gc_leader_eligible>
///         <gc>
///             <interval_ms>30000</interval_ms>                   <!-- 0: only `SYSTEM SCMT GC` -->
///             <blobset_owner_timeout_ms>600000</blobset_owner_timeout_ms>
///             <old_parts_lifetime_ms>480000</old_parts_lifetime_ms>
///             <drop_delay_sec>...</drop_delay_sec>               <!-- default: `database_atomic_delay_before_drop_table_sec` -->
///             <snapshot_min_log_entries>1000</snapshot_min_log_entries> <!-- a snapshot of a table per so many log entries -->
///             <snapshot_retention>3</snapshot_retention>         <!-- snapshots kept per table -->
///             <!-- The orphan scan (`P1.16`, design section 5.6): from the end of a scan to the next one (0: no scans), and
///                  from the end of a scan to the deletion of what it found, in Keeper time. -->
///             <orphan_scan_interval_ms>86400000</orphan_scan_interval_ms>
///             <orphan_grace_ms>86400000</orphan_grace_ms>
///             <!-- GC latches when a scan finds more orphans than this fraction of the objects and than
///                  `orphan_fraction_min_count`, or more than `orphan_max_count`. -->
///             <orphan_max_fraction>0.01</orphan_max_fraction>
///             <orphan_fraction_min_count>1000</orphan_fraction_min_count>
///             <orphan_max_count>1000000</orphan_max_count>
///             <orphan_scan_objects_per_round>100000</orphan_scan_objects_per_round>
///             <!-- On `rados` disks: a scan lists the pools by slices of about so many objects, several at once. -->
///             <orphan_scan_objects_per_slice>10000</orphan_scan_objects_per_slice>
///             <orphan_scan_threads>4</orphan_scan_threads>
///             <!-- How long GC remembers a deleted blobset; must exceed the time that a process works on without noticing
///                  that it lost its node record. -->
///             <tombstone_lifetime_ms>604800000</tombstone_lifetime_ms>
///         </gc>
///     </shared_catalog>
class ReaderRegistry;

class CatalogNode
{
public:
    using ZooKeeperGetter = std::function<ZooKeeperWithFaultInjectionPtr()>;

    static std::shared_ptr<CatalogNode> get(const ContextPtr & context);

    /// The running instance, or nullptr when no table of this process has started the node yet (`system.scmt_gc`,
    /// `system.scmt_blobsets`, work item `P1.22`): reading a system table must not start the node.
    static std::shared_ptr<CatalogNode> getIfStarted();

    /// The catalog root `R` of the server configuration (`shared_catalog.root`), without starting the node: the paths of
    /// a table are known before the node talks to Keeper (work item `P1.19`, startup without Keeper).
    static String rootFromConfig(const ContextPtr & context);

    /// Whether this server is a candidate for the GC leader (`shared_catalog.gc_leader_eligible`, work item `P3.2`): only a server that has the
    /// cephx user of GC for every `rados` disk of its configuration that has a meta pool. Another one could not delete, and
    /// garbage collection would stand still while it leads. Otherwise `reason` says why not. Throws `INVALID_CONFIG_PARAMETER` if
    /// the setting is true explicitly and a credential is missing.
    static bool canLeadGarbageCollection(const ContextPtr & context, String & reason);

    ~CatalogNode();

    const String & root() const { return catalog_root; }
    const NodeRegistry & registry() const { return node_registry; }

    /// The current Keeper session of the server.
    zkutil::ZooKeeperPtr getZooKeeper() const;

    /// A `ZooKeeperWithFaultInjection` wrapper configured from `query_context` (or the global context).
    ZooKeeperWithFaultInjectionPtr getZooKeeperWithFaultInjection(
        const ContextPtr & query_context, const String & name, LoggerPtr logger, bool is_insert = false) const;

    /// Throws `ABORTED` once a heartbeat found that this process is a zombie (protocol section 11.1): another
    /// process took over the node ID, or the node record was removed. A zombie stops all catalog work.
    void checkNotZombie() const;
    bool isZombie() const { return zombie.load(); }
    ZombieReason zombieReason() const { return zombie_reason.load(); }

    /// Whether this node is eligible to compete for per-table scheduler leadership under `T/leaders/scheduler`.
    bool isSchedulerEligible() const { return scheduler_eligible; }

    /// Whether this node is a merge node of the merge service (the server setting `merge_worker`, design section 8.1):
    /// it schedules and executes the merges of the tables with `merges_executor = 'service'` (work item `P2.3`).
    bool isMergeWorker() const { return merge_worker; }

    /// The owner timeout of protocol section 8.4 (`shared_catalog.gc.blobset_owner_timeout_ms`): GC abandons the
    /// attempts of an owner whose heartbeat is older, and the merge scheduler reassigns its claims (work item `P2.3`).
    Int64 ownerTimeoutMs() const { return owner_timeout_ms; }

    /// `shared_catalog.watch_fallback_interval_ms`.
    UInt64 watchFallbackIntervalMs() const { return watch_fallback_interval_ms; }

    /// The node's reader registry (work item `P1.12`): one thread that writes the reader positions of every table on
    /// the node and runs the upkeep of their registrations. Tables add their registration at startup.
    ReaderRegistry & readerRegistry() const { return *reader_registry; }

    /// Runs one GC round now (`SYSTEM SCMT GC`). Throws `SUPPORT_IS_DISABLED` if this node is not eligible as the GC
    /// leader and `NOT_A_LEADER` if another node is the leader.
    GarbageCollectorRoundStats runGarbageCollection();

    /// What the last GC round of this process did (background or `SYSTEM SCMT GC`) and when it finished
    /// (`system.scmt_gc`, work item `P1.22`). Empty before the first round.
    struct LastGcRound
    {
        GarbageCollectorRoundStats stats;
        time_t finished_at = 0;
    };
    std::optional<LastGcRound> lastGcRound() const;
    /// This node is a candidate under `R/leaders/gc` (`shared_catalog.gc_leader_eligible`).
    bool isGcLeaderEligible() const { return garbage_collector != nullptr; }
    /// Whether the last refresh of the election found this process the GC leader.
    bool isGcLeader() const { return garbage_collector && garbage_collector->isLeader(); }

    /// Runs one pass of the owner's self-cleanup now (`SYSTEM SCMT SELF CLEANUP`). Throws `ABORTED` for a zombie.
    OwnerSelfCleanupStats runSelfCleanup();

    /// Creates the root-level nodes of the catalog if they do not exist (`M-BOOTSTRAP`, idempotent). Throws
    /// `SUPPORT_IS_DISABLED` if Keeper lacks a feature that the protocol requires (`checkRequiredKeeperFeatures`).
    static void bootstrap(const ZooKeeperGetter & get_zookeeper, const String & root, size_t max_retries = 10);
    static void bootstrap(zkutil::ZooKeeper & zookeeper, const String & root);

private:
    CatalogNode(
        ContextPtr global_context_,
        String root_,
        String node_id_,
        UInt64 reader_position_update_interval_ms,
        bool gc_leader_eligible,
        bool scheduler_eligible_,
        GarbageCollectorSettings gc_settings,
        UInt64 self_cleanup_interval_ms_,
        UInt64 watch_fallback_interval_ms_);

    void heartbeat();
    void runBackgroundGarbageCollection();
    void runBackgroundSelfCleanup();
    void recordGcRound(const GarbageCollectorRoundStats & stats);

    const ContextPtr global_context;
    const String catalog_root;
    static std::mutex instance_mutex;
    static std::weak_ptr<CatalogNode> instance;
    mutable std::mutex last_gc_round_mutex;
    std::optional<LastGcRound> last_gc_round;
    /// Whether the last round found or set the latch; a round that does not lead finds none. Guarded by `last_gc_round_mutex`.
    CurrentMetrics::Increment gc_latched{CurrentMetrics::SharedCatalogMergeTreeGCLatched, 0};
    const bool scheduler_eligible;
    const bool merge_worker;
    const Int64 owner_timeout_ms;
    const UInt64 watch_fallback_interval_ms;
    NodeRegistry node_registry;
    LoggerPtr log;
    std::atomic<bool> zombie{false};
    std::atomic<ZombieReason> zombie_reason{ZombieReason::None};
    std::unique_ptr<ReaderRegistry> reader_registry;
    /// The GC of this node if it is eligible as the GC leader; empty otherwise.
    std::unique_ptr<GarbageCollector> garbage_collector;
    /// Set before the node is published.
    String not_gc_leader_reason;
    /// Declared after the members it uses: it is deactivated first in the destructor.
    BackgroundSchedulePoolTaskHolder gc_task;
    const UInt64 self_cleanup_interval_ms;
    std::unique_ptr<OwnerSelfCleanup> self_cleanup;
    /// Declared after the members it uses; the destructor removes the trigger of the tracker before it deactivates it.
    BackgroundSchedulePoolTaskHolder self_cleanup_task;
    /// Declared last: it is deactivated first in the destructor, before the members it uses.
    BackgroundSchedulePoolTaskHolder heartbeat_task;
};

using CatalogNodePtr = std::shared_ptr<CatalogNode>;

/// A Keeper connection for a catalog write outside of a query, with fault injection configured from `context`, and
/// replaced by the current session of the server when a fault drops it.
CatalogNode::ZooKeeperGetter makeCatalogZooKeeperGetter(
    const std::shared_ptr<CatalogNode> & node, const ContextPtr & context, const String & name, const LoggerPtr & log);

}
