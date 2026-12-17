#pragma once

#include <Storages/MergeTree/SharedCatalog/NodeRegistry.h>
#include <Storages/MergeTree/SharedCatalog/OwnRecordTracker.h>

#include <Common/Logger.h>
#include <Common/ZooKeeper/ZooKeeperWithFaultInjection.h>
#include <base/types.h>

#include <functional>
#include <mutex>

namespace DB::SharedCatalog
{

struct OwnerSelfCleanupStats
{
    /// Attempt entries `R/nodes/{n}/attempts/{b}` listed.
    size_t attempts_listed = 0;
    /// Skipped because this process tracks them.
    size_t attempts_tracked = 0;
    /// `M-ABANDON-OWN` applied by this pass.
    size_t attempts_abandoned = 0;
    /// Operation records `T/ops/{o}` listed in the tables where this process created operations.
    size_t operations_listed = 0;
    size_t operations_tracked = 0;
    /// `M-OP-ABANDON-OWN` applied by this pass.
    size_t operations_abandoned = 0;
    /// Merge assignments `T/merges/queue/{a}` listed in the tables where this process claimed assignments.
    size_t claims_listed = 0;
    size_t claims_tracked = 0;
    /// `M-RELEASE` applied by this pass.
    size_t claims_released = 0;
    /// Records that could not be processed; the next pass tries again.
    size_t errors = 0;

    String toString() const;
};

/// The owner's self-cleanup of protocol section 8.3 (the follow-up of work item `P1.9`). A pass:
///  1. lists `R/nodes/{n}/attempts/` of this process's node and issues `M-ABANDON-OWN` for every blobset in state
///     `writing` that is owned by this process (node ID, incarnation and process ID all equal) and that it does not
///     track (`OwnRecordTracker`);
///  2. lists `T/ops/` of every table in which this process created operation records and issues `M-OP-ABANDON-OWN` for
///     every record in state `running` or `committed` that is owned by this process and that it does not track;
///  3. lists `T/merges/queue/` of every table in which this process claimed merge assignments (work item `P2.2`) and
///     issues `M-RELEASE` for every assignment claimed by this process that it does not track; the release also
///     abandons the claim's blobset while it is `writing` (protocol sections 8.3, 11.5).
///
/// This ends the lost writes that applied after the process gave up on them: nothing else would, because GC abandons
/// only the records of dead owners (protocol sections 8.8, 9.6). A record of another incarnation or another process
/// is never touched, even of the same node: GC decides on those.
///
/// Why an untracked record is never in use: a writer tracks a record before it sends the write that creates it and
/// untracks it only once it committed, abandoned or gave up on it. A record seen by a listing was created by a write
/// sent before the listing, so it was tracked before the listing; if it is not tracked when the pass looks after the
/// listing, its writer is done with it. Every abandonment is a versioned `set` from the version the pass read (`v0` for
/// `writing`, `w` for an operation), so it fails if the record changed meanwhile (a commit, GC), and it applies at
/// most once (I-BS1, I-OP). A lost commit that arrives after the abandonment fails on the same version.
///
/// The CatalogNode runs a pass periodically and after every unknown outcome of `M-INTENT`, `M-OP-PIN` or `M-CLAIM`;
/// `SYSTEM SCMT SELF CLEANUP` runs one at once. Passes are serialized.
class OwnerSelfCleanup
{
public:
    using ZooKeeperGetter = std::function<ZooKeeperWithFaultInjectionPtr()>;

    OwnerSelfCleanup(String root_, NodeOwner owner_, OwnRecordTrackerPtr own_records_, ZooKeeperGetter get_zookeeper_, LoggerPtr log_);

    /// Runs one pass. A Keeper error that ends the session ends the pass (the next one starts over); an error on one
    /// record is logged and counted, and the pass continues with the others.
    OwnerSelfCleanupStats run();

private:
    void cleanupAttempts(ZooKeeperWithFaultInjection & zk, OwnerSelfCleanupStats & stats);
    void cleanupAttempt(ZooKeeperWithFaultInjection & zk, const String & name, OwnerSelfCleanupStats & stats);
    void cleanupOperations(ZooKeeperWithFaultInjection & zk, const String & table_root, OwnerSelfCleanupStats & stats);
    void cleanupOperation(ZooKeeperWithFaultInjection & zk, const String & table_root, const String & op_id, OwnerSelfCleanupStats & stats);
    void cleanupClaims(ZooKeeperWithFaultInjection & zk, const String & table_root, OwnerSelfCleanupStats & stats);
    void cleanupClaim(ZooKeeperWithFaultInjection & zk, const String & table_root, const String & name, OwnerSelfCleanupStats & stats);
    bool isOwn(const NodeOwner & owner) const;

    const String root;
    const NodeOwner owner;
    const OwnRecordTrackerPtr own_records;
    const ZooKeeperGetter get_zookeeper;
    const LoggerPtr log;
    std::mutex run_mutex;
};

}
