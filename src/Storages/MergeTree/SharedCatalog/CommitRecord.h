#pragma once

#include <Storages/MergeTree/SharedCatalog/ICatalogMetaStore.h>

#include <Common/Logger_fwd.h>
#include <Common/Stopwatch.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/ZooKeeper/ZooKeeperWithFaultInjection.h>
#include <base/UUID.h>

namespace DB::SharedCatalog
{

/// Commit records (protocol section 8.11): `commits/{b}` in the meta store says that the commit of the blobset `b` applied. A
/// restore of Keeper to a point at which `b` was `writing` undoes the commit, and GC then finds a blobset whose owner is dead.
/// The record tells it that the blobset has acknowledged data: GC deletes nothing and stops (`M-GC-LATCH`).
///
/// A commit that a user waits for, and that adds data (`INSERT`, a lightweight `UPDATE`, `ATTACH PARTITION FROM`, `RESTORE`),
/// writes the record after the commit is known to have applied, and before the statement is acknowledged. An attempt that
/// failed has no record, so GC finds one on an `abandoned` blobset only after a restore of Keeper. Merges and mutations need no
/// record: their sources are in the restored catalog.
class CommitRecorder
{
public:
    using ZooKeeperGetter = std::function<ZooKeeperWithFaultInjectionPtr()>;

    /// Create it before the commit is sent: the time since then decides whether `record` has to read the blobsets again.
    CommitRecorder(ICatalogMetaStore & meta_store_, String root_, ZooKeeperGetter get_zookeeper_, size_t max_retries_, int unknown_status_error_code_);

    /// Records the commits of `blobsets`, which applied, and confirms that Keeper still knows them. Throws
    /// `unknown_status_error_code` if it cannot: the caller must not acknowledge them.
    void record(const VectorWithMemoryTracking<UUID> & blobsets);

    static bool exists(ICatalogMetaStore & meta_store, const UUID & blobset);
    /// A record that does not exist is not an error.
    static void remove(ICatalogMetaStore & meta_store, const UUID & blobset);

private:
    /// Keeper was restored between the commit and the record if a blobset is not `committed` or `deleting` any more. GC may then
    /// have looked for the record before it was there.
    void confirm(const VectorWithMemoryTracking<UUID> & blobsets) const;

    ICatalogMetaStore & meta_store;
    const String root;
    const ZooKeeperGetter get_zookeeper;
    const size_t max_retries;
    const int unknown_status_error_code;
    const LoggerPtr log;
    /// Runs also while the machine is suspended.
    const Stopwatch since_before_commit{CLOCK_BOOTTIME};
};

}
