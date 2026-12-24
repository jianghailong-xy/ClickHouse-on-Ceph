#pragma once

#include <Storages/MergeTree/SharedCatalog/CatalogLogEntry.h>
#include <Storages/MergeTree/SharedCatalog/CatalogPaths.h>
#include <Storages/MergeTree/SharedCatalog/CatalogState.h>

#include <Common/Logger.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/ZooKeeper/ZooKeeperWithFaultInjection.h>

#include <functional>
#include <optional>

namespace DB::SharedCatalog
{

class CatalogLogTailer;

/// The fence fragments of the protocol specification (section 3.4). Every version comes from `basis`, the applied
/// state that also provided the parts of the commit, never from a read of Keeper (design section 5.5, `I-BASIS`).
/// `partitions` are base partition IDs (for a patch partition, its base partition), each listed once.
///
/// `FENCE-CHECK(Q)`: per partition `check-absent T/fences/<q>` (`CHECK_NOT_EXISTS`) if the basis says *absent*,
/// otherwise `check T/fences/<q> v<v>`; then `check T/table_fence v<t>`. Throws `SUPPORT_IS_DISABLED` if the Keeper
/// client does not have the `CHECK_NOT_EXISTS` feature flag: the catalog requires ClickHouse Keeper, and the fallback of
/// `zkutil::addCheckNotExistsRequest` (a `create` and a `remove` of the fence) is not used for a fence.
void appendFenceCheck(
    Coordination::Requests & ops,
    const ZooKeeperWithFaultInjection & zookeeper,
    const CatalogTablePaths & paths,
    const CatalogCommitBasis & basis,
    const VectorWithMemoryTracking<String> & partitions);

/// `FENCE-BUMP(Q)`: per partition, if *absent*, `create T/fences/<q> {}` and `set T/fences/<q> v0 {}` (new version 1);
/// if *present with `v`*, `set T/fences/<q> v<v> {}` (new version `v + 1`). Appends the new versions to `new_versions`
/// in the order of `partitions`. A fence is never deleted (design section 5.5), so the new version is never reused.
void appendFenceBump(
    Coordination::Requests & ops,
    const CatalogTablePaths & paths,
    const CatalogCommitBasis & basis,
    const VectorWithMemoryTracking<String> & partitions,
    VectorWithMemoryTracking<CatalogFenceVersion> & new_versions);

/// A commit without a blobset that removes parts from the catalog (work item `P1.14`; design section 5.5; protocol
/// specification, sections 3.5, 3.6, 7.3, 7.7).
struct DropCommitRequest
{
    enum class Kind : UInt8
    {
        /// `M-DROP-RANGE` (`DROP PARTITION`, `TRUNCATE`, `DROP PARTITION ALL`): a `DROP_RANGE` group.
        Range,
        /// `M-PART-DROP` (`DROP PART`): a `REPLACE_PARTS` group of kind `drop_part` without a result.
        Parts,
    };

    Kind kind = Kind::Range;
    String root;
    /// `T`, the root of the table's catalog.
    String table_root;
    String issuer_node;
    UInt64 issuer_incarnation = 0;
    /// The same for every attempt of this commit, including those on a new basis (protocol section 3.6).
    UUID commit_id;

    /// `Range`: the base partitions (a user partition expands to its bucket partitions, design section 7.1), or the
    /// whole table. Partitions are deduplicated and sorted, so every node writes the same header for the same drop.
    bool table_wide = false;
    VectorWithMemoryTracking<String> partitions;

    /// `Parts`: the parts to drop, by UUID; they must be active at the basis.
    VectorWithMemoryTracking<UUID> parts;

    /// `Parts` for a claimed assignment that drops whole parts (protocol section 7.3), a `TTL` assignment (work item `P5.2`)
    /// or a `DROP_PATCHES` assignment (work item `P2.8`): the assignment's name, removed by the commit; its basis, which is
    /// fixed (a failure is definitive, and the scheduler decides again); the base partitions of its parts, whose fences are
    /// checked; and the group kind `ttl` or `drop_part`. The local executor of `merges_executor = 'local'` also sets
    /// `scheduler_candidate_path` (`SCHED-FENCE`), as for `M-MERGE`.
    std::optional<String> assignment_name;
    std::optional<CatalogCommitBasis> assignment_basis;
    VectorWithMemoryTracking<String> assignment_partitions;
    std::optional<String> scheduler_candidate_path;
    CatalogReplaceKind replace_kind = CatalogReplaceKind::DropPart;
};

struct DropCommitResult
{
    /// The end of the group: the position of the drop, at which the dropped parts are no longer active.
    UInt64 position = 0;
    /// The basis the applied copy was built on.
    UInt64 basis = 0;
    /// The partitions (`Range`, not table-wide) and their new fence versions, or the new `table_fence` version.
    VectorWithMemoryTracking<CatalogFenceVersion> new_fence_versions;
    UInt64 new_table_fence_version = 0;
    /// How many times the `multi` was sent, including re-issues during the resolution of unknown outcomes.
    size_t attempts = 0;
    /// How many unknown outcomes were resolved.
    size_t unknown_outcomes = 0;
    /// How many times the commit was rebuilt on a new basis after a concurrent range drop.
    size_t new_bases = 0;
    /// Whether the outcome was decided by the `commit_id` in the log (protocol section 3.6, step 4).
    bool resolved_by_log = false;
};

/// `M-DROP-RANGE` and `M-PART-DROP` with the resolution of an unknown outcome (protocol section 3.6).
///
/// `M-DROP-RANGE` (section 7.7), in this order:
///  1. `FENCE-BUMP(Q)`, or the table-wide `set T/table_fence v<t> {}`; the first operation is the one-shot guard;
///  2. `GROUP(DROP_RANGE {partitions, new fence versions};)`.
/// A conflict (`ZNODEEXISTS` on a fence `create`, `ZBADVERSION` on a `set`) is a concurrent range drop of the same
/// partitions: the commit is rebuilt on a new basis (after `sync` and applying the log to its tip) and retried. Nothing
/// else can fail: a range drop checks nothing that inserts or merges change, so it is never starved by them. The parts'
/// records are not removed: GC collects them (design section 5.5).
///
/// `M-PART-DROP` (section 7.3):
///  0. for the local executor of a `TTL` assignment only: `SCHED-FENCE`;
///  1. per part `remove T/parts/{s_i} v0`; the first one is the one-shot guard;
///  2. `FENCE-CHECK(Q)` of the partitions of the parts, with the versions of the basis;
///  3. with an assignment: `remove T/merges/queue/{a}`;
///  4. `GROUP(REPLACE_PARTS {sources, assignment, kind: drop_part or ttl};)`.
/// `DROP PART` has no assignment and is issued outside the scheduler's role, so without `SCHED-FENCE`. With an
/// assignment (a whole-part TTL drop) the basis is the assignment's and every failure is definitive: the scheduler
/// cancels the stale assignment and recomputes the TTL drops (design section 5.5).
/// `ZNONODE` or `ZBADVERSION` on 1: the part was merged, collected after a range drop, or detached meanwhile; it raises
/// `NO_SUCH_DATA_PART` and never drops a merged part instead. A failure of 2: a range drop after the basis; the commit
/// is rebuilt on a new basis, where the covered part is no longer active, which raises `NO_SUCH_DATA_PART`.
///
/// Unknown outcome (a Keeper hardware error): after `sync`, read the guard (section 3.6, step 1). Unchanged: issue the
/// identical `multi` again (step 2). Changed: the lost copy can never apply, and it applied if and only if the applier,
/// after `sync` and applying the log to its tip, reports the header with this `commit_id`, which was registered before
/// the first `multi` was sent (step 4). A failure after an earlier unknown outcome is first checked against the log the
/// same way: the failing operation expects a version that only grows or a record that is never recreated, so the lost
/// copy, which contains it, can no longer apply either. When the attempts run out with the outcome still unknown, an
/// exception says so; the drop may still have applied.
class DropCommit
{
public:
    using ZooKeeperGetter = std::function<ZooKeeperWithFaultInjectionPtr()>;

    DropCommit(DropCommitRequest request_, ZooKeeperGetter get_zookeeper_, CatalogLogTailer & tailer_, size_t max_retries_);
    ~DropCommit();

    /// Runs the commit. Throws on a definitive failure.
    DropCommitResult run();

    /// `M-DEDUP-CLEAR` (protocol section 11.6), by the issuer of `M-DROP-RANGE` right after its commit: removes, in
    /// batches, every deduplication hash of the dropped partitions (every partition, for a table-wide drop) whose
    /// `czxid` is below the `czxid` of the drop's header at `header_sequence`, so that the same data can be inserted
    /// again. Returns the number of hashes removed. GC issues the same write when it collects the covered parts, in
    /// case the issuer died first (work item `P1.15`): then `fence_ops` is its `GC-FENCE`, which leads every `multi`,
    /// and a failure of the fence throws. If the header was truncated since (`P1.17`), the bound is the `mzxid` of the newer of
    /// the range fence of the partition and the table fence.
    static size_t clearDeduplication(
        const ZooKeeperGetter & get_zookeeper,
        const CatalogTablePaths & paths,
        UInt64 header_sequence,
        bool table_wide,
        const VectorWithMemoryTracking<String> & partitions,
        size_t max_retries,
        LoggerPtr log,
        const Coordination::Requests & fence_ops = {});

    /// `M-DEDUP-CLEAR` by the issuer of an `M-DETACH` of whole partitions (work item `P5.3`). A detach removes the parts it
    /// chose at its basis and, unlike a range drop, not everything committed before its header: the hash of an insert between
    /// the two belongs to a part that stays active, and clearing it would let a retry of the insert duplicate its rows. So
    /// the issuer takes the `czxid` of the newest hash before it applies the log to its tip for the first basis, which
    /// then contains the parts of all hashes up to it, and after the detach clears only those.
    static Int64 newestDeduplicationHash(
        const ZooKeeperGetter & get_zookeeper,
        const CatalogTablePaths & paths,
        bool table_wide,
        const VectorWithMemoryTracking<String> & partitions,
        size_t max_retries,
        LoggerPtr log);
    static size_t clearDeduplicationUpTo(
        const ZooKeeperGetter & get_zookeeper,
        const CatalogTablePaths & paths,
        Int64 newest_czxid,
        bool table_wide,
        const VectorWithMemoryTracking<String> & partitions,
        size_t max_retries,
        LoggerPtr log);

private:
    enum class OpKind : UInt8
    {
        FenceCreate,
        FenceSet,
        TableFenceSet,
        PartRemove,
        FenceCheck,
        TableFenceCheck,
        LogHeader,
        SchedulerFence,
        AssignmentRemove,
    };

    /// Builds the `multi` on the applied state `state` (the basis). `Parts`: throws `NO_SUCH_DATA_PART` if a part is
    /// not active in it. With an assignment `state` is null: the basis is the assignment's.
    void buildOps(const CatalogState * state, const ZooKeeperWithFaultInjection & zookeeper);
    /// Applies the log to its tip after `sync` and rebuilds the `multi` on the new applied state.
    void rebuildOnNewBasis(const ZooKeeperWithFaultInjection & zookeeper);
    CatalogState syncedState();

    enum class GuardState : UInt8
    {
        Unchanged,
        Changed,
    };
    GuardState readGuard(ZooKeeperWithFaultInjection & zookeeper) const;

    /// Section 3.6, step 4: whether the applier applied a header with this `commit_id`.
    std::optional<UInt64> lookupInLog();
    DropCommitResult resultApplied(UInt64 position, bool by_log) const;

    DropCommitRequest request;
    const CatalogTablePaths paths;
    const ZooKeeperGetter get_zookeeper;
    CatalogLogTailer & tailer;
    const size_t max_retries;
    LoggerPtr log;

    Coordination::Requests ops;
    VectorWithMemoryTracking<OpKind> op_kinds;
    UInt64 basis_position = 0;
    VectorWithMemoryTracking<String> check_partitions;
    VectorWithMemoryTracking<CatalogFenceVersion> new_fence_versions;
    UInt64 new_table_fence_version = 0;
    /// The guard (the first operation after the role guards, section 3.5) and the version it expects: for a fence
    /// `create`, `std::nullopt` (unchanged means absent).
    String guard_path;
    std::optional<int32_t> guard_version;

    size_t attempts = 0;
    size_t unknown_outcomes = 0;
    size_t new_bases = 0;
};

}
