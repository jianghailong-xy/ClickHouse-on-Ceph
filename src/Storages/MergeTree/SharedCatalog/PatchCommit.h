#pragma once

#include <Storages/MergeTree/SharedCatalog/Blobset.h>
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

/// The version of the patches of a lightweight update computed at the position `position` (design section 9.3): above
/// every number `2 · seq` committed at or before it, and below every number committed after it.
constexpr UInt64 patchVersionAt(UInt64 position)
{
    return 2 * position + 1;
}

/// `PATCH-FENCE-BUMP(Q)` (protocol section 3.4): per base partition, if the basis says *absent*, `create
/// T/patch_fences/<q> {}` and `set T/patch_fences/<q> v0 {}` (new version 1); otherwise `set T/patch_fences/<q> v<v> {}`
/// (new version `v + 1`). Appends the new versions to `new_versions` in the order of `partitions`. A patch fence is never
/// deleted, as a range fence.
void appendPatchFenceBump(
    Coordination::Requests & ops,
    const CatalogTablePaths & paths,
    const CatalogCommitBasis & basis,
    const VectorWithMemoryTracking<String> & partitions,
    VectorWithMemoryTracking<CatalogFenceVersion> & new_versions);

struct PatchCommitRequest
{
    String root;
    CatalogTablePaths paths;
    /// The blobset of the attempt, `writing`; every manifest of the patch parts is in it.
    Blobset blobset;
    String owner_node;
    UInt64 owner_incarnation = 0;
    /// The applied state at `P`, the position the patch was computed at. Every version the commit checks comes from it
    /// (`I-BASIS`).
    CatalogCommitBasis basis;
    /// The same for every retry of this commit (protocol section 3.6).
    UUID commit_id;
    /// One patch part per touched base partition: `[2P + 1, 2P + 1]`, level 0, data version `2P + 1`.
    VectorWithMemoryTracking<CatalogPartRecord> parts;
};

struct PatchCommitResult
{
    /// The end of the `PATCH` group; empty if the commit conflicted.
    std::optional<UInt64> position;
    /// What was committed after `P`: the blobset is abandoned, and the update is computed again at a new `P`.
    String conflict;
    /// How many times the `multi` was sent, including re-issues during the resolution of unknown outcomes.
    size_t attempts = 0;
    /// How many unknown outcomes were resolved.
    size_t unknown_outcomes = 0;
};

/// `M-PATCH` (work item `P2.8`; design section 9.3; protocol specification, sections 3.5, 3.6, 7.11, 8.3): commits the
/// patch parts of one lightweight update, linearized at `P`, with one Keeper `multi`, and resolves an unknown outcome.
///
/// The operations, in this order (the order makes the reported failure the most specific one, section 3.5):
///  1. `COMMIT-BLOBSET(b)`, the one-shot guard;
///  2. `check T/mutation_fence v<f>`: a mutation or a layout-changing `ALTER` after `P` conflicts, because the patch holds
///     values computed without it and would undo it on the patched rows;
///  3. `LAYOUT-CHECK`;
///  4. `FENCE-CHECK(Q)`: a range drop of a touched partition after `P` conflicts;
///  5. `PATCH-FENCE-BUMP(Q)`: another lightweight update of a touched partition after `P` conflicts;
///  6. per partition `ADD-PART(u_q, {b})`;
///  7. `GROUP(PATCH {P, new patch fence versions, blobset b}; u_q, ...)`.
///
/// A failure of 2-5 is definitive for the attempt: the blobset is abandoned (`M-ABANDON-OWN`) and the result names the
/// conflict; the caller computes the update again at a new `P` with a new blobset. If the abandonment finds the blobset
/// `committed`, a lost copy of the commit applied, and the result is its position. Inserts and merges after `P` change
/// nothing that is checked here. An unknown outcome is resolved through the guard as for `M-INSERT`
/// (`InsertCommit`); when neither the guard nor the log can decide, `UNKNOWN_STATUS_OF_INSERT` is thrown.
class PatchCommit
{
public:
    using ZooKeeperGetter = std::function<ZooKeeperWithFaultInjectionPtr()>;

    PatchCommit(PatchCommitRequest request_, ZooKeeperGetter get_zookeeper_, CatalogLogTailer & tailer_, size_t max_retries_);
    ~PatchCommit();

    /// Runs the commit. Throws on a definitive failure that is not a conflict, after abandoning the blobset.
    PatchCommitResult run();

private:
    enum class OpKind : UInt8
    {
        CommitBlobset,
        RemoveAttempt,
        MutationFenceCheck,
        LayoutCheck,
        RangeFenceCheck,
        PatchFenceBump,
        PartRecord,
        PartReference,
        LogHeader,
        LogPartNode,
    };

    enum class GuardState : UInt8
    {
        Unchanged,
        Applied,
        Abandoned,
        Missing,
    };

    /// The attempts of the commit and the resolution of their outcomes.
    PatchCommitResult commit();
    void buildOps(const ZooKeeperWithFaultInjection & zookeeper);
    GuardState readGuard(ZooKeeperWithFaultInjection & zookeeper) const;
    PatchCommitResult resultApplied(UInt64 position) const;
    /// Resolves an applied commit through the log applier.
    PatchCommitResult resultFromApplier();
    /// Abandons the blobset. Returns the result of the commit if the blobset turned out to be `committed`.
    std::optional<PatchCommitResult> abandon(const String & reason);
    PatchCommitResult conflicted(const String & reason);
    PatchCommitResult failDefinitively(int code, const String & message);

    PatchCommitRequest request;
    const ZooKeeperGetter get_zookeeper;
    CatalogLogTailer & tailer;
    const size_t max_retries;
    LoggerPtr log;

    /// The touched base partitions, sorted.
    VectorWithMemoryTracking<String> partitions;
    Coordination::Requests ops;
    VectorWithMemoryTracking<OpKind> op_kinds;
    /// `scmt_m_patch_late` (fault-injection test plan, section 3.2): the first `multi`, held back as a lost copy that
    /// Keeper applies after the commit was resolved.
    std::optional<Coordination::Requests> late_copy;
    size_t attempts = 0;
    size_t unknown_outcomes = 0;
};

}
