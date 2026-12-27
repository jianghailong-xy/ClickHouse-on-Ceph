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

/// Inputs to `M-MERGE` (`REPLACE_PARTS`, protocol section 7.2).
///
/// Every version in `basis` comes from the applied catalog state at selection time (invariant `I-BASIS`), never from a
/// read of Keeper. In P1 (design section 8.1) the scheduler leader executes the merge itself and sets
/// `scheduler_candidate_path` (checked as op 0, `SCHED-FENCE`); in P2 a worker sets `assignment_name` (removed in op 5).
/// With `merges_executor = 'local'` (work item `P2.2`) the scheduler leader executes its claimed assignments in its leader
/// role and sets both.
struct MergeCommitRequest
{
    String root;
    CatalogTablePaths paths;
    Blobset blobset;
    String owner_node;
    UInt64 owner_incarnation = 0;
    CatalogCommitBasis basis;
    UUID commit_id;
    VectorWithMemoryTracking<UUID> source_parts;
    /// The patch parts whose updates the result contains (work item `P2.8`): they must still be active.
    VectorWithMemoryTracking<UUID> applied_patches = {};
    String base_partition_id;
    CatalogPartRecord result_part;
    CatalogReplaceKind replace_kind = CatalogReplaceKind::Merge;
    /// Of a mutation: the counted rows, for `system.mutations`.
    VectorWithMemoryTracking<CatalogAffectedRows> affected_rows = {};
    std::optional<String> scheduler_candidate_path;
    std::optional<String> assignment_name;
};

struct MergeCommitResult
{
    UInt64 position = 0;
    size_t attempts = 0;
    size_t unknown_outcomes = 0;
    bool resolved_by_log = false;
};

/// `M-MERGE` (protocol section 7.2, work item `P1.18`): commits a `REPLACE_PARTS` group of kind `merge` or `ttl`
/// with one result part, and resolves an unknown outcome per protocol section 3.6.
///
/// Operations in protocol order:
///  0. (if `scheduler_candidate_path` is set) `SCHED-FENCE`: `check T/leaders/scheduler/{c}`;
///  1. `COMMIT-BLOBSET(b)`: `set R/blobsets/{b} v0 {state: committed}`, `remove R/nodes/{n}/attempts/{b}`;
///  2. `FENCE-CHECK({q})`: `check-absent`/`check` of `T/fences/{q}` and `check T/table_fence v{t}`;
///  3. `LAYOUT-CHECK`: `check T/layout_version v{l}`;
///  4. `remove T/parts/{s_i} v0` for each source part; `check T/parts/{p_i} v0` for each applied patch part, so that a
///     patch part that was dropped meanwhile (`DROP PART`) does not come back in the result;
///  5. (if `assignment_name` is set) `remove T/merges/queue/{a}`;
///  6. `ADD-PART(r, {b} ∪ R)`: `create T/parts/{r}` and `create R/blobsets/{bs}/refs/{r}`;
///  7. `GROUP(REPLACE_PARTS {sources, assignment, blobset: b, kind}; r)`.
///
/// Any definitive failure before commit abandons the attempt's blobset (`M-ABANDON-OWN`). If `M-ABANDON-OWN` finds
/// that a lost copy of this commit applied meanwhile (`committed`), the applier resolves the commit position instead.
class MergeCommit
{
public:
    using ZooKeeperGetter = std::function<ZooKeeperWithFaultInjectionPtr()>;

    MergeCommit(MergeCommitRequest request_, ZooKeeperGetter get_zookeeper_, CatalogLogTailer & tailer_, size_t max_retries_);
    ~MergeCommit();

    MergeCommitResult run();

private:
    enum class OpKind : UInt8
    {
        SchedulerFence,
        CommitBlobset,
        RemoveAttempt,
        FenceCheck,
        TableFenceCheck,
        LayoutCheck,
        SourcePartRemove,
        AppliedPatchCheck,
        AssignmentRemove,
        ResultPartRecord,
        ResultPartReference,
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

    void buildOps(const ZooKeeperWithFaultInjection & zookeeper);
    GuardState readGuard(ZooKeeperWithFaultInjection & zookeeper) const;
    MergeCommitResult resultFromResponses(const Coordination::Responses & responses) const;
    MergeCommitResult resultFromApplier();
    MergeCommitResult failDefinitively(int error_code, const String & message);

    MergeCommitRequest request;
    const ZooKeeperGetter get_zookeeper;
    CatalogLogTailer & tailer;
    const size_t max_retries;
    LoggerPtr log;

    Coordination::Requests ops;
    VectorWithMemoryTracking<OpKind> op_kinds;

    size_t attempts = 0;
    size_t unknown_outcomes = 0;
};

}
