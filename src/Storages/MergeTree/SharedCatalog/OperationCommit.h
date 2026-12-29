#pragma once

#include <Storages/MergeTree/SharedCatalog/Blobset.h>
#include <Storages/MergeTree/SharedCatalog/CatalogLogEntry.h>
#include <Storages/MergeTree/SharedCatalog/CatalogPaths.h>
#include <Storages/MergeTree/SharedCatalog/CatalogState.h>
#include <Storages/MergeTree/SharedCatalog/CatalogWriteId.h>

#include <Common/Logger.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/ZooKeeper/ZooKeeperWithFaultInjection.h>

#include <functional>
#include <optional>

namespace DB::SharedCatalog
{

class CatalogLogTailer;
class MultiStepOperation;

/// The source side of `MOVE PARTITION TO TABLE`: what `M-OP-COMMIT-MOVE` removes from the source table.
struct OperationMoveSource
{
    CatalogTablePaths paths;
    /// Of the state that the parts were chosen from, the one whose last log entry the operation checks.
    CatalogCommitBasis basis;
    String partition_id;
    /// The records are removed at version 0. A part without rows may have no new part in the target.
    VectorWithMemoryTracking<UUID> parts;
    UUID target_table{};
};

struct OperationCommitRequest
{
    String root;
    /// The target table.
    CatalogTablePaths paths;
    String owner_node;
    UInt64 owner_incarnation = 0;
    /// The applied state of the target. Every version the commit checks comes from it (`I-BASIS`).
    CatalogCommitBasis basis;
    /// The same for every retry of this commit (protocol section 3.6).
    UUID commit_id;
    UUID source_table{};
    String operation_id;
    bool replace = false;
    /// Only for `MOVE`.
    std::optional<OperationMoveSource> move;
    /// Target partitions of `REPLACE`; empty for `ATTACH` and `MOVE`.
    VectorWithMemoryTracking<String> partitions;
    /// `b'`: the new blobset of the operation in the target, `writing`; every manifest of the new parts is in it.
    Blobset blobset;
    /// Regular parts, without a block range: it follows from the sequence number of the part node. A part lists `b'` and, when
    /// its manifest refers to objects of the source table, their blobsets, which the operation references.
    VectorWithMemoryTracking<CatalogPartRecord> parts;
};

struct OperationCommitResult
{
    /// The end of the `ATTACH` or `DROP_RANGE` group in the target.
    UInt64 position = 0;
    /// Only for `MOVE`: the commit did not apply and never will, because a source part, or a fence of its partition, changed after
    /// the parts were chosen. The operation and the new blobset are as before: the caller chooses the parts again.
    bool source_changed = false;
    size_t attempts = 0;
    size_t unknown_outcomes = 0;
    size_t new_bases = 0;
};

/// The final commit of `ATTACH` / `REPLACE PARTITION FROM` and `MOVE PARTITION TO TABLE` on one Keeper cluster (work item `P5.4`; protocol
/// sections 9.4 and 9.9): `M-OP-COMMIT-ATTACH`, `M-OP-COMMIT-REPLACE` or `M-OP-COMMIT-MOVE`. The operations:
///  1. `set T_s/ops/<o> v<w> {state: committed}`, the guard;
///  2. `CheckStat` of the source log entry from which the parts were selected;
///  3. `COMMIT-BLOBSET(b')`;
///  4. `LAYOUT-CHECK` on `T_t`;
///  5. `FENCE-CHECK(Q_t)` (`ATTACH`, `MOVE`) or `FENCE-BUMP(Q_t)` (`REPLACE`);
///  6. per part `ADD-PART(u, blobsets)`;
///  7. `GROUP(ATTACH {source table, op}; u, ...)` or `GROUP(DROP_RANGE {partitions, fences, source table, op}; u, ...)`.
///
/// `MOVE` has these operations on the source table `T_s` before operation 6: the removal of every source record at version 0,
/// `FENCE-CHECK(q)` and `PATCH-FENCE-BUMP(q)`; and `GROUP(MOVE {parts, fences, target table, op};)` in the log of `T_s` before
/// operation 7. So the rows are in exactly one of the tables at every moment. A conflict on the source is definitive for this
/// commit, but not for the operation (`OperationCommitResult::source_changed`).
///
/// A fence conflict is retried on a new basis of the target; the operation's references stay. A new layout is definitive: the
/// manifests were written with the metadata of the old one (`I-LAYOUT`). An unknown outcome is resolved by the guard, and by the
/// `commit_id` in the log if GC abandoned the operation meanwhile (protocol section 3.7).
class OperationCommit
{
public:
    using ZooKeeperGetter = std::function<ZooKeeperWithFaultInjectionPtr()>;

    OperationCommit(
        OperationCommitRequest request_,
        MultiStepOperation & operation_,
        ZooKeeperGetter get_zookeeper_,
        CatalogLogTailer & tailer_,
        size_t max_retries_);

    OperationCommitResult run();

private:
    enum class OpKind : UInt8
    {
        OperationGuard,
        SourceLogCheck,
        CommitBlobset,
        RemoveAttempt,
        LayoutCheck,
        RangeFenceCheck,
        RangeFenceBump,
        SourcePart,
        SourceRangeFenceCheck,
        SourcePatchFenceBump,
        PartRecord,
        PartReference,
        LogHeader,
        LogPartNode,
    };

    OperationCommitResult commit();
    void buildOps(const ZooKeeperWithFaultInjection & zookeeper);
    OperationCommitResult resultApplied(UInt64 position) const;
    OperationCommitResult resultFromApplier();
    /// Resolves an unknown outcome; nullopt if the commit did not apply yet and can be sent again. Throws
    /// `SCMT_OPERATION_ABANDONED` if it did not apply and never will.
    std::optional<OperationCommitResult> resolveOutcome();
    OperationCommitResult failDefinitively(int code, const String & message);

    OperationCommitRequest request;
    MultiStepOperation & operation;
    const CatalogWriteId write_id;
    const ZooKeeperGetter get_zookeeper;
    CatalogLogTailer & tailer;
    const size_t max_retries;
    LoggerPtr log;

    Coordination::Requests ops;
    VectorWithMemoryTracking<OpKind> op_kinds;
    VectorWithMemoryTracking<CatalogFenceVersion> new_fence_versions;
    std::optional<Coordination::Requests> late_copy;
    size_t attempts = 0;
    size_t unknown_outcomes = 0;
    size_t new_bases = 0;
};

}
