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
    /// Target partitions of `REPLACE`; empty for `ATTACH`.
    VectorWithMemoryTracking<String> partitions;
    /// `b'`: the new blobset of the operation in the target, `writing`; every manifest of the new parts is in it.
    Blobset blobset;
    /// Regular parts, without a block range: it follows from the sequence number of the part node. A part lists `b'` and, when
    /// its manifest refers to objects of the source table, their blobsets, which the operation references.
    VectorWithMemoryTracking<CatalogPartRecord> parts;
};

struct OperationCommitResult
{
    /// The end of the `ATTACH` or `DROP_RANGE` group.
    UInt64 position = 0;
    size_t attempts = 0;
    size_t unknown_outcomes = 0;
    size_t new_bases = 0;
};

/// The final commit of `ATTACH` / `REPLACE PARTITION FROM` on one Keeper cluster (work item `P5.4`; protocol
/// section 9.4): `M-OP-COMMIT-ATTACH` or `M-OP-COMMIT-REPLACE`. The operations:
///  1. `set T_s/ops/<o> v<w> {state: committed}`, the guard;
///  2. `CheckStat` of the source log entry from which the parts were selected;
///  3. `COMMIT-BLOBSET(b')`;
///  4. `LAYOUT-CHECK` on `T_t`;
///  5. `FENCE-CHECK(Q_t)` (`ATTACH`) or `FENCE-BUMP(Q_t)` (`REPLACE`);
///  6. per part `ADD-PART(u, blobsets)`;
///  7. `GROUP(ATTACH {source table, op}; u, ...)` or `GROUP(DROP_RANGE {partitions, fences, source table, op}; u, ...)`.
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
