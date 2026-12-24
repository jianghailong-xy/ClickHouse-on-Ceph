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

struct AttachCommitRequest
{
    String root;
    /// The target table.
    CatalogTablePaths paths;
    /// `b'`: the new blobset of the batch in the target, `writing`; every manifest of the parts is in it.
    Blobset blobset;
    String owner_node;
    UInt64 owner_incarnation = 0;
    /// The applied state of the target. Every version the commit checks comes from it (`I-BASIS`).
    CatalogCommitBasis basis;
    /// The same for every retry of this commit (protocol section 3.6).
    UUID commit_id;
    /// Regular parts, without a block range: it follows from the sequence number of the part node. A part lists `b'` and, when
    /// its manifest references objects of a backup, the blobsets of those objects.
    VectorWithMemoryTracking<CatalogPartRecord> parts;

    /// Set for a restore from an in-place backup (`M-RESTORE-ATTACH`): `<id>` of `R/backups/<id>` and the version at which it was
    /// read in state `active`. While it is active, its references keep the blobsets of the backup.
    struct InPlaceBackup
    {
        String id;
        int32_t version = 0;
    };
    std::optional<InPlaceBackup> in_place_backup;
    /// Otherwise (`M-ATTACH-COPY`): the table that was copied, informational; nil if it is not known.
    UUID copied_table{};
    /// `M-ATTACH-COPY` of `REPLACE PARTITION FROM`: `FENCE-BUMP` and a `DROP_RANGE` group.
    bool replace = false;
    VectorWithMemoryTracking<String> partitions;
};

struct AttachCommitResult
{
    /// The end of the `ATTACH` group.
    UInt64 position = 0;
    size_t attempts = 0;
    size_t unknown_outcomes = 0;
};

/// Commits restored parts or a copy across Keeper clusters (work items `P5.5`, `P5.4`; protocol sections 9.4 and 9.7)
/// with one Keeper `multi`: `M-ATTACH-COPY` with a `restore` or `copy` record, `M-RESTORE-ATTACH` for an in-place backup.
///  1. `set T/ops/<o> v<w> {batch: j}` for a restore, or `{state: committed}` for a copy, the guard;
///  2. only in-place: `check R/backups/<id> v<y>`: the backup is still active;
///  3. `COMMIT-BLOBSET(b')`;
///  4. `LAYOUT-CHECK`;
///  5. `FENCE-CHECK(Q)` (`ATTACH`) or `FENCE-BUMP(Q)` (`REPLACE`);
///  6. per part `ADD-PART(u, blobsets)`;
///  7. `GROUP(ATTACH ...)` or `GROUP(DROP_RANGE ...)`.
///
/// For a restore, every failed check is definitive: the blobset is abandoned and the exception fails the restore. A copy retries a
/// fence conflict on a new basis, as `OperationCommit`. An unknown outcome is resolved by the guard (protocol section 3.7), and for a
/// copy by the `commit_id` in the log if GC abandoned the operation meanwhile.
class AttachCommit
{
public:
    using ZooKeeperGetter = std::function<ZooKeeperWithFaultInjectionPtr()>;

    /// `operation` is the running `restore` operation in the target table, and the commit is its batch `batch`; or it is the running
    /// `copy` operation, whose only commit this is (`batch` is 0).
    AttachCommit(
        AttachCommitRequest request_, MultiStepOperation & operation_, UInt64 batch_, ZooKeeperGetter get_zookeeper_, CatalogLogTailer & tailer_, size_t max_retries_);

    AttachCommitResult run();

private:
    enum class OpKind : UInt8
    {
        OperationGuard,
        BackupCheck,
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

    AttachCommitResult commit();
    void buildOps(const ZooKeeperWithFaultInjection & zookeeper);
    AttachCommitResult resultApplied(UInt64 position) const;
    AttachCommitResult resultFromApplier();
    bool isCopy() const;
    /// Resolves an unknown outcome; nullopt if the commit did not apply yet and can be sent again. Throws
    /// `SCMT_OPERATION_ABANDONED` if it did not apply and never will.
    std::optional<AttachCommitResult> resolveOutcome();
    /// Abandons the blobset and throws, unless a lost copy of the commit applied.
    AttachCommitResult failDefinitively(int code, const String & message);

    AttachCommitRequest request;
    MultiStepOperation & operation;
    const UInt64 batch;
    const CatalogWriteId write_id;
    const ZooKeeperGetter get_zookeeper;
    CatalogLogTailer & tailer;
    const size_t max_retries;
    LoggerPtr log;

    Coordination::Requests ops;
    VectorWithMemoryTracking<OpKind> op_kinds;
    VectorWithMemoryTracking<CatalogFenceVersion> new_fence_versions;
    /// `scmt_m_attach_copy_late`, `scmt_m_restore_attach_late` (fault-injection test plan, section 3.2).
    std::optional<Coordination::Requests> late_copy;
    size_t attempts = 0;
    size_t unknown_outcomes = 0;
};

}
