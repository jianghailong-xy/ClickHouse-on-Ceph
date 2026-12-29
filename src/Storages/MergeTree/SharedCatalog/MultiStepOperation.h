#pragma once

#include <Storages/MergeTree/SharedCatalog/CatalogBackup.h>
#include <Storages/MergeTree/SharedCatalog/CatalogLogTailer.h>
#include <Storages/MergeTree/SharedCatalog/CatalogPaths.h>
#include <Storages/MergeTree/SharedCatalog/CatalogWriteId.h>
#include <Storages/MergeTree/SharedCatalog/NodeRegistry.h>
#include <Storages/MergeTree/SharedCatalog/OwnRecordTracker.h>

#include <Common/Logger.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/SetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/ZooKeeper/Types.h>
#include <Common/ZooKeeper/ZooKeeperWithFaultInjection.h>
#include <base/types.h>
#include <base/UUID.h>

#include <functional>
#include <optional>
#include <string_view>

namespace DB::SharedCatalog
{

/// The kind of a multi-step operation record `T/ops/<o>` (protocol section 9.1). `attach`, `replace`, `move` and `backup`
/// live in the source table and pin it (pinning operations); `restore` and `copy` live in the target table and only
/// guard its commits.
enum class OperationKind : char
{
    Attach = 'A',
    Replace = 'R',
    Move = 'M',
    Backup = 'B',
    Restore = 'S',
    Copy = 'C',
};

/// `attach`, `replace`, `move`, `backup`: the record pins its table from `M-OP-PIN` until it is removed or abandoned.
bool isPinningOperationKind(OperationKind kind);

/// The state of `T/ops/<o>` (protocol section 9.1). Every change is a versioned `set` of the record, whose Keeper data
/// version is the operation version `w` (design section 5.7).
enum class OperationState : char
{
    Running = 'R',
    Committed = 'C',
    Abandoned = 'A',
};

/// The content of `T/ops/<o>` (protocol sections 4.2, 9.1; Appendix A): format version, kind byte, state byte, the
/// owner's node ID (string), incarnation (varint) and process ID (string), the pinned position `P` (varint, only for a
/// pinning kind), the target table UUID (nil if none), the target partitions (count, then strings), the backup ID
/// (string, empty if none), the restore progress `batch` (varint), and for `abandoned` the reason (string).
struct OperationRecord
{
    OperationKind kind = OperationKind::Attach;
    OperationState state = OperationState::Running;
    NodeOwner owner;
    /// `P`, only for a pinning kind.
    UInt64 pinned = 0;
    UUID target_table{};
    VectorWithMemoryTracking<String> target_partitions;
    String backup_id;
    UInt64 batch = 0;
    /// Only for `abandoned`.
    String reason;

    /// Whether the record holds back `gc_horizon` and log truncation: a pinning kind that is not `abandoned`.
    bool pins() const { return isPinningOperationKind(kind) && state != OperationState::Abandoned; }

    String serialize() const;
    /// Throws `UNKNOWN_FORMAT_VERSION` for an unsupported format version and `CORRUPTED_DATA` for a malformed record
    /// (fail closed).
    static OperationRecord parse(std::string_view data);

    bool operator==(const OperationRecord & other) const;
};

/// A list of blobsets: `T/ops/<o>/batches/<k>`, `R/gc/released/<release_id>`, `R/backups/<id>/batches/<k>` (protocol
/// section 4.2; Appendix A): format version, the count (varint), then the blobset UUIDs.
struct BlobsetListRecord
{
    VectorWithMemoryTracking<UUID> blobsets;

    String serialize() const;
    static BlobsetListRecord parse(std::string_view data);
};

/// The `OpPinParser` of `M-HORIZON-ADVANCE` and `M-TRUNCATE` (protocol sections 10.2, 10.5): the pinned position of a
/// pinning operation that is not abandoned, nullopt otherwise. A record that does not parse throws (fail closed).
std::optional<UInt64> parseOperationPin(const String & op_id, const String & data);

/// `<ref_id>` of the reference of operation `op_id` (`op-<o>`, protocol section 4.1).
String operationRefId(const String & op_id);
/// `<release_id>` of the release record of batch `batch` of operation `op_id` (`<o>-<k>`, protocol section 9.5).
String operationReleaseId(const String & op_id, UInt64 batch);

struct MultiStepOperationSettings
{
    /// The most blobsets one `M-OP-REF` references (`max_parts_per_commit`, design section 5.7).
    size_t max_blobsets_per_batch = 100;
    /// Attempts of a write after an unknown outcome or a version conflict (protocol sections 3.7, 9.2).
    size_t max_retries = 10;
    /// The upper bound of the random delay before the pin is retried after a conflict on `gc_horizon` or `snapshot`
    /// (design section 5.9: many nodes register at once).
    UInt64 pin_retry_jitter_ms = 50;
    /// The batch after which the pauseable failpoint `scmt_op_after_ref_batch_k` stops the operation (fault-injection
    /// test plan, section 3.4: "k as a setting").
    UInt64 pause_after_ref_batch = 0;
};

/// The owner's side of a multi-step operation (work item `P1.20`; design section 5.7; protocol sections 9.2, 9.3,
/// 9.5): a persistent record `T_s/ops/<o>` in the source table, whose Keeper data version is the operation version
/// `w`. Every `multi` of the operation checks or sets `w` (I-OP), so once GC (or the owner) set the record
/// `abandoned`, every later write of the operation fails, including those of a zombie owner.
///
///  - `pin` (`M-OP-PIN`): creates the record with `P = max(A, H)` together with the versioned same-value `set`s of
///    `gc_horizon` and `snapshot` and a `check` of `T/log`, so the pin is serialized with horizon advances and log
///    truncation exactly as a reader's registration is (design section 5.9). The caller applies the log up to `P`
///    before it takes the source parts (`checkSourcePosition`).
///  - `reference` (`M-OP-REF`): references the source blobsets, each once, in batches, each `multi` with the
///    operation-version `check`, the source-log `CheckStat`, the batch record `T_s/ops/<o>/batches/<k>` and the
///    references `op-<o>`. A `multi`
///    with an unknown outcome is re-issued with `CREATE_IF_NOT_EXISTS` for the batch record and the references. There
///    is no check of the source parts: the pin keeps them from being collected (R3 for operations), and a `ZNONODE` on
///    a reference is a protocol violation (`LOGICAL_ERROR`, fail closed).
///  - The final commit is the caller's (`M-OP-COMMIT-ATTACH`, `M-OP-COMMIT-REPLACE`, `M-OP-COMMIT-MOVE` of `P5.4`): it puts
///    `commitGuard` first and `sourceLogGuard` second into its `multi` and reports the result with `commitApplied`; or `markDone` (`M-OP-DONE`)
///    ends an operation whose result was committed elsewhere.
///  - An in-place backup (`P5.5`) calls `convertToBackup` and `activateBackup` instead (protocol section 9.7).
///  - A restore (`P5.5`) starts with `start` (`M-OP-START`) in its target table and commits batches (`batchGuard`).
///  - `pin` and `start` never write new values with an operation ID whose write may have applied: they continue with a new ID,
///    and the self-cleanup abandons the record of the old one (protocol section 3.7).
///  - `releaseAndFinish` (`M-OP-RELEASE` per batch, handing the blobsets to GC through `R/gc/released/<o>-<k>`, then
///    `M-OP-FINISH`), which releases the pin.
///  - `abandon` (`M-OP-ABANDON-OWN`): ends a failed or cancelled operation; GC cleans it up. The destructor abandons an
///    operation that was not finished.
///
/// The operation is tracked in the owner's `OwnRecordTracker` from before `M-OP-PIN` is sent until the object is
/// destroyed. A record that the owner no longer tracks (a pin whose outcome stayed unknown and that applied later, or an
/// abandonment by the destructor that failed) is abandoned by the owner's self-cleanup (protocol section 8.3).
///
/// A failed operation-version check throws `SCMT_OPERATION_ABANDONED`. Unknown outcomes are resolved as protocol
/// section 3.7 says; the record is persistent, so a new Keeper session continues the operation.
class MultiStepOperation
{
public:
    using ZooKeeperGetter = std::function<ZooKeeperWithFaultInjectionPtr()>;

    struct PinRequest
    {
        OperationKind kind = OperationKind::Attach;
        NodeOwner owner;
        /// The tracker of the owner's process (`NodeRegistry::ownRecords` of `owner`). The operation is tracked in it
        /// from before `M-OP-PIN` is sent until the `MultiStepOperation` is destroyed, so the owner's self-cleanup
        /// (protocol section 8.3) never abandons it meanwhile. Required.
        OwnRecordTrackerPtr own_records;
        /// `A`: the issuer's applied position of the source table. It must satisfy `A + 1 >= truncated_below`;
        /// otherwise the issuer loads the snapshot first, and `pin` throws the retryable `SCMT_TABLE_NOT_SERVED`.
        UInt64 applied_position = 0;
        UUID target_table{};
        VectorWithMemoryTracking<String> target_partitions;
        /// Only for an in-place backup: `<id>` of `R/backups/<id>` and the record that `M-OP-PIN` creates there; the
        /// state, the owner and the operation are filled by `pin`.
        String backup_id;
        std::optional<CatalogBackupRecord> in_place_backup;
    };

    /// `M-OP-PIN` (protocol section 9.2). Throws `TABLE_IS_DROPPED` if the source table is being purged, and the retryable
    /// `ABORTED` if the pin of an in-place backup, whose record is named after the `BACKUP` query, would need a new operation ID
    /// after an unknown outcome.
    static std::unique_ptr<MultiStepOperation> pin(
        String root,
        const UUID & table_uuid,
        PinRequest request,
        ZooKeeperGetter get_zookeeper,
        MultiStepOperationSettings settings,
        LoggerPtr log);

    struct StartRequest
    {
        OperationKind kind = OperationKind::Restore;
        NodeOwner owner;
        OwnRecordTrackerPtr own_records;
        String backup_id;
    };

    /// `M-OP-START` (protocol section 9.4): an operation of kind `restore` or `copy` in its target table, which does not
    /// pin. It commits numbered batches (`batchGuard`) and ends with `finishBatches`. Throws `TABLE_IS_DROPPED` if the
    /// table is being purged.
    static std::unique_ptr<MultiStepOperation> start(
        String root,
        const UUID & table_uuid,
        StartRequest request,
        ZooKeeperGetter get_zookeeper,
        MultiStepOperationSettings settings,
        LoggerPtr log);

    /// Abandons an operation that is neither finished nor abandoned (`M-OP-ABANDON-OWN`); errors are logged.
    ~MultiStepOperation();

    MultiStepOperation(const MultiStepOperation &) = delete;
    MultiStepOperation & operator=(const MultiStepOperation &) = delete;

    const String & id() const { return op_id; }
    String path() const { return paths.op(op_id); }
    const CatalogTablePaths & tablePaths() const { return paths; }
    UInt64 pinnedPosition() const { return record.pinned; }
    /// The operation version `w` the owner expects.
    int32_t version() const { return record_version; }
    OperationState state() const { return record.state; }
    bool finished() const { return is_finished; }
    const OperationRecord & currentRecord() const { return record; }
    /// The blobsets referenced so far, per batch.
    const MapWithMemoryTracking<UInt64, VectorWithMemoryTracking<UUID>> & referencedBatches() const { return batches; }

    /// The serving gate of the operation (protocol sections 9.2, 10.3): throws `LOGICAL_ERROR` unless the state the
    /// source parts are taken from is at or above `P`.
    void checkSourcePosition(UInt64 applied_position) const;

    /// `M-OP-REF` (protocol section 9.3) for the blobsets not referenced yet. Returns how many it referenced.
    /// `source_entry` identifies the applied log entry from which the sources were selected. Every write that can use
    /// those sources checks it in the same `multi`, so a Keeper restore cannot make the owner write from a lost history.
    size_t reference(
        const VectorWithMemoryTracking<UUID> & blobsets, std::optional<CatalogLogEntryIdentity> source_entry = std::nullopt);
    /// The `CheckStat` of `source_entry`, for the caller's final commit; nullopt if no source identity was supplied.
    std::optional<Coordination::RequestPtr> sourceLogGuard() const;

    /// The guard of a final commit (protocol section 9.4, operation 1): `set T_s/ops/<o> v<w> {state: committed}`.
    Coordination::RequestPtr commitGuard() const;
    /// Called after the final commit applied, with the version that `commitGuard` wrote (the `SetResponse` of it).
    void commitApplied(int32_t new_version);
    /// Resolves an unknown outcome of a final commit by the guard (protocol sections 3.6, 3.7): `committed` at `w + 1`
    /// means applied (adopted); `running` at `w` means not applied yet; anything else throws
    /// `SCMT_OPERATION_ABANDONED`.
    bool resolveCommitGuard();
    /// The same, but returns nullopt when the record is neither: GC abandoned the operation, before the final commit or after
    /// it. The version has changed, so no copy of the commit applies any more, and the caller looks for the commit in the log
    /// (protocol section 3.7).
    std::optional<bool> tryResolveCommitGuard();
    /// The final commit is in the log, but GC abandoned the committed operation afterwards and cleans it up.
    void commitAppliedAndAbandoned();
    [[noreturn]] void throwCommitAbandoned();
    /// Whether this operation holds a reference to `blobset`, so that a commit guarded by it may add references (R3).
    bool references(const UUID & blobset) const { return referenced.contains(blobset); }

    /// The guard of batch `batch` of a restore (`M-RESTORE-ATTACH`, `M-ATTACH-COPY`): `set T/ops/<o> v<w> {batch}`.
    /// Batches are numbered from 1 and committed in order.
    Coordination::RequestPtr batchGuard(UInt64 batch) const;
    /// Called after the batch applied, with the version that `batchGuard` wrote.
    void batchApplied(int32_t new_version);
    /// Resolves an unknown outcome of the commit of the next batch, as `resolveCommitGuard`.
    bool resolveBatchGuard();
    /// `M-OP-FINISH` after the last batch of a restore, or after the commit of a copy (protocol sections 9.4, 9.7).
    void finishBatches();

    /// `M-OP-BACKUP-CONVERT` (protocol section 9.7) for every referenced batch of an in-place backup: the references of the
    /// operation become references of the backup.
    void convertToBackup();
    /// `M-BACKUP-ACTIVATE` (protocol section 9.7), once the metadata of the backup is written to its destination, then
    /// `M-OP-RELEASE` of batches that a late `M-OP-REF` created again, and `M-OP-FINISH`. `backup` is the record passed to `pin`.
    /// Returns if the backup is `active`, also when GC abandoned the operation after the activation.
    void activateBackup(const CatalogBackupRecord & backup);

    /// `M-OP-DONE` (protocol section 9.5).
    void markDone();

    /// `M-OP-RELEASE` for every batch, then `M-OP-FINISH` (protocol section 9.5); the operation must be `committed`.
    /// Returns false if GC abandoned the committed operation meanwhile and took over the cleanup.
    bool releaseAndFinish();

    /// `M-OP-ABANDON-OWN` (protocol section 9.5). Returns true if this call or an earlier write of GC or the owner
    /// left the record `abandoned` or removed it.
    bool abandon(const String & reason);

private:
    MultiStepOperation(
        String root_,
        const UUID & table_uuid_,
        String op_id_,
        ZooKeeperGetter get_zookeeper_,
        MultiStepOperationSettings settings_,
        LoggerPtr log_);

    void doPin(const PinRequest & request);
    void doStart(const StartRequest & request);
    /// Continues with a new operation ID after the write that creates the record had an unknown outcome.
    void replaceLostOperationId(OwnRecordTracker & own_records);
    /// Reads the record after `sync`; nullopt if it is gone.
    std::optional<std::pair<OperationRecord, int32_t>> readRecord(ZooKeeperWithFaultInjection & zk) const;
    /// Whether the final commit applied, by the record read after it: nullopt if GC abandoned the operation.
    std::optional<bool> commitGuardApplied(const std::optional<std::pair<OperationRecord, int32_t>> & current);
    /// Resolves an unknown outcome of `M-BACKUP-ACTIVATE`, as `resolveCommitGuard`, but by the record of the backup if GC abandoned
    /// the operation. The state is then `Abandoned`.
    bool resolveBackupActivation();
    [[noreturn]] void throwAbandoned(const char * write, const std::optional<std::pair<OperationRecord, int32_t>> & current);
    struct SetStateOutcome
    {
        bool applied = false;
        /// When not applied: the record and version found (nullopt: the record is gone).
        std::optional<std::pair<OperationRecord, int32_t>> current;
    };
    /// A versioned `set` of the record to `target` (`M-OP-DONE`, `M-OP-ABANDON-OWN`), resolved as protocol section 3.7
    /// says.
    SetStateOutcome setState(CatalogWriteId write_id, const OperationRecord & target);
    /// Returns false if GC took over.
    bool releaseBatch(UInt64 batch, const VectorWithMemoryTracking<UUID> & blobsets);
    bool finish();

    const String root;
    const UUID table_uuid;
    const CatalogTablePaths paths;
    /// Changes only in `pin` and `start`, before the record exists.
    String op_id;
    const ZooKeeperGetter get_zookeeper;
    const MultiStepOperationSettings settings;
    const LoggerPtr log;

    /// Declared before the state it protects: released only after the destructor's own abandonment.
    OwnRecordTracker::HandlePtr tracking;
    OperationRecord record;
    int32_t record_version = -1;
    bool is_finished = false;

    SetWithMemoryTracking<UUID> referenced;
    MapWithMemoryTracking<UInt64, VectorWithMemoryTracking<UUID>> batches;
    UInt64 next_batch = 0;
    std::optional<CatalogLogEntryIdentity> source_log_entry;
};

}
