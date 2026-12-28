#pragma once

#include <Storages/MergeTree/SharedCatalog/Blobset.h>
#include <Storages/MergeTree/SharedCatalog/CatalogLogEntry.h>
#include <Storages/MergeTree/SharedCatalog/CatalogPaths.h>

#include <Common/Logger.h>
#include <Common/SetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/ZooKeeper/ZooKeeperWithFaultInjection.h>

#include <functional>
#include <optional>

namespace DB::SharedCatalog
{

class CatalogLogTailer;

/// One part of an insert commit.
struct InsertCommitPart
{
    /// The catalog record of the part node. The block range, level and data version follow from the sequence number
    /// of the part node (protocol section 3.1); `has_explicit_range` must be false.
    CatalogPartRecord record;
    /// The deduplication hashes of the part: one for a synchronous insert, none with deduplication disabled.
    VectorWithMemoryTracking<String> dedup_hashes;
};

/// The outcome of a part of the commit.
enum class InsertCommitPartOutcome : UInt8
{
    /// The part is in the catalog; `block_number` is `2 · seq` of its part node.
    Committed,
    /// Every deduplication hash of the part existed already: the part was dropped from the commit.
    Deduplicated,
};

struct InsertCommitResult
{
    struct Part
    {
        InsertCommitPartOutcome outcome = InsertCommitPartOutcome::Deduplicated;
        UInt64 block_number = 0;
    };

    /// Aligned with `InsertCommitRequest::parts`.
    VectorWithMemoryTracking<Part> parts;
    /// The end of the `ADD_PARTS` group: the insert's position. Empty if every part was deduplicated and the blobset
    /// was abandoned.
    std::optional<UInt64> position;
    /// The blobsets of other commits whose data the dropped parts repeat, and which were still `committed`: the commit record of
    /// each must exist before the duplicate is acknowledged (protocol section 8.11), because its own committer may have failed
    /// before it wrote the record.
    VectorWithMemoryTracking<UUID> duplicated_blobsets;
    /// How many times the `multi` was sent, including re-issues during the resolution of unknown outcomes.
    size_t attempts = 0;
    /// How many unknown outcomes were resolved.
    size_t unknown_outcomes = 0;
};

struct InsertCommitRequest
{
    String root;
    CatalogTablePaths paths;
    /// The blobset of the attempt, `writing`; every manifest of the parts is in it.
    Blobset blobset;
    String owner_node;
    UInt64 owner_incarnation = 0;
    /// The basis position and the layout version of the applied state when the parts were written (protocol
    /// section 3.2). Only the layout version is checked (protocol section 7.1).
    UInt64 basis_position = 0;
    UInt64 layout_version = 0;
    /// The same for every retry of this commit (protocol section 3.6).
    UUID commit_id;
    VectorWithMemoryTracking<InsertCommitPart> parts;
};

/// `M-INSERT` (work item `P1.9`; design section 5.5; protocol specification, sections 3.5, 3.6, 7.1, 8.3): commits the
/// parts of one insert block, at most `max_parts_per_commit`, with one Keeper `multi`, and resolves an unknown outcome.
///
/// The operations, in this order (the order makes the reported failure the most specific one, section 3.5):
///  1. `COMMIT-BLOBSET(b)`: `set R/blobsets/{b} v0 {state: committed}`, `remove R/nodes/{n}/attempts/{b}`; the
///     one-shot guard of the commit;
///  2. per partition with hashes `create-if-absent T/dedup/{q}`, per hash `create T/dedup/{q}/{h} {blobset, part}`;
///  3. `LAYOUT-CHECK`: `check T/layout_version v{l}`;
///  4. per part `ADD-PART(u, {b})`: `create T/parts/{u} {active, {b}}`, `create R/blobsets/{b}/refs/{u}`;
///  5. `GROUP(ADD_PARTS {blobset: b}; u_1, ..., u_k)`.
///
/// Reactions (section 7.1): a duplicate (`ZNODEEXISTS` on a dedup node) drops the parts whose hashes all exist and
/// retries with the same blobset, or abandons the blobset (`M-ABANDON-OWN`) if nothing remains; a changed layout is
/// definitive: the blobset is abandoned and a retryable exception is thrown; `ZNONODE` on `T/log` or on
/// `T/layout_version` means the table is being purged: definitive; a collision of part UUIDs or a missing reference
/// container is a violation (`LOGICAL_ERROR`). An unknown outcome (a Keeper hardware error, or an exception thrown by
/// the request) is resolved by section 3.6: after `sync`, read the guard; unchanged means re-issue the identical
/// `multi`; `committed` or `deleting` means applied; `abandoned` means not applied, definitively; a missing blobset
/// is decided by the log applier, which reports the `commit_id` registered before the first `multi` was sent.
/// When neither can decide, `UNKNOWN_STATUS_OF_INSERT` is thrown.
///
/// The block numbers of an applied commit are taken from `path_created` of the part nodes, or, after an unknown
/// outcome, from the applier's record of the applied group captured when the group was applied.
class InsertCommit
{
public:
    using ZooKeeperGetter = std::function<ZooKeeperWithFaultInjectionPtr()>;
    /// Whether the table has room for the given parts, indices into `InsertCommitRequest::parts`: the reason if it has not.
    using SizeLimitCheck = std::function<std::optional<String>(const VectorWithMemoryTracking<size_t> &)>;

    InsertCommit(
        InsertCommitRequest request_, ZooKeeperGetter get_zookeeper_, CatalogLogTailer & tailer_, size_t max_retries_,
        SizeLimitCheck check_size_limits_ = {});
    ~InsertCommit();

    /// Runs the commit. Throws on a definitive failure, after abandoning the blobset. The size limits are checked before the
    /// first `multi`: no Keeper operation checks them, and a commit that was sent must not be refused any more.
    InsertCommitResult run();

    /// `M-ABANDON-OWN(b)` (protocol section 8.3) with the resolution of its unknown outcome (section 3.7). Returns
    /// false if the blobset turned out to be `committed`: a lost copy of the commit applied. Throws if the outcome
    /// cannot be resolved (`unknown_status_error_code` defaults to `UNKNOWN_STATUS_OF_INSERT` when 0).
    static bool abandonOwn(
        const ZooKeeperGetter & get_zookeeper,
        const String & root,
        const Blobset & blobset,
        const String & reason,
        size_t max_retries,
        LoggerPtr log,
        int unknown_status_error_code = 0);

private:
    enum class OpKind : UInt8
    {
        CommitBlobset,
        RemoveAttempt,
        DedupPartition,
        DedupHash,
        LayoutCheck,
        PartRecord,
        PartReference,
        LogHeader,
        LogPartNode,
    };

    struct Op
    {
        OpKind kind;
        /// Index into `request.parts`, for the kinds of a part.
        size_t part = 0;
    };

    void buildOps();
    /// A result with everything but the outcomes of the parts and the position.
    InsertCommitResult makeResult() const;
    InsertCommitResult resultFromResponses(const Coordination::Responses & responses) const;
    /// Resolves an applied commit through the log applier: its group was applied, find the block numbers.
    InsertCommitResult resultFromApplier();
    /// Called after a `ZNODEEXISTS` on a dedup node. Returns false if nothing remains.
    bool dropDuplicates(ZooKeeperWithFaultInjection & zookeeper);
    /// The reason to refuse the commit because of the size limits of the table, if any. Duplicates add nothing to the table, so if
    /// there is no room for all parts, they are dropped first; `remaining` can be empty then. Called before the first `multi`.
    std::optional<String> findExceededSizeLimit();
    /// A definitive failure: abandons the blobset and throws. Returns the result instead if the abandonment found the
    /// blobset `committed`, because a lost copy of the commit applied in between.
    InsertCommitResult failDefinitively(int code, const String & message);

    enum class GuardState : UInt8
    {
        Unchanged,
        Applied,
        Abandoned,
        Missing,
    };
    GuardState readGuard(ZooKeeperWithFaultInjection & zookeeper) const;

    InsertCommitRequest request;
    const ZooKeeperGetter get_zookeeper;
    CatalogLogTailer & tailer;
    const size_t max_retries;
    const SizeLimitCheck check_size_limits;
    LoggerPtr log;

    /// The parts still in the commit, indices into `request.parts`.
    VectorWithMemoryTracking<size_t> remaining;
    VectorWithMemoryTracking<bool> deduplicated;
    /// See `InsertCommitResult::duplicated_blobsets`.
    SetWithMemoryTracking<UUID> duplicated_blobsets;
    Coordination::Requests ops;
    VectorWithMemoryTracking<Op> op_kinds;
    size_t attempts = 0;
    size_t unknown_outcomes = 0;
};

}
