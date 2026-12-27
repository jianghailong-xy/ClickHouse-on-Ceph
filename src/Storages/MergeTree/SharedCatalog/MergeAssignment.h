#pragma once

#include <Storages/MergeTree/MergeType.h>
#include <Storages/MergeTree/SharedCatalog/Blobset.h>
#include <Storages/MergeTree/SharedCatalog/CatalogPaths.h>
#include <Storages/MergeTree/SharedCatalog/CatalogState.h>
#include <Storages/MergeTree/SharedCatalog/NodeRegistry.h>
#include <Storages/MergeTree/SharedCatalog/OwnRecordTracker.h>

#include <Common/Logger.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/SetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/ZooKeeper/ZooKeeperWithFaultInjection.h>
#include <Core/Names.h>
#include <base/UUID.h>

#include <functional>
#include <optional>
#include <string_view>

namespace DB::SharedCatalog
{

/// The type of a merge assignment (design section 8.2, protocol section 11.5).
enum class MergeAssignmentType : UInt8
{
    Merge,
    /// Mutates one part (work item `P2.6`).
    Mutate,
    /// A TTL merge, of any TTL merge type.
    Ttl,
    /// Removes patch parts that are applied to every part of their base partition (work item `P2.8`); writes no data.
    DropPatches,
    /// Removes parts without rows (`remove_empty_parts`, work item `P5.7`); writes no data.
    DropEmptyParts,
    /// Removes parts in which the rows TTL of every row has expired, without reading them (work item `P5.2`); writes no data.
    DropExpiredParts,
};

std::string_view toString(MergeAssignmentType type);

/// The data of `T/merges/queue/assignment-<seq>` (protocol section 11.5, work item `P2.2`). Its Keeper data version is
/// the lease version `x` of the protocol.
///
/// Every version of the basis (the range fence of the partition, `table_fence`, `layout_version`) is taken from the
/// scheduler's applied catalog state at `basis_position` (invariant `I-BASIS`, design sections 5.5 and 8.2), never
/// from a read of Keeper; the worker commits with exactly these versions (protocol section 7.2).
///
/// The record is text, one `key: value` line per field in a fixed order, so that operators can read it through
/// `system.zookeeper`. It starts with its format version; a record of another format version, or one that is
/// malformed, is refused (`CORRUPTED_DATA`): the reader fails closed.
struct MergeAssignment
{
    MergeAssignmentType type = MergeAssignmentType::Merge;
    MergeType merge_type = MergeType::Regular;
    /// The partition of the source parts.
    String partition_id;
    /// The base partition `q` whose range fence the commit checks (`FENCE-CHECK({q})`).
    String base_partition_id;
    UInt32 bucket = 0;
    /// The name of the planned result part; informational (the worker derives the name from the sources again).
    String result_part_name;
    VectorWithMemoryTracking<UUID> source_parts;
    /// For `MERGE` and `TTL` (work item `P2.8`): the patch parts that the merge applies to its sources. They stay active,
    /// and the commit checks that they still are (protocol section 7.2). A mutation applies every patch below its version
    /// that is active when it is claimed.
    VectorWithMemoryTracking<UUID> applied_patches;
    /// The data version of the result, and 0 for an assignment that writes no data or merges patch parts. The scheduler
    /// plans no merge of patch parts that spans the data version a queued assignment is going to create.
    UInt64 result_data_version = 0;

    /// The basis: the scheduler's applied position and the versions in its applied state at that position.
    UInt64 basis_position = 0;
    UInt64 metadata_version = 0;
    /// Absent while the range fence of `base_partition_id` does not exist at the basis (`check-absent`).
    std::optional<UInt64> range_fence_version;
    UInt64 table_fence_version = 0;
    UInt64 layout_version = 0;
    /// For `MUTATE` (`P2.6`): the version of the mutation the result gets. 0 otherwise.
    UInt64 mutation_version = 0;

    /// Smaller is executed first (design section 8.5: small merges first).
    UInt64 priority = 0;
    UInt64 estimated_bytes = 0;
    UInt64 estimated_rows = 0;

    /// What the selection decided for the executor (`OPTIMIZE ... FINAL`, `DEDUPLICATE [BY]`, `CLEANUP`).
    bool final = false;
    bool deduplicate = false;
    Names deduplicate_by_columns;
    bool cleanup = false;

    /// The claim (`M-CLAIM`): the owner process, its attempt number, and the blobset the result is written into.
    std::optional<NodeOwner> owner;
    UInt64 owner_attempt = 0;
    std::optional<UUID> blobset;

    /// Failure bookkeeping, written by `M-RELEASE` and `M-REASSIGN`.
    UInt64 attempts = 0;
    String last_exception;
    /// Not claimed before this time (milliseconds since the epoch); 0: any time.
    UInt64 not_before_ms = 0;

    String serialize() const;
    static MergeAssignment parse(std::string_view data);

    /// Sets the basis fields from the applied state `state` (which must have a position): the position, the metadata
    /// and layout versions, `table_fence`, and the range fence of `base_partition_id`.
    void setBasis(const CatalogState & state);

    /// The commit basis of `M-MERGE` reconstructed from the assignment (only what the commit checks: the position,
    /// the range fence of `base_partition_id`, `table_fence`, `layout_version`).
    CatalogCommitBasis commitBasis() const;

    bool isClaimed() const { return owner.has_value(); }

    /// A mutation that failed and is not being executed. It may fail for a long time, so merges do not wait for it.
    bool isMutationWaitingForRetry() const { return type == MergeAssignmentType::Mutate && !isClaimed() && attempts > 0; }

    /// Whether it changes the base partition `id`, or merges or drops patch parts of it (work item `P2.8`).
    bool isInPartition(const String & id) const { return partition_id == id || base_partition_id == id; }
    bool dropsExpiredParts() const { return type == MergeAssignmentType::DropExpiredParts; }
    /// A whole-part TTL drop, or a drop of patch parts that nothing needs any more (work item `P2.8`). The claim has no
    /// blobset (`M-CLAIM` without `M-INTENT`, protocol section 11.5), and the commit is `M-PART-DROP` with the removal of
    /// the assignment (protocol section 7.3).
    bool writesNoData() const
    {
        return dropsExpiredParts() || type == MergeAssignmentType::DropPatches || type == MergeAssignmentType::DropEmptyParts;
    }
    bool isOwnedBy(const NodeOwner & process) const;
};

/// Exponential backoff after a failed merge attempt (work item `P2.4`, design section 8.4). `attempts` is the count
/// after `M-RELEASE` (`attempts + 1`). Attempt 1 waits `initial_ms`, each later attempt doubles, capped at `max_ms`.
UInt64 mergeFailureBackoffMs(UInt64 attempts, UInt64 initial_ms, UInt64 max_ms);

/// `now_ms + mergeFailureBackoffMs(...)`, the `not before` time written by `M-RELEASE`.
UInt64 mergeFailureNotBeforeMs(UInt64 attempts, UInt64 now_ms, UInt64 initial_ms, UInt64 max_ms);

/// An assignment read from the queue: its name `assignment-<seq>`, its Keeper data version, and its data.
struct QueuedMergeAssignment
{
    String name;
    int32_t version = 0;
    MergeAssignment assignment;

    /// The sequence number of `name`, parsed (K2: never compared as a string).
    UInt64 sequence() const;
};

using QueuedMergeAssignments = VectorWithMemoryTracking<QueuedMergeAssignment>;

/// What the assignments of the queue, and the merges executing on this node, use or are going to create (work item `P2.8`):
/// the selection of a new assignment must not conflict with it.
struct MergeQueueUsage
{
    /// The sources: no other assignment may use them, and a merge may not apply a patch part among them.
    SetWithMemoryTracking<UUID> sources;
    /// The patch parts that queued merges apply. Several merges may apply the same patch part, but it must be neither
    /// merged nor dropped meanwhile.
    SetWithMemoryTracking<UUID> applied_patches;
    /// By base partition: the data versions that the results of queued assignments are going to have.
    MapWithMemoryTracking<String, SetWithMemoryTracking<UInt64>> result_data_versions;
    /// Parts that the scheduler does not merge for another reason (`max_merge_attempts`). A merge may apply them.
    SetWithMemoryTracking<UUID> skipped;

    void add(const MergeAssignment & assignment);
};

/// The sequence number of an assignment name, or nullopt for a name that is not `assignment-<digits>`.
std::optional<UInt64> parseAssignmentSequence(std::string_view name);

/// Lists `T/merges/queue` after `sync` and reads every assignment, ordered by sequence number. An assignment removed
/// between the listing and its read is skipped. Throws `CORRUPTED_DATA` on a malformed name or record. `queue_version`, if
/// not null, receives the data version of `T/merges/queue` as of the listing, which `assignMerges` requires.
QueuedMergeAssignments listMergeQueue(ZooKeeperWithFaultInjection & zk, const CatalogTablePaths & paths, int32_t * queue_version = nullptr);

/// A listing of `T/merges/queue` that found no assignment. It holds until an `M-ASSIGN`, the only write that adds one, which
/// also moves the version of the node.
struct EmptyMergeQueue
{
    /// The version of the node as of the listing, for `assignMerges`.
    int32_t version = 0;
    /// The applied state reached the tip of the log after the listing (`MergeScheduler::needsStateAtTip`).
    bool applied_to_tip = false;
};

/// Reads one assignment after `sync`; nullopt if it does not exist.
std::optional<QueuedMergeAssignment> readMergeAssignment(ZooKeeperWithFaultInjection & zk, const CatalogTablePaths & paths, const String & name);

/// `M-ASSIGN` (protocol section 11.5), by the scheduler leader: `SCHED-FENCE` (`scheduler_fence`, a `check` of the
/// leader's own candidate), `set T/merges/queue v<queue_version>`, then one `create-seq T/merges/queue/assignment-` per
/// assignment, in one `multi`. Returns the names created. Throws `ABORTED` if the fence fails (the leadership is lost). An
/// unknown outcome propagates: the next round lists the queue, and a duplicate assignment is harmless and cancelled
/// (protocol section 3.7).
///
/// `queue_version` is the version of the queue as of the listing (`listMergeQueue`) that the assignments were planned
/// against (work item `P2.8`). If it moved, another planner (`OPTIMIZE`, a round) assigned meanwhile and the plans may
/// conflict in a way that no check of their commits sees: a merge that applies a patch part, and a merge of that patch part
/// with a later one. Nothing is assigned then and nullopt is returned; the caller lists the queue and plans again.
std::optional<Strings> assignMerges(
    ZooKeeperWithFaultInjection & zk,
    const CatalogTablePaths & paths,
    const Coordination::RequestPtr & scheduler_fence,
    int32_t queue_version,
    const VectorWithMemoryTracking<MergeAssignment> & assignments);

/// `M-CANCEL` (protocol section 11.5), by the scheduler leader: `SCHED-FENCE`, `remove T/merges/queue/{a} v{x}`.
/// Returns false if the assignment changed or disappeared meanwhile (the next round reads it again). Throws `ABORTED`
/// if the fence fails.
bool cancelMergeAssignment(
    ZooKeeperWithFaultInjection & zk,
    const CatalogTablePaths & paths,
    const Coordination::RequestPtr & scheduler_fence,
    const QueuedMergeAssignment & queued);

/// `M-REASSIGN` (protocol section 11.5), by the scheduler leader, for an assignment whose owner is dead:
/// `SCHED-FENCE`, `set T/merges/queue/{a} v{x} {owner: none, attempts + 1}`. Returns false if the assignment changed
/// or disappeared meanwhile. Throws `ABORTED` if the fence fails. The old attempt's blobset is abandoned by GC, and the
/// old owner can still commit (protocol section 7.2).
bool reassignMergeAssignment(
    ZooKeeperWithFaultInjection & zk,
    const CatalogTablePaths & paths,
    const Coordination::RequestPtr & scheduler_fence,
    const QueuedMergeAssignment & queued);

/// A claim of this process on an assignment (`M-CLAIM` applied). The claim and the attempt of its blobset stay
/// tracked (`OwnRecordTracker`) while a copy of the claim exists; the worker drops it once it committed, released, or
/// gave up on the claim.
struct MergeClaim
{
    String table_root;
    String name;
    /// The version of the assignment after the claim.
    int32_t version = 0;
    /// The assignment as claimed: with `owner`, `owner_attempt` and `blobset` set (`blobset` only if it writes data).
    MergeAssignment assignment;
    /// The blobset the result is written into; none for an assignment that writes no data (`writesNoData`).
    std::optional<Blobset> blobset;
    OwnRecordTracker::HandlePtr tracking;
};

/// `M-CLAIM` (protocol section 11.5), by a worker: `set T/merges/queue/{a} v{x} {owner: (n, incarnation, process,
/// attempt), blobset: b}` and the operations of `M-INTENT` for `b`, in one `multi`. The claim and the attempt are
/// tracked from before the `multi` is sent (protocol section 8.3). An assignment that writes no data (`writesNoData`) is
/// claimed without a blobset and without `M-INTENT`.
///
/// Returns nullopt if operation 1 fails (`ZBADVERSION`, `ZNONODE`: claimed by another worker, reassigned, or cancelled;
/// skip it). An unknown outcome is resolved as protocol section 3.7 says: read the assignment after `sync`; our owner
/// and blobset in it means applied; the version unchanged means not applied, and the identical `multi` is issued again;
/// otherwise it is not applied and never will be. If the retries run out while the outcome is still unknown, the claim
/// is untracked, the self-cleanup is asked to run (`OwnRecordTracker::notifyUnknownOutcome`), and the error propagates:
/// a lost claim that applies later is released by the self-cleanup.
std::optional<MergeClaim> claimMergeAssignment(
    const std::function<ZooKeeperWithFaultInjectionPtr()> & get_zookeeper,
    const String & root,
    const CatalogTablePaths & paths,
    const NodeRegistry & registry,
    const UUID & table_uuid,
    const String & storage,
    const String & blob_namespace,
    const QueuedMergeAssignment & queued,
    size_t max_retries,
    LoggerPtr log);

/// The result of `releaseMergeClaim`.
enum class MergeReleaseResult : UInt8
{
    /// The assignment no longer names the claim, and its blobset is not `writing`: nothing was left to release.
    Nothing,
    /// `M-RELEASE` (or one of its two halves) applied.
    Released,
};

/// `M-RELEASE` (protocol section 11.5), by a worker that gives up after an exception and by the self-cleanup of
/// protocol section 8.3: `set T/merges/queue/{a} v{x'} {owner: none, attempts + 1, last exception, not before}` while
/// the assignment still names the claim (`owner` and `blobset`), and the operations of `M-ABANDON-OWN(b)` while `b` is
/// `writing`; both read after `sync`. Each part is versioned (the assignment's version read, the blobset's `v0`), so a
/// failure means a change meanwhile (a reassignment, a cancellation, a commit, GC): the parts are read and issued again
/// for what is left, which is the resolution of protocol sections 3.7 and 11.5 ("issue `M-ABANDON-OWN(b)` alone",
/// "issue operation 1 alone"). Throws on a Keeper hardware error; the caller retries with a new session.
MergeReleaseResult releaseMergeClaim(
    ZooKeeperWithFaultInjection & zk,
    const String & root,
    const CatalogTablePaths & paths,
    const String & name,
    const NodeOwner & owner,
    const std::optional<UUID> & blobset,
    const String & exception,
    UInt64 not_before_ms);

/// `releaseMergeClaim` with up to `max_retries` new sessions after Keeper hardware errors.
MergeReleaseResult releaseMergeClaimWithRetries(
    const std::function<ZooKeeperWithFaultInjectionPtr()> & get_zookeeper,
    const String & root,
    const CatalogTablePaths & paths,
    const String & name,
    const NodeOwner & owner,
    const std::optional<UUID> & blobset,
    const String & exception,
    UInt64 not_before_ms,
    size_t max_retries,
    LoggerPtr log);

}
