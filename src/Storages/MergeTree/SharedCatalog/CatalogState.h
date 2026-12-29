#pragma once

#include <Storages/MergeTree/SharedCatalog/CatalogLogEntry.h>

#include <Common/MapWithMemoryTracking.h>
#include <Common/SetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <base/extended_types.h>
#include <base/types.h>
#include <base/UUID.h>

#include <optional>
#include <span>
#include <string>
#include <string_view>

namespace DB::SharedCatalog
{

/// Content of `T/snapshot` (protocol specification, sections 4.2, 10.1, 10.2, 10.6).
/// At table creation `M-TABLE-CREATE` writes `{position: 0, root: "", checksum: nullopt, truncated_below: 0}`.
/// Every serialized payload begins with `CATALOG_FORMAT_VERSION` and fails closed on an unsupported version.
struct CatalogSnapshotPointer
{
    UInt64 position = 0;
    String root;
    std::optional<UInt128> checksum;
    UInt64 truncated_below = 0;

    String serialize() const;
    static CatalogSnapshotPointer parse(std::string_view data);

    bool operator==(const CatalogSnapshotPointer &) const = default;
};

/// The base partition of a part (protocol section 3.4): for a patch partition `patch-<hash>-<q>`, the partition `q`
/// whose range fence and patch fence the part belongs to; otherwise its own partition.
String basePartitionIdOf(const CatalogPartRecord & part);

/// Drop lifecycle state in `T/dropped` (protocol specification, sections 4.2, 10.6, 11.4).
enum class CatalogTableDropState : UInt8
{
    Live = 0,
    Dropped = 1,
    Purging = 2,
};

/// Content of `T/dropped`: the table drop state and the `Replicated` database DDL log entry that wrote it.
struct CatalogDroppedRecord
{
    CatalogTableDropState state = CatalogTableDropState::Live;
    String entry;

    String serialize() const;
    static CatalogDroppedRecord parse(std::string_view data);

    bool operator==(const CatalogDroppedRecord &) const = default;
};

/// A mutation pending in the applied catalog state (protocol specification, sections 5.1, 5.3, 5.4, 7.8–7.10).
/// Its version is `2 * header_sequence` of the `MUTATION` group or of the layout-changing `ALTER_METADATA` group
/// carrying conversion commands. It remains pending until a `KILL_MUTATION` group names it (non-conversion
/// mutations only) or no active regular part in its target partitions has a lower data version.
struct CatalogPendingMutation
{
    UInt64 version = 0;
    String commands;
    /// The partitions it applies to, sorted: those in the scope of its group that have an active regular part with a lower data
    /// version when the group is applied. A part that joins the catalog later has a higher version, so no other partition can
    /// need the mutation.
    VectorWithMemoryTracking<String> partition_ids;
    bool is_conversion = false;
    UInt64 layout_version = 0;
    /// The wall time of the group that created it, as the issuer's clock had it: for `system.mutations` only.
    UInt64 create_time_sec = 0;
    /// The rows the commands affected in the parts mutated so far, by the number of the command: for `system.mutations` only.
    MapWithMemoryTracking<UInt64, UInt64> affected_rows;

    bool appliesToPartition(const String & partition_id) const;
    bool operator==(const CatalogPendingMutation &) const = default;
};

/// A mutation that is no longer pending (work item `P2.6`), kept for `system.mutations` and for queries waiting for it.
struct CatalogFinishedMutation
{
    CatalogPendingMutation mutation;
    /// The wall time of the group that finished it.
    UInt64 finish_time_sec = 0;
    /// Finished by a `KILL_MUTATION` group, not by the last part reaching its version.
    bool is_killed = false;
    /// The table was truncated since. `system.mutations` does not show it, and a query that waits for it still learns its end.
    bool is_hidden = false;

    bool operator==(const CatalogFinishedMutation &) const = default;
};

/// What the applied state knows about a mutation version.
enum class CatalogMutationStatus : UInt8
{
    Pending,
    Done,
    Killed,
    /// Neither pending nor among the finished mutations that are kept.
    Unknown,
};

/// GC bookkeeping for a part removed from the catalog (`REPLACE_PARTS`, `DROP_RANGE`, `DROP_DETACHED`, or
/// `ATTACH` from detached; protocol specification, sections 3.1, 5.4, 8.6). Carried in snapshots so log
/// truncation never drops removal information before GC collects the part, and excluded from the shared state
/// checksum (protocol section 5.4).
struct CatalogRemovedPart
{
    UUID part_uuid;
    String partition_id;
    UInt64 removal_position = 0;
    bool covered_by_range_drop = false;
    VectorWithMemoryTracking<UUID> blobsets;

    bool operator==(const CatalogRemovedPart &) const = default;
};

/// Record of a log group skipped because a defense-in-depth invariant of protocol section 5.3 failed.
/// Reported through `system.scmt_catalog` (design sections 5.5, 5.13).
struct CatalogSkippedGroup
{
    UInt64 header_sequence = 0;
    UInt64 end_sequence = 0;
    CatalogLogGroupType type = CatalogLogGroupType::CreateTable;
    UUID commit_id;
    String reason;

    bool operator==(const CatalogSkippedGroup &) const = default;
};

/// The versions and fence states at one applied basis position `position` from which a committer builds its
/// Keeper checks (protocol specification, section 3.2, invariant `I-BASIS`). Versions are never read from Keeper.
struct CatalogCommitBasis
{
    UInt64 position = 0;
    UInt64 metadata_version = 0;
    UInt64 layout_version = 0;
    UInt64 mutation_fence_version = 0;
    UInt64 table_fence_version = 0;
    UInt64 last_conversion_layout = 0;
    MapWithMemoryTracking<String, UInt64> range_fences;
    MapWithMemoryTracking<String, UInt64> patch_fences;

    std::optional<UInt64> rangeFenceVersion(const String & partition_id) const;
    std::optional<UInt64> patchFenceVersion(const String & partition_id) const;

    bool operator==(const CatalogCommitBasis &) const = default;
};

/// Full snapshot payload of a table's catalog state at `position` (design section 5.8, protocol section 5.4),
/// including the pending-removal list for GC.
struct CatalogSnapshotData
{
    UInt64 position = 0;
    UInt32 catalog_format = CATALOG_FORMAT_VERSION;
    String metadata;
    UInt64 metadata_version = 0;
    UInt64 layout_version = 0;
    UInt64 mutation_fence_version = 0;
    UInt64 table_fence_version = 0;
    UInt64 last_conversion_layout = 0;
    MapWithMemoryTracking<String, UInt64> range_fences;
    MapWithMemoryTracking<String, UInt64> patch_fences;
    MapWithMemoryTracking<UUID, CatalogPartRecord> active_parts;
    MapWithMemoryTracking<UUID, CatalogPartRecord> detached_parts;
    MapWithMemoryTracking<UInt64, CatalogPendingMutation> pending_mutations;
    MapWithMemoryTracking<UUID, CatalogRemovedPart> pending_removals;
    /// The history of `system.mutations` (work item `P6.1`): without it, a node that starts from a snapshot would not know
    /// the mutations that finished in the truncated part of the log. Not part of the shared state.
    MapWithMemoryTracking<UInt64, CatalogFinishedMutation> finished_mutations;

    bool operator==(const CatalogSnapshotData &) const = default;
};

/// The applied catalog state of one `SharedCatalogMergeTree` table (work item `P1.4`; design sections 5.4, 5.5;
/// protocol specification, sections 3.1, 3.2, 5.1–5.4).
///
/// The shared state is a deterministic function of the catalog log alone (invariant `I-LOG`):
///  - active and detached parts with resolved block ranges, levels, and data versions;
///  - range fences and patch fences per base partition (absent until first bumped, never deleted);
///  - `table_fence`, `layout_version`, `mutation_fence`, `metadata` version, full table metadata, and the last
///    conversion layout version;
///  - pending mutations;
///  - the applied position (the end sequence number of the last applied group).
///
/// Groups are applied atomically as whole groups (`header` at `header_sequence` and `header.part_count` part
/// nodes at `header_sequence + 1 .. header_sequence + header.part_count`). Before mutating the state, all
/// defense-in-depth checks of protocol section 5.3 are verified. On a defense-in-depth violation, the group is
/// skipped identically (advancing the applied position to the group end and recording `CatalogSkippedGroup`) and
/// `LOGICAL_ERROR` is thrown.
class CatalogState
{
public:
    CatalogState() = default;

    static CatalogState fromSnapshot(CatalogSnapshotData snapshot_data);
    CatalogSnapshotData toSnapshotData() const;

    /// Applies one complete log group starting at `header_sequence`.
    /// `part_nodes.size()` must equal `header.part_count`, and `header_sequence` must equal `nextExpectedSequence()`.
    void applyGroup(
        UInt64 header_sequence,
        const CatalogLogHeader & header,
        std::span<const CatalogPartRecord> part_nodes = {});

    bool hasPosition() const { return applied_position.has_value(); }
    std::optional<UInt64> position() const { return applied_position; }
    UInt64 nextExpectedSequence() const { return applied_position ? (*applied_position + 1) : 0; }

    UInt32 catalogFormat() const { return catalog_format; }
    const String & metadata() const { return table_metadata; }
    UInt64 metadataVersion() const { return metadata_version; }
    UInt64 layoutVersion() const { return layout_version; }
    UInt64 mutationFenceVersion() const { return mutation_fence_version; }
    UInt64 tableFenceVersion() const { return table_fence_version; }
    UInt64 lastConversionLayout() const { return last_conversion_layout; }

    const MapWithMemoryTracking<UUID, CatalogPartRecord> & activeParts() const { return active_parts; }
    const MapWithMemoryTracking<UUID, CatalogPartRecord> & detachedParts() const { return detached_parts; }
    /// The active parts that the group `header` at `header_sequence`, applied to this state, removes from the catalog: the
    /// sources of a `REPLACE_PARTS` group, the parts of a `DETACH` or `MOVE` group, or the parts covered by a `DROP_RANGE` group.
    /// Empty for the other types.
    VectorWithMemoryTracking<CatalogPartRecord> activePartsRemovedBy(UInt64 header_sequence, const CatalogLogHeader & header) const;
    const CatalogPartRecord * findActivePart(const UUID & part_uuid) const;
    const CatalogPartRecord * findDetachedPart(const UUID & part_uuid) const;
    bool isPartKnown(const UUID & part_uuid) const { return known_part_uuids.contains(part_uuid); }

    /// Returns `std::nullopt` while the fence is absent (`CHECK_NOT_EXISTS`), or its Keeper data version `>= 1`.
    std::optional<UInt64> rangeFenceVersion(const String & partition_id) const;
    std::optional<UInt64> patchFenceVersion(const String & partition_id) const;
    const MapWithMemoryTracking<String, UInt64> & rangeFences() const { return range_fences; }
    const MapWithMemoryTracking<String, UInt64> & patchFences() const { return patch_fences; }

    const MapWithMemoryTracking<UInt64, CatalogPendingMutation> & pendingMutations() const { return pending_mutations; }
    /// The last `MAX_FINISHED_MUTATIONS` mutations that finished, by version. They come from the log and from the snapshot
    /// the state was loaded from, so they survive a restart. Diagnostic: not part of the shared state (protocol section 5.4).
    const MapWithMemoryTracking<UInt64, CatalogFinishedMutation> & finishedMutations() const { return finished_mutations; }
    CatalogMutationStatus mutationStatus(UInt64 version) const;
    static constexpr size_t MAX_FINISHED_MUTATIONS = 100;

    const MapWithMemoryTracking<UUID, CatalogRemovedPart> & pendingRemovals() const { return pending_removals; }
    void markPartCollected(const UUID & part_uuid);

    UInt64 skippedGroupsCount() const { return skipped_groups_count; }
    const VectorWithMemoryTracking<CatalogSkippedGroup> & skippedGroups() const { return skipped_groups; }

    /// Builds a commit basis snapshot from the current applied state (requires `hasPosition()`).
    CatalogCommitBasis commitBasis() const;

    /// Deterministic 128-bit SipHash of the shared applied state of protocol section 5.4 (excludes GC's
    /// `pending_removals` and the diagnostic `skipped_groups` and `finished_mutations`).
    UInt128 checksum() const;

    /// Compares the shared applied state of protocol section 5.4 for equality across nodes / snapshot reloads.
    bool sharedStateEquals(const CatalogState & other) const;

private:
    std::optional<String> checkDefenseInDepth(
        UInt64 header_sequence,
        const CatalogLogHeader & header,
        std::span<const CatalogPartRecord> part_nodes) const;

    /// The value of `CatalogPendingMutation::partition_ids` for a mutation with this scope that is applied to the current state.
    VectorWithMemoryTracking<String> resolveMutationScope(const CatalogMutationScope & scope, UInt64 basis, UInt64 version) const;
    bool isMutationStillPending(const CatalogPendingMutation & mutation) const;
    void pruneCompletedMutations(UInt64 finish_time_sec);
    /// Moves a mutation that is no longer pending to `finished_mutations`.
    void addFinishedMutation(CatalogPendingMutation mutation, UInt64 finish_time_sec, bool is_killed) noexcept;

    std::optional<UInt64> applied_position;
    UInt32 catalog_format = CATALOG_FORMAT_VERSION;
    String table_metadata;
    UInt64 metadata_version = 0;
    UInt64 layout_version = 0;
    UInt64 mutation_fence_version = 0;
    UInt64 table_fence_version = 0;
    UInt64 last_conversion_layout = 0;

    MapWithMemoryTracking<String, UInt64> range_fences;
    MapWithMemoryTracking<String, UInt64> patch_fences;
    MapWithMemoryTracking<UUID, CatalogPartRecord> active_parts;
    MapWithMemoryTracking<UUID, CatalogPartRecord> detached_parts;
    SetWithMemoryTracking<UUID> known_part_uuids;
    MapWithMemoryTracking<UInt64, CatalogPendingMutation> pending_mutations;
    MapWithMemoryTracking<UUID, CatalogRemovedPart> pending_removals;

    MapWithMemoryTracking<UInt64, CatalogFinishedMutation> finished_mutations;
    UInt64 skipped_groups_count = 0;
    VectorWithMemoryTracking<CatalogSkippedGroup> skipped_groups;
};

}
