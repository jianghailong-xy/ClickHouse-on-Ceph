#pragma once

#include <base/types.h>
#include <base/UUID.h>

#include <Common/VectorWithMemoryTracking.h>

#include <string>
#include <string_view>

namespace DB::SharedCatalog
{

/// The serialization of the catalog log entries (`T/log/entry-<seq>`): group headers and part nodes, and of the
/// part records (`T/parts/<part_uuid>`) of the frozen Keeper layout (protocol specification, sections 4 and 5).
///
/// Every node's data starts with a format version (protocol section 4.3, rule 4). A reader that finds a format
/// version higher than it supports stops working with the table (fail closed), and so does a reader of a lower
/// version it does not implement. The byte encodings are compact: unsigned varints (LEB128) for every integer,
/// length-prefixed strings, and 16-byte UUIDs. A log entry's kind is the byte after the format version.

/// The format version of the entries and records defined here.
constexpr UInt32 CATALOG_FORMAT_VERSION = 1;

/// The kind of a catalog log entry node.
enum class CatalogLogEntryKind : UInt8
{
    Header = 'H',
    PartNode = 'P',
};

/// The operation type of a group header (protocol section 5.1).
enum class CatalogLogGroupType : UInt8
{
    CreateTable = 1,
    AddParts = 2,
    ReplaceParts = 3,
    DropRange = 4,
    Mutation = 5,
    KillMutation = 6,
    AlterMetadata = 7,
    Patch = 8,
    Detach = 9,
    DropDetached = 10,
    Attach = 11,
    /// In the source table of `MOVE PARTITION TO TABLE`; the target table gets an `Attach` group in the same `multi`.
    Move = 12,
};

/// The `kind` of a `REPLACE_PARTS` group (protocol section 5.1).
enum class CatalogReplaceKind : UInt8
{
    Merge = 0,
    Mutate = 1,
    Ttl = 2,
    DropPart = 3,
};

/// The source of an `ATTACH` group (protocol section 5.1).
enum class CatalogAttachSource : UInt8
{
    /// Detached parts of the same table: `uuid_renames` gives the old and new UUID of every part.
    Detached = 1,
    /// Parts of another table through a multi-step operation (`ATTACH PARTITION FROM`, `REPLACE PARTITION FROM`):
    /// `attach_table` and `attach_operation` name the source.
    Operation = 2,
    /// A copy of parts of another table: `attach_table` names the source.
    Copy = 3,
    /// A restore from a backup: `attach_backup` names it.
    Backup = 4,
};

/// A fence version recorded in a group header: a fence bumped by the group, or the new fence version of a
/// partition (protocol section 5.1).
struct CatalogFenceVersion
{
    String partition_id;
    UInt64 version = 0;

    bool operator==(const CatalogFenceVersion &) const = default;
};

/// Which partitions a `MUTATION` group names (protocol sections 5.1 and 5.3).
enum class CatalogMutationScopeKind : UInt8
{
    /// All partitions of the table.
    WholeTable = 0,
    /// The listed partitions: the commands name them (`IN PARTITION`).
    Partitions = 1,
    /// The listed partitions, which the committer derived from the predicates of the commands on the state at the basis of the
    /// group, and every partition that has parts only from after the basis: the committer did not compare those with the predicates.
    PartitionsAtBasis = 2,
};

struct CatalogMutationScope
{
    CatalogMutationScopeKind kind = CatalogMutationScopeKind::WholeTable;
    VectorWithMemoryTracking<String> partition_ids;

    bool operator==(const CatalogMutationScope &) const = default;
};

/// The rows that a command of a mutation affected in one part (`affected_rows` of `system.mutations`).
struct CatalogAffectedRows
{
    UInt64 mutation_version = 0;
    /// The number of the command among the commands of the mutation.
    UInt64 command_index = 0;
    UInt64 rows = 0;

    bool operator==(const CatalogAffectedRows &) const = default;
};

/// The header node of a catalog log group (protocol section 5.1). Which fields are populated depends on `type`;
/// the serialization writes exactly the fields of the type, so the unused ones never cost bytes.
struct CatalogLogHeader
{
    /// Fields of every header.
    CatalogLogGroupType type = CatalogLogGroupType::CreateTable;
    /// `k`: the number of part nodes of the group, created right after the header.
    UInt64 part_count = 0;
    /// The same for every retry of one commit; resolves an unknown outcome (protocol section 3.6).
    UUID commit_id;
    /// The committer: node ID and incarnation.
    String issuer_node;
    UInt64 issuer_incarnation = 0;
    /// The basis position: every version the commit checked comes from the applied state at this position
    /// (protocol section 3.2).
    UInt64 basis = 0;
    /// Wall-clock seconds; informational only, never used by the protocol.
    UInt64 wall_time_sec = 0;

    /// `CreateTable`: the full metadata and the catalog format the table is created with.
    String metadata;
    UInt32 catalog_format = CATALOG_FORMAT_VERSION;

    /// `AddParts`, `ReplaceParts`, `Patch`: the blobset the commit commits.
    UUID committing_blobset;

    /// `ReplaceParts`: kind, source parts, the assignment (empty for a commit that consumes no assignment),
    /// and the result's block range, level and data version live in its part node.
    CatalogReplaceKind replace_kind = CatalogReplaceKind::Merge;
    String assignment;
    VectorWithMemoryTracking<UUID> source_parts;
    /// Of the kind `Mutate` only: the counted rows of the commands. For `system.mutations`; empty if they are not counted.
    VectorWithMemoryTracking<CatalogAffectedRows> affected_rows;

    /// `DropRange`: the affected partitions (empty for a table-wide drop), the new fence versions (one per
    /// partition, or `new_table_fence_version` for a table-wide drop), and for `REPLACE PARTITION` the source
    /// table and operation in `attach_table` / `attach_operation`.
    bool table_wide_drop = false;
    VectorWithMemoryTracking<CatalogFenceVersion> fence_versions;
    UInt64 new_table_fence_version = 0;

    /// `Move`: the target table and the operation, in `attach_table` / `attach_operation`.
    /// `Attach` and `DropRange` of a `REPLACE PARTITION`: the source, and for `Detached` the renames of the
    /// attached parts. For `Detached` the new UUIDs are the part UUIDs of the group's part nodes, in order.
    CatalogAttachSource attach_source = CatalogAttachSource::Detached;
    UUID attach_table;
    String attach_operation;
    String attach_backup;
    VectorWithMemoryTracking<UUID> detached_sources;

    /// `Mutation`: the commands, the partitions they apply to, the metadata version the commit checked, and the new
    /// mutation fence version.
    String mutation_commands;
    CatalogMutationScope mutation_scope;
    UInt64 checked_metadata_version = 0;
    UInt64 new_mutation_fence_version = 0;

    /// `KillMutation`: the version of the mutation that is no longer pending.
    UInt64 killed_mutation_version = 0;

    /// `AlterMetadata`: the full metadata and the new versions; `conversion_commands` is empty when the ALTER
    /// changes no layout.
    String alter_metadata;
    UInt64 new_metadata_version = 0;
    UInt64 new_layout_version = 0;
    UInt64 alter_mutation_fence_version = 0;
    String conversion_commands;

    /// `Patch`: the position `P` the patch was computed at (its parts get version `2P + 1`), and the new patch
    /// fence versions in `fence_versions`.
    UInt64 patch_position = 0;

    /// `Detach`, `DropDetached`, `Move`: the parts the group detaches, drops or moves away. For `Detach` and `Move` the new
    /// patch fence versions are in `fence_versions`.
    VectorWithMemoryTracking<UUID> part_uuids;

    String serialize() const;
    static CatalogLogHeader parse(std::string_view data);

    bool operator==(const CatalogLogHeader &) const = default;
};

/// The kind of a catalog part (design section 9.3).
enum class CatalogPartKind : UInt8
{
    Regular = 0,
    Patch = 1,
};

/// How the part's files are addressed by its manifest (design section 5.3): the plain-object layout of `P1.5`,
/// or the omap layout of `P1R.13`.
enum class CatalogPartStorageType : UInt8
{
    PlainObject = 0,
    RadosOmap = 1,
};

/// The catalog record of a part: a part node of a log group (protocol section 5.2). Carries what the merge
/// scheduler and query planning need without reading the manifest.
struct CatalogPartRecord
{
    UUID part_uuid;
    String partition_id;
    /// The bucket of the partition (design section 7.1): 0 while there is one bucket.
    UInt32 bucket = 0;
    CatalogPartKind kind = CatalogPartKind::Regular;

    /// The block range, level and data version, present only when they do not follow from the node's sequence
    /// number: for the result of a `REPLACE_PARTS` group (the range of its sources, level + 1, the max data
    /// version, or the mutation version for a mutation result) and for patch parts (`[2P + 1, 2P + 1]`, level 0,
    /// data version `2P + 1`). For parts of `ADD_PARTS`, `ATTACH` and `DROP_RANGE` groups the block range is
    /// `[2 · seq(n), 2 · seq(n)]` of the part node, the level is the one that the committing node stored (that of the
    /// source part, or 0 if it is not valid for this table), and the data version is `2 · seq(n)` (protocol sections 3.1 and 5.1).
    bool has_explicit_range = false;
    UInt64 min_block = 0;
    UInt64 max_block = 0;
    UInt32 level = 0;
    UInt64 data_version = 0;

    UInt64 metadata_version = 0;
    /// The layout under which the part's data was written (I-LAYOUT).
    UInt64 layout_version = 0;
    UInt64 rows = 0;
    /// The rows that no lightweight `DELETE` has deleted, if they were counted (`exclude_deleted_rows_for_part_size_in_merge`) and
    /// are fewer than `rows` (work item `P5.7`).
    std::optional<UInt64> existing_rows;
    UInt64 bytes = 0;
    /// Part-level TTL min/max (`ttl_info` of a part); absent when the part has none.
    bool has_ttl = false;
    UInt32 ttl_min_sec = 0;
    UInt32 ttl_max_sec = 0;
    /// The full TTL infos of the part: the text of its `ttl.txt` (`MergeTreeDataPartTTLInfos::write`), empty when the
    /// part has nothing to store there. With it the scheduler runs every TTL selector (rows, `WHERE`, `GROUP BY`,
    /// columns, recompression) over the applied state without reading manifests (work item `P5.2`).
    String ttl_infos;
    /// The description of the part's default codec, formatted in one line as the recompression selector compares it
    /// (`getFullCodecDescription`), when the table has a `RECOMPRESS` TTL and the codec is known exactly; empty
    /// otherwise, which the selector treats as unknown (work item `P5.2`).
    String default_codec;
    VectorWithMemoryTracking<String> projections;
    CatalogPartStorageType storage_type = CatalogPartStorageType::PlainObject;
    UInt64 creation_time_sec = 0;
    /// The manifest key is `manifests/<manifest_blobset>/<manifestPartUUID()>` (design section 5.3); only the blobset is
    /// stored, the key is derived from it and the part UUID.
    UUID manifest_blobset;
    /// The part UUID the manifest was written with, if it is not that of the part: a part attached from detached has a
    /// new UUID (`I-PART`) but keeps its manifest (protocol section 7.6). Nil otherwise.
    UUID manifest_part_uuid{};
    UInt64 manifest_checksum = 0;
    /// Every blobset the part reads from, including the one that holds its manifest; the same list as in
    /// `T/parts/<part_uuid>` (protocol section 3.4, `ADD-PART`).
    VectorWithMemoryTracking<UUID> blobsets;

    String serialize() const;
    static CatalogPartRecord parse(std::string_view data);

    /// The part UUID in the manifest key and in the `uuid.txt` of the part.
    const UUID & manifestPartUUID() const { return manifest_part_uuid == UUID{} ? part_uuid : manifest_part_uuid; }

    /// The derived block range, level and data version of a part node at sequence number `seq` of a group that
    /// adds parts without an explicit range (protocol sections 3.1 and 5.1).
    void deriveFromSequence(UInt64 sequence, UInt32 source_level = 0);

    bool operator==(const CatalogPartRecord &) const = default;
};

/// The record of `T/parts/<part_uuid>` (protocol section 4.2): the Keeper data version is the state (0 `active`,
/// 1 `detached`); the data holds the blobsets. The state is repeated in the data because a `set` writes the full
/// record, and a reader must not depend on the version alone.
struct CatalogPartStateRecord
{
    bool detached = false;
    VectorWithMemoryTracking<UUID> blobsets;

    String serialize() const;
    static CatalogPartStateRecord parse(std::string_view data);

    bool operator==(const CatalogPartStateRecord &) const = default;
};

/// Reads the format version and the kind of a log entry, without parsing it. Throws `UNKNOWN_FORMAT_VERSION` for
/// an unsupported format version (fail closed) and `CORRUPTED_DATA` for data too short or an unknown kind.
CatalogLogEntryKind catalogLogEntryKind(std::string_view data);

}
