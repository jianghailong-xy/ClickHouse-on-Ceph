#include <Storages/MergeTree/SharedCatalog/CatalogState.h>

#include <Common/Exception.h>
#include <Common/SipHash.h>
#include <Core/UUID.h>
#include <IO/WriteHelpers.h>
#include <Storages/MergeTree/PatchParts/PatchPartsUtils.h>

#include <fmt/format.h>

#include <limits>

namespace DB
{
namespace ErrorCodes
{
    extern const int CORRUPTED_DATA;
    extern const int LOGICAL_ERROR;
    extern const int UNKNOWN_FORMAT_VERSION;
}
}

namespace DB::SharedCatalog
{

String basePartitionIdOf(const CatalogPartRecord & part)
{
    if (isPatchPartitionId(part.partition_id))
        return getOriginalPartitionIdOfPatch(part.partition_id);
    return part.partition_id;
}

namespace
{

constexpr UInt8 FORMAT_VERSION_U8 = static_cast<UInt8>(CATALOG_FORMAT_VERSION);

void putVarUint(String & out, UInt64 value)
{
    while (value >= 0x80)
    {
        out.push_back(static_cast<char>((value & 0x7F) | 0x80));
        value >>= 7;
    }
    out.push_back(static_cast<char>(value));
}

void putString(String & out, std::string_view value)
{
    putVarUint(out, value.size());
    out.append(value);
}

void putU64LE(String & out, UInt64 value)
{
    for (int i = 0; i < 8; ++i)
        out.push_back(static_cast<char>((value >> (8 * i)) & 0xFF));
}

class WireReader
{
public:
    explicit WireReader(std::string_view data_) : data(data_)
    {
    }

    UInt8 u8()
    {
        return static_cast<UInt8>(take(1)[0]);
    }

    UInt64 varUint()
    {
        UInt64 value = 0;
        unsigned shift = 0;
        for (;;)
        {
            UInt8 byte = u8();
            if (shift >= 64 || (byte & 0x7F) > (shift < 63 ? std::numeric_limits<UInt64>::max() >> shift : 1))
                throw Exception(ErrorCodes::CORRUPTED_DATA, "Catalog record: varint overflows UInt64");
            value |= static_cast<UInt64>(byte & 0x7F) << shift;
            if (!(byte & 0x80))
                return value;
            shift += 7;
        }
    }

    UInt64 u64LE()
    {
        UInt64 value = 0;
        std::string_view bytes = take(8);
        for (int i = 0; i < 8; ++i)
            value |= static_cast<UInt64>(static_cast<unsigned char>(bytes[i])) << (8 * i);
        return value;
    }

    String string()
    {
        UInt64 length = varUint();
        return String(take(length));
    }

    std::string_view take(UInt64 length)
    {
        if (length > data.size() - position)
            throw Exception(
                ErrorCodes::CORRUPTED_DATA,
                "Catalog record is truncated or corrupted: need {} bytes at offset {}, have {}",
                length, position, data.size() - position);
        std::string_view slice = data.substr(position, length);
        position += length;
        return slice;
    }

    bool end() const
    {
        return position == data.size();
    }

private:
    std::string_view data;
    size_t position = 0;
};

void checkFormatVersion(UInt8 version, const char * what)
{
    if (version != FORMAT_VERSION_U8)
        throw Exception(
            ErrorCodes::UNKNOWN_FORMAT_VERSION,
            "Catalog {} has format version {}, this server supports {} (the table cannot be loaded, fail closed)",
            what, static_cast<Int32>(version), static_cast<Int32>(FORMAT_VERSION_U8));
}

std::optional<UInt64> lookupFence(const MapWithMemoryTracking<String, UInt64> & fences, const String & partition_id)
{
    auto it = fences.find(partition_id);
    if (it == fences.end())
        return std::nullopt;
    return it->second;
}

UInt64 expectedBumpedFenceVersion(const MapWithMemoryTracking<String, UInt64> & fences, const String & partition_id)
{
    auto current = lookupFence(fences, partition_id);
    return current ? (*current + 1) : 1;
}

void hashString(SipHash & hash, std::string_view value)
{
    const UInt64 size = value.size();
    hash.update(size);
    hash.update(value.data(), value.size());
}

void hashUUID(SipHash & hash, const UUID & value)
{
    hash.update(UUIDHelpers::getHighBytes(value));
    hash.update(UUIDHelpers::getLowBytes(value));
}

void hashPartRecord(SipHash & hash, const CatalogPartRecord & part)
{
    hashUUID(hash, part.part_uuid);
    hashString(hash, part.partition_id);
    /// The reserved number of the record (protocol section 5.2). It was hashed as the bucket, so the digests stay the same.
    hash.update(UInt32(0));
    hash.update(static_cast<UInt8>(part.kind));
    hash.update(static_cast<UInt8>(part.has_explicit_range ? 1 : 0));
    hash.update(part.min_block);
    hash.update(part.max_block);
    hash.update(part.level);
    hash.update(part.data_version);
    hash.update(part.metadata_version);
    hash.update(part.layout_version);
    hash.update(part.rows);
    hash.update(part.bytes);
    hash.update(static_cast<UInt8>(part.has_ttl ? 1 : 0));
    if (part.has_ttl)
    {
        hash.update(part.ttl_min_sec);
        hash.update(part.ttl_max_sec);
    }
    /// Hashed only when present, so the digest of a record without them is the same as before work item `P5.2`.
    if (!part.ttl_infos.empty() || !part.default_codec.empty())
    {
        hashString(hash, part.ttl_infos);
        hashString(hash, part.default_codec);
    }
    /// Hashed only when present, as above.
    if (part.existing_rows)
        hash.update(*part.existing_rows);
    hash.update(static_cast<UInt64>(part.projections.size()));
    for (const auto & projection : part.projections)
        hashString(hash, projection);
    hash.update(static_cast<UInt8>(part.storage_type));
    hash.update(part.creation_time_sec);
    hashUUID(hash, part.manifest_blobset);
    /// Hashed only when present, as above: only parts attached from detached have it (work item `P5.3`).
    if (part.manifest_part_uuid != UUID{})
        hashUUID(hash, part.manifest_part_uuid);
    hash.update(part.manifest_checksum);
    hash.update(static_cast<UInt64>(part.blobsets.size()));
    for (const auto & blobset : part.blobsets)
        hashUUID(hash, blobset);
}

}

String CatalogSnapshotPointer::serialize() const
{
    String out;
    out.push_back(static_cast<char>(FORMAT_VERSION_U8));
    putVarUint(out, position);
    putString(out, root);
    out.push_back(static_cast<char>(checksum.has_value() ? 1 : 0));
    if (checksum.has_value())
    {
        putU64LE(out, checksum->items[UInt128::_impl::little(0)]);
        putU64LE(out, checksum->items[UInt128::_impl::little(1)]);
    }
    putVarUint(out, truncated_below);
    return out;
}

CatalogSnapshotPointer CatalogSnapshotPointer::parse(std::string_view data)
{
    WireReader reader(data);
    checkFormatVersion(reader.u8(), "snapshot pointer");

    CatalogSnapshotPointer result;
    result.position = reader.varUint();
    result.root = reader.string();
    const UInt8 has_checksum = reader.u8();
    if (has_checksum > 1)
        throw Exception(ErrorCodes::CORRUPTED_DATA, "Catalog snapshot pointer: invalid checksum presence byte {}", static_cast<Int32>(has_checksum));
    if (has_checksum == 1)
    {
        UInt128 sum;
        sum.items[UInt128::_impl::little(0)] = reader.u64LE();
        sum.items[UInt128::_impl::little(1)] = reader.u64LE();
        result.checksum = sum;
    }
    result.truncated_below = reader.varUint();
    if (!reader.end())
        throw Exception(ErrorCodes::CORRUPTED_DATA, "Catalog snapshot pointer: trailing bytes");
    return result;
}

String CatalogDroppedRecord::serialize() const
{
    String out;
    out.push_back(static_cast<char>(FORMAT_VERSION_U8));
    out.push_back(static_cast<char>(state));
    putString(out, entry);
    return out;
}

CatalogDroppedRecord CatalogDroppedRecord::parse(std::string_view data)
{
    WireReader reader(data);
    checkFormatVersion(reader.u8(), "dropped record");

    const UInt8 raw_state = reader.u8();
    if (raw_state > static_cast<UInt8>(CatalogTableDropState::Purging))
        throw Exception(ErrorCodes::CORRUPTED_DATA, "Catalog dropped record: unknown drop state {}", static_cast<Int32>(raw_state));

    CatalogDroppedRecord result;
    result.state = static_cast<CatalogTableDropState>(raw_state);
    result.entry = reader.string();
    if (!reader.end())
        throw Exception(ErrorCodes::CORRUPTED_DATA, "Catalog dropped record: trailing bytes");
    return result;
}

std::optional<UInt64> CatalogCommitBasis::rangeFenceVersion(const String & partition_id) const
{
    return lookupFence(range_fences, partition_id);
}

std::optional<UInt64> CatalogCommitBasis::patchFenceVersion(const String & partition_id) const
{
    return lookupFence(patch_fences, partition_id);
}

namespace
{

/// The base partitions a `DROP_RANGE` group names; unused for a table-wide drop.
SetWithMemoryTracking<String> partitionsOfRangeDrop(const CatalogLogHeader & header)
{
    SetWithMemoryTracking<String> result;
    if (!header.table_wide_drop)
    {
        for (const auto & fence : header.fence_versions)
            result.insert(fence.partition_id);
    }
    return result;
}

bool isCoveredByRangeDrop(
    UInt64 header_sequence, const CatalogLogHeader & header, const SetWithMemoryTracking<String> & dropped_partitions, const CatalogPartRecord & part)
{
    return (header.table_wide_drop || dropped_partitions.contains(basePartitionIdOf(part))) && part.max_block < 2 * header_sequence;
}

}

CatalogState CatalogState::fromSnapshot(CatalogSnapshotData snapshot_data)
{
    if (snapshot_data.catalog_format != CATALOG_FORMAT_VERSION)
        throw Exception(
            ErrorCodes::UNKNOWN_FORMAT_VERSION,
            "Catalog snapshot has catalog_format {}, this server supports {} (the table cannot be loaded, fail closed)",
            snapshot_data.catalog_format, CATALOG_FORMAT_VERSION);

    CatalogState state;
    state.applied_position = snapshot_data.position;
    state.catalog_format = snapshot_data.catalog_format;
    state.table_metadata = std::move(snapshot_data.metadata);
    state.metadata_version = snapshot_data.metadata_version;
    state.layout_version = snapshot_data.layout_version;
    state.mutation_fence_version = snapshot_data.mutation_fence_version;
    state.table_fence_version = snapshot_data.table_fence_version;
    state.last_conversion_layout = snapshot_data.last_conversion_layout;
    state.range_fences = std::move(snapshot_data.range_fences);
    state.patch_fences = std::move(snapshot_data.patch_fences);
    state.active_parts = std::move(snapshot_data.active_parts);
    state.detached_parts = std::move(snapshot_data.detached_parts);
    state.pending_mutations = std::move(snapshot_data.pending_mutations);
    state.pending_removals = std::move(snapshot_data.pending_removals);
    state.finished_mutations = std::move(snapshot_data.finished_mutations);

    for (const auto & [uuid, _] : state.active_parts)
        state.known_part_uuids.insert(uuid);
    for (const auto & [uuid, _] : state.detached_parts)
        state.known_part_uuids.insert(uuid);
    for (const auto & [uuid, _] : state.pending_removals)
        state.known_part_uuids.insert(uuid);

    std::erase_if(state.pending_mutations, [&](const auto & entry) { return !state.isMutationStillPending(entry.second); });
    return state;
}

CatalogSnapshotData CatalogState::toSnapshotData() const
{
    if (!applied_position.has_value())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot build a catalog snapshot before applying CREATE_TABLE");

    CatalogSnapshotData data;
    data.position = *applied_position;
    data.catalog_format = catalog_format;
    data.metadata = table_metadata;
    data.metadata_version = metadata_version;
    data.layout_version = layout_version;
    data.mutation_fence_version = mutation_fence_version;
    data.table_fence_version = table_fence_version;
    data.last_conversion_layout = last_conversion_layout;
    data.range_fences = range_fences;
    data.patch_fences = patch_fences;
    data.active_parts = active_parts;
    data.detached_parts = detached_parts;
    data.pending_mutations = pending_mutations;
    data.pending_removals = pending_removals;
    data.finished_mutations = finished_mutations;
    return data;
}

VectorWithMemoryTracking<CatalogPartRecord> CatalogState::activePartsRemovedBy(UInt64 header_sequence, const CatalogLogHeader & header) const
{
    VectorWithMemoryTracking<CatalogPartRecord> result;
    if (header.type == CatalogLogGroupType::ReplaceParts || header.type == CatalogLogGroupType::Detach || header.type == CatalogLogGroupType::Move)
    {
        for (const auto & part_uuid : header.type == CatalogLogGroupType::ReplaceParts ? header.source_parts : header.part_uuids)
        {
            if (const auto * part = findActivePart(part_uuid))
                result.push_back(*part);
        }
    }
    else if (header.type == CatalogLogGroupType::DropRange)
    {
        const auto dropped_partitions = partitionsOfRangeDrop(header);
        for (const auto & [_, part] : active_parts)
        {
            if (isCoveredByRangeDrop(header_sequence, header, dropped_partitions, part))
                result.push_back(part);
        }
    }
    return result;
}

const CatalogPartRecord * CatalogState::findActivePart(const UUID & part_uuid) const
{
    auto it = active_parts.find(part_uuid);
    if (it == active_parts.end())
        return nullptr;
    return &it->second;
}

const CatalogPartRecord * CatalogState::findDetachedPart(const UUID & part_uuid) const
{
    auto it = detached_parts.find(part_uuid);
    if (it == detached_parts.end())
        return nullptr;
    return &it->second;
}

std::optional<UInt64> CatalogState::rangeFenceVersion(const String & partition_id) const
{
    return lookupFence(range_fences, partition_id);
}

std::optional<UInt64> CatalogState::patchFenceVersion(const String & partition_id) const
{
    return lookupFence(patch_fences, partition_id);
}

void CatalogState::markPartCollected(const UUID & part_uuid)
{
    pending_removals.erase(part_uuid);
}

bool CatalogPendingMutation::appliesToPartition(const String & partition_id) const
{
    return std::ranges::binary_search(partition_ids, partition_id);
}

CatalogCommitBasis CatalogState::commitBasis() const
{
    if (!applied_position.has_value())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot take a commit basis before applying CREATE_TABLE");

    CatalogCommitBasis basis;
    basis.position = *applied_position;
    basis.metadata_version = metadata_version;
    basis.layout_version = layout_version;
    basis.mutation_fence_version = mutation_fence_version;
    basis.table_fence_version = table_fence_version;
    basis.last_conversion_layout = last_conversion_layout;
    basis.range_fences = range_fences;
    basis.patch_fences = patch_fences;
    return basis;
}

bool CatalogState::isMutationStillPending(const CatalogPendingMutation & mutation) const
{
    for (const auto & [_, part] : active_parts)
    {
        if (part.kind != CatalogPartKind::Regular)
            continue;
        if (part.data_version < mutation.version && mutation.appliesToPartition(part.partition_id))
            return true;
    }
    return false;
}

VectorWithMemoryTracking<String> CatalogState::resolveMutationScope(const CatalogMutationScope & scope, UInt64 basis, UInt64 version) const
{
    struct PartitionInfo
    {
        bool has_older_part = false;
        bool has_part_of_basis = false;
    };
    MapWithMemoryTracking<String, PartitionInfo> partitions;
    for (const auto & [_, part] : active_parts)
    {
        if (part.kind != CatalogPartKind::Regular)
            continue;
        auto & info = partitions[part.partition_id];
        info.has_older_part |= part.data_version < version;
        info.has_part_of_basis |= part.min_block <= 2 * basis;
    }

    const auto is_in_scope = [&](const String & partition_id, const PartitionInfo & info)
    {
        if (scope.kind == CatalogMutationScopeKind::WholeTable)
            return true;
        if (std::ranges::contains(scope.partition_ids, partition_id))
            return true;
        /// The committer listed the partitions by their values, so new parts in a partition that it saw change nothing. A partition
        /// without a part of the basis may be one that it did not see.
        return scope.kind == CatalogMutationScopeKind::PartitionsAtBasis && !info.has_part_of_basis;
    };

    VectorWithMemoryTracking<String> result;
    for (const auto & [partition_id, info] : partitions)
    {
        if (info.has_older_part && is_in_scope(partition_id, info))
            result.push_back(partition_id);
    }
    return result;
}

void CatalogState::pruneCompletedMutations(UInt64 finish_time_sec)
{
    for (auto it = pending_mutations.begin(); it != pending_mutations.end();)
    {
        if (isMutationStillPending(it->second))
        {
            ++it;
            continue;
        }
        auto node = pending_mutations.extract(it++);
        addFinishedMutation(std::move(node.mapped()), finish_time_sec, /*is_killed=*/ false);
    }
}

void CatalogState::addFinishedMutation(CatalogPendingMutation mutation, UInt64 finish_time_sec, bool is_killed) noexcept
{
    /// Called while a group is being applied, after the point where it may fail: losing an entry of the diagnostic history
    /// is better than a half-applied group.
    try
    {
        const UInt64 version = mutation.version;
        finished_mutations.insert_or_assign(
            version,
            CatalogFinishedMutation{.mutation = std::move(mutation), .finish_time_sec = finish_time_sec, .is_killed = is_killed});
        while (finished_mutations.size() > MAX_FINISHED_MUTATIONS)
            finished_mutations.erase(finished_mutations.begin());
    }
    catch (...)
    {
        tryLogCurrentException("SharedCatalogState", "Cannot remember a finished mutation");
    }
}

CatalogMutationStatus CatalogState::mutationStatus(UInt64 version) const
{
    if (pending_mutations.contains(version))
        return CatalogMutationStatus::Pending;
    if (auto it = finished_mutations.find(version); it != finished_mutations.end())
        return it->second.is_killed ? CatalogMutationStatus::Killed : CatalogMutationStatus::Done;
    return CatalogMutationStatus::Unknown;
}

std::optional<String> CatalogState::checkDefenseInDepth(
    UInt64 header_sequence,
    const CatalogLogHeader & header,
    std::span<const CatalogPartRecord> part_nodes) const
{
    SetWithMemoryTracking<UUID> seen_new_uuids;
    for (const auto & part : part_nodes)
    {
        if (part.part_uuid == UUIDHelpers::Nil)
            return String("added part has nil UUID");
        if (known_part_uuids.contains(part.part_uuid))
            return fmt::format("added part UUID {} is already known", toString(part.part_uuid));
        if (!seen_new_uuids.insert(part.part_uuid).second)
            return fmt::format("duplicate part UUID {} within the same group", toString(part.part_uuid));
    }

    auto require_regular_new_parts = [&]() -> std::optional<String>
    {
        for (const auto & part : part_nodes)
        {
            if (part.kind != CatalogPartKind::Regular)
                return fmt::format("part {} added as non-regular kind in group", toString(part.part_uuid));
        }
        return std::nullopt;
    };

    switch (header.type)
    {
        case CatalogLogGroupType::CreateTable:
            return String("CREATE_TABLE appeared after sequence 0");

        case CatalogLogGroupType::AddParts:
            if (header.part_count == 0)
                return String("ADD_PARTS group has zero part nodes");
            return require_regular_new_parts();

        case CatalogLogGroupType::ReplaceParts:
        {
            if (header.source_parts.empty())
                return String("REPLACE_PARTS group has no source parts");
            if (header.part_count > 1)
                return fmt::format("REPLACE_PARTS group has {} part nodes, at most 1 allowed", header.part_count);
            if (header.replace_kind == CatalogReplaceKind::DropPart && header.part_count != 0)
                return String("REPLACE_PARTS of kind drop_part must have 0 part nodes");
            if ((header.replace_kind == CatalogReplaceKind::Merge || header.replace_kind == CatalogReplaceKind::Mutate)
                && header.part_count != 1)
                return String("REPLACE_PARTS of kind merge or mutate must have 1 part node");

            SetWithMemoryTracking<UUID> seen_sources;
            for (const auto & src_uuid : header.source_parts)
            {
                if (!seen_sources.insert(src_uuid).second)
                    return fmt::format("REPLACE_PARTS lists source part {} more than once", toString(src_uuid));
                if (!active_parts.contains(src_uuid))
                    return fmt::format("REPLACE_PARTS source part {} is not active", toString(src_uuid));
            }

            if (header.part_count == 1 && !part_nodes[0].has_explicit_range)
                return fmt::format("REPLACE_PARTS result part {} lacks an explicit block range", toString(part_nodes[0].part_uuid));

            if (header.replace_kind == CatalogReplaceKind::Mutate)
            {
                /// A mutation result stands in the place of its only source: the same partition, blocks and level, and a
                /// higher data version (protocol section 7.2).
                if (header.source_parts.size() != 1)
                    return fmt::format("REPLACE_PARTS of kind mutate has {} source parts, expected 1", header.source_parts.size());
                const auto & source = active_parts.at(header.source_parts.front());
                const auto & result = part_nodes[0];
                if (result.partition_id != source.partition_id || result.kind != source.kind
                    || result.min_block != source.min_block || result.max_block != source.max_block || result.level != source.level)
                    return fmt::format(
                        "mutation result {} does not have the partition, block range and level of its source {}",
                        toString(result.part_uuid), toString(source.part_uuid));
                if (result.data_version <= source.data_version)
                    return fmt::format(
                        "mutation result {} has data version {}, not above {} of its source {}",
                        toString(result.part_uuid), result.data_version, source.data_version, toString(source.part_uuid));
            }
            return std::nullopt;
        }

        case CatalogLogGroupType::DropRange:
        {
            if (header.table_wide_drop)
            {
                if (!header.fence_versions.empty())
                    return String("table-wide DROP_RANGE must not carry partition fence versions");
                if (header.new_table_fence_version != table_fence_version + 1)
                    return fmt::format(
                        "table-wide DROP_RANGE recorded table_fence version {}, expected {}",
                        header.new_table_fence_version, table_fence_version + 1);
            }
            else
            {
                if (header.fence_versions.empty())
                    return String("partition DROP_RANGE carries no fence versions");
                SetWithMemoryTracking<String> seen_partitions;
                for (const auto & fv : header.fence_versions)
                {
                    if (isPatchPartitionId(fv.partition_id))
                        return fmt::format("DROP_RANGE fence names patch partition `{}` instead of its base partition", fv.partition_id);
                    if (!seen_partitions.insert(fv.partition_id).second)
                        return fmt::format("DROP_RANGE lists partition `{}` more than once", fv.partition_id);
                    const UInt64 expected = expectedBumpedFenceVersion(range_fences, fv.partition_id);
                    if (fv.version != expected)
                        return fmt::format(
                            "DROP_RANGE fence version for partition `{}` is {}, expected {}",
                            fv.partition_id, fv.version, expected);
                }
            }
            return require_regular_new_parts();
        }

        case CatalogLogGroupType::Mutation:
        {
            if (header.part_count != 0)
                return String("MUTATION group must have 0 part nodes");
            if (header.checked_metadata_version != metadata_version)
                return fmt::format(
                    "MUTATION checked metadata version {}, applied state has {}",
                    header.checked_metadata_version, metadata_version);
            if (header.new_mutation_fence_version != mutation_fence_version + 1)
                return fmt::format(
                    "MUTATION recorded mutation_fence version {}, expected {}",
                    header.new_mutation_fence_version, mutation_fence_version + 1);
            return std::nullopt;
        }

        case CatalogLogGroupType::KillMutation:
        {
            if (header.part_count != 0)
                return String("KILL_MUTATION group must have 0 part nodes");
            auto it = pending_mutations.find(header.killed_mutation_version);
            if (it != pending_mutations.end() && it->second.is_conversion)
                return fmt::format(
                    "KILL_MUTATION targets conversion mutation {} of a layout-changing ALTER",
                    header.killed_mutation_version);
            return std::nullopt;
        }

        case CatalogLogGroupType::AlterMetadata:
        {
            if (header.part_count != 0)
                return String("ALTER_METADATA group must have 0 part nodes");
            if (header.new_metadata_version != metadata_version + 1)
                return fmt::format(
                    "ALTER_METADATA recorded metadata version {}, expected {}",
                    header.new_metadata_version, metadata_version + 1);

            const bool metadata_only
                = header.new_layout_version == layout_version
                && header.alter_mutation_fence_version == mutation_fence_version
                && header.conversion_commands.empty();
            const bool layout_changing
                = header.new_layout_version == layout_version + 1
                && header.alter_mutation_fence_version == mutation_fence_version + 1;
            if (!metadata_only && !layout_changing)
                return fmt::format(
                    "ALTER_METADATA versions (layout {}, mutation_fence {}, has_conversion {}) do not match applied state (layout {}, mutation_fence {})",
                    header.new_layout_version,
                    header.alter_mutation_fence_version,
                    !header.conversion_commands.empty(),
                    layout_version,
                    mutation_fence_version);
            return std::nullopt;
        }

        case CatalogLogGroupType::Patch:
        {
            if (header.part_count == 0)
                return String("PATCH group has zero part nodes");
            if (header.patch_position >= header_sequence)
                return fmt::format(
                    "PATCH position P = {} must be strictly below header sequence s = {}",
                    header.patch_position, header_sequence);
            if (header.fence_versions.empty())
                return String("PATCH group carries no patch fence versions");

            SetWithMemoryTracking<String> seen_partitions;
            for (const auto & fv : header.fence_versions)
            {
                if (isPatchPartitionId(fv.partition_id))
                    return fmt::format("PATCH fence names patch partition `{}` instead of its base partition", fv.partition_id);
                if (!seen_partitions.insert(fv.partition_id).second)
                    return fmt::format("PATCH lists partition `{}` more than once", fv.partition_id);
                const UInt64 expected = expectedBumpedFenceVersion(patch_fences, fv.partition_id);
                if (fv.version != expected)
                    return fmt::format(
                        "PATCH fence version for partition `{}` is {}, expected {}",
                        fv.partition_id, fv.version, expected);
            }

            const UInt64 expected_patch_version = 2 * header.patch_position + 1;
            for (const auto & part : part_nodes)
            {
                if (part.kind != CatalogPartKind::Patch)
                    return fmt::format("PATCH part {} does not have Patch kind", toString(part.part_uuid));
                if (!seen_partitions.contains(basePartitionIdOf(part)))
                    return fmt::format("PATCH part {} belongs to base partition `{}` without a patch fence bump", toString(part.part_uuid), basePartitionIdOf(part));
                if (part.has_explicit_range
                    && (part.min_block != expected_patch_version
                        || part.max_block != expected_patch_version
                        || part.data_version != expected_patch_version))
                    return fmt::format(
                        "PATCH part {} block range [{}, {}] v{} does not equal 2P + 1 = {}",
                        toString(part.part_uuid), part.min_block, part.max_block, part.data_version, expected_patch_version);
            }
            return std::nullopt;
        }

        case CatalogLogGroupType::Detach:
        case CatalogLogGroupType::Move:
        {
            const std::string_view name = header.type == CatalogLogGroupType::Move ? "MOVE" : "DETACH";
            if (header.type == CatalogLogGroupType::Move && (header.attach_table == UUIDHelpers::Nil || header.attach_operation.empty()))
                return String("MOVE group names no target table or no operation");
            if (header.part_count != 0)
                return fmt::format("{} group must have 0 part nodes", name);
            if (header.part_uuids.empty())
                return fmt::format("{} group lists no parts", name);

            SetWithMemoryTracking<UUID> seen_parts;
            SetWithMemoryTracking<String> touched_partitions;
            for (const auto & part_uuid : header.part_uuids)
            {
                if (!seen_parts.insert(part_uuid).second)
                    return fmt::format("{} lists part {} more than once", name, toString(part_uuid));
                auto it = active_parts.find(part_uuid);
                if (it == active_parts.end())
                    return fmt::format("{} source part {} is not active", name, toString(part_uuid));
                if (it->second.kind != CatalogPartKind::Regular)
                    return fmt::format("{} group takes patch part {}", name, toString(part_uuid));
                touched_partitions.insert(it->second.partition_id);
            }

            SetWithMemoryTracking<String> seen_fences;
            for (const auto & fv : header.fence_versions)
            {
                if (!seen_fences.insert(fv.partition_id).second)
                    return fmt::format("{} lists patch fence for partition `{}` more than once", name, fv.partition_id);
                const UInt64 expected = expectedBumpedFenceVersion(patch_fences, fv.partition_id);
                if (fv.version != expected)
                    return fmt::format(
                        "{} patch fence version for partition `{}` is {}, expected {}",
                        name, fv.partition_id, fv.version, expected);
            }
            if (seen_fences != touched_partitions)
                return fmt::format("{} patch fence partitions do not match the partitions of its parts", name);
            return std::nullopt;
        }

        case CatalogLogGroupType::DropDetached:
        {
            if (header.part_count != 0)
                return String("DROP_DETACHED group must have 0 part nodes");
            if (header.part_uuids.empty())
                return String("DROP_DETACHED group lists no parts");

            SetWithMemoryTracking<UUID> seen_parts;
            for (const auto & part_uuid : header.part_uuids)
            {
                if (!seen_parts.insert(part_uuid).second)
                    return fmt::format("DROP_DETACHED lists part {} more than once", toString(part_uuid));
                if (!detached_parts.contains(part_uuid))
                    return fmt::format("DROP_DETACHED source part {} is not detached", toString(part_uuid));
            }
            return std::nullopt;
        }

        case CatalogLogGroupType::Attach:
        {
            if (header.part_count == 0)
                return String("ATTACH group has zero part nodes");
            if (auto err = require_regular_new_parts())
                return err;

            if (header.attach_source == CatalogAttachSource::Detached)
            {
                if (header.detached_sources.size() != header.part_count)
                    return fmt::format(
                        "ATTACH from detached lists {} source UUIDs for {} part nodes",
                        header.detached_sources.size(), header.part_count);
                SetWithMemoryTracking<UUID> seen_sources;
                for (const auto & src_uuid : header.detached_sources)
                {
                    if (!seen_sources.insert(src_uuid).second)
                        return fmt::format("ATTACH from detached lists source part {} more than once", toString(src_uuid));
                    auto it = detached_parts.find(src_uuid);
                    if (it == detached_parts.end())
                        return fmt::format("ATTACH source part {} is not detached", toString(src_uuid));
                    if (it->second.layout_version < last_conversion_layout)
                        return fmt::format(
                            "ATTACH source part {} has layout_version {} below last_conversion_layout {}",
                            toString(src_uuid), it->second.layout_version, last_conversion_layout);
                }
            }
            return std::nullopt;
        }
    }
    UNREACHABLE();
}

void CatalogState::applyGroup(
    UInt64 header_sequence,
    const CatalogLogHeader & header,
    std::span<const CatalogPartRecord> part_nodes)
{
    if (part_nodes.size() != header.part_count)
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Catalog group at sequence {} declared {} part nodes, caller provided {}",
            header_sequence, header.part_count, part_nodes.size());

    const UInt64 expected_sequence = nextExpectedSequence();
    if (header_sequence != expected_sequence)
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Catalog group at sequence {} applied out of order (expected sequence {})",
            header_sequence, expected_sequence);

    if (!applied_position.has_value())
    {
        if (header.type != CatalogLogGroupType::CreateTable)
            throw Exception(
                ErrorCodes::CORRUPTED_DATA,
                "Catalog log must start with CREATE_TABLE at sequence 0, found group type {}",
                static_cast<Int32>(header.type));
        if (header.catalog_format != CATALOG_FORMAT_VERSION)
            throw Exception(
                ErrorCodes::UNKNOWN_FORMAT_VERSION,
                "Catalog table has catalog_format {}, this server supports {} (the table cannot be loaded, fail closed)",
                header.catalog_format, CATALOG_FORMAT_VERSION);
        if (header.part_count != 0)
            throw Exception(
                ErrorCodes::CORRUPTED_DATA,
                "CREATE_TABLE group at sequence 0 must have 0 part nodes, found {}",
                header.part_count);

        String staged_metadata = header.metadata;
        applied_position = 0;
        catalog_format = header.catalog_format;
        table_metadata = std::move(staged_metadata);
        metadata_version = 0;
        layout_version = 0;
        mutation_fence_version = 0;
        table_fence_version = 0;
        last_conversion_layout = 0;
        range_fences.clear();
        patch_fences.clear();
        active_parts.clear();
        detached_parts.clear();
        known_part_uuids.clear();
        pending_mutations.clear();
        finished_mutations.clear();
        pending_removals.clear();
        return;
    }

    const UInt64 end_sequence = header_sequence + header.part_count;
    if (auto violation = checkDefenseInDepth(header_sequence, header, part_nodes))
    {
        CatalogSkippedGroup skipped{
            .header_sequence = header_sequence,
            .end_sequence = end_sequence,
            .type = header.type,
            .commit_id = header.commit_id,
            .reason = *violation,
        };
        skipped_groups.push_back(std::move(skipped));
        ++skipped_groups_count;
        applied_position = end_sequence;
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Catalog defense-in-depth violation at log group {}..{}: {}",
            header_sequence, end_sequence, *violation);
    }

    /// Stage all heap allocations before mutating members so `MEMORY_LIMIT_EXCEEDED` leaves `this` unchanged.
    MapWithMemoryTracking<UUID, CatalogPartRecord> staged_new_parts;
    SetWithMemoryTracking<UUID> staged_known_uuids;
    MapWithMemoryTracking<UUID, CatalogRemovedPart> staged_removals;
    MapWithMemoryTracking<String, UInt64> staged_range_fences;
    MapWithMemoryTracking<String, UInt64> staged_patch_fences;
    MapWithMemoryTracking<UInt64, CatalogPendingMutation> staged_mutations;
    VectorWithMemoryTracking<UUID> covered_by_drop;
    String staged_metadata;

    switch (header.type)
    {
        case CatalogLogGroupType::CreateTable:
            UNREACHABLE();

        case CatalogLogGroupType::AddParts:
        {
            for (size_t i = 0; i < part_nodes.size(); ++i)
            {
                CatalogPartRecord resolved = part_nodes[i];
                resolved.deriveFromSequence(header_sequence + 1 + i, resolved.level);
                resolved.has_explicit_range = true;
                staged_known_uuids.insert(resolved.part_uuid);
                staged_new_parts.emplace(resolved.part_uuid, std::move(resolved));
            }

            active_parts.merge(staged_new_parts);
            known_part_uuids.merge(staged_known_uuids);
            applied_position = end_sequence;
            return;
        }

        case CatalogLogGroupType::ReplaceParts:
        {
            for (const auto & src_uuid : header.source_parts)
            {
                const auto & src_part = active_parts.at(src_uuid);
                staged_removals.emplace(
                    src_uuid,
                    CatalogRemovedPart{
                        .part_uuid = src_uuid,
                        .partition_id = src_part.partition_id,
                        .removal_position = end_sequence,
                        .covered_by_range_drop = false,
                        .blobsets = src_part.blobsets,
                    });
            }
            if (header.part_count == 1)
            {
                CatalogPartRecord resolved = part_nodes[0];
                staged_known_uuids.insert(resolved.part_uuid);
                staged_new_parts.emplace(resolved.part_uuid, std::move(resolved));
            }
            /// A mutation that was killed meanwhile is not pending: its count stays as it was then.
            MapWithMemoryTracking<UInt64, MapWithMemoryTracking<UInt64, UInt64>> staged_affected_rows;
            for (const auto & affected : header.affected_rows)
            {
                const auto mutation = pending_mutations.find(affected.mutation_version);
                if (mutation == pending_mutations.end())
                    continue;
                auto it = staged_affected_rows.find(affected.mutation_version);
                if (it == staged_affected_rows.end())
                    it = staged_affected_rows.emplace(affected.mutation_version, mutation->second.affected_rows).first;
                it->second[affected.command_index] += affected.rows;
            }

            for (auto & [version, affected_rows] : staged_affected_rows)
                pending_mutations.at(version).affected_rows = std::move(affected_rows);
            for (const auto & src_uuid : header.source_parts)
                active_parts.erase(src_uuid);
            for (auto it = staged_removals.begin(); it != staged_removals.end();)
            {
                auto node = staged_removals.extract(it++);
                pending_removals.erase(node.key());
                pending_removals.insert(std::move(node));
            }
            active_parts.merge(staged_new_parts);
            known_part_uuids.merge(staged_known_uuids);
            pruneCompletedMutations(header.wall_time_sec);
            applied_position = end_sequence;
            return;
        }

        case CatalogLogGroupType::DropRange:
        {
            const auto dropped_partitions = partitionsOfRangeDrop(header);
            if (!header.table_wide_drop)
            {
                for (const auto & fv : header.fence_versions)
                    staged_range_fences.emplace(fv.partition_id, fv.version);
            }

            for (const auto & [uuid, part] : active_parts)
            {
                if (isCoveredByRangeDrop(header_sequence, header, dropped_partitions, part))
                {
                    covered_by_drop.push_back(uuid);
                    staged_removals.emplace(
                        uuid,
                        CatalogRemovedPart{
                            .part_uuid = uuid,
                            .partition_id = part.partition_id,
                            .removal_position = end_sequence,
                            .covered_by_range_drop = true,
                            .blobsets = part.blobsets,
                        });
                }
            }

            for (size_t i = 0; i < part_nodes.size(); ++i)
            {
                CatalogPartRecord resolved = part_nodes[i];
                const UInt32 src_level = resolved.level;
                resolved.deriveFromSequence(header_sequence + 1 + i, src_level);
                resolved.has_explicit_range = true;
                staged_known_uuids.insert(resolved.part_uuid);
                staged_new_parts.emplace(resolved.part_uuid, std::move(resolved));
            }

            for (const auto & uuid : covered_by_drop)
                active_parts.erase(uuid);
            for (auto it = staged_removals.begin(); it != staged_removals.end();)
            {
                auto node = staged_removals.extract(it++);
                pending_removals.erase(node.key());
                pending_removals.insert(std::move(node));
            }
            if (header.table_wide_drop)
            {
                table_fence_version = header.new_table_fence_version;
            }
            else
            {
                for (auto it = staged_range_fences.begin(); it != staged_range_fences.end();)
                {
                    auto node = staged_range_fences.extract(it++);
                    range_fences.erase(node.key());
                    range_fences.insert(std::move(node));
                }
            }
            active_parts.merge(staged_new_parts);
            known_part_uuids.merge(staged_known_uuids);
            pruneCompletedMutations(header.wall_time_sec);
            /// `TRUNCATE` clears the history, as in `MergeTree`.
            if (header.table_wide_drop)
            {
                for (auto & [_, finished] : finished_mutations)
                    finished.is_hidden = true;
            }
            applied_position = end_sequence;
            return;
        }

        case CatalogLogGroupType::Mutation:
        {
            CatalogPendingMutation candidate{
                .version = 2 * header_sequence,
                .commands = header.mutation_commands,
                .partition_ids = resolveMutationScope(header.mutation_scope, header.basis, 2 * header_sequence),
                .is_conversion = false,
                .layout_version = layout_version,
                .create_time_sec = header.wall_time_sec,
                .affected_rows = {},
            };
            if (isMutationStillPending(candidate))
                staged_mutations.emplace(candidate.version, std::move(candidate));
            else
                addFinishedMutation(std::move(candidate), header.wall_time_sec, /*is_killed=*/ false);

            pending_mutations.merge(staged_mutations);
            mutation_fence_version = header.new_mutation_fence_version;
            applied_position = end_sequence;
            return;
        }

        case CatalogLogGroupType::KillMutation:
        {
            if (auto node = pending_mutations.extract(header.killed_mutation_version))
                addFinishedMutation(std::move(node.mapped()), header.wall_time_sec, /*is_killed=*/ true);
            applied_position = end_sequence;
            return;
        }

        case CatalogLogGroupType::AlterMetadata:
        {
            staged_metadata = header.alter_metadata;
            if (!header.conversion_commands.empty())
            {
                CatalogPendingMutation conversion{
                    .version = 2 * header_sequence,
                    .commands = header.conversion_commands,
                    .partition_ids = resolveMutationScope({}, header.basis, 2 * header_sequence),
                    .is_conversion = true,
                    .layout_version = header.new_layout_version,
                    .create_time_sec = header.wall_time_sec,
                    .affected_rows = {},
                };
                if (isMutationStillPending(conversion))
                    staged_mutations.emplace(conversion.version, std::move(conversion));
                else
                    addFinishedMutation(std::move(conversion), header.wall_time_sec, /*is_killed=*/ false);
            }

            table_metadata = std::move(staged_metadata);
            metadata_version = header.new_metadata_version;
            layout_version = header.new_layout_version;
            mutation_fence_version = header.alter_mutation_fence_version;
            if (!header.conversion_commands.empty())
            {
                last_conversion_layout = header.new_layout_version;
                pending_mutations.merge(staged_mutations);
            }
            applied_position = end_sequence;
            return;
        }

        case CatalogLogGroupType::Patch:
        {
            for (const auto & fv : header.fence_versions)
                staged_patch_fences.emplace(fv.partition_id, fv.version);

            const UInt64 patch_version = 2 * header.patch_position + 1;
            for (const auto & part : part_nodes)
            {
                CatalogPartRecord resolved = part;
                if (!resolved.has_explicit_range)
                {
                    resolved.min_block = patch_version;
                    resolved.max_block = patch_version;
                    resolved.level = 0;
                    resolved.data_version = patch_version;
                    resolved.has_explicit_range = true;
                }
                staged_known_uuids.insert(resolved.part_uuid);
                staged_new_parts.emplace(resolved.part_uuid, std::move(resolved));
            }

            for (auto it = staged_patch_fences.begin(); it != staged_patch_fences.end();)
            {
                auto node = staged_patch_fences.extract(it++);
                patch_fences.erase(node.key());
                patch_fences.insert(std::move(node));
            }
            active_parts.merge(staged_new_parts);
            known_part_uuids.merge(staged_known_uuids);
            applied_position = end_sequence;
            return;
        }

        case CatalogLogGroupType::Detach:
        {
            for (const auto & fv : header.fence_versions)
                staged_patch_fences.emplace(fv.partition_id, fv.version);

            for (const auto & part_uuid : header.part_uuids)
            {
                auto node = active_parts.extract(part_uuid);
                detached_parts.insert(std::move(node));
            }
            for (auto it = staged_patch_fences.begin(); it != staged_patch_fences.end();)
            {
                auto node = staged_patch_fences.extract(it++);
                patch_fences.erase(node.key());
                patch_fences.insert(std::move(node));
            }
            pruneCompletedMutations(header.wall_time_sec);
            applied_position = end_sequence;
            return;
        }

        case CatalogLogGroupType::Move:
        {
            for (const auto & fv : header.fence_versions)
                staged_patch_fences.emplace(fv.partition_id, fv.version);
            for (const auto & part_uuid : header.part_uuids)
            {
                const auto & part = active_parts.at(part_uuid);
                staged_removals.emplace(
                    part_uuid,
                    CatalogRemovedPart{
                        .part_uuid = part_uuid,
                        .partition_id = part.partition_id,
                        .removal_position = end_sequence,
                        .covered_by_range_drop = false,
                        .blobsets = part.blobsets,
                    });
            }

            for (const auto & part_uuid : header.part_uuids)
                active_parts.erase(part_uuid);
            for (auto it = staged_removals.begin(); it != staged_removals.end();)
            {
                auto node = staged_removals.extract(it++);
                pending_removals.erase(node.key());
                pending_removals.insert(std::move(node));
            }
            for (auto it = staged_patch_fences.begin(); it != staged_patch_fences.end();)
            {
                auto node = staged_patch_fences.extract(it++);
                patch_fences.erase(node.key());
                patch_fences.insert(std::move(node));
            }
            pruneCompletedMutations(header.wall_time_sec);
            applied_position = end_sequence;
            return;
        }

        case CatalogLogGroupType::DropDetached:
        {
            for (const auto & part_uuid : header.part_uuids)
            {
                const auto & det_part = detached_parts.at(part_uuid);
                staged_removals.emplace(
                    part_uuid,
                    CatalogRemovedPart{
                        .part_uuid = part_uuid,
                        .partition_id = det_part.partition_id,
                        .removal_position = end_sequence,
                        .covered_by_range_drop = false,
                        .blobsets = det_part.blobsets,
                    });
            }

            for (const auto & part_uuid : header.part_uuids)
                detached_parts.erase(part_uuid);
            for (auto it = staged_removals.begin(); it != staged_removals.end();)
            {
                auto node = staged_removals.extract(it++);
                pending_removals.erase(node.key());
                pending_removals.insert(std::move(node));
            }
            applied_position = end_sequence;
            return;
        }

        case CatalogLogGroupType::Attach:
        {
            if (header.attach_source == CatalogAttachSource::Detached)
            {
                for (const auto & src_uuid : header.detached_sources)
                {
                    const auto & det_part = detached_parts.at(src_uuid);
                    staged_removals.emplace(
                        src_uuid,
                        CatalogRemovedPart{
                            .part_uuid = src_uuid,
                            .partition_id = det_part.partition_id,
                            .removal_position = end_sequence,
                            .covered_by_range_drop = false,
                            .blobsets = det_part.blobsets,
                        });
                }
            }

            for (size_t i = 0; i < part_nodes.size(); ++i)
            {
                CatalogPartRecord resolved = part_nodes[i];
                /// The part node carries the level (protocol sections 5.1 and 5.2): the committing node knows whether the merges
                /// of the table give the level of the source a meaning, the applied state does not.
                resolved.deriveFromSequence(header_sequence + 1 + i, resolved.level);
                resolved.has_explicit_range = true;
                staged_known_uuids.insert(resolved.part_uuid);
                staged_new_parts.emplace(resolved.part_uuid, std::move(resolved));
            }

            if (header.attach_source == CatalogAttachSource::Detached)
            {
                for (const auto & src_uuid : header.detached_sources)
                    detached_parts.erase(src_uuid);
                for (auto it = staged_removals.begin(); it != staged_removals.end();)
                {
                    auto node = staged_removals.extract(it++);
                    pending_removals.erase(node.key());
                    pending_removals.insert(std::move(node));
                }
            }
            active_parts.merge(staged_new_parts);
            known_part_uuids.merge(staged_known_uuids);
            applied_position = end_sequence;
            return;
        }
    }
    UNREACHABLE();
}

UInt128 CatalogState::checksum() const
{
    SipHash hash;
    hash.update(static_cast<UInt8>(applied_position.has_value() ? 1 : 0));
    if (applied_position.has_value())
        hash.update(*applied_position);
    hash.update(catalog_format);
    hashString(hash, table_metadata);
    hash.update(metadata_version);
    hash.update(layout_version);
    hash.update(mutation_fence_version);
    hash.update(table_fence_version);
    hash.update(last_conversion_layout);

    hash.update(static_cast<UInt64>(range_fences.size()));
    for (const auto & [partition_id, version] : range_fences)
    {
        hashString(hash, partition_id);
        hash.update(version);
    }

    hash.update(static_cast<UInt64>(patch_fences.size()));
    for (const auto & [partition_id, version] : patch_fences)
    {
        hashString(hash, partition_id);
        hash.update(version);
    }

    hash.update(static_cast<UInt64>(active_parts.size()));
    for (const auto & [_, part] : active_parts)
        hashPartRecord(hash, part);

    hash.update(static_cast<UInt64>(detached_parts.size()));
    for (const auto & [_, part] : detached_parts)
        hashPartRecord(hash, part);

    hash.update(static_cast<UInt64>(pending_mutations.size()));
    for (const auto & [_, mutation] : pending_mutations)
    {
        hash.update(mutation.version);
        hashString(hash, mutation.commands);
        hash.update(static_cast<UInt64>(mutation.partition_ids.size()));
        for (const auto & partition_id : mutation.partition_ids)
            hashString(hash, partition_id);
        hash.update(static_cast<UInt8>(mutation.is_conversion ? 1 : 0));
        hash.update(mutation.layout_version);
        hash.update(mutation.create_time_sec);
        hash.update(static_cast<UInt64>(mutation.affected_rows.size()));
        for (const auto & [command_index, rows] : mutation.affected_rows)
        {
            hash.update(command_index);
            hash.update(rows);
        }
    }

    return hash.get128();
}

bool CatalogState::sharedStateEquals(const CatalogState & other) const
{
    return applied_position == other.applied_position
        && catalog_format == other.catalog_format
        && table_metadata == other.table_metadata
        && metadata_version == other.metadata_version
        && layout_version == other.layout_version
        && mutation_fence_version == other.mutation_fence_version
        && table_fence_version == other.table_fence_version
        && last_conversion_layout == other.last_conversion_layout
        && range_fences == other.range_fences
        && patch_fences == other.patch_fences
        && active_parts == other.active_parts
        && detached_parts == other.detached_parts
        && pending_mutations == other.pending_mutations;
}

}
