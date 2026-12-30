#include <Storages/MergeTree/SharedCatalog/CatalogLogEntry.h>

#include <Common/Exception.h>
#include <Core/UUID.h>

#include <limits>

namespace DB
{
namespace ErrorCodes
{
    extern const int CORRUPTED_DATA;
    extern const int UNKNOWN_FORMAT_VERSION;
}
}

namespace DB::SharedCatalog
{

namespace
{

constexpr UInt8 FORMAT_VERSION_U8 = static_cast<UInt8>(CATALOG_FORMAT_VERSION);

/// The number after the partition ID of a part node. It was the bucket of the part, while a bucket was to be a partition; a part has
/// rows of every bucket now (design section 7.1), so nothing may be written there without a new format version.
constexpr UInt64 RESERVED_PART_NUMBER = 0;

/// The flags of a part node: which optional fields it has.
constexpr UInt8 PART_TTL_BOUNDS = 1;
constexpr UInt8 PART_TTL_INFOS = 2;
constexpr UInt8 PART_TTL_DEFAULT_CODEC = 4;
constexpr UInt8 PART_MANIFEST_PART_UUID = 8;
constexpr UInt8 PART_EXISTING_ROWS = 16;

void putVarUint(String & out, UInt64 value)
{
    /// LEB128.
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

void putUUID(String & out, const UUID & value)
{
    String high(8, '\0');
    String low(8, '\0');
    UInt64 h = UUIDHelpers::getHighBytes(value);
    UInt64 l = UUIDHelpers::getLowBytes(value);
    for (int i = 0; i < 8; ++i)
    {
        high[i] = static_cast<char>((h >> (8 * i)) & 0xFF);
        low[i] = static_cast<char>((l >> (8 * i)) & 0xFF);
    }
    out += high;
    out += low;
}

void putU32LE(String & out, UInt32 value)
{
    for (int i = 0; i < 4; ++i)
        out.push_back(static_cast<char>((value >> (8 * i)) & 0xFF));
}

/// A bounds-checked reader: a corrupted length never reads outside of the buffer.
class Reader
{
public:
    explicit Reader(std::string_view data_) : data(data_) {}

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
                throw Exception(ErrorCodes::CORRUPTED_DATA, "Catalog entry: a varint overflows UInt64");
            value |= static_cast<UInt64>(byte & 0x7F) << shift;
            if (!(byte & 0x80))
                return value;
            shift += 7;
        }
    }

    UInt32 varU32()
    {
        UInt64 value = varUint();
        if (value > std::numeric_limits<UInt32>::max())
            throw Exception(ErrorCodes::CORRUPTED_DATA, "Catalog entry: a 32-bit varint overflows UInt32");
        return static_cast<UInt32>(value);
    }

    UInt32 u32LE()
    {
        UInt32 value = 0;
        std::string_view bytes = take(4);
        for (int i = 0; i < 4; ++i)
            value |= static_cast<UInt32>(static_cast<unsigned char>(bytes[i])) << (8 * i);
        return value;
    }

    String string()
    {
        UInt64 length = varUint();
        return String(take(length));
    }

    UUID uuid()
    {
        std::string_view high = take(8);
        std::string_view low = take(8);
        UInt64 h = 0;
        UInt64 l = 0;
        for (int i = 0; i < 8; ++i)
        {
            h |= static_cast<UInt64>(static_cast<unsigned char>(high[i])) << (8 * i);
            l |= static_cast<UInt64>(static_cast<unsigned char>(low[i])) << (8 * i);
        }
        UUID value;
        UUIDHelpers::getHighBytes(value) = h;
        UUIDHelpers::getLowBytes(value) = l;
        return value;
    }

    std::string_view take(UInt64 length)
    {
        if (length > data.size() - position)
            throw Exception(
                ErrorCodes::CORRUPTED_DATA,
                "Catalog entry is truncated or corrupted: need {} bytes at offset {}, have {}",
                length, position, data.size() - position);
        std::string_view result = data.substr(position, length);
        position += length;
        return result;
    }

    bool end() const { return position == data.size(); }

private:
    std::string_view data;
    size_t position = 0;
};

[[noreturn]] void throwTrailingBytes(const char * what)
{
    throw Exception(ErrorCodes::CORRUPTED_DATA, "Catalog {}: trailing bytes", what);
}

UInt8 readVersionAndKind(Reader & reader, CatalogLogEntryKind expected, const char * what)
{
    UInt8 version = reader.u8();
    if (version != FORMAT_VERSION_U8)
        throw Exception(
            ErrorCodes::UNKNOWN_FORMAT_VERSION,
            "Catalog {} has format version {}, this server supports {} (the table cannot be loaded, fail closed)",
            what, static_cast<Int32>(version), static_cast<Int32>(FORMAT_VERSION_U8));
    UInt8 kind = reader.u8();
    if (kind != static_cast<UInt8>(expected))
        throw Exception(
            ErrorCodes::CORRUPTED_DATA,
            "Catalog {}: the entry kind byte {} does not match the expected kind {}",
            what, static_cast<Int32>(kind), static_cast<Int32>(expected));
    return version;
}

void putFenceVersions(String & out, const VectorWithMemoryTracking<CatalogFenceVersion> & fence_versions)
{
    putVarUint(out, fence_versions.size());
    for (const auto & fence_version : fence_versions)
    {
        putString(out, fence_version.partition_id);
        putVarUint(out, fence_version.version);
    }
}

VectorWithMemoryTracking<CatalogFenceVersion> readFenceVersions(Reader & reader)
{
    UInt64 count = reader.varUint();
    VectorWithMemoryTracking<CatalogFenceVersion> fence_versions;
    fence_versions.reserve(count);
    for (UInt64 i = 0; i < count; ++i)
    {
        CatalogFenceVersion fence_version;
        fence_version.partition_id = reader.string();
        fence_version.version = reader.varUint();
        fence_versions.push_back(std::move(fence_version));
    }
    return fence_versions;
}

void putUUIDs(String & out, const VectorWithMemoryTracking<UUID> & uuids)
{
    putVarUint(out, uuids.size());
    for (const auto & uuid : uuids)
        putUUID(out, uuid);
}

VectorWithMemoryTracking<UUID> readUUIDs(Reader & reader)
{
    UInt64 count = reader.varUint();
    VectorWithMemoryTracking<UUID> uuids;
    uuids.reserve(count);
    for (UInt64 i = 0; i < count; ++i)
        uuids.push_back(reader.uuid());
    return uuids;
}

} /// anonymous namespace

String CatalogLogHeader::serialize() const
{
    String out;
    out.push_back(static_cast<char>(FORMAT_VERSION_U8));
    out.push_back(static_cast<char>(CatalogLogEntryKind::Header));
    out.push_back(static_cast<char>(type));

    putVarUint(out, part_count);
    putUUID(out, commit_id);
    putString(out, issuer_node);
    putVarUint(out, issuer_incarnation);
    putVarUint(out, basis);
    putVarUint(out, wall_time_sec);

    switch (type)
    {
        case CatalogLogGroupType::CreateTable:
            putString(out, metadata);
            putVarUint(out, catalog_format);
            break;
        case CatalogLogGroupType::AddParts:
            putUUID(out, committing_blobset);
            break;
        case CatalogLogGroupType::ReplaceParts:
            out.push_back(static_cast<char>(replace_kind));
            putString(out, assignment);
            putUUID(out, committing_blobset);
            putUUIDs(out, source_parts);
            if (replace_kind == CatalogReplaceKind::Mutate)
            {
                putVarUint(out, affected_rows.size());
                for (const auto & affected : affected_rows)
                {
                    putVarUint(out, affected.mutation_version);
                    putVarUint(out, affected.command_index);
                    putVarUint(out, affected.rows);
                }
            }
            break;
        case CatalogLogGroupType::DropRange:
            out.push_back(static_cast<char>(table_wide_drop ? 1 : 0));
            if (table_wide_drop)
                putVarUint(out, new_table_fence_version);
            else
                putFenceVersions(out, fence_versions);
            /// For `REPLACE PARTITION`: the source table and the operation; absent otherwise.
            out.push_back(static_cast<char>(attach_operation.empty() ? 0 : 1));
            if (!attach_operation.empty())
            {
                putUUID(out, attach_table);
                putString(out, attach_operation);
            }
            break;
        case CatalogLogGroupType::Mutation:
            putString(out, mutation_commands);
            out.push_back(static_cast<char>(mutation_scope.kind));
            if (mutation_scope.kind != CatalogMutationScopeKind::WholeTable)
            {
                putVarUint(out, mutation_scope.partition_ids.size());
                for (const auto & partition_id : mutation_scope.partition_ids)
                    putString(out, partition_id);
            }
            putVarUint(out, checked_metadata_version);
            putVarUint(out, new_mutation_fence_version);
            break;
        case CatalogLogGroupType::KillMutation:
            putVarUint(out, killed_mutation_version);
            break;
        case CatalogLogGroupType::AlterMetadata:
            putString(out, alter_metadata);
            putVarUint(out, new_metadata_version);
            putVarUint(out, new_layout_version);
            putVarUint(out, alter_mutation_fence_version);
            out.push_back(static_cast<char>(conversion_commands.empty() ? 0 : 1));
            if (!conversion_commands.empty())
                putString(out, conversion_commands);
            break;
        case CatalogLogGroupType::Patch:
            putVarUint(out, patch_position);
            putUUID(out, committing_blobset);
            putFenceVersions(out, fence_versions);
            break;
        case CatalogLogGroupType::Detach:
            putUUIDs(out, part_uuids);
            putFenceVersions(out, fence_versions);
            break;
        case CatalogLogGroupType::DropDetached:
            putUUIDs(out, part_uuids);
            break;
        case CatalogLogGroupType::Move:
            putUUIDs(out, part_uuids);
            putFenceVersions(out, fence_versions);
            putUUID(out, attach_table);
            putString(out, attach_operation);
            break;
        case CatalogLogGroupType::Attach:
            out.push_back(static_cast<char>(attach_source));
            switch (attach_source)
            {
                case CatalogAttachSource::Detached:
                    /// The new UUIDs are the part UUIDs of the group's part nodes, in the same order.
                    putUUIDs(out, detached_sources);
                    break;
                case CatalogAttachSource::Operation:
                    putUUID(out, attach_table);
                    putString(out, attach_operation);
                    break;
                case CatalogAttachSource::Copy:
                    putUUID(out, attach_table);
                    break;
                case CatalogAttachSource::Backup:
                    putString(out, attach_backup);
                    break;
            }
            break;
    }
    return out;
}

CatalogLogHeader CatalogLogHeader::parse(std::string_view data)
{
    Reader reader(data);
    readVersionAndKind(reader, CatalogLogEntryKind::Header, "log header");

    UInt8 raw_type = reader.u8();
    if (raw_type < static_cast<UInt8>(CatalogLogGroupType::CreateTable)
        || raw_type > static_cast<UInt8>(CatalogLogGroupType::Move))
        throw Exception(ErrorCodes::CORRUPTED_DATA, "Catalog log header: unknown group type {}", static_cast<Int32>(raw_type));

    CatalogLogHeader header;
    header.type = static_cast<CatalogLogGroupType>(raw_type);
    header.part_count = reader.varUint();
    header.commit_id = reader.uuid();
    header.issuer_node = reader.string();
    header.issuer_incarnation = reader.varUint();
    header.basis = reader.varUint();
    header.wall_time_sec = reader.varUint();

    switch (header.type)
    {
        case CatalogLogGroupType::CreateTable:
            header.metadata = reader.string();
            header.catalog_format = reader.varU32();
            break;
        case CatalogLogGroupType::AddParts:
            header.committing_blobset = reader.uuid();
            break;
        case CatalogLogGroupType::ReplaceParts:
        {
            UInt8 raw_kind = reader.u8();
            if (raw_kind > static_cast<UInt8>(CatalogReplaceKind::DropPart))
                throw Exception(ErrorCodes::CORRUPTED_DATA, "Catalog log header: unknown replace kind {}", static_cast<Int32>(raw_kind));
            header.replace_kind = static_cast<CatalogReplaceKind>(raw_kind);
            header.assignment = reader.string();
            header.committing_blobset = reader.uuid();
            header.source_parts = readUUIDs(reader);
            if (header.replace_kind == CatalogReplaceKind::Mutate)
            {
                for (UInt64 count = reader.varUint(); count > 0; --count)
                {
                    CatalogAffectedRows affected;
                    affected.mutation_version = reader.varUint();
                    affected.command_index = reader.varUint();
                    affected.rows = reader.varUint();
                    header.affected_rows.push_back(affected);
                }
            }
            break;
        }
        case CatalogLogGroupType::DropRange:
            header.table_wide_drop = reader.u8() != 0;
            if (header.table_wide_drop)
                header.new_table_fence_version = reader.varUint();
            else
                header.fence_versions = readFenceVersions(reader);
            if (reader.u8() != 0)
            {
                header.attach_table = reader.uuid();
                header.attach_operation = reader.string();
            }
            break;
        case CatalogLogGroupType::Mutation:
        {
            header.mutation_commands = reader.string();
            const UInt8 raw_scope = reader.u8();
            if (raw_scope > static_cast<UInt8>(CatalogMutationScopeKind::PartitionsAtBasis))
                throw Exception(ErrorCodes::CORRUPTED_DATA, "Catalog log header: unknown mutation scope {}", static_cast<Int32>(raw_scope));
            header.mutation_scope.kind = static_cast<CatalogMutationScopeKind>(raw_scope);
            if (header.mutation_scope.kind != CatalogMutationScopeKind::WholeTable)
            {
                for (UInt64 count = reader.varUint(); count > 0; --count)
                    header.mutation_scope.partition_ids.push_back(reader.string());
            }
            header.checked_metadata_version = reader.varUint();
            header.new_mutation_fence_version = reader.varUint();
            break;
        }
        case CatalogLogGroupType::KillMutation:
            header.killed_mutation_version = reader.varUint();
            break;
        case CatalogLogGroupType::AlterMetadata:
            header.alter_metadata = reader.string();
            header.new_metadata_version = reader.varUint();
            header.new_layout_version = reader.varUint();
            header.alter_mutation_fence_version = reader.varUint();
            if (reader.u8() != 0)
                header.conversion_commands = reader.string();
            break;
        case CatalogLogGroupType::Patch:
            header.patch_position = reader.varUint();
            header.committing_blobset = reader.uuid();
            header.fence_versions = readFenceVersions(reader);
            break;
        case CatalogLogGroupType::Detach:
            header.part_uuids = readUUIDs(reader);
            header.fence_versions = readFenceVersions(reader);
            break;
        case CatalogLogGroupType::DropDetached:
            header.part_uuids = readUUIDs(reader);
            break;
        case CatalogLogGroupType::Move:
            header.part_uuids = readUUIDs(reader);
            header.fence_versions = readFenceVersions(reader);
            header.attach_table = reader.uuid();
            header.attach_operation = reader.string();
            break;
        case CatalogLogGroupType::Attach:
        {
            UInt8 raw_source = reader.u8();
            if (raw_source < static_cast<UInt8>(CatalogAttachSource::Detached)
                || raw_source > static_cast<UInt8>(CatalogAttachSource::Backup))
                throw Exception(ErrorCodes::CORRUPTED_DATA, "Catalog log header: unknown attach source {}", static_cast<Int32>(raw_source));
            header.attach_source = static_cast<CatalogAttachSource>(raw_source);
            switch (header.attach_source)
            {
                case CatalogAttachSource::Detached:
                    header.detached_sources = readUUIDs(reader);
                    break;
                case CatalogAttachSource::Operation:
                    header.attach_table = reader.uuid();
                    header.attach_operation = reader.string();
                    break;
                case CatalogAttachSource::Copy:
                    header.attach_table = reader.uuid();
                    break;
                case CatalogAttachSource::Backup:
                    header.attach_backup = reader.string();
                    break;
            }
            break;
        }
    }
    if (!reader.end())
        throwTrailingBytes("log header");
    return header;
}

String CatalogPartRecord::serialize() const
{
    String out;
    out.push_back(static_cast<char>(FORMAT_VERSION_U8));
    out.push_back(static_cast<char>(CatalogLogEntryKind::PartNode));

    putUUID(out, part_uuid);
    putString(out, partition_id);
    putVarUint(out, RESERVED_PART_NUMBER);
    out.push_back(static_cast<char>(kind));
    out.push_back(static_cast<char>(has_explicit_range ? 1 : 0));
    if (has_explicit_range)
    {
        putVarUint(out, min_block);
        putVarUint(out, max_block);
        putVarUint(out, level);
        putVarUint(out, data_version);
    }
    else
    {
        putVarUint(out, level);
    }
    putVarUint(out, metadata_version);
    putVarUint(out, layout_version);
    putVarUint(out, rows);
    putVarUint(out, bytes);
    /// The flags (protocol Appendix A): bit 0, the table TTL bounds; bit 1, the TTL infos; bit 2, the default codec; bit 3,
    /// the part UUID of the manifest; bit 4, the number of rows that are not deleted.
    const UInt8 flags = static_cast<UInt8>((has_ttl ? PART_TTL_BOUNDS : 0) | (ttl_infos.empty() ? 0 : PART_TTL_INFOS)
        | (default_codec.empty() ? 0 : PART_TTL_DEFAULT_CODEC) | (manifest_part_uuid == UUID{} ? 0 : PART_MANIFEST_PART_UUID)
        | (existing_rows ? PART_EXISTING_ROWS : 0));
    out.push_back(static_cast<char>(flags));
    if (has_ttl)
    {
        putU32LE(out, ttl_min_sec);
        putU32LE(out, ttl_max_sec);
    }
    if (existing_rows)
        putVarUint(out, *existing_rows);
    if (!ttl_infos.empty())
        putString(out, ttl_infos);
    if (!default_codec.empty())
        putString(out, default_codec);
    putVarUint(out, projections.size());
    for (const auto & projection : projections)
        putString(out, projection);
    out.push_back(static_cast<char>(storage_type));
    putVarUint(out, creation_time_sec);
    putUUID(out, manifest_blobset);
    if (manifest_part_uuid != UUID{})
        putUUID(out, manifest_part_uuid);
    putVarUint(out, manifest_checksum);
    putUUIDs(out, blobsets);
    return out;
}

CatalogPartRecord CatalogPartRecord::parse(std::string_view data)
{
    Reader reader(data);
    readVersionAndKind(reader, CatalogLogEntryKind::PartNode, "part node");

    CatalogPartRecord record;
    record.part_uuid = reader.uuid();
    record.partition_id = reader.string();
    if (const UInt64 reserved = reader.varUint(); reserved != RESERVED_PART_NUMBER)
        throw Exception(ErrorCodes::CORRUPTED_DATA, "Catalog part node: the reserved number is {}, not {}", reserved, RESERVED_PART_NUMBER);
    UInt8 raw_kind = reader.u8();
    if (raw_kind > static_cast<UInt8>(CatalogPartKind::Patch))
        throw Exception(ErrorCodes::CORRUPTED_DATA, "Catalog part node: unknown part kind {}", static_cast<Int32>(raw_kind));
    record.kind = static_cast<CatalogPartKind>(raw_kind);
    record.has_explicit_range = reader.u8() != 0;
    if (record.has_explicit_range)
    {
        record.min_block = reader.varUint();
        record.max_block = reader.varUint();
        record.level = reader.varU32();
        record.data_version = reader.varUint();
    }
    else
    {
        record.level = reader.varU32();
    }
    record.metadata_version = reader.varUint();
    record.layout_version = reader.varUint();
    record.rows = reader.varUint();
    record.bytes = reader.varUint();
    const UInt8 flags = reader.u8();
    if (flags & ~(PART_TTL_BOUNDS | PART_TTL_INFOS | PART_TTL_DEFAULT_CODEC | PART_MANIFEST_PART_UUID | PART_EXISTING_ROWS))
        throw Exception(ErrorCodes::CORRUPTED_DATA, "Catalog part node: unknown flags {}", static_cast<Int32>(flags));
    record.has_ttl = (flags & PART_TTL_BOUNDS) != 0;
    if (record.has_ttl)
    {
        record.ttl_min_sec = reader.u32LE();
        record.ttl_max_sec = reader.u32LE();
    }
    if (flags & PART_EXISTING_ROWS)
    {
        record.existing_rows = reader.varUint();
        if (*record.existing_rows >= record.rows)
            throw Exception(ErrorCodes::CORRUPTED_DATA, "Catalog part node: {} of {} rows are not deleted, with the flag of deleted rows set",
                *record.existing_rows, record.rows);
    }
    if (flags & PART_TTL_INFOS)
    {
        record.ttl_infos = reader.string();
        if (record.ttl_infos.empty())
            throw Exception(ErrorCodes::CORRUPTED_DATA, "Catalog part node: empty TTL infos with their flag set");
    }
    if (flags & PART_TTL_DEFAULT_CODEC)
    {
        record.default_codec = reader.string();
        if (record.default_codec.empty())
            throw Exception(ErrorCodes::CORRUPTED_DATA, "Catalog part node: empty default codec with its flag set");
    }
    UInt64 projections_count = reader.varUint();
    record.projections.reserve(projections_count);
    for (UInt64 i = 0; i < projections_count; ++i)
        record.projections.push_back(reader.string());
    UInt8 raw_storage = reader.u8();
    if (raw_storage > static_cast<UInt8>(CatalogPartStorageType::RadosOmap))
        throw Exception(ErrorCodes::CORRUPTED_DATA, "Catalog part node: unknown part storage type {}", static_cast<Int32>(raw_storage));
    record.storage_type = static_cast<CatalogPartStorageType>(raw_storage);
    record.creation_time_sec = reader.varUint();
    record.manifest_blobset = reader.uuid();
    if (flags & PART_MANIFEST_PART_UUID)
    {
        record.manifest_part_uuid = reader.uuid();
        if (record.manifest_part_uuid == UUID{} || record.manifest_part_uuid == record.part_uuid)
            throw Exception(ErrorCodes::CORRUPTED_DATA, "Catalog part node: the part UUID of the manifest is nil or that of the part with its flag set");
    }
    record.manifest_checksum = reader.varUint();
    record.blobsets = readUUIDs(reader);
    if (!reader.end())
        throwTrailingBytes("part node");
    return record;
}

void CatalogPartRecord::deriveFromSequence(UInt64 sequence, UInt32 source_level)
{
    /// Protocol section 3.1: the block range of a part added by ADD_PARTS, ATTACH or DROP_RANGE is
    /// [2 · seq(n), 2 · seq(n)] of its part node, and its data version is 2 · seq(n).
    min_block = 2 * sequence;
    max_block = 2 * sequence;
    data_version = 2 * sequence;
    level = source_level;
}

String CatalogPartStateRecord::serialize() const
{
    String out;
    out.push_back(static_cast<char>(FORMAT_VERSION_U8));
    out.push_back(static_cast<char>(detached ? 1 : 0));
    putUUIDs(out, blobsets);
    return out;
}

CatalogPartStateRecord CatalogPartStateRecord::parse(std::string_view data)
{
    Reader reader(data);
    UInt8 version = reader.u8();
    if (version != FORMAT_VERSION_U8)
        throw Exception(
            ErrorCodes::UNKNOWN_FORMAT_VERSION,
            "Catalog part record has format version {}, this server supports {} (the table cannot be loaded, fail closed)",
            static_cast<Int32>(version), static_cast<Int32>(FORMAT_VERSION_U8));
    CatalogPartStateRecord record;
    record.detached = reader.u8() != 0;
    record.blobsets = readUUIDs(reader);
    if (!reader.end())
        throwTrailingBytes("part record");
    return record;
}

CatalogLogEntryKind catalogLogEntryKind(std::string_view data)
{
    Reader reader(data);
    UInt8 version = reader.u8();
    if (version != FORMAT_VERSION_U8)
        throw Exception(
            ErrorCodes::UNKNOWN_FORMAT_VERSION,
            "Catalog log entry has format version {}, this server supports {} (the table cannot be loaded, fail closed)",
            static_cast<Int32>(version), static_cast<Int32>(FORMAT_VERSION_U8));
    UInt8 kind = reader.u8();
    if (kind == static_cast<UInt8>(CatalogLogEntryKind::Header))
        return CatalogLogEntryKind::Header;
    if (kind == static_cast<UInt8>(CatalogLogEntryKind::PartNode))
        return CatalogLogEntryKind::PartNode;
    throw Exception(
        ErrorCodes::CORRUPTED_DATA,
        "Catalog log entry: unknown entry kind byte {}",
        static_cast<Int32>(kind));
}

}
