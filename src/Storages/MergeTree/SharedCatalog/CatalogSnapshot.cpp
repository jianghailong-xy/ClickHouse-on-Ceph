#include <Storages/MergeTree/SharedCatalog/CatalogSnapshot.h>

#include <Storages/MergeTree/SharedCatalog/CatalogRecordIO.h>

#include <Common/Exception.h>
#include <Common/SetWithMemoryTracking.h>
#include <Common/SipHash.h>
#include <Common/escapeForFileName.h>
#include <IO/WriteBufferFromString.h>

#include <algorithm>

namespace DB::ErrorCodes
{
    extern const int CORRUPTED_DATA;
    extern const int FILE_ALREADY_EXISTS;
    extern const int FILE_DOESNT_EXIST;
    extern const int LOGICAL_ERROR;
}

namespace DB::SharedCatalog
{

namespace
{

constexpr char ROOT_KIND = 'S';
constexpr char PARTITION_KIND = 'Q';
/// Not the escaped name of a partition: `escapeForFileName` escapes the dot.
constexpr std::string_view ROOT_OBJECT_NAME = "root.bin";

UInt128 checksumOf(std::string_view bytes)
{
    return sipHash128(bytes.data(), bytes.size());
}

void writeHeader(char kind, const UUID & table_uuid, WriteBuffer & out)
{
    writeChar(static_cast<char>(CATALOG_FORMAT_VERSION), out);
    writeChar(kind, out);
    writeCatalogUUID(table_uuid, out);
}

void readHeader(char kind, const UUID & table_uuid, ReadBuffer & in)
{
    char actual_kind = 0;
    readChar(actual_kind, in);
    if (actual_kind != kind)
        throw Exception(ErrorCodes::CORRUPTED_DATA, "A snapshot object has the kind {}, expected {}",
            static_cast<int>(actual_kind), static_cast<int>(kind));
    const UUID actual_table = readCatalogUUID(in);
    if (actual_table != table_uuid)
        throw Exception(ErrorCodes::CORRUPTED_DATA, "A snapshot object belongs to table {}, not to {}", actual_table, table_uuid);
}

UInt64 readUInt(ReadBuffer & in)
{
    UInt64 value = 0;
    readVarUInt(value, in);
    return value;
}

String readText(ReadBuffer & in)
{
    String value;
    readStringBinary(value, in);
    return value;
}

bool readFlag(ReadBuffer & in)
{
    char value = 0;
    readChar(value, in);
    if (value != 0 && value != 1)
        throw Exception(ErrorCodes::CORRUPTED_DATA, "A flag of a snapshot object is {}", static_cast<int>(value));
    return value == 1;
}

void writeFences(const MapWithMemoryTracking<String, UInt64> & fences, WriteBuffer & out)
{
    writeVarUInt(fences.size(), out);
    for (const auto & [partition_id, version] : fences)
    {
        writeStringBinary(partition_id, out);
        writeVarUInt(version, out);
    }
}

MapWithMemoryTracking<String, UInt64> readFences(ReadBuffer & in)
{
    MapWithMemoryTracking<String, UInt64> fences;
    for (UInt64 count = readUInt(in); count > 0; --count)
    {
        String partition_id = readText(in);
        const UInt64 version = readUInt(in);
        if (!fences.emplace(std::move(partition_id), version).second)
            throw Exception(ErrorCodes::CORRUPTED_DATA, "A snapshot has a fence twice");
    }
    return fences;
}

void writeMutation(const CatalogPendingMutation & mutation, WriteBuffer & out)
{
    writeVarUInt(mutation.version, out);
    writeStringBinary(mutation.commands, out);
    writeVarUInt(mutation.partition_ids.size(), out);
    for (const auto & partition_id : mutation.partition_ids)
        writeStringBinary(partition_id, out);
    writeChar(mutation.is_conversion ? 1 : 0, out);
    writeVarUInt(mutation.layout_version, out);
    writeVarUInt(mutation.create_time_sec, out);
    writeVarUInt(mutation.affected_rows.size(), out);
    for (const auto & [command_index, rows] : mutation.affected_rows)
    {
        writeVarUInt(command_index, out);
        writeVarUInt(rows, out);
    }
}

CatalogPendingMutation readMutation(ReadBuffer & in)
{
    CatalogPendingMutation mutation;
    mutation.version = readUInt(in);
    mutation.commands = readText(in);
    for (UInt64 partitions = readUInt(in); partitions > 0; --partitions)
        mutation.partition_ids.push_back(readText(in));
    if (!std::ranges::is_sorted(mutation.partition_ids))
        throw Exception(ErrorCodes::CORRUPTED_DATA, "The partitions of the mutation {} of a snapshot are not sorted", mutation.version);
    mutation.is_conversion = readFlag(in);
    mutation.layout_version = readUInt(in);
    mutation.create_time_sec = readUInt(in);
    for (UInt64 commands = readUInt(in); commands > 0; --commands)
    {
        const UInt64 command_index = readUInt(in);
        mutation.affected_rows[command_index] = readUInt(in);
    }
    return mutation;
}

void writeParts(const VectorWithMemoryTracking<CatalogPartRecord> & parts, WriteBuffer & out)
{
    writeVarUInt(parts.size(), out);
    for (const auto & part : parts)
        writeStringBinary(part.serialize(), out);
}

VectorWithMemoryTracking<CatalogPartRecord> readParts(const String & partition_id, ReadBuffer & in)
{
    VectorWithMemoryTracking<CatalogPartRecord> parts;
    for (UInt64 count = readUInt(in); count > 0; --count)
    {
        auto part = CatalogPartRecord::parse(readText(in));
        if (part.partition_id != partition_id)
            throw Exception(ErrorCodes::CORRUPTED_DATA, "The snapshot of partition {} has a part of partition {}", partition_id, part.partition_id);
        parts.push_back(std::move(part));
    }
    return parts;
}

String readObject(ICatalogMetaStore & store, const String & key)
{
    auto bytes = store.get(key);
    if (!bytes)
        throw Exception(ErrorCodes::FILE_DOESNT_EXIST, "The snapshot object `{}` does not exist", key);
    return std::move(*bytes);
}

/// The directory of an attempt is its own (a generation is used once), so an object that exists was written by a request of
/// this attempt whose response was lost and that the object storage client sent again.
void writeObject(ICatalogMetaStore & store, const String & key, const String & bytes)
{
    if (!store.putIfAbsent(key, bytes) && store.get(key) != bytes)
        throw Exception(ErrorCodes::FILE_ALREADY_EXISTS, "The snapshot object `{}` exists with another content", key);
}

/// A partition in a store with maps: an entry per part and per pending removal instead of one large object, so its size is not
/// bounded by that of a write request (protocol, appendix A). The entry `h` is the header.
constexpr auto MAP_HEADER = "h";
constexpr std::string_view MAP_ACTIVE = "a/";
constexpr std::string_view MAP_DETACHED = "d/";
constexpr std::string_view MAP_REMOVAL = "r/";

/// A larger map is created with its header only, and the other entries are added after that.
constexpr size_t MAX_CREATED_ENTRIES = 1000;
constexpr size_t MAX_CREATED_BYTES = 4 * 1024 * 1024;

void writeRemoval(const CatalogRemovedPart & removed, WriteBuffer & out)
{
    writeCatalogUUID(removed.part_uuid, out);
    writeVarUInt(removed.removal_position, out);
    writeChar(removed.covered_by_range_drop ? 1 : 0, out);
    writeVarUInt(removed.blobsets.size(), out);
    for (const auto & blobset : removed.blobsets)
        writeCatalogUUID(blobset, out);
}

CatalogRemovedPart readRemoval(const String & partition_id, ReadBuffer & in)
{
    CatalogRemovedPart removed;
    removed.part_uuid = readCatalogUUID(in);
    removed.partition_id = partition_id;
    removed.removal_position = readUInt(in);
    removed.covered_by_range_drop = readFlag(in);
    for (UInt64 blobsets = readUInt(in); blobsets > 0; --blobsets)
        removed.blobsets.push_back(readCatalogUUID(in));
    return removed;
}

CatalogMap partitionToMap(const CatalogSnapshotPartition & partition, const UUID & table_uuid)
{
    CatalogMap entries;
    WriteBufferFromOwnString header;
    writeHeader(PARTITION_KIND, table_uuid, header);
    writeStringBinary(partition.partition_id, header);
    entries.emplace(MAP_HEADER, header.str());
    for (const auto & part : partition.active_parts)
        entries.emplace(String(MAP_ACTIVE) + toString(part.part_uuid), part.serialize());
    for (const auto & part : partition.detached_parts)
        entries.emplace(String(MAP_DETACHED) + toString(part.part_uuid), part.serialize());
    for (const auto & removed : partition.pending_removals)
    {
        WriteBufferFromOwnString out;
        writeChar(static_cast<char>(CATALOG_FORMAT_VERSION), out);
        writeRemoval(removed, out);
        entries.emplace(String(MAP_REMOVAL) + toString(removed.part_uuid), out.str());
    }
    return entries;
}

CatalogSnapshotPartition partitionFromMap(const CatalogMap & entries, const UUID & table_uuid, const String & key)
{
    CatalogSnapshotPartition result;
    const auto header = entries.find(MAP_HEADER);
    if (header == entries.end())
        throw Exception(ErrorCodes::CORRUPTED_DATA, "The snapshot object `{}` has no header", key);
    result.partition_id = parseCatalogRecord(header->second, "header of the snapshot of a partition", [&](ReadBuffer & in)
    {
        readHeader(PARTITION_KIND, table_uuid, in);
        return readText(in);
    });

    const auto add = [&](auto & to, const String & name, auto record)
    {
        if (record.partition_id != result.partition_id)
            throw Exception(ErrorCodes::CORRUPTED_DATA, "The entry `{}` of the snapshot object `{}` is of partition {}", name, key, record.partition_id);
        to.push_back(std::move(record));
    };
    for (const auto & [name, value] : entries)
    {
        if (name == MAP_HEADER)
            continue;
        if (name.starts_with(MAP_ACTIVE))
            add(result.active_parts, name, CatalogPartRecord::parse(value));
        else if (name.starts_with(MAP_DETACHED))
            add(result.detached_parts, name, CatalogPartRecord::parse(value));
        else if (name.starts_with(MAP_REMOVAL))
            add(result.pending_removals, name, parseCatalogRecord(value, "pending removal of a snapshot",
                [&](ReadBuffer & in) { return readRemoval(result.partition_id, in); }));
    }
    /// The order of the state, which is not that of the text form.
    const auto by_uuid = [](const auto & left, const auto & right) { return left.part_uuid < right.part_uuid; };
    std::sort(result.active_parts.begin(), result.active_parts.end(), by_uuid);
    std::sort(result.detached_parts.begin(), result.detached_parts.end(), by_uuid);
    std::sort(result.pending_removals.begin(), result.pending_removals.end(), by_uuid);

    /// The checksum is of the parsed partition, so on its own it does not cover the names of the entries, unknown entries, and bytes
    /// that are parsed as the same value.
    if (partitionToMap(result, table_uuid) != entries)
        throw Exception(ErrorCodes::CORRUPTED_DATA, "The entries of the snapshot object `{}` are not as they are written", key);
    return result;
}

/// `bytes` is the serialized `partition`. As for `writeObject`, an object that exists is of this attempt; it may be incomplete.
void writePartition(ICatalogMetaStore & store, const String & key, const CatalogSnapshotPartition & partition, const UUID & table_uuid, const String & bytes)
{
    if (!store.hasNativeMaps())
    {
        writeObject(store, key, bytes);
        return;
    }
    CatalogMap entries = partitionToMap(partition, table_uuid);
    size_t size = 0;
    for (const auto & [name, value] : entries)
        size += name.size() + value.size();
    const bool is_small = entries.size() <= MAX_CREATED_ENTRIES && size <= MAX_CREATED_BYTES;
    if (store.mapCreate(key, is_small ? entries : CatalogMap{*entries.find(MAP_HEADER)}, ""))
    {
        if (!is_small)
            store.mapAppend(key, entries);
        return;
    }
    for (const auto & [name, value] : store.mapRead(key, std::nullopt))
    {
        const auto it = entries.find(name);
        if (it == entries.end() || it->second != value)
            throw Exception(ErrorCodes::FILE_ALREADY_EXISTS, "The snapshot object `{}` exists with another content", key);
        entries.erase(it);
    }
    if (!entries.empty())
        store.mapAppend(key, entries);
}

/// `checksum` is that of the serialized partition in both layouts, so it covers every entry of a map: a missing one, or one too
/// many, is found.
CatalogSnapshotPartition loadPartition(
    ICatalogMetaStore & store, const String & key, const UUID & table_uuid, const UInt128 & checksum, const String & root_key)
{
    const auto check = [&](std::string_view bytes)
    {
        if (checksumOf(bytes) != checksum)
            throw Exception(ErrorCodes::CORRUPTED_DATA, "The checksum of the snapshot object `{}` is not that in the root `{}`", key, root_key);
    };
    if (!store.hasNativeMaps())
    {
        const String bytes = readObject(store, key);
        check(bytes);
        return CatalogSnapshotPartition::parse(bytes, table_uuid);
    }
    const auto entries = store.mapRead(key, std::nullopt);
    if (entries.empty())
        throw Exception(ErrorCodes::FILE_DOESNT_EXIST, "The snapshot object `{}` does not exist", key);
    auto partition = partitionFromMap(entries, table_uuid, key);
    check(partition.serialize(table_uuid));
    return partition;
}

CatalogSnapshotRoot loadRoot(ICatalogMetaStore & store, const UUID & table_uuid, const String & key)
{
    return CatalogSnapshotRoot::parse(readObject(store, key), table_uuid);
}

}

String CatalogSnapshotKeys::directoryName(UInt64 position, UInt64 generation)
{
    return fmt::format("{}-{}", position, generation);
}

UInt64 CatalogSnapshotKeys::positionOfDirectory(std::string_view directory_name)
{
    const auto separator = directory_name.find('-');
    UInt64 position = 0;
    UInt64 generation = 0;
    if (separator == std::string_view::npos || !tryParse(position, directory_name.substr(0, separator))
        || !tryParse(generation, directory_name.substr(separator + 1)) || directoryName(position, generation) != directory_name)
        throw Exception(ErrorCodes::CORRUPTED_DATA, "Unexpected name `{}` of a snapshot directory", directory_name);
    return position;
}

String CatalogSnapshotKeys::table(const UUID & table_uuid)
{
    return "snapshots/" + toString(table_uuid);
}

String CatalogSnapshotKeys::root(const UUID & table_uuid, const String & directory_name)
{
    return fmt::format("{}/{}/{}", table(table_uuid), directory_name, ROOT_OBJECT_NAME);
}

String CatalogSnapshotKeys::partition(const UUID & table_uuid, const String & directory_name, const String & partition_id)
{
    return fmt::format("{}/{}/{}", table(table_uuid), directory_name, escapeForFileName(partition_id));
}

String CatalogSnapshotKeys::directoryNameOf(const UUID & table_uuid, const String & key)
{
    const String prefix = table(table_uuid) + "/";
    const auto end = key.starts_with(prefix) ? key.find('/', prefix.size()) : String::npos;
    if (end == String::npos)
        throw Exception(ErrorCodes::CORRUPTED_DATA, "Unexpected snapshot object `{}` of table {}", key, table_uuid);
    String name = key.substr(prefix.size(), end - prefix.size());
    positionOfDirectory(name);
    return name;
}

String CatalogSnapshotPartition::serialize(const UUID & table_uuid) const
{
    WriteBufferFromOwnString out;
    writeHeader(PARTITION_KIND, table_uuid, out);
    writeStringBinary(partition_id, out);
    writeParts(active_parts, out);
    writeParts(detached_parts, out);
    writeVarUInt(pending_removals.size(), out);
    for (const auto & removed : pending_removals)
        writeRemoval(removed, out);
    return out.str();
}

CatalogSnapshotPartition CatalogSnapshotPartition::parse(std::string_view data, const UUID & table_uuid)
{
    return parseCatalogRecord(data, "snapshot of a partition", [&](ReadBuffer & in)
    {
        readHeader(PARTITION_KIND, table_uuid, in);
        CatalogSnapshotPartition result;
        result.partition_id = readText(in);
        result.active_parts = readParts(result.partition_id, in);
        result.detached_parts = readParts(result.partition_id, in);
        for (UInt64 count = readUInt(in); count > 0; --count)
            result.pending_removals.push_back(readRemoval(result.partition_id, in));
        return result;
    });
}

String CatalogSnapshotRoot::serialize(const UUID & table_uuid) const
{
    WriteBufferFromOwnString out;
    writeHeader(ROOT_KIND, table_uuid, out);
    writeVarUInt(data.position, out);
    writeVarUInt(data.catalog_format, out);
    writeStringBinary(data.metadata, out);
    writeVarUInt(data.metadata_version, out);
    writeVarUInt(data.layout_version, out);
    writeVarUInt(data.mutation_fence_version, out);
    writeVarUInt(data.table_fence_version, out);
    writeVarUInt(data.last_conversion_layout, out);
    writeFences(data.range_fences, out);
    writeFences(data.patch_fences, out);

    writeVarUInt(data.pending_mutations.size(), out);
    for (const auto & [_, mutation] : data.pending_mutations)
        writeMutation(mutation, out);
    writeVarUInt(data.finished_mutations.size(), out);
    for (const auto & [_, finished] : data.finished_mutations)
    {
        writeMutation(finished.mutation, out);
        writeVarUInt(finished.finish_time_sec, out);
        writeChar(finished.is_killed ? 1 : 0, out);
        writeChar(finished.is_hidden ? 1 : 0, out);
    }

    writeVarUInt(partitions.size(), out);
    for (const auto & [partition_id, partition] : partitions)
    {
        writeStringBinary(partition_id, out);
        writeStringBinary(partition.directory, out);
        writeBinaryLittleEndian(partition.checksum, out);
    }
    writeVarUInt(previous.size(), out);
    for (const auto & directory : previous)
        writeStringBinary(directory, out);

    /// The checksum of `T/snapshot` covers the shared state only. This one covers the rest of the root too.
    const UInt128 checksum = checksumOf(out.stringView());
    writeBinaryLittleEndian(checksum, out);
    return out.str();
}

CatalogSnapshotRoot CatalogSnapshotRoot::parse(std::string_view bytes, const UUID & table_uuid)
{
    return parseCatalogRecord(bytes, "root of a snapshot", [&](ReadBuffer & in)
    {
        if (bytes.size() < sizeof(UInt128))
            throw Exception(ErrorCodes::CORRUPTED_DATA, "The root of a snapshot has {} bytes", bytes.size());
        const auto content = bytes.substr(0, bytes.size() - sizeof(UInt128));
        {
            ReadBufferFromMemory checksum_in(bytes.data() + content.size(), sizeof(UInt128));
            UInt128 expected{};
            readBinaryLittleEndian(expected, checksum_in);
            if (checksumOf(content) != expected)
                throw Exception(ErrorCodes::CORRUPTED_DATA, "The checksum of the root of a snapshot does not match");
        }

        readHeader(ROOT_KIND, table_uuid, in);
        CatalogSnapshotRoot result;
        auto & data = result.data;
        data.position = readUInt(in);
        data.catalog_format = static_cast<UInt32>(readUInt(in));
        data.metadata = readText(in);
        data.metadata_version = readUInt(in);
        data.layout_version = readUInt(in);
        data.mutation_fence_version = readUInt(in);
        data.table_fence_version = readUInt(in);
        data.last_conversion_layout = readUInt(in);
        data.range_fences = readFences(in);
        data.patch_fences = readFences(in);

        for (UInt64 count = readUInt(in); count > 0; --count)
        {
            auto mutation = readMutation(in);
            const UInt64 version = mutation.version;
            if (!data.pending_mutations.emplace(version, std::move(mutation)).second)
                throw Exception(ErrorCodes::CORRUPTED_DATA, "A snapshot has the pending mutation {} twice", version);
        }
        for (UInt64 count = readUInt(in); count > 0; --count)
        {
            CatalogFinishedMutation finished;
            finished.mutation = readMutation(in);
            finished.finish_time_sec = readUInt(in);
            finished.is_killed = readFlag(in);
            finished.is_hidden = readFlag(in);
            const UInt64 version = finished.mutation.version;
            if (!data.finished_mutations.emplace(version, std::move(finished)).second)
                throw Exception(ErrorCodes::CORRUPTED_DATA, "A snapshot has the finished mutation {} twice", version);
        }

        for (UInt64 count = readUInt(in); count > 0; --count)
        {
            String partition_id = readText(in);
            Partition partition;
            partition.directory = readText(in);
            CatalogSnapshotKeys::positionOfDirectory(partition.directory);
            readBinaryLittleEndian(partition.checksum, in);
            if (!result.partitions.emplace(partition_id, std::move(partition)).second)
                throw Exception(ErrorCodes::CORRUPTED_DATA, "A snapshot has the partition {} twice", partition_id);
        }
        for (UInt64 count = readUInt(in); count > 0; --count)
        {
            result.previous.push_back(readText(in));
            CatalogSnapshotKeys::positionOfDirectory(result.previous.back());
        }
        in.ignore(sizeof(UInt128));
        return result;
    });
}

CatalogState loadCatalogSnapshotState(ICatalogMetaStore & store, const UUID & table_uuid, const String & root_key)
{
    auto root = loadRoot(store, table_uuid, root_key);
    CatalogSnapshotData data = std::move(root.data);
    const auto add_part = [&](auto & parts, const UUID & part_uuid, auto part)
    {
        if (!parts.emplace(part_uuid, std::move(part)).second)
            throw Exception(ErrorCodes::CORRUPTED_DATA, "The snapshot `{}` has part {} twice", root_key, part_uuid);
    };
    for (const auto & [partition_id, partition] : root.partitions)
    {
        const String key = CatalogSnapshotKeys::partition(table_uuid, partition.directory, partition_id);
        auto content = loadPartition(store, key, table_uuid, partition.checksum, root_key);
        if (content.partition_id != partition_id)
            throw Exception(ErrorCodes::CORRUPTED_DATA, "The snapshot object `{}` is of partition {}", key, content.partition_id);
        for (auto & part : content.active_parts)
            add_part(data.active_parts, part.part_uuid, std::move(part));
        for (auto & part : content.detached_parts)
            add_part(data.detached_parts, part.part_uuid, std::move(part));
        for (auto & removed : content.pending_removals)
            add_part(data.pending_removals, removed.part_uuid, std::move(removed));
    }

    return CatalogState::fromSnapshot(std::move(data));
}

CatalogState loadCatalogSnapshot(ICatalogMetaStore & store, const UUID & table_uuid, const CatalogSnapshotPointer & pointer)
{
    if (pointer.root.empty() || !pointer.checksum)
        throw Exception(ErrorCodes::CORRUPTED_DATA, "The snapshot pointer of table {} at position {} has no {}",
            table_uuid, pointer.position, pointer.root.empty() ? "root" : "checksum");

    auto state = loadCatalogSnapshotState(store, table_uuid, pointer.root);
    if (state.position() != pointer.position)
        throw Exception(ErrorCodes::CORRUPTED_DATA, "The snapshot `{}` is at position {}, its pointer says {}",
            pointer.root, *state.position(), pointer.position);
    if (state.checksum() != *pointer.checksum)
        throw Exception(ErrorCodes::CORRUPTED_DATA, "The state in the snapshot `{}` does not have the checksum of its pointer", pointer.root);
    return state;
}

WrittenCatalogSnapshot writeCatalogSnapshot(
    ICatalogMetaStore & store,
    const UUID & table_uuid,
    const CatalogState & state,
    UInt64 generation,
    const String & published_root,
    size_t retention)
{
    if (retention == 0)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "A snapshot of table {} with `snapshot_retention` 0", table_uuid);

    CatalogSnapshotRoot root;
    root.data = state.toSnapshotData();

    /// The maps are ordered by the part UUID, so the object of a partition depends on its content only.
    MapWithMemoryTracking<String, CatalogSnapshotPartition> partitions;
    const auto partition_of = [&](const String & partition_id) -> CatalogSnapshotPartition &
    {
        auto & partition = partitions[partition_id];
        partition.partition_id = partition_id;
        return partition;
    };
    for (auto & [_, part] : root.data.active_parts)
        partition_of(part.partition_id).active_parts.push_back(std::move(part));
    for (auto & [_, part] : root.data.detached_parts)
        partition_of(part.partition_id).detached_parts.push_back(std::move(part));
    for (auto & [_, removed] : root.data.pending_removals)
        partition_of(removed.partition_id).pending_removals.push_back(std::move(removed));
    root.data.active_parts.clear();
    root.data.detached_parts.clear();
    root.data.pending_removals.clear();

    std::optional<CatalogSnapshotRoot> published;
    if (!published_root.empty())
    {
        published = loadRoot(store, table_uuid, published_root);
        root.previous.push_back(CatalogSnapshotKeys::directoryNameOf(table_uuid, published_root));
        root.previous.insert(root.previous.end(), published->previous.begin(), published->previous.end());
        root.previous.resize(std::min(root.previous.size(), retention - 1));
    }

    WrittenCatalogSnapshot result;
    result.position = root.data.position;
    result.checksum = state.checksum();
    const String directory = CatalogSnapshotKeys::directoryName(result.position, generation);

    for (const auto & [partition_id, partition] : partitions)
    {
        const String bytes = partition.serialize(table_uuid);
        CatalogSnapshotRoot::Partition entry{.directory = directory, .checksum = checksumOf(bytes)};
        if (published)
        {
            const auto it = published->partitions.find(partition_id);
            if (it != published->partitions.end() && it->second.checksum == entry.checksum)
            {
                root.partitions.emplace(partition_id, it->second);
                ++result.partitions_reused;
                continue;
            }
        }
        writePartition(store, CatalogSnapshotKeys::partition(table_uuid, directory, partition_id), partition, table_uuid, bytes);
        root.partitions.emplace(partition_id, std::move(entry));
        ++result.partitions_written;
    }
    result.root = CatalogSnapshotKeys::root(table_uuid, directory);
    writeObject(store, result.root, root.serialize(table_uuid));

    /// The validation: what a node will load is what GC computed by replay, with the lists the checksum does not cover.
    CatalogSnapshotPointer pointer;
    pointer.position = result.position;
    pointer.root = result.root;
    pointer.checksum = result.checksum;
    const auto loaded = loadCatalogSnapshot(store, table_uuid, pointer);
    if (!loaded.sharedStateEquals(state) || loaded.pendingRemovals() != state.pendingRemovals() || loaded.finishedMutations() != state.finishedMutations())
        throw Exception(ErrorCodes::CORRUPTED_DATA, "The snapshot `{}` does not load as the state it was made from", result.root);
    return result;
}

size_t removeOldCatalogSnapshots(ICatalogMetaStore & store, const UUID & table_uuid, const CatalogSnapshotPointer & pointer, size_t retention)
{
    if (pointer.root.empty())
        return 0;

    SetWithMemoryTracking<String> used;
    const auto keep = [&](const String & root_key, const CatalogSnapshotRoot & root)
    {
        used.insert(root_key);
        for (const auto & [partition_id, partition] : root.partitions)
            used.insert(CatalogSnapshotKeys::partition(table_uuid, partition.directory, partition_id));
    };
    const auto current = loadRoot(store, table_uuid, pointer.root);
    keep(pointer.root, current);
    for (size_t i = 0; i < current.previous.size() && i + 1 < retention; ++i)
    {
        const String root_key = CatalogSnapshotKeys::root(table_uuid, current.previous[i]);
        /// It is gone if `snapshot_retention` was smaller before. The objects that only it used are garbage then.
        if (const auto bytes = store.get(root_key))
            keep(root_key, CatalogSnapshotRoot::parse(*bytes, table_uuid));
    }

    size_t removed = 0;
    for (const auto & key : store.listKeys(CatalogSnapshotKeys::table(table_uuid)))
    {
        if (CatalogSnapshotKeys::positionOfDirectory(CatalogSnapshotKeys::directoryNameOf(table_uuid, key)) > pointer.position
            || used.contains(key))
            continue;
        store.remove(key);
        ++removed;
    }
    return removed;
}

size_t removeAllCatalogSnapshots(ICatalogMetaStore & store, const UUID & table_uuid)
{
    return store.removeDirectory(CatalogSnapshotKeys::table(table_uuid));
}

}
