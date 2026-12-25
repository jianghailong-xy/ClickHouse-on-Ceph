#include <Storages/MergeTree/SharedCatalog/PartManifest.h>

#include <base/arithmeticOverflow.h>
#include <Common/Exception.h>

#include <cstring>

namespace DB
{
namespace ErrorCodes
{
    extern const int CORRUPTED_DATA;
    extern const int UNKNOWN_FORMAT_VERSION;
}
}

namespace DB::SharedCatalog::PartManifestFormat
{

namespace
{

constexpr char HEADER_MAGIC[4] = {'S', 'C', 'P', 'M'};
constexpr char FOOTER_MAGIC[4] = {'S', 'C', 'P', 'F'};

void putU32(String & out, UInt32 value)
{
    for (int i = 0; i < 4; ++i)
        out.push_back(static_cast<char>((value >> (8 * i)) & 0xFF));
}

void putU64(String & out, UInt64 value)
{
    for (int i = 0; i < 8; ++i)
        out.push_back(static_cast<char>((value >> (8 * i)) & 0xFF));
}

void putString(String & out, std::string_view value)
{
    putU64(out, value.size());
    out.append(value);
}

/// A bounds-checked reader: a corrupted length never reads outside of the buffer.
class Reader
{
public:
    explicit Reader(std::string_view data_) : data(data_) {}

    UInt32 u32()
    {
        UInt32 value = 0;
        for (int i = 0; i < 4; ++i)
            value |= static_cast<UInt32>(static_cast<unsigned char>(take(1)[0])) << (8 * i);
        return value;
    }

    UInt64 u64()
    {
        UInt64 value = 0;
        std::string_view bytes = take(8);
        for (int i = 0; i < 8; ++i)
            value |= static_cast<UInt64>(static_cast<unsigned char>(bytes[i])) << (8 * i);
        return value;
    }

    String string()
    {
        UInt64 length = u64();
        return String(take(length));
    }

    std::string_view take(UInt64 length)
    {
        if (length > data.size() - position)
            throw Exception(ErrorCodes::CORRUPTED_DATA, "Part manifest is truncated or corrupted: need {} bytes at offset {}, have {}",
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

void checkVersion(UInt32 version)
{
    if (version != VERSION)
        throw Exception(ErrorCodes::UNKNOWN_FORMAT_VERSION, "Unknown part manifest format version {}, expected {}", version, VERSION);
}

String encodeBlobRef(const ManifestBlobRef & ref)
{
    String out;
    putString(out, ref.blob_key);
    putString(out, ref.blob_namespace);
    putU64(out, ref.size);
    return out;
}

}

UInt64 checksum(std::string_view data)
{
    UInt64 hash = 0xcbf29ce484222325ULL;
    for (unsigned char c : data)
    {
        hash ^= c;
        hash = common::mulIgnoreOverflow(hash, 0x100000001b3ULL);
    }
    return hash;
}

ManifestBlobRef parseBlobRef(std::string_view value)
{
    Reader reader(value);
    ManifestBlobRef ref;
    ref.blob_key = reader.string();
    ref.blob_namespace = reader.string();
    ref.size = reader.u64();
    if (!reader.end())
        throw Exception(ErrorCodes::CORRUPTED_DATA, "Part manifest: trailing bytes after a blob reference");
    return ref;
}

String serialize(const PartManifest & manifest)
{
    String document(HEADER_MAGIC, sizeof(HEADER_MAGIC));
    putU32(document, VERSION);

    VectorWithMemoryTracking<ManifestIndexEntry> index;
    auto add = [&](ManifestEntryKind kind, const String & projection, const String & name, const String & value)
    {
        index.push_back({kind, projection, name, document.size(), value.size()});
        document += value;
    };

    for (const auto & [name, ref] : manifest.files)
        add(ManifestEntryKind::File, "", name, encodeBlobRef(ref));
    for (const auto & [projection, files] : manifest.projection_files)
        for (const auto & [name, ref] : files)
            add(ManifestEntryKind::ProjectionFile, projection, name, encodeBlobRef(ref));
    for (const auto & [name, content] : manifest.small_files)
        add(ManifestEntryKind::SmallFile, "", name, content);

    UInt64 body_checksum = checksum(document);
    UInt64 index_offset = document.size();

    String index_bytes;
    for (const auto & entry : index)
    {
        index_bytes.push_back(static_cast<char>(entry.kind));
        putString(index_bytes, entry.projection);
        putString(index_bytes, entry.name);
        putU64(index_bytes, entry.offset);
        putU64(index_bytes, entry.length);
    }
    document += index_bytes;

    putU64(document, index_offset);
    putU32(document, static_cast<UInt32>(index.size()));
    putU64(document, checksum(index_bytes));
    putU64(document, body_checksum);
    putU32(document, VERSION);
    document.append(FOOTER_MAGIC, sizeof(FOOTER_MAGIC));
    return document;
}

Footer parseFooter(std::string_view tail, UInt64 document_size)
{
    if (document_size < HEADER_SIZE + FOOTER_SIZE || tail.size() != FOOTER_SIZE)
        throw Exception(ErrorCodes::CORRUPTED_DATA, "Part manifest is too short: {} bytes", document_size);

    Reader reader(tail);
    Footer footer;
    footer.index_offset = reader.u64();
    footer.index_count = reader.u32();
    footer.index_checksum = reader.u64();
    footer.body_checksum = reader.u64();
    UInt32 version = reader.u32();
    std::string_view magic = reader.take(sizeof(FOOTER_MAGIC));
    if (magic != std::string_view(FOOTER_MAGIC, sizeof(FOOTER_MAGIC)))
        throw Exception(ErrorCodes::CORRUPTED_DATA, "Part manifest has no valid footer (incomplete or not a manifest)");
    checkVersion(version);
    if (footer.index_offset < HEADER_SIZE || footer.index_offset > document_size - FOOTER_SIZE)
        throw Exception(ErrorCodes::CORRUPTED_DATA, "Part manifest: index offset {} is out of range", footer.index_offset);
    return footer;
}

VectorWithMemoryTracking<ManifestIndexEntry> parseIndex(std::string_view index, const Footer & footer, UInt64 document_size)
{
    if (checksum(index) != footer.index_checksum)
        throw Exception(ErrorCodes::CORRUPTED_DATA, "Part manifest: index checksum mismatch");

    const UInt64 body_end = footer.index_offset;
    VectorWithMemoryTracking<ManifestIndexEntry> entries;
    Reader reader(index);
    for (UInt32 i = 0; i < footer.index_count; ++i)
    {
        ManifestIndexEntry entry;
        char kind = reader.take(1)[0];
        if (kind != 'f' && kind != 'p' && kind != 's')
            throw Exception(ErrorCodes::CORRUPTED_DATA, "Part manifest: unknown index entry kind {}", static_cast<int>(kind));
        entry.kind = static_cast<ManifestEntryKind>(kind);
        entry.projection = reader.string();
        entry.name = reader.string();
        entry.offset = reader.u64();
        entry.length = reader.u64();
        if (entry.offset < HEADER_SIZE || entry.offset > body_end || entry.length > body_end - entry.offset)
            throw Exception(ErrorCodes::CORRUPTED_DATA, "Part manifest: entry '{}' lies outside of the body (document size {})", entry.name, document_size);
        entries.push_back(std::move(entry));
    }
    if (!reader.end())
        throw Exception(ErrorCodes::CORRUPTED_DATA, "Part manifest: trailing bytes in the index");
    return entries;
}

PartManifest parse(std::string_view document)
{
    if (document.size() < HEADER_SIZE + FOOTER_SIZE)
        throw Exception(ErrorCodes::CORRUPTED_DATA, "Part manifest is too short: {} bytes", document.size());

    if (document.substr(0, sizeof(HEADER_MAGIC)) != std::string_view(HEADER_MAGIC, sizeof(HEADER_MAGIC)))
        throw Exception(ErrorCodes::CORRUPTED_DATA, "Part manifest has a wrong magic");
    Reader header(document.substr(sizeof(HEADER_MAGIC), 4));
    checkVersion(header.u32());

    Footer footer = parseFooter(document.substr(document.size() - FOOTER_SIZE), document.size());
    if (checksum(document.substr(0, footer.index_offset)) != footer.body_checksum)
        throw Exception(ErrorCodes::CORRUPTED_DATA, "Part manifest: body checksum mismatch");

    auto index_view = document.substr(footer.index_offset, document.size() - FOOTER_SIZE - footer.index_offset);
    PartManifest manifest;
    for (const auto & entry : parseIndex(index_view, footer, document.size()))
    {
        std::string_view value = document.substr(entry.offset, entry.length);
        switch (entry.kind)
        {
            case ManifestEntryKind::File:
                manifest.files.emplace(entry.name, parseBlobRef(value));
                break;
            case ManifestEntryKind::ProjectionFile:
                manifest.projection_files[entry.projection].emplace(entry.name, parseBlobRef(value));
                break;
            case ManifestEntryKind::SmallFile:
                manifest.small_files.emplace(entry.name, String(value));
                break;
        }
    }
    return manifest;
}

}
