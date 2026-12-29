#include <Storages/MergeTree/SharedCatalog/PartManifestStoreRados.h>

#include <Storages/MergeTree/SharedCatalog/PartManifestStorePlain.h>
#include <Common/Exception.h>

#include <string_view>

namespace DB
{
namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int CORRUPTED_DATA;
    extern const int FILE_DOESNT_EXIST;
    extern const int UNKNOWN_FORMAT_VERSION;
}
}

namespace DB::SharedCatalog
{

namespace
{

constexpr UInt32 FORMAT_VERSION = 1;
constexpr char HEADER_KEY[] = "h";
constexpr char INLINE_TAG = 'I';
constexpr char PAYLOAD_TAG = 'P';
constexpr size_t MAX_ENTRIES_PER_CREATE = 1000;
constexpr size_t MAX_BYTES_PER_CREATE = PartManifestStoreRados::MAX_BYTES_PER_CREATE;
constexpr size_t PAYLOAD_REF_SIZE = 1 + 8 + 8;
constexpr size_t HEADER_VALUE_SIZE = 4 + 4 + 8;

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

UInt32 readU32(std::string_view data, size_t offset)
{
    UInt32 value = 0;
    for (int i = 0; i < 4; ++i)
        value |= static_cast<UInt32>(static_cast<unsigned char>(data[offset + i])) << (8 * i);
    return value;
}

UInt64 readU64(std::string_view data, size_t offset)
{
    UInt64 value = 0;
    for (int i = 0; i < 8; ++i)
        value |= static_cast<UInt64>(static_cast<unsigned char>(data[offset + i])) << (8 * i);
    return value;
}

[[noreturn]] void throwCorrupted(const String & key, const String & message)
{
    throw Exception(ErrorCodes::CORRUPTED_DATA, "Omap part manifest {}: {}", key, message);
}

void requireNativeMaps(const ICatalogMetaStore & store)
{
    if (!store.hasNativeMaps())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The omap manifest layout needs a meta store with native maps");
}

String encodeInline(const String & contents)
{
    String value;
    value.push_back(INLINE_TAG);
    value += contents;
    return value;
}

String encodePayloadRef(UInt64 offset, UInt64 length)
{
    String value;
    value.push_back(PAYLOAD_TAG);
    putU64(value, offset);
    putU64(value, length);
    return value;
}

String encodeHeader(UInt32 key_count, UInt64 checksum)
{
    String value;
    putU32(value, FORMAT_VERSION);
    putU32(value, key_count);
    putU64(value, checksum);
    return value;
}

struct Header
{
    UInt32 version = 0;
    UInt32 key_count = 0;
    UInt64 checksum = 0;
};

Header parseHeader(const String & key, const String & value)
{
    if (value.size() != HEADER_VALUE_SIZE)
        throwCorrupted(key, "header `h` has the wrong size");
    Header header;
    header.version = readU32(value, 0);
    header.key_count = readU32(value, 4);
    header.checksum = readU64(value, 8);
    if (header.version != FORMAT_VERSION)
        throw Exception(ErrorCodes::UNKNOWN_FORMAT_VERSION, "Unknown omap part manifest format version {}, expected {}",
            header.version, FORMAT_VERSION);
    return header;
}

UInt64 checksumOf(const CatalogMap & entries, const String & payload)
{
    String material;
    for (const auto & [name, value] : entries)
    {
        if (name == HEADER_KEY)
            continue;
        putU64(material, name.size());
        material += name;
        putU64(material, value.size());
        material += value;
    }
    putU64(material, payload.size());
    material += payload;
    return PartManifestFormat::checksum(material);
}

size_t entryBytes(const String & name, const String & value)
{
    return name.size() + value.size();
}

bool fitsCreate(const CatalogMap & entries)
{
    if (entries.size() > MAX_ENTRIES_PER_CREATE)
        return false;
    size_t bytes = 0;
    for (const auto & [name, value] : entries)
    {
        bytes += entryBytes(name, value);
        if (bytes > MAX_BYTES_PER_CREATE)
            return false;
    }
    return true;
}

CatalogMap takeCreateBatch(CatalogMap & remaining)
{
    CatalogMap batch;
    size_t bytes = 0;
    for (auto it = remaining.begin(); it != remaining.end();)
    {
        const size_t add = entryBytes(it->first, it->second);
        if (!batch.empty() && (batch.size() >= MAX_ENTRIES_PER_CREATE || bytes + add > MAX_BYTES_PER_CREATE))
            break;
        bytes += add;
        batch.emplace(it->first, it->second);
        it = remaining.erase(it);
    }
    return batch;
}

void requirePresent(ICatalogMetaStore & store, const String & key)
{
    if (!store.size(key))
        throw Exception(ErrorCodes::FILE_DOESNT_EXIST, "Part manifest {} does not exist", key);
}

Header headerFrom(ICatalogMetaStore & store, const String & key, const CatalogMap & entries)
{
    const auto it = entries.find(HEADER_KEY);
    if (it == entries.end())
    {
        /// `mapRead` of a missing object is empty, the same as an incomplete object without `h`.
        requirePresent(store, key);
        throwCorrupted(key, "incomplete: missing header `h`");
    }
    return parseHeader(key, it->second);
}

String loadPayload(ICatalogMetaStore & store, const String & key)
{
    const auto payload_size = store.size(key);
    if (!payload_size)
        throw Exception(ErrorCodes::FILE_DOESNT_EXIST, "Part manifest {} does not exist", key);
    return *payload_size ? store.getRange(key, 0, *payload_size) : String{};
}

bool isPayloadRef(const String & value)
{
    return !value.empty() && value[0] == PAYLOAD_TAG;
}

String decodeSmallFile(const String & key, const String & name, const String & value, std::string_view payload)
{
    if (value.empty())
        throwCorrupted(key, "small file `" + name + "` has an empty value");
    if (value[0] == INLINE_TAG)
        return value.substr(1);
    if (value[0] != PAYLOAD_TAG || value.size() != PAYLOAD_REF_SIZE)
        throwCorrupted(key, "small file `" + name + "` has a malformed value");
    const UInt64 offset = readU64(value, 1);
    const UInt64 length = readU64(value, 9);
    if (offset > payload.size() || length > payload.size() - offset)
        throwCorrupted(key, "small file `" + name + "` lies outside of the payload");
    return String(payload.substr(offset, length));
}

void parseFileKey(const String & key, const String & omap_key, PartManifest & manifest, const String & value)
{
    if (omap_key.size() < 3 || omap_key[1] != '/')
        throwCorrupted(key, "unknown omap key `" + omap_key + "`");
    const auto ref = PartManifestFormat::parseBlobRef(value);
    if (omap_key[0] == 'f')
    {
        manifest.files.emplace(omap_key.substr(2), ref);
        return;
    }
    if (omap_key[0] != 'p')
        throwCorrupted(key, "unknown omap key `" + omap_key + "`");
    const auto split = omap_key.find('/', 2);
    if (split == String::npos || split == 2 || split + 1 == omap_key.size())
        throwCorrupted(key, "malformed projection key `" + omap_key + "`");
    manifest.projection_files[omap_key.substr(2, split - 2)].emplace(omap_key.substr(split + 1), ref);
}

}

PartManifestStoreRados::PartManifestStoreRados(std::shared_ptr<ICatalogMetaStore> store_, UInt64 inline_value_max_bytes_)
    : store(std::move(store_))
    , inline_value_max_bytes(inline_value_max_bytes_)
{
    requireNativeMaps(*store);
}

bool PartManifestStoreRados::create(const String & key, const PartManifest & manifest)
{
    CatalogMap entries;
    String payload;

    for (const auto & [name, ref] : manifest.files)
        entries.emplace("f/" + name, PartManifestFormat::encodeBlobRef(ref));
    for (const auto & [projection, files] : manifest.projection_files)
        for (const auto & [name, ref] : files)
            entries.emplace("p/" + projection + "/" + name, PartManifestFormat::encodeBlobRef(ref));
    for (const auto & [name, contents] : manifest.small_files)
    {
        if (contents.size() <= inline_value_max_bytes)
            entries.emplace("s/" + name, encodeInline(contents));
        else
        {
            entries.emplace("s/" + name, encodePayloadRef(payload.size(), contents.size()));
            payload += contents;
        }
    }

    const UInt32 key_count = static_cast<UInt32>(entries.size());
    const String header = encodeHeader(key_count, checksumOf(entries, payload));

    CatalogMap with_header = entries;
    with_header.emplace(HEADER_KEY, header);
    if (fitsCreate(with_header))
        return store->mapCreate(key, with_header, payload);

    CatalogMap remaining = entries;
    CatalogMap first = takeCreateBatch(remaining);
    if (!store->mapCreate(key, first, payload))
        return false;
    if (!remaining.empty())
        store->mapAppend(key, remaining);
    store->mapAppend(key, {{HEADER_KEY, header}});
    return true;
}

PartManifest PartManifestStoreRados::read(const String & key)
{
    const CatalogMap entries = store->mapRead(key, std::nullopt);
    const Header header = headerFrom(*store, key, entries);
    if (entries.size() - 1 != header.key_count)
        throwCorrupted(key, "header key count does not match the omap");
    const String payload = loadPayload(*store, key);
    if (checksumOf(entries, payload) != header.checksum)
        throwCorrupted(key, "checksum mismatch");

    PartManifest manifest;
    for (const auto & [omap_key, value] : entries)
    {
        if (omap_key == HEADER_KEY)
            continue;
        if (omap_key.starts_with("s/") && omap_key.size() > 2)
            manifest.small_files.emplace(omap_key.substr(2), decodeSmallFile(key, omap_key.substr(2), value, payload));
        else
            parseFileKey(key, omap_key, manifest, value);
    }
    return manifest;
}

MapWithMemoryTracking<String, String> PartManifestStoreRados::readSmallFiles(const String & key, const VectorWithMemoryTracking<String> & names)
{
    VectorWithMemoryTracking<String> omap_keys;
    omap_keys.reserve(names.size() + 1);
    omap_keys.push_back(HEADER_KEY);
    for (const auto & name : names)
        omap_keys.push_back("s/" + name);
    const CatalogMap entries = store->mapRead(key, omap_keys);
    headerFrom(*store, key, entries);

    bool need_payload = false;
    for (const auto & name : names)
    {
        const auto it = entries.find("s/" + name);
        if (it != entries.end() && isPayloadRef(it->second))
            need_payload = true;
    }
    const String payload = need_payload ? loadPayload(*store, key) : String{};

    MapWithMemoryTracking<String, String> result;
    for (const auto & name : names)
    {
        const auto it = entries.find("s/" + name);
        if (it == entries.end())
            continue;
        result.emplace(name, decodeSmallFile(key, name, it->second, payload));
    }
    return result;
}

PartManifest PartManifestStoreRados::readFileList(const String & key)
{
    const CatalogMap entries = store->mapRead(key, std::nullopt);
    const Header header = headerFrom(*store, key, entries);
    if (entries.size() - 1 != header.key_count)
        throwCorrupted(key, "header key count does not match the omap");

    PartManifest manifest;
    for (const auto & [omap_key, value] : entries)
    {
        if (omap_key == HEADER_KEY || (omap_key.starts_with("s/") && omap_key.size() > 2))
            continue;
        parseFileKey(key, omap_key, manifest, value);
    }
    return manifest;
}

bool PartManifestStoreRados::exists(const String & key)
{
    return store->size(key).has_value();
}

bool PartManifestStoreRados::remove(const String & key)
{
    return store->remove(key);
}

PartManifestStorePtr createPartManifestStore(std::shared_ptr<ICatalogMetaStore> store, UInt64 inline_value_max_bytes)
{
    if (store->hasNativeMaps())
        return std::make_shared<PartManifestStoreRados>(std::move(store), inline_value_max_bytes);
    return std::make_shared<PartManifestStorePlain>(std::move(store));
}

}
