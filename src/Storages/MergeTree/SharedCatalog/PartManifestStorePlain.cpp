#include <Storages/MergeTree/SharedCatalog/PartManifestStorePlain.h>

#include <Common/Exception.h>

#include <algorithm>

namespace DB
{
namespace ErrorCodes
{
    extern const int FILE_DOESNT_EXIST;
    extern const int CORRUPTED_DATA;
}
}

namespace DB::SharedCatalog
{

bool PartManifestStorePlain::create(const String & key, const PartManifest & manifest)
{
    return objects->putIfAbsent(key, PartManifestFormat::serialize(manifest));
}

PartManifest PartManifestStorePlain::read(const String & key)
{
    auto document = objects->get(key);
    if (!document)
        throw Exception(ErrorCodes::FILE_DOESNT_EXIST, "Part manifest {} does not exist", key);
    return PartManifestFormat::parse(*document);
}

VectorWithMemoryTracking<ManifestIndexEntry> PartManifestStorePlain::readIndex(const String & key, UInt64 & document_size)
{
    auto size = objects->size(key);
    if (!size)
        throw Exception(ErrorCodes::FILE_DOESNT_EXIST, "Part manifest {} does not exist", key);
    document_size = *size;
    if (document_size < PartManifestFormat::HEADER_SIZE + PartManifestFormat::FOOTER_SIZE)
        throw Exception(ErrorCodes::CORRUPTED_DATA, "Part manifest {} is too short: {} bytes", key, document_size);

    auto footer = PartManifestFormat::parseFooter(
        objects->getRange(key, document_size - PartManifestFormat::FOOTER_SIZE, PartManifestFormat::FOOTER_SIZE), document_size);
    UInt64 index_length = document_size - PartManifestFormat::FOOTER_SIZE - footer.index_offset;
    return PartManifestFormat::parseIndex(objects->getRange(key, footer.index_offset, index_length), footer, document_size);
}

MapWithMemoryTracking<String, String> PartManifestStorePlain::readSmallFiles(const String & key, const VectorWithMemoryTracking<String> & names)
{
    UInt64 document_size = 0;
    auto index = readIndex(key, document_size);

    MapWithMemoryTracking<String, String> result;
    for (const auto & entry : index)
    {
        if (entry.kind != ManifestEntryKind::SmallFile)
            continue;
        if (std::find(names.begin(), names.end(), entry.name) == names.end())
            continue;
        result.emplace(entry.name, objects->getRange(key, entry.offset, entry.length));
    }
    return result;
}

PartManifest PartManifestStorePlain::readFileList(const String & key)
{
    UInt64 document_size = 0;
    auto index = readIndex(key, document_size);

    PartManifest manifest;
    for (const auto & entry : index)
    {
        if (entry.kind == ManifestEntryKind::SmallFile)
            continue;
        auto ref = PartManifestFormat::parseBlobRef(objects->getRange(key, entry.offset, entry.length));
        if (entry.kind == ManifestEntryKind::File)
            manifest.files.emplace(entry.name, std::move(ref));
        else
            manifest.projection_files[entry.projection].emplace(entry.name, std::move(ref));
    }
    return manifest;
}

bool PartManifestStorePlain::exists(const String & key)
{
    return objects->size(key).has_value();
}

bool PartManifestStorePlain::remove(const String & key)
{
    return objects->remove(key);
}

}
