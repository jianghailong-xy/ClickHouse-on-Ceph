#pragma once

#include <base/types.h>

#include <Common/MapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <string>
#include <string_view>

namespace DB::SharedCatalog
{

/// A reference to a blob that holds the contents of one part file (design section 5.3). `blob_namespace` is
/// `IObjectStorage::getObjectsNamespace` of the writer: the bucket, or on RADOS the data pool with the namespace of the tenant.
/// A manifest never refers to another namespace than that of its disk, which its writer and its readers check: blobs are not
/// shared across tenants but copied (design section 4.10).
struct ManifestBlobRef
{
    String blob_key;
    String blob_namespace;
    UInt64 size = 0;

    bool operator==(const ManifestBlobRef &) const = default;
};

/// An immutable description of a part, everything needed to load it. It does not contain the part name.
struct PartManifest
{
    /// Part files that are stored in blobs: file name to the blob reference.
    MapWithMemoryTracking<String, ManifestBlobRef> files;

    /// Files of projections: projection name, then file name.
    MapWithMemoryTracking<String, MapWithMemoryTracking<String, ManifestBlobRef>> projection_files;

    /// Small part files (`columns.txt`, `checksums.txt`, `count.txt`, ...) stored in the manifest itself.
    MapWithMemoryTracking<String, String> small_files;

    bool operator==(const PartManifest &) const = default;
};

/// The kind of an entry of the footer index.
enum class ManifestEntryKind : UInt8
{
    File = 'f',
    ProjectionFile = 'p',
    SmallFile = 's',
};

/// One record of the footer index. `offset` and `length` address the encoded value in the document, so that a reader
/// that has the index fetches one entry with one range read.
struct ManifestIndexEntry
{
    ManifestEntryKind kind = ManifestEntryKind::File;
    String projection; /// Only for `ProjectionFile`.
    String name;
    UInt64 offset = 0;
    UInt64 length = 0;
};

/// The binary document of the plain layout:
///
///     header   magic "SCPM", format version (UInt32 LE)
///     body     the encoded values: a blob reference (key, namespace, size) or the raw contents of a small file
///     index    one record per entry: kind, projection, name, offset, length
///     footer   fixed size: index offset, number of records, checksum of the index, checksum of header and body,
///              format version, magic "SCPF"
///
/// The checksums are 64-bit FNV-1a. A document is valid only if the footer is intact, so a truncated document, which is
/// what an interrupted non-atomic writer leaves, is rejected instead of being read as an empty or partial manifest.
namespace PartManifestFormat
{
    constexpr UInt32 VERSION = 1;
    constexpr size_t HEADER_SIZE = 8;
    constexpr size_t FOOTER_SIZE = 8 + 4 + 8 + 8 + 4 + 4;

    String serialize(const PartManifest & manifest);

    /// Parses and validates the whole document, including both checksums.
    PartManifest parse(std::string_view document);

    /// Parses the footer. `tail` must be the last `FOOTER_SIZE` bytes of a document of `document_size` bytes.
    struct Footer
    {
        UInt64 index_offset = 0;
        UInt32 index_count = 0;
        UInt64 index_checksum = 0;
        UInt64 body_checksum = 0;
    };
    Footer parseFooter(std::string_view tail, UInt64 document_size);

    /// Parses the index. `index` is the byte range `[footer.index_offset, document_size - FOOTER_SIZE)`.
    VectorWithMemoryTracking<ManifestIndexEntry> parseIndex(std::string_view index, const Footer & footer, UInt64 document_size);

    /// Encodes a blob reference the way both layouts store it: key, namespace, size.
    String encodeBlobRef(const ManifestBlobRef & ref);

    /// Decodes the value of a small file (the raw bytes) or of a blob reference.
    ManifestBlobRef parseBlobRef(std::string_view value);

    UInt64 checksum(std::string_view data);
}

}
