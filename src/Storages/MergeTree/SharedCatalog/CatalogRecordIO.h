#pragma once

#include <Storages/MergeTree/SharedCatalog/CatalogLogEntry.h>

#include <Common/Exception.h>
#include <Core/UUID.h>
#include <IO/ReadBufferFromMemory.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>

#include <string_view>

namespace DB::ErrorCodes
{
    extern const int CORRUPTED_DATA;
    extern const int UNKNOWN_FORMAT_VERSION;
}

/// Helpers of the binary records of the catalog outside of `T/log` (protocol specification, Appendix A).
namespace DB::SharedCatalog
{

inline void writeCatalogUUID(const UUID & value, WriteBuffer & out)
{
    writeBinaryLittleEndian(UUIDHelpers::getHighBytes(value), out);
    writeBinaryLittleEndian(UUIDHelpers::getLowBytes(value), out);
}

inline UUID readCatalogUUID(ReadBuffer & in)
{
    UInt64 high = 0;
    UInt64 low = 0;
    readBinaryLittleEndian(high, in);
    readBinaryLittleEndian(low, in);
    UUID value;
    UUIDHelpers::getHighBytes(value) = high;
    UUIDHelpers::getLowBytes(value) = low;
    return value;
}

/// Parses a record, whose first byte is the format version, with `parse`, and turns every error of a malformed payload into
/// `CORRUPTED_DATA`. Throws `UNKNOWN_FORMAT_VERSION` for another format version (fail closed).
template <typename F>
auto parseCatalogRecord(std::string_view data, const char * what, F && parse)
{
    if (data.empty())
        throw Exception(ErrorCodes::CORRUPTED_DATA, "Empty {}", what);
    if (static_cast<UInt8>(data[0]) != CATALOG_FORMAT_VERSION)
        throw Exception(ErrorCodes::UNKNOWN_FORMAT_VERSION, "Unsupported format version {} of {} (fail closed)",
            static_cast<UInt32>(static_cast<UInt8>(data[0])), what);
    try
    {
        ReadBufferFromMemory in(data.data() + 1, data.size() - 1);
        auto result = parse(in);
        if (!in.eof())
            throw Exception(ErrorCodes::CORRUPTED_DATA, "{} has {} trailing bytes", what, in.available());
        return result;
    }
    catch (const Exception & e)
    {
        if (e.code() == ErrorCodes::CORRUPTED_DATA)
            throw;
        throw Exception(ErrorCodes::CORRUPTED_DATA, "Malformed {} of {} bytes: {}", what, data.size(), e.message());
    }
}

}
