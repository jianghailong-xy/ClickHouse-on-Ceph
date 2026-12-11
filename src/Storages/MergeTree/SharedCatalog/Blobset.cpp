#include <Storages/MergeTree/SharedCatalog/Blobset.h>
#include <Storages/MergeTree/SharedCatalog/CatalogKeeper.h>
#include <Storages/MergeTree/SharedCatalog/CatalogLogEntry.h>
#include <Storages/MergeTree/SharedCatalog/CatalogPaths.h>

#include <Common/Exception.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Core/UUID.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>

namespace DB::ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int CORRUPTED_DATA;
    extern const int UNKNOWN_FORMAT_VERSION;
}

namespace DB::SharedCatalog
{

namespace
{

void writeCatalogUUID(const UUID & value, WriteBuffer & out)
{
    writeBinaryLittleEndian(UUIDHelpers::getHighBytes(value), out);
    writeBinaryLittleEndian(UUIDHelpers::getLowBytes(value), out);
}

}

Blobset Blobset::create(
    ZooKeeperWithFaultInjection & keeper,
    const String & root,
    const NodeRegistry & registry,
    const UUID & table,
    const String & kind,
    const String & storage,
    const String & blob_namespace)
{
    if (!registry.incarnation())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot create a blobset before registering its owner");

    const auto id = UUIDHelpers::generateV4();
    WriteBufferFromOwnString record;
    writeChar(static_cast<char>(CATALOG_FORMAT_VERSION), record);
    writeChar('W', record);
    writeStringBinary(registry.nodeId(), record);
    writeVarUInt(registry.incarnation(), record);
    writeStringBinary(registry.processId(), record);
    writeCatalogUUID(id, record);
    writeCatalogUUID(table, record);
    writeStringBinary(kind, record);
    writeStringBinary(storage, record);
    writeStringBinary(blob_namespace, record);

    WriteBufferFromOwnString attempt;
    writeChar(static_cast<char>(CATALOG_FORMAT_VERSION), attempt);
    writeCatalogUUID(table, attempt);

    /// Protocol §8.2. On an unknown outcome, propagate the error. A fresh call always chooses a new UUID.
    Coordination::Requests ops;
    ops.emplace_back(zkutil::makeCreateRequest(CatalogPaths::blobsetPath(root, id), record.str(), zkutil::CreateMode::Persistent));
    ops.emplace_back(zkutil::makeCreateRequest(CatalogPaths::blobsetRefsPath(root, id), "", zkutil::CreateMode::Persistent));
    ops.emplace_back(zkutil::makeCreateRequest(CatalogPaths::nodeAttemptPath(root, registry.nodeId(), id), attempt.str(), zkutil::CreateMode::Persistent));
    catalogMulti(CatalogWriteId::MIntent, keeper, ops);
    return Blobset(id, record.str());
}

Blobset Blobset::create(
    zkutil::ZooKeeper & keeper,
    const String & root,
    const NodeRegistry & registry,
    const UUID & table,
    const String & kind,
    const String & storage,
    const String & blob_namespace)
{
    zkutil::ZooKeeperPtr non_owning(&keeper, [](zkutil::ZooKeeper *) {});
    ZooKeeperWithFaultInjection wrapper(non_owning);
    return create(wrapper, root, registry, table, kind, storage, blob_namespace);
}

String Blobset::newBlobKey() const
{
    return toString(blobset_id) + "/" + toString(UUIDHelpers::generateV4());
}

String Blobset::manifestKey(const UUID & blobset, const UUID & part)
{
    return "manifests/" + toString(blobset) + "/" + toString(part);
}

String Blobset::journalKey() const
{
    return "journals/" + toString(blobset_id);
}

String Blobset::recordWithState(BlobsetState state, const String & reason) const
{
    chassert(record.size() > 2);
    String result = record;
    result[1] = static_cast<char>(state);
    if (state == BlobsetState::Abandoned)
    {
        WriteBufferFromString out(result, AppendModeTag{});
        writeStringBinary(reason, out);
        out.finalize();
    }
    return result;
}

BlobsetState Blobset::parseState(std::string_view data)
{
    if (data.size() < 2)
        throw Exception(ErrorCodes::CORRUPTED_DATA, "Blobset record of {} bytes is too short", data.size());
    if (static_cast<UInt8>(data[0]) != CATALOG_FORMAT_VERSION)
        throw Exception(ErrorCodes::UNKNOWN_FORMAT_VERSION, "Unsupported format version {} of a blobset record", static_cast<UInt32>(static_cast<UInt8>(data[0])));
    switch (data[1])
    {
        case static_cast<char>(BlobsetState::Writing):
        case static_cast<char>(BlobsetState::Committed):
        case static_cast<char>(BlobsetState::Abandoned):
        case static_cast<char>(BlobsetState::Deleting):
            return static_cast<BlobsetState>(data[1]);
        default:
            throw Exception(ErrorCodes::CORRUPTED_DATA, "Unknown blobset state `{}`", data[1]);
    }
}

}
