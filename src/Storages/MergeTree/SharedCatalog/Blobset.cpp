#include <Storages/MergeTree/SharedCatalog/Blobset.h>
#include <Storages/MergeTree/SharedCatalog/CatalogLogEntry.h>
#include <Storages/MergeTree/SharedCatalog/CatalogPaths.h>

#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Core/UUID.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>

namespace DB::FailPoints
{
    extern const char scmt_m_intent_after[];
}

namespace DB::ErrorCodes
{
    extern const int LOGICAL_ERROR;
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
    zkutil::ZooKeeper & keeper,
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
    keeper.multi(ops);
    fiu_do_on(FailPoints::scmt_m_intent_after, { throw Coordination::Exception(Coordination::Error::ZCONNECTIONLOSS); });
    return Blobset(id);
}

String Blobset::newBlobKey() const
{
    return toString(blobset_id) + "/" + toString(UUIDHelpers::generateV4());
}

String Blobset::manifestKey(const UUID & part) const
{
    return "manifests/" + toString(blobset_id) + "/" + toString(part);
}

String Blobset::journalKey() const
{
    return "journals/" + toString(blobset_id);
}

}
