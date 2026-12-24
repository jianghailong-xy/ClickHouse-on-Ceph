#include <Storages/MergeTree/SharedCatalog/Blobset.h>
#include <Storages/MergeTree/SharedCatalog/CatalogKeeper.h>
#include <Storages/MergeTree/SharedCatalog/CatalogLogEntry.h>
#include <Storages/MergeTree/SharedCatalog/CatalogPaths.h>

#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Core/UUID.h>
#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>

namespace DB::ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int CORRUPTED_DATA;
    extern const int UNKNOWN_FORMAT_VERSION;
}

namespace DB::FailPoints
{
    extern const char scmt_intent_after_multi[];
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

UUID readCatalogUUID(ReadBuffer & in)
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

}

BlobsetRecord BlobsetRecord::parse(std::string_view data)
{
    BlobsetRecord result;
    result.state = Blobset::parseState(data);
    try
    {
        ReadBufferFromMemory in(data.data() + 2, data.size() - 2);
        readStringBinary(result.owner.node, in);
        readVarUInt(result.owner.incarnation, in);
        readStringBinary(result.owner.process, in);
        result.id = readCatalogUUID(in);
        result.table = readCatalogUUID(in);
        readStringBinary(result.kind, in);
        readStringBinary(result.storage, in);
        readStringBinary(result.objects_namespace, in);
        if (result.state == BlobsetState::Abandoned && !in.eof())
            readStringBinary(result.reason, in);
        if (!in.eof())
            throw Exception(ErrorCodes::CORRUPTED_DATA, "Blobset record has {} trailing bytes", in.available());
    }
    catch (const Exception & e)
    {
        if (e.code() == ErrorCodes::CORRUPTED_DATA)
            throw;
        throw Exception(ErrorCodes::CORRUPTED_DATA, "Malformed blobset record of {} bytes: {}", data.size(), e.message());
    }
    return result;
}

String BlobsetRecord::withState(std::string_view data, BlobsetState state, const String & reason)
{
    const auto current = parse(data);
    if (current.state == BlobsetState::Abandoned)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "An abandoned blobset {} never changes its state", current.id);
    String result(data);
    result[1] = static_cast<char>(state);
    if (state == BlobsetState::Abandoned)
    {
        WriteBufferFromString out(result, AppendModeTag{});
        writeStringBinary(reason, out);
        out.finalize();
    }
    return result;
}

Blobset::Intent Blobset::prepareIntent(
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

    /// Protocol §8.2.
    Intent intent;
    intent.root = root;
    intent.id = id;
    intent.record = record.str();
    intent.ops.emplace_back(zkutil::makeCreateRequest(CatalogPaths::blobsetPath(root, id), intent.record, zkutil::CreateMode::Persistent));
    intent.ops.emplace_back(zkutil::makeCreateRequest(CatalogPaths::blobsetRefsPath(root, id), "", zkutil::CreateMode::Persistent));
    intent.ops.emplace_back(zkutil::makeCreateRequest(CatalogPaths::nodeAttemptPath(root, registry.nodeId(), id), attempt.str(), zkutil::CreateMode::Persistent));

    /// Tracked from before the intent is sent (protocol section 8.3), so the self-cleanup of this process never
    /// abandons the attempt while it is being created.
    intent.tracking = registry.ownRecords()->trackAttempt(id);
    return intent;
}

Blobset Blobset::fromAppliedIntent(Intent intent)
{
    return Blobset(intent.id, std::move(intent.root), std::move(intent.record), std::move(intent.tracking));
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
    /// On an unknown outcome, propagate the error. A fresh call always chooses a new UUID.
    auto intent = prepareIntent(root, registry, table, kind, storage, blob_namespace);
    try
    {
        catalogMulti(CatalogWriteId::MIntent, keeper, intent.ops);
    }
    catch (...)
    {
        /// The writer gives up on this UUID. A Keeper error with a definite outcome (`ZNONODE`, `ZNODEEXISTS`) means
        /// not applied; anything else may apply later with nobody tracking it, and only the self-cleanup ends it
        /// while this process is alive.
        intent.tracking.reset();
        if (!currentExceptionIsDefinitiveKeeperError())
            registry.ownRecords()->notifyUnknownOutcome();
        throw;
    }

    /// The intent applied and the attempt is not handed to the writer yet: the window that the tracking protects.
    FailPointInjection::pauseFailPoint(FailPoints::scmt_intent_after_multi);
    return fromAppliedIntent(std::move(intent));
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

UUID Blobset::blobsetOfBlobKey(std::string_view blob_key)
{
    /// `<blobset_uuid>/<blob_uuid>`
    constexpr size_t uuid_length = 36;
    UUID blobset;
    UUID blob;
    if (blob_key.size() != 2 * uuid_length + 1 || blob_key[uuid_length] != '/'
        || !tryParse(blobset, blob_key.substr(0, uuid_length)) || !tryParse(blob, blob_key.substr(uuid_length + 1)))
        throw Exception(ErrorCodes::CORRUPTED_DATA, "The blob key {} does not name a blobset", blob_key);
    return blobset;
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
