#include <Storages/MergeTree/SharedCatalog/BucketMap.h>
#include <Storages/MergeTree/SharedCatalog/CatalogKeeper.h>

#include <Storages/MergeTree/SharedCatalog/CatalogLogEntry.h>
#include <Storages/MergeTree/SharedCatalog/ReaderRegistration.h>

#include <Common/Exception.h>
#include <Common/SetWithMemoryTracking.h>
#include <Common/ZooKeeper/IKeeper.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/ZooKeeper.h>

#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>

#include <fmt/format.h>

#include <algorithm>
#include <limits>

namespace DB
{
namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int CORRUPTED_DATA;
    extern const int LOGICAL_ERROR;
    extern const int UNKNOWN_FORMAT_VERSION;
}
}

namespace DB::SharedCatalog
{

namespace
{

constexpr UInt8 FORMAT_VERSION_U8 = static_cast<UInt8>(CATALOG_FORMAT_VERSION);
constexpr char KIND_MAP = 'M';
constexpr char KIND_SHARED = 'S';
/// Bounds that a parser checks before it allocates, so that corrupted data cannot ask for an absurd allocation.
constexpr UInt64 MAX_BUCKET_COUNT = 1 << 16;
constexpr UInt64 MAX_SHARDS = 1 << 16;
constexpr size_t MAX_NAME_LENGTH = 128;

void putVarUint(String & out, UInt64 value)
{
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

void writeUUIDBinaryForCatalog(String & out, const UUID & uuid)
{
    for (UInt64 half : {UUIDHelpers::getHighBytes(uuid), UUIDHelpers::getLowBytes(uuid)})
        for (size_t i = 0; i < 8; ++i)
            out.push_back(static_cast<char>((half >> (8 * i)) & 0xFF));
}

/// The reader of the encodings of protocol Appendix A: every failure is `CORRUPTED_DATA` (fail closed).
class WireReader
{
public:
    WireReader(std::string_view data_, const char * what_) : data(data_), what(what_)
    {
    }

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
            const UInt8 byte = u8();
            if (shift >= 64 || (byte & 0x7F) > (shift < 63 ? std::numeric_limits<UInt64>::max() >> shift : 1))
                throw Exception(ErrorCodes::CORRUPTED_DATA, "Catalog {}: varint overflows UInt64", what);
            value |= static_cast<UInt64>(byte & 0x7F) << shift;
            if (!(byte & 0x80))
                return value;
            shift += 7;
        }
    }

    /// A count of items of at least `min_item_bytes` bytes each, bounded by `max` and by the remaining bytes.
    UInt64 count(UInt64 max, UInt64 min_item_bytes)
    {
        const UInt64 value = varUint();
        if (value > max || value * min_item_bytes > remaining())
            throw Exception(ErrorCodes::CORRUPTED_DATA, "Catalog {}: count {} is out of bounds", what, value);
        return value;
    }

    String string()
    {
        return String(take(varUint()));
    }

    /// 16 bytes: the high and the low 8 bytes, each little-endian (protocol Appendix A).
    UUID uuid()
    {
        const std::string_view bytes = take(16);
        UInt64 high = 0;
        UInt64 low = 0;
        for (size_t i = 0; i < 8; ++i)
        {
            high |= static_cast<UInt64>(static_cast<UInt8>(bytes[i])) << (8 * i);
            low |= static_cast<UInt64>(static_cast<UInt8>(bytes[8 + i])) << (8 * i);
        }
        UUID result;
        UUIDHelpers::getHighBytes(result) = high;
        UUIDHelpers::getLowBytes(result) = low;
        return result;
    }

    void checkFormatVersion()
    {
        const UInt8 version = u8();
        if (version != FORMAT_VERSION_U8)
            throw Exception(
                ErrorCodes::UNKNOWN_FORMAT_VERSION,
                "Catalog {} has format version {}, this server supports {} (the table cannot be served, fail closed)",
                what, static_cast<Int32>(version), static_cast<Int32>(FORMAT_VERSION_U8));
    }

    void checkEnd() const
    {
        if (position != data.size())
            throw Exception(ErrorCodes::CORRUPTED_DATA, "Catalog {}: trailing bytes", what);
    }

    size_t remaining() const { return data.size() - position; }

private:
    std::string_view take(UInt64 length)
    {
        if (length > remaining())
            throw Exception(
                ErrorCodes::CORRUPTED_DATA,
                "Catalog {} is truncated or corrupted: need {} bytes at offset {}, have {}",
                what, length, position, remaining());
        std::string_view slice = data.substr(position, length);
        position += length;
        return slice;
    }

    std::string_view data;
    const char * what;
    size_t position = 0;
};

bool isPowerOfTwo(UInt64 value)
{
    return value != 0 && (value & (value - 1)) == 0;
}

void serializeMapBody(String & out, const BucketMap & map)
{
    putVarUint(out, map.epoch);
    writeUUIDBinaryForCatalog(out, map.change_id);
    putVarUint(out, map.shards.size());
    for (const auto & shard : map.shards)
    {
        putString(out, shard.name);
        putVarUint(out, shard.replicas.size());
        for (const auto & replica : shard.replicas)
            putString(out, replica);
    }
    putVarUint(out, map.assignment.size());
    for (const UInt32 shard_index : map.assignment)
        putVarUint(out, shard_index);
}

BucketMap parseMapBody(WireReader & reader)
{
    BucketMap map;
    map.epoch = reader.varUint();
    map.change_id = reader.uuid();
    const UInt64 shard_count = reader.count(MAX_SHARDS, 2);
    map.shards.reserve(shard_count);
    for (UInt64 i = 0; i < shard_count; ++i)
    {
        BucketMapShard shard;
        shard.name = reader.string();
        const UInt64 replica_count = reader.count(std::numeric_limits<UInt32>::max(), 1);
        shard.replicas.reserve(replica_count);
        for (UInt64 r = 0; r < replica_count; ++r)
            shard.replicas.push_back(reader.string());
        map.shards.push_back(std::move(shard));
    }
    const UInt64 bucket_count = reader.count(MAX_BUCKET_COUNT, 1);
    map.assignment.reserve(bucket_count);
    for (UInt64 b = 0; b < bucket_count; ++b)
    {
        const UInt64 shard_index = reader.varUint();
        if (shard_index >= shard_count)
            throw Exception(ErrorCodes::CORRUPTED_DATA,
                "Catalog bucket map: bucket {} names shard {}, the map has {} shards", b, shard_index, shard_count);
        map.assignment.push_back(static_cast<UInt32>(shard_index));
    }
    map.validate();
    return map;
}

[[noreturn]] void throwCorrupted(const String & message)
{
    throw Exception(ErrorCodes::CORRUPTED_DATA, "Catalog bucket map is invalid: {}", message);
}

String sharedBucketMapsPath(const String & catalog_root)
{
    return catalog_root + "/bucket_maps";
}

String sharedBucketMapPath(const String & catalog_root, const String & shared_name)
{
    return sharedBucketMapsPath(catalog_root) + "/" + shared_name;
}

LoadedBucketMap readMapNode(ZooKeeperWithFaultInjection & zk, const String & path, const String & shared_name)
{
    Coordination::Stat stat;
    const String data = zk.get(path, &stat);
    LoadedBucketMap result;
    result.map = std::make_shared<const BucketMap>(BucketMap::parse(data));
    result.path = path;
    result.shared_name = shared_name;
    result.version = stat.version;
    return result;
}

}

const BucketMapShard & BucketMap::shardOfBucket(UInt64 bucket) const
{
    if (bucket >= assignment.size())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Bucket {} is out of range, the table has {} buckets", bucket, assignment.size());
    return shards[assignment[bucket]];
}

std::optional<size_t> BucketMap::findShard(const String & shard_name) const
{
    for (size_t i = 0; i < shards.size(); ++i)
        if (shards[i].name == shard_name)
            return i;
    return std::nullopt;
}

bool BucketMap::isServedBy(UInt64 bucket, const String & node_id) const
{
    const auto & replicas = shardOfBucket(bucket).replicas;
    return replicas.empty() || std::find(replicas.begin(), replicas.end(), node_id) != replicas.end();
}

VectorWithMemoryTracking<UInt8> BucketMap::servedBuckets(const String & node_id) const
{
    VectorWithMemoryTracking<UInt8> served_by_shard(shards.size());
    for (size_t i = 0; i < shards.size(); ++i)
    {
        const auto & replicas = shards[i].replicas;
        served_by_shard[i] = replicas.empty() || std::find(replicas.begin(), replicas.end(), node_id) != replicas.end();
    }
    VectorWithMemoryTracking<UInt8> result(assignment.size());
    for (UInt64 bucket = 0; bucket < assignment.size(); ++bucket)
        result[bucket] = served_by_shard[assignment[bucket]];
    return result;
}

VectorWithMemoryTracking<UInt64> BucketMap::bucketsOfShard(const String & shard_name) const
{
    VectorWithMemoryTracking<UInt64> result;
    const auto index = findShard(shard_name);
    if (!index)
        return result;
    for (UInt64 bucket = 0; bucket < assignment.size(); ++bucket)
        if (assignment[bucket] == *index)
            result.push_back(bucket);
    return result;
}

void BucketMap::validate() const
{
    if (epoch == 0)
        throwCorrupted("epoch 0 (epochs start at 1)");
    if (!isPowerOfTwo(assignment.size()) || assignment.size() > MAX_BUCKET_COUNT)
        throwCorrupted(fmt::format("bucket_count {} is not a power of two up to {}", assignment.size(), MAX_BUCKET_COUNT));
    if (shards.empty())
        throwCorrupted("no shards");
    if (shards.size() > MAX_SHARDS)
        throwCorrupted(fmt::format("{} shards, at most {}", shards.size(), MAX_SHARDS));

    SetWithMemoryTracking<String> names;
    SetWithMemoryTracking<String> replicas;
    for (const auto & shard : shards)
    {
        if (!isValidBucketMapName(shard.name))
            throwCorrupted(fmt::format("invalid shard name '{}'", shard.name));
        if (!names.insert(shard.name).second)
            throwCorrupted(fmt::format("duplicate shard '{}'", shard.name));
        for (const auto & replica : shard.replicas)
        {
            if (replica.empty())
                throwCorrupted(fmt::format("empty replica in shard '{}'", shard.name));
            if (!replicas.insert(replica).second)
                throwCorrupted(fmt::format("node '{}' is a replica of two shards", replica));
        }
    }
    for (UInt64 bucket = 0; bucket < assignment.size(); ++bucket)
        if (assignment[bucket] >= shards.size())
            throwCorrupted(fmt::format("bucket {} names shard {}, the map has {} shards", bucket, assignment[bucket], shards.size()));
}

String BucketMap::serialize() const
{
    validate();
    String out;
    out.push_back(static_cast<char>(FORMAT_VERSION_U8));
    out.push_back(KIND_MAP);
    serializeMapBody(out, *this);
    return out;
}

BucketMap BucketMap::parse(std::string_view data)
{
    WireReader reader(data, "bucket map");
    reader.checkFormatVersion();
    const char kind = static_cast<char>(reader.u8());
    if (kind != KIND_MAP)
        throw Exception(ErrorCodes::CORRUPTED_DATA, "Catalog bucket map: unexpected kind '{}', expected a map", kind);
    BucketMap map = parseMapBody(reader);
    reader.checkEnd();
    return map;
}

BucketMap makeInitialBucketMap(UInt64 bucket_count, VectorWithMemoryTracking<BucketMapShard> shards)
{
    if (!isPowerOfTwo(bucket_count) || bucket_count > MAX_BUCKET_COUNT)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "`bucket_count` must be a power of two up to {}, got {}", MAX_BUCKET_COUNT, bucket_count);
    if (shards.empty())
        shards.push_back(BucketMapShard{.name = String(INITIAL_BUCKET_MAP_SHARD), .replicas = {}});

    BucketMap map;
    map.epoch = 1;
    map.shards = std::move(shards);
    map.assignment.resize(bucket_count);
    const UInt64 shard_count = map.shards.size();
    for (UInt64 i = 0; i < shard_count; ++i)
    {
        const UInt64 begin = i * bucket_count / shard_count;
        const UInt64 end = (i + 1) * bucket_count / shard_count;
        for (UInt64 bucket = begin; bucket < end; ++bucket)
            map.assignment[bucket] = static_cast<UInt32>(i);
    }
    map.validate();
    return map;
}

bool isValidBucketMapName(std::string_view name)
{
    if (name.empty() || name.size() > MAX_NAME_LENGTH)
        return false;
    return std::all_of(name.begin(), name.end(), [](char c)
    {
        return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_' || c == '-';
    });
}

String TableBucketMapRecord::serialize() const
{
    if (own)
        return own->serialize();

    if (!isValidBucketMapName(shared_name))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid shared bucket map name '{}'", shared_name);
    if (!isPowerOfTwo(shared_bucket_count) || shared_bucket_count > MAX_BUCKET_COUNT)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid `bucket_count` {} of a shared bucket map reference", shared_bucket_count);
    String out;
    out.push_back(static_cast<char>(FORMAT_VERSION_U8));
    out.push_back(KIND_SHARED);
    putString(out, shared_name);
    putVarUint(out, shared_bucket_count);
    return out;
}

TableBucketMapRecord TableBucketMapRecord::parse(std::string_view data)
{
    WireReader reader(data, "table bucket map");
    reader.checkFormatVersion();
    const char kind = static_cast<char>(reader.u8());
    TableBucketMapRecord record;
    if (kind == KIND_MAP)
    {
        record.own = parseMapBody(reader);
    }
    else if (kind == KIND_SHARED)
    {
        record.shared_name = reader.string();
        record.shared_bucket_count = reader.varUint();
        if (!isValidBucketMapName(record.shared_name))
            throwCorrupted(fmt::format("invalid shared map name '{}'", record.shared_name));
        if (!isPowerOfTwo(record.shared_bucket_count) || record.shared_bucket_count > MAX_BUCKET_COUNT)
            throwCorrupted(fmt::format("reference with bucket_count {}", record.shared_bucket_count));
    }
    else
    {
        throw Exception(ErrorCodes::CORRUPTED_DATA, "Catalog table bucket map: unknown kind '{}'", kind);
    }
    reader.checkEnd();
    return record;
}

LoadedBucketMap loadBucketMap(ZooKeeperWithFaultInjection & zk, const String & catalog_root, const CatalogTablePaths & paths)
{
    Coordination::Stat stat;
    const String data = zk.get(paths.bucketMap(), &stat);
    TableBucketMapRecord record = TableBucketMapRecord::parse(data);
    if (!record.isShared())
    {
        LoadedBucketMap result;
        result.map = std::make_shared<const BucketMap>(std::move(*record.own));
        result.path = paths.bucketMap();
        result.version = stat.version;
        return result;
    }

    const String shared_path = sharedBucketMapPath(catalog_root, record.shared_name);
    String shared_data;
    Coordination::Stat shared_stat;
    if (!zk.tryGet(shared_path, shared_data, &shared_stat))
        throw Exception(ErrorCodes::CORRUPTED_DATA,
            "The table {} uses the shared bucket map {}, which does not exist (fail closed)", paths.root, shared_path);

    LoadedBucketMap result;
    result.map = std::make_shared<const BucketMap>(BucketMap::parse(shared_data));
    result.path = shared_path;
    result.shared_name = record.shared_name;
    result.version = shared_stat.version;
    if (result.map->bucketCount() != record.shared_bucket_count)
        throw Exception(ErrorCodes::CORRUPTED_DATA,
            "The table {} has bucket_count {}, its shared bucket map {} has {} (fail closed)",
            paths.root, record.shared_bucket_count, shared_path, result.map->bucketCount());
    return result;
}

LoadedBucketMap ensureSharedBucketMap(
    ZooKeeperWithFaultInjection & zk, const String & catalog_root, const String & shared_name, UInt64 bucket_count)
{
    if (!isValidBucketMapName(shared_name))
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Invalid shared bucket map name '{}': 1 to {} letters, digits, `_` or `-`", shared_name, MAX_NAME_LENGTH);

    const String path = sharedBucketMapPath(catalog_root, shared_name);
    String data;
    Coordination::Stat stat;
    if (!zk.tryGet(path, data, &stat))
    {
        const BucketMap initial = makeInitialBucketMap(bucket_count);
        /// Both creates are idempotent: `ZNODEEXISTS` means another table (or an earlier attempt whose outcome was
        /// unknown) created the node, and the map there is used.
        const auto parent_code = zk.tryCreate(sharedBucketMapsPath(catalog_root), "", zkutil::CreateMode::Persistent);
        if (parent_code != Coordination::Error::ZOK && parent_code != Coordination::Error::ZNODEEXISTS)
            throw zkutil::KeeperException::fromPath(parent_code, sharedBucketMapsPath(catalog_root));
        const auto code = catalogTryCreate(
            CatalogWriteId::MBucketMapSharedCreate, zk, path, initial.serialize(), zkutil::CreateMode::Persistent);
        if (code != Coordination::Error::ZOK && code != Coordination::Error::ZNODEEXISTS)
            throw zkutil::KeeperException::fromPath(code, path);
    }

    LoadedBucketMap result = readMapNode(zk, path, shared_name);
    if (result.map->bucketCount() != bucket_count)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "The shared bucket map '{}' has bucket_count {}, the table has {}: tables that share a bucket map must have "
            "the same `bucket_count`", shared_name, result.map->bucketCount(), bucket_count);
    return result;
}

Coordination::Requests bucketMapCreateRequests(
    const String & catalog_root, const CatalogTablePaths & paths, UInt64 bucket_count, const String & shared_name)
{
    Coordination::Requests ops;
    TableBucketMapRecord record;
    if (shared_name.empty())
    {
        record.own = makeInitialBucketMap(bucket_count);
    }
    else
    {
        record.shared_name = shared_name;
        record.shared_bucket_count = bucket_count;
        ops.emplace_back(zkutil::makeCheckRequest(sharedBucketMapPath(catalog_root, shared_name), -1));
    }
    ops.emplace_back(zkutil::makeCreateRequest(paths.bucketMap(), record.serialize(), zkutil::CreateMode::Persistent));
    return ops;
}

BucketMapCommitResult commitBucketMap(
    ZooKeeperWithFaultInjection & zk,
    const LoadedBucketMap & current,
    VectorWithMemoryTracking<BucketMapShard> shards,
    VectorWithMemoryTracking<UInt32> assignment)
{
    if (!current.map)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "commitBucketMap without a current map");

    BucketMap next;
    next.epoch = current.map->epoch + 1;
    next.change_id = UUIDHelpers::generateV4();
    next.shards = std::move(shards);
    next.assignment = std::move(assignment);
    if (next.bucketCount() != current.map->bucketCount())
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "A new bucket map must keep bucket_count {}, got {} buckets", current.map->bucketCount(), next.bucketCount());
    const String data = next.serialize(); /// validates

    BucketMapCommitResult result;
    auto committed = [&](Int32 version)
    {
        result.status = BucketMapCommitStatus::Committed;
        result.committed.map = std::make_shared<const BucketMap>(next);
        result.committed.path = current.path;
        result.committed.shared_name = current.shared_name;
        result.committed.version = version;
        return result;
    };

    Coordination::Stat stat;
    Coordination::Error code = Coordination::Error::ZOK;
    try
    {
        code = catalogTrySet(CatalogWriteId::MBucketMap, zk, current.path, data, current.version, &stat);
    }
    catch (const zkutil::KeeperException & e)
    {
        if (!Coordination::isHardwareError(e.code))
            throw;

        /// Unknown outcome (protocol section 3.7): decided by the map it writes. Our `change_id` is unique, so it is
        /// in the node exactly when our `set` applied; a later `set` of ours cannot apply, because its version is gone
        /// once anything was written, and we never re-issue it.
        zk.sync(current.path);
        LoadedBucketMap now = readMapNode(zk, current.path, current.shared_name);
        if (now.map->change_id == next.change_id)
            return committed(now.version);
        result.status = BucketMapCommitStatus::NotApplied;
        return result;
    }

    if (code == Coordination::Error::ZOK)
        return committed(stat.version);
    if (code == Coordination::Error::ZBADVERSION)
    {
        result.status = BucketMapCommitStatus::Conflict;
        return result;
    }
    throw zkutil::KeeperException::fromPath(code, current.path);
}

VectorWithMemoryTracking<ReaderBucketMapEpoch> listReaderBucketMapEpochs(ZooKeeperWithFaultInjection & zk, const CatalogTablePaths & paths)
{
    zk.sync(paths.readers());
    const Strings children = zk.getChildren(paths.readers());
    VectorWithMemoryTracking<String> child_paths;
    child_paths.reserve(children.size());
    for (const auto & child : children)
        child_paths.push_back(paths.reader(child));

    VectorWithMemoryTracking<ReaderBucketMapEpoch> result;
    if (child_paths.empty())
        return result;
    auto responses = zk.tryGet(std::vector<String>(child_paths.begin(), child_paths.end()));
    for (size_t i = 0; i < children.size(); ++i)
    {
        const auto & response = responses[i];
        if (response.error == Coordination::Error::ZNONODE)
            continue;
        if (response.error != Coordination::Error::ZOK)
            throw zkutil::KeeperException::fromPath(response.error, child_paths[i]);
        const CatalogReaderRecord record = CatalogReaderRecord::parse(response.data);
        result.push_back(ReaderBucketMapEpoch{.reader_id = children[i], .node = record.node, .bucket_map_epoch = record.positions.bucket_map_epoch});
    }
    return result;
}

std::optional<UInt64> minReaderBucketMapEpoch(ZooKeeperWithFaultInjection & zk, const VectorWithMemoryTracking<CatalogTablePaths> & tables)
{
    std::optional<UInt64> result;
    for (const auto & table : tables)
        for (const auto & reader : listReaderBucketMapEpochs(zk, table))
            result = result ? std::min(*result, reader.bucket_map_epoch) : reader.bucket_map_epoch;
    return result;
}

/// BucketMapLease

BucketMapLease::BucketMapLease(std::shared_ptr<BucketMapHolder> holder_, BucketMapPtr map_)
    : owner(std::move(holder_)), bucket_map(std::move(map_))
{
}

BucketMapLease::~BucketMapLease()
{
    owner->release(bucket_map->epoch);
}

/// BucketMapHolder

BucketMapHolder::BucketMapHolder(String path_, String shared_name_, BucketMap initial)
    : map_path(std::move(path_))
    , shared_name(std::move(shared_name_))
    , bucket_count(initial.bucketCount())
{
    initial.validate();
    map = std::make_shared<const BucketMap>(std::move(initial));
}

BucketMapPtr BucketMapHolder::current() const
{
    std::lock_guard lock(mutex);
    return map;
}

UInt64 BucketMapHolder::currentEpoch() const
{
    std::lock_guard lock(mutex);
    return map->epoch;
}

BucketMapLeasePtr BucketMapHolder::acquire()
{
    BucketMapPtr snapshot;
    UInt64 epoch = 0;
    {
        std::lock_guard lock(mutex);
        snapshot = map;
        epoch = snapshot->epoch;
        ++leases[epoch];
    }
    try
    {
        return std::make_shared<BucketMapLease>(shared_from_this(), std::move(snapshot));
    }
    catch (...)
    {
        /// The lease was not created, so its destructor will not release the count.
        release(epoch);
        throw;
    }
}

void BucketMapHolder::release(UInt64 epoch)
{
    std::lock_guard lock(mutex);
    auto it = leases.find(epoch);
    chassert(it != leases.end());
    if (it == leases.end())
        return;
    if (--it->second == 0)
        leases.erase(it);
}

UInt64 BucketMapHolder::oldestEpochInUse() const
{
    std::lock_guard lock(mutex);
    if (leases.empty())
        return map->epoch;
    return std::min(leases.begin()->first, map->epoch);
}

MapWithMemoryTracking<UInt64, size_t> BucketMapHolder::leasesByEpoch() const
{
    std::lock_guard lock(mutex);
    return leases;
}

bool BucketMapHolder::update(BucketMap new_map)
{
    new_map.validate();
    VectorWithMemoryTracking<EpochListener> to_notify;
    UInt64 epoch = 0;
    {
        std::lock_guard lock(mutex);
        if (new_map.bucketCount() != bucket_count)
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "Bucket map {}: bucket_count changed from {} to {}", map_path, bucket_count, new_map.bucketCount());
        if (new_map.epoch < map->epoch)
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "Bucket map {}: epoch went back from {} to {}", map_path, map->epoch, new_map.epoch);
        if (new_map.epoch == map->epoch)
        {
            if (new_map != *map)
                throw Exception(ErrorCodes::LOGICAL_ERROR,
                    "Bucket map {}: two different maps at epoch {}", map_path, map->epoch);
            return false;
        }
        to_notify.reserve(listeners.size());
        for (const auto & [id, listener] : listeners)
            to_notify.push_back(listener);
        map = std::make_shared<const BucketMap>(std::move(new_map));
        epoch = map->epoch;
    }
    for (const auto & listener : to_notify)
        listener(epoch);
    return true;
}

UInt64 BucketMapHolder::addEpochListener(EpochListener listener)
{
    std::lock_guard lock(mutex);
    const UInt64 id = next_listener_id++;
    listeners.emplace(id, std::move(listener));
    return id;
}

void BucketMapHolder::removeEpochListener(UInt64 id)
{
    std::lock_guard lock(mutex);
    listeners.erase(id);
}

ColocatedBucketMapLeases acquireColocated(const VectorWithMemoryTracking<BucketMapHolderPtr> & holders)
{
    ColocatedBucketMapLeases result;
    if (holders.empty())
        return result;
    const bool same = std::all_of(holders.begin(), holders.end(), [&](const auto & holder) { return holder == holders.front(); });
    if (same)
    {
        auto lease = holders.front()->acquire();
        result.colocated = true;
        result.leases.assign(holders.size(), lease);
        return result;
    }
    result.leases.reserve(holders.size());
    for (const auto & holder : holders)
        result.leases.push_back(holder->acquire());
    return result;
}

/// SharedBucketMapRegistry

SharedBucketMapRegistry & SharedBucketMapRegistry::instance()
{
    static SharedBucketMapRegistry registry;
    return registry;
}

BucketMapHolderPtr SharedBucketMapRegistry::getOrCreate(const String & name, UInt64 bucket_count, const std::function<BucketMap()> & initial)
{
    if (!isValidBucketMapName(name))
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Invalid shared bucket map name '{}': 1 to {} letters, digits, `_` or `-`", name, MAX_NAME_LENGTH);

    std::lock_guard lock(mutex);
    std::erase_if(holders, [](const auto & entry) { return entry.second.expired(); });
    if (auto it = holders.find(name); it != holders.end())
    {
        auto holder = it->second.lock();
        if (holder->bucketCount() != bucket_count)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "The shared bucket map '{}' has bucket_count {}, the table has {}: tables that share a bucket map must "
                "have the same `bucket_count`", name, holder->bucketCount(), bucket_count);
        return holder;
    }
    auto holder = std::make_shared<BucketMapHolder>(sharedBucketMapRelativePath(name), name, initial());
    if (holder->bucketCount() != bucket_count)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The initial shared bucket map '{}' has the wrong bucket_count", name);
    holders.emplace(name, holder);
    return holder;
}

String tableBucketMapRelativePath(const UUID & table_uuid)
{
    String uuid_text;
    {
        WriteBufferFromString buf(uuid_text);
        writeUUIDText(table_uuid, buf);
        buf.finalize();
    }
    return "tables/" + uuid_text + "/bucket_map";
}

String sharedBucketMapRelativePath(const String & shared_name)
{
    return "bucket_maps/" + shared_name;
}

}
