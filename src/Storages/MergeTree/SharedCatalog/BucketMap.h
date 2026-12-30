#pragma once

#include <Storages/MergeTree/SharedCatalog/CatalogPaths.h>

#include <Core/UUID.h>

#include <Common/MapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/ZooKeeper/ZooKeeperWithFaultInjection.h>

#include <functional>
#include <memory>
#include <mutex>
#include <optional>

namespace DB::SharedCatalog
{

/// The bucket map (work items `P4.2`, `P4.3`; design sections 7.1, 7.3–7.5; protocol specification sections 4.1, 11.7, 11.8 and
/// Appendix A).
///
/// The buckets of a table are `bucket_count` equal ranges of the hash of its sharding key (`ShardingKey`). They have no parts
/// and no files: a bucket is a condition on the rows that a node reads (`BucketFilter`). The map gives every bucket to a shard, a
/// named group of nodes whose replicas read the same buckets. The map has an `epoch`, which `M-BUCKET-MAP` raises by one with every
/// change, and every node knows the whole map. A map is either the table's own (`T/bucket_map` holds it) or shared by several tables
/// with the same `bucket_count` (`T/bucket_map` names `R/bucket_maps/<name>`), so that co-located joins see one map at one epoch.
///
/// Writes implemented here, by their identifiers in the protocol specification:
///  - `M-BUCKET-MAP-SHARED-CREATE` (11.8): `ensureSharedBucketMap`;
///  - step 7 of `M-TABLE-CREATE` (11.4): `bucketMapCreateRequests`;
///  - `M-BUCKET-MAP` (11.7): `commitBucketMap`, which the coordinator of `SYSTEM REBALANCE` (`P4.6`) calls.
/// The oldest bucket-map epoch a node uses is published in `T/readers/<r>` by `M-READER-UPDATE` (`P1.12`) through the
/// getter `BucketMapHolder::oldestEpochInUse`; `listReaderBucketMapEpochs` reads it back for the shard-removal wait.

/// The hashes of a run of neighbouring buckets, `min` and `max` included.
struct HashRange
{
    UInt64 min = 0;
    UInt64 max = 0;

    bool operator==(const HashRange &) const = default;
};

/// The hashes of the buckets `first` to `last` (included) of `bucket_count` buckets: bucket `b` is
/// `[b · 2^64 / bucket_count, (b + 1) · 2^64 / bucket_count)`.
HashRange hashRangeOfBuckets(UInt64 first, UInt64 last, UInt64 bucket_count);

/// One shard: its name and the node IDs of its replicas. An empty replica list is the shard of the initial map, served
/// by every query node of the table until the first rebalance names the shards (design section 7.5).
struct BucketMapShard
{
    String name;
    VectorWithMemoryTracking<String> replicas;

    bool operator==(const BucketMapShard &) const = default;
};

/// The content of a bucket map node (`T/bucket_map` of a table with its own map, or `R/bucket_maps/<name>`).
struct BucketMap
{
    /// Starts at 1 (`M-TABLE-CREATE`, `M-BUCKET-MAP-SHARED-CREATE`) and grows by one per `M-BUCKET-MAP`.
    UInt64 epoch = 1;
    /// A random ID of the `M-BUCKET-MAP` that wrote this map (nil for an initial map), by which a rebalance whose
    /// response was lost recognizes its own write, even if a concurrent one wrote the same assignment.
    UUID change_id = UUIDHelpers::Nil;
    VectorWithMemoryTracking<BucketMapShard> shards;
    /// `bucket → shard`: the index into `shards` of the shard that serves each bucket; its size is `bucket_count`.
    VectorWithMemoryTracking<UInt32> assignment;

    UInt64 bucketCount() const { return assignment.size(); }
    const BucketMapShard & shardOfBucket(UInt64 bucket) const;
    /// The buckets the shard serves, ascending; empty for a shard that owns none (drained before its removal).
    VectorWithMemoryTracking<UInt64> bucketsOfShard(const String & shard_name) const;
    /// The index of the shard in `shards`, or nullopt.
    std::optional<size_t> findShard(const String & shard_name) const;

    /// Throws `CORRUPTED_DATA` unless: `epoch ≥ 1`; `bucket_count` is a power of two; at least one shard; shard names
    /// are non-empty, unique, valid node names; every bucket names an existing shard; no node is a replica of two
    /// shards.
    void validate() const;

    String serialize() const;
    static BucketMap parse(std::string_view data);

    bool operator==(const BucketMap &) const = default;
};

using BucketMapPtr = std::shared_ptr<const BucketMap>;

/// The map `M-TABLE-CREATE` and `M-BUCKET-MAP-SHARED-CREATE` write: epoch 1, and the buckets in contiguous ranges over
/// `shards` (shard `i` of `s` gets the buckets `[i·n/s, (i+1)·n/s)`). Without shards, the single shard `all` with no
/// replica list.
BucketMap makeInitialBucketMap(UInt64 bucket_count, VectorWithMemoryTracking<BucketMapShard> shards = {});

/// The name of the shard of the initial map.
inline constexpr std::string_view INITIAL_BUCKET_MAP_SHARD = "all";

/// Whether `name` may name a shared map (`R/bucket_maps/<name>`) or a shard: 1 to 128 characters of letters, digits,
/// `_` and `-`, which are valid Keeper node names.
bool isValidBucketMapName(std::string_view name);

/// The content of `T/bucket_map`: the table's own map, or a reference to a shared map. A reference is written once by
/// `M-TABLE-CREATE` and never changes; `M-BUCKET-MAP` then writes the shared map node.
struct TableBucketMapRecord
{
    /// Set for a table with its own map.
    std::optional<BucketMap> own;
    /// Set for a table that uses `R/bucket_maps/<shared_name>`.
    String shared_name;
    /// The table's `bucket_count`, stored with a reference so that a mismatch with the shared map fails closed.
    UInt64 shared_bucket_count = 0;

    bool isShared() const { return !own.has_value(); }

    String serialize() const;
    static TableBucketMapRecord parse(std::string_view data);

    bool operator==(const TableBucketMapRecord &) const = default;
};

/// A map read from Keeper with the node it came from and that node's data version (the expected version of the next
/// `M-BUCKET-MAP`).
struct LoadedBucketMap
{
    BucketMapPtr map;
    /// `T/bucket_map` or `R/bucket_maps/<name>`.
    String path;
    /// Empty for a table's own map.
    String shared_name;
    Int32 version = 0;
};

/// Reads the table's map, following a reference to a shared map. Fails closed (`CORRUPTED_DATA`) if the shared map is
/// missing or its `bucket_count` differs from the table's.
LoadedBucketMap loadBucketMap(ZooKeeperWithFaultInjection & zk, const String & catalog_root, const CatalogTablePaths & paths);

/// `M-BUCKET-MAP-SHARED-CREATE` (protocol section 11.8), before `M-TABLE-CREATE` of a table that uses a shared map:
/// creates `R/bucket_maps` and `R/bucket_maps/<name>` with the initial map if absent. An existing map is kept; its
/// `bucket_count` must equal `bucket_count` (`BAD_ARGUMENTS` otherwise: co-located tables have the same buckets).
/// Returns the map as it is in Keeper.
LoadedBucketMap ensureSharedBucketMap(
    ZooKeeperWithFaultInjection & zk, const String & catalog_root, const String & shared_name, UInt64 bucket_count);

/// The requests of step 7 of `M-TABLE-CREATE` (protocol section 11.4): `create T/bucket_map` with the initial map, or,
/// for a shared map, with the reference and a `check` that `R/bucket_maps/<name>` exists (it is never removed, so the
/// reference never dangles).
Coordination::Requests bucketMapCreateRequests(
    const String & catalog_root, const CatalogTablePaths & paths, UInt64 bucket_count, const String & shared_name);

/// The outcome of `commitBucketMap`.
enum class BucketMapCommitStatus : UInt8
{
    /// The new map is in Keeper at `epoch + 1`.
    Committed,
    /// The node's version moved: another rebalance committed first. Nothing was written; the caller fails.
    Conflict,
    /// The outcome was unknown, and the read after `sync` shows that our map was not written. The caller fails (it may
    /// start again from a new read); it never re-issues the same `set`.
    NotApplied,
};

struct BucketMapCommitResult
{
    BucketMapCommitStatus status = BucketMapCommitStatus::Conflict;
    /// After `Committed`, the committed map and its version.
    LoadedBucketMap committed;
};

/// `M-BUCKET-MAP` (protocol section 11.7): `set <path> v<x> {epoch: e + 1, change_id, shards, assignment}` with `e` and
/// `x` taken from `current` and a new random `change_id`. The new map must keep `bucket_count`. An unknown outcome
/// (connection loss) is decided by the map it writes (protocol section 3.7): after `sync`, our `change_id` in the node
/// means applied, anything else `NotApplied`.
BucketMapCommitResult commitBucketMap(
    ZooKeeperWithFaultInjection & zk,
    const LoadedBucketMap & current,
    VectorWithMemoryTracking<BucketMapShard> shards,
    VectorWithMemoryTracking<UInt32> assignment);

/// The bucket-map epoch each reader of the table publishes in `T/readers/<r>`.
struct ReaderBucketMapEpoch
{
    String reader_id;
    String node;
    UInt64 bucket_map_epoch = 0;
};

/// Lists `T/readers/*` after `sync`. A reader that vanishes while it is read is skipped (its session ended).
VectorWithMemoryTracking<ReaderBucketMapEpoch> listReaderBucketMapEpochs(ZooKeeperWithFaultInjection & zk, const CatalogTablePaths & paths);

/// The minimum published epoch over the readers of all `tables` (all tables that use one shared map), or nullopt if no
/// reader is registered. An epoch of 0 (a reader that has no map yet) counts as 0, so it holds back a shard removal
/// (fail closed). Shard removal waits until this is at least the epoch of the map without the shard (design 7.5).
std::optional<UInt64> minReaderBucketMapEpoch(ZooKeeperWithFaultInjection & zk, const VectorWithMemoryTracking<CatalogTablePaths> & tables);

class BucketMapHolder;

/// A query's use of one map snapshot. While it is alive, the holder's `oldestEpochInUse` is at most its epoch.
class BucketMapLease
{
public:
    BucketMapLease(std::shared_ptr<BucketMapHolder> holder_, BucketMapPtr map_);
    ~BucketMapLease();

    BucketMapLease(const BucketMapLease &) = delete;
    BucketMapLease & operator=(const BucketMapLease &) = delete;

    const BucketMap & map() const { return *bucket_map; }
    const BucketMapPtr & mapPtr() const { return bucket_map; }
    UInt64 epoch() const { return bucket_map->epoch; }
    const std::shared_ptr<BucketMapHolder> & holder() const { return owner; }

private:
    std::shared_ptr<BucketMapHolder> owner;
    BucketMapPtr bucket_map;
};

using BucketMapLeasePtr = std::shared_ptr<BucketMapLease>;

/// A node's in-memory copy of one map, shared by every table on the node that uses it. Queries take a lease on the
/// current snapshot; the node publishes the oldest epoch still leased (or the current epoch if none) in `readers/*`,
/// so that the old owners of moved buckets and a removed shard know when no query uses the old map any more.
///
/// The published value never decreases: a lease always takes the current epoch, and `update` never lowers it.
class BucketMapHolder : public std::enable_shared_from_this<BucketMapHolder>
{
public:
    using EpochListener = std::function<void(UInt64 epoch)>;

    /// `path` is the node the map comes from, relative to the catalog root (`tables/<uuid>/bucket_map` or
    /// `bucket_maps/<name>`), for `system.bucket_map`.
    BucketMapHolder(String path_, String shared_name_, BucketMap initial);

    BucketMapPtr current() const;
    UInt64 currentEpoch() const;
    const String & path() const { return map_path; }
    const String & sharedName() const { return shared_name; }
    UInt64 bucketCount() const { return bucket_count; }

    /// Takes a lease on the current map.
    BucketMapLeasePtr acquire();

    /// The oldest epoch in use on the node: the minimum epoch of the live leases, or the current epoch. This is the
    /// `BucketMapEpochGetter` of `ReaderRegistration`.
    UInt64 oldestEpochInUse() const;

    /// The number of live leases per epoch.
    MapWithMemoryTracking<UInt64, size_t> leasesByEpoch() const;

    /// Installs a map read from Keeper. A lower epoch, an equal epoch with a different map, or another `bucket_count`
    /// is a `LOGICAL_ERROR` exception. Returns whether the epoch advanced; listeners are called (outside the lock)
    /// with the new epoch, for the urgent `M-READER-UPDATE` of protocol section 10.4.1, rule 4.
    bool update(BucketMap map);

    /// Registers a listener for epoch advances; returns its ID for `removeEpochListener`.
    UInt64 addEpochListener(EpochListener listener);
    void removeEpochListener(UInt64 id);

private:
    friend class BucketMapLease;
    void release(UInt64 epoch);

    const String map_path;
    const String shared_name;
    const UInt64 bucket_count;

    mutable std::mutex mutex;
    BucketMapPtr map;
    MapWithMemoryTracking<UInt64, size_t> leases;
    MapWithMemoryTracking<UInt64, EpochListener> listeners;
    UInt64 next_listener_id = 1;
};

using BucketMapHolderPtr = std::shared_ptr<BucketMapHolder>;

/// Leases for a join of several tables. If all tables use the same holder (the same shared map), one lease is taken and
/// every table reads the same snapshot, so a bucket is routed to the same shard on both sides of the join:
/// `colocated` is true. Otherwise each table gets its own lease and `colocated` is false.
struct ColocatedBucketMapLeases
{
    bool colocated = false;
    VectorWithMemoryTracking<BucketMapLeasePtr> leases;
};
ColocatedBucketMapLeases acquireColocated(const VectorWithMemoryTracking<BucketMapHolderPtr> & holders);

/// The process-wide holders of shared maps, by name: every table on the node that uses `R/bucket_maps/<name>` gets the
/// same holder. A holder lives while a table uses it.
class SharedBucketMapRegistry
{
public:
    static SharedBucketMapRegistry & instance();

    /// Returns the holder of the shared map `name`, creating it with `initial` if no table on the node uses it. A
    /// holder with another `bucket_count` is a `BAD_ARGUMENTS` exception.
    BucketMapHolderPtr getOrCreate(const String & name, UInt64 bucket_count, const std::function<BucketMap()> & initial);

private:
    std::mutex mutex;
    MapWithMemoryTracking<String, std::weak_ptr<BucketMapHolder>> holders;
};

/// Paths of a bucket map relative to the catalog root, as `system.bucket_map` shows them.
String tableBucketMapRelativePath(const UUID & table_uuid);
String sharedBucketMapRelativePath(const String & shared_name);

}
