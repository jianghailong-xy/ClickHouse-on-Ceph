#pragma once

#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage.h>
#include <Disks/DiskObjectStorage/ObjectStorages/Rados/RadosAPI.h>
#include <Disks/DiskObjectStorage/ObjectStorages/Rados/RadosAio.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>

#include <Common/ThreadPool.h>

#include <atomic>
#include <condition_variable>
#include <functional>
#include <mutex>

namespace Poco::Util
{
class AbstractConfiguration;
}

namespace DB
{

/// The settings of a `rados` disk (design/clickhouse-on-ceph.md section 4.8).
struct RadosSettings
{
    /// `ceph.conf` to read. Without it and without `mon_host`, `/etc/ceph/ceph.conf`.
    String ceph_conf;
    /// Monitor addresses; set after `ceph_conf` is read, so they override it.
    String mon_host;
    /// The full cephx name, `client.<id>`.
    String client_name = "client.admin";
    String keyring;
    /// The cephx user of the garbage collection of the catalog engine and its keyring (`P3.2`, design section 4.10), both or none. It
    /// needs `rw` on both pools without a namespace. The disk itself never uses it. A server whose keyring file does not exist or
    /// cannot be read is not a candidate for the GC leader, so all servers can have the same configuration.
    String gc_client_name;
    String gc_keyring;
    String data_pool;
    /// For the meta store of the catalog engine (section 5.15); optional for `MergeTree` and `ReplicatedMergeTree`.
    String meta_pool;
    /// The namespace of the objects is `<namespace_prefix>/<tenant>` (section 4.10), or `<tenant>` without a prefix.
    String namespace_prefix;
    String tenant = "default";
    /// Size of one stripe of a logical object (section 4.4). Fixed for a namespace: reads and removals compute the
    /// stripes from it, so a disk refuses to start with a stripe size other than the one recorded in the namespace.
    UInt64 stripe_size = 4 * 1024 * 1024;
    /// Bound of the in-flight asynchronous operations of one read or write buffer (`P1R.6`): stripe reads of one read
    /// call, stripe writes of one object. A write buffer holds up to this many stripes, plus the head and the stripe
    /// it fills.
    UInt64 max_inflight_ops = 64;
    /// Applied before `rados_connect` as `rados_osd_op_timeout`, `rados_mon_op_timeout` and `client_mount_timeout`
    /// (section 4.7); rounded up to seconds.
    UInt64 op_timeout_ms = 30000;
    /// Inserts are rejected above this used ratio of the data pool (`P1R.8`).
    double max_pool_used_ratio = 0.85;
    bool read_only = false;

    static RadosSettings fromConfig(const Poco::Util::AbstractConfiguration & config, const String & config_prefix);

    String getNamespace() const;

    /// Whether this server has the credential of the garbage collection; if not, `reason` says what is missing.
    bool hasGcCredential(String & reason) const;
};

/// One `rados_t` cluster handle per disk (thread-safe, multiplexes the connections), and one `rados_ioctx_t` per
/// (pool, namespace), created on first use and kept until the handle is destroyed.
class RadosCluster
{
public:
    /// Creates the handle, applies the configuration and connects. Throws `RADOS_ERROR` if it cannot connect. The unit tests
    /// pass a librados of their own.
    explicit RadosCluster(const RadosSettings & settings, const RadosAPI & rados_ = RadosAPI::instance());
    ~RadosCluster();

    RadosCluster(const RadosCluster &) = delete;
    RadosCluster & operator=(const RadosCluster &) = delete;

    const RadosAPI & api() const { return rados; }

    /// The I/O context of `pool` with its namespace set to `nspace`. Valid as long as this object.
    rados_ioctx_t getIoCtx(const String & pool, const String & nspace);

    String getFSID() const;

    /// The number of RADOS objects in the pool of `ioctx`, of all namespaces, as the manager last reported it.
    UInt64 getPoolObjectCount(rados_ioctx_t ioctx) const;

    double getPoolUsedRatio(const String & pool, rados_ioctx_t ioctx) const;

    /// The value of a configuration option of the handle, as librados reports it.
    String getConfigValue(const String & option) const;

    /// Releases the asynchronous operations that the buffers gave up while they were in flight (`P1R.6`).
    RadosAioReaper & getReaper() { return *reaper; }

private:
    const RadosAPI & rados;
    rados_t cluster = nullptr;
    /// Destroyed first in the destructor: it waits for the abandoned operations, which need the handle.
    std::unique_ptr<RadosAioReaper> reaper;

    std::mutex mutex;
    MapWithMemoryTracking<std::pair<String, String>, rados_ioctx_t> ioctxs;
};

using RadosClusterPtr = std::shared_ptr<RadosCluster>;

/// The attributes written with the head object of a logical object.
struct RadosHeadAttributes
{
    UInt64 size = 0;
    UInt64 stripe_size = 0;
    UInt64 stripe_count = 0;
    String id;
    time_t mtime = 0;
};

/// Striped logical objects in one (pool, namespace) (design section 4.4):
/// - `<key>.<n>` for `n >= 1` are the stripes 1..N-1, each written with one full write of at most `stripe_size`;
/// - `<key>` is the head: stripe 0 and the xattrs `ch.size`, `ch.stripe`, `ch.count` and `ch.id`, written last with
///   one compound operation that creates it exclusively. An object has either a complete head or no head.
/// Writes and removals are issued with `LIBRADOS_OPERATION_FULL_TRY`, so that a full pool fails them instead of
/// blocking them (section 4.7). Thread-safe.
class RadosStripedObjects
{
public:
    RadosStripedObjects(RadosClusterPtr cluster_, rados_ioctx_t ioctx_, UInt64 stripe_size_, String description_);

    UInt64 getStripeSize() const { return stripe_size; }

    /// The number of RADOS objects of a logical object of `size` bytes: at least 1, the head.
    UInt64 getStripeCount(UInt64 size) const;

    static String getStripeKey(const String & key, UInt64 index);

    /// Whether `key` can be the key of a logical object (of its head): not empty, not starting with a dot (the object
    /// `.ch.layout`), and not ending with a dot and a number, which is how the keys of stripes 1..N-1 end. Writes of
    /// other keys are refused, so that a listing tells heads from stripes by the key alone (`P1R.7`).
    static bool isHeadKey(const String & key);

    /// A random ID for `ch.id`, which identifies one write of a head.
    static String generateObjectID();

    /// Attempts of one write when the operation times out (`-ETIMEDOUT`, with `op_timeout_ms`). A timed out write may
    /// have been applied, which the head write recognizes by `ch.id` (design section 4.4).
    static constexpr size_t max_write_attempts = 3;

    /// The asynchronous operations (`P1R.6`) run in records owned by the caller (`RadosAioOperation`), which keep the
    /// buffers alive while librados uses them. The callers bound how many are in flight (`RadosAioWindow`).

    /// Starts reading `length` bytes at `offset_in_stripe` of stripe `index` of `key` into `operation.buffer`. The range
    /// must be inside the object, whose size the caller knows, so no attribute is read.
    void startRead(RadosAioOperation & operation, const String & key, UInt64 index, UInt64 offset_in_stripe, size_t length) const;

    /// Checks the result `rc` of a completed `startRead`: throws on an error, and `CANNOT_READ_ALL_DATA` if the object
    /// has fewer bytes. Counts the bytes read.
    void checkRead(const RadosAioOperation & operation, int rc) const;

    /// Starts writing `operation.buffer` as stripe `index` >= 1 of `key`, with one full write. Idempotent, so the caller
    /// starts it again if it times out (`max_write_attempts`).
    void startStripeWrite(RadosAioOperation & operation, const String & key, UInt64 index) const;

    /// Checks the result `rc` of a completed `startStripeWrite`: throws on an error. Counts the bytes written.
    void checkStripeWrite(const RadosAioOperation & operation, int rc) const;

    /// Writes the head of `key` with stripe 0 from `operation.buffer` and the xattrs, and waits for it. A timed out write
    /// is retried; if a retry finds the head existing (`-EEXIST`), the head is read back: with `ch.id` equal to `id`, an
    /// earlier attempt was applied and the write is complete; otherwise it is a key collision, and an exception. The
    /// wait throws if the query is cancelled, with the operation in flight, so `operation` must be owned by a window
    /// that hands it to the reaper then.
    void writeHead(RadosAioOperation & operation, const String & key, UInt64 total_size, UInt64 stripe_count, const String & id) const;

    /// The attributes of the head, or nullopt if there is no head.
    std::optional<RadosHeadAttributes> tryReadHead(const String & key) const;

    bool exists(const String & key) const;

    /// A logical object to remove: its key, and its logical size if the caller knows it.
    struct Removal
    {
        String key;
        std::optional<UInt64> size;
    };

    /// Removes logical objects with asynchronous operations, at most `max_in_flight` of them in flight at once: the
    /// stripes N-1..1 of all objects concurrently, and the head of an object once every one of its stripes completed,
    /// so that an interrupted removal can be repeated with the size from the head (section 4.4). N is computed from the
    /// size; with an unknown size it is read from the head (one synchronous request), and an object without a head is
    /// left as it is. A missing stripe or head is not an error. Calls `on_removed(i)`, on the calling thread, once the
    /// head of `removals[i]` is removed or missing. Throws on the first error: the removals in flight then go to the
    /// reaper, and the objects not reported to `on_removed` can be removed again.
    void remove(const VectorWithMemoryTracking<Removal> & removals, size_t max_in_flight, const std::function<void(size_t)> & on_removed) const;

    /// Records `stripe_size` in the namespace (the object `.ch.layout`) or checks that the recorded one is the same.
    void checkLayout(bool read_only) const;

    const String & getDescription() const { return description; }

    const RadosClusterPtr & getCluster() const { return cluster; }

    rados_ioctx_t getIoCtx() const { return ioctx; }

private:
    [[noreturn]] void throwError(int code, const String & operation, const String & key) const;

    /// Starts removing stripe `index` of `key` (the head for 0), with `LIBRADOS_OPERATION_FULL_TRY`.
    void startRemove(RadosAioOperation & operation, const String & key, UInt64 index) const;

    RadosClusterPtr cluster;
    const RadosAPI & rados;
    rados_ioctx_t ioctx;
    const UInt64 stripe_size;
    const String description;
};

/// One RADOS object found by a listing.
struct RadosListedObject
{
    /// The namespace of the object; it matters only for a listing of all namespaces.
    String nspace;
    String key;
};

/// Lists the RADOS objects of one of `slice_count` PG slices of a pool, in the namespace of the I/O context or, with
/// `LIBRADOS_ALL_NSPACES` as its namespace, in all namespaces (design section 4.6). The slices of one `slice_count`
/// partition the pool: every object is in exactly one of them, so they can be listed in parallel, one lister each.
/// Objects come in hash order, in batches of one request each. Every RADOS object is listed: heads, stripes, and
/// the object `.ch.layout`. Not thread-safe.
class RadosObjectLister
{
public:
    RadosObjectLister(RadosClusterPtr cluster_, rados_ioctx_t ioctx_, size_t slice_index, size_t slice_count, String description_);
    ~RadosObjectLister();

    RadosObjectLister(const RadosObjectLister &) = delete;
    RadosObjectLister & operator=(const RadosObjectLister &) = delete;

    /// Appends at least one and at most `max_objects` objects to `out`, unless the slice is exhausted: then it
    /// appends nothing and returns false.
    bool nextBatch(VectorWithMemoryTracking<RadosListedObject> & out, size_t max_objects);

private:
    RadosClusterPtr cluster;
    const RadosAPI & rados;
    rados_ioctx_t ioctx;
    const String description;
    /// Created by librados and released with `rados_object_list_cursor_free`. `current` is advanced in place.
    rados_object_list_cursor current = nullptr;
    rados_object_list_cursor finish = nullptr;
};

/// `IObjectStorage` on RADOS through the librados C API loaded at run time (design section 4).
/// Supported only in builds with `USE_RADOS`: elsewhere the creation throws `SUPPORT_IS_DISABLED`.
///
/// Objects are read by `ReadBufferFromRados` and written by `WriteBufferFromRados`, with a bounded window of
/// asynchronous operations each (`P1R.6`).
class RadosObjectStorage : public IObjectStorage
{
public:
    /// `for_gc_`: see `getGcObjectStorage`.
    RadosObjectStorage(String disk_name_, RadosSettings settings_, bool for_gc_ = false);

    std::string getName() const override { return "RadosObjectStorage"; }

    std::string getDiskName() const override { return disk_name; }

    ObjectStorageType getType() const override { return ObjectStorageType::Rados; }

    std::string getCommonKeyPrefix() const override { return ""; }

    std::string getDescription() const override { return objects.getDescription(); }

    bool exists(const StoredObject & object) const override;

    std::unique_ptr<ReadBufferFromFileBase> readObject( /// NOLINT
        const StoredObject & object,
        const ReadSettings & read_settings,
        std::optional<size_t> read_hint = {},
        bool use_external_buffer = false,
        bool restrict_seek = false) const override;

    std::unique_ptr<WriteBufferFromFileBase> writeObject( /// NOLINT
        const StoredObject & object,
        WriteMode mode,
        std::optional<ObjectAttributes> attributes = {},
        size_t buf_size = DBMS_DEFAULT_BUFFER_SIZE,
        const WriteSettings & write_settings = {}) override;

    void removeObjectIfExists(const StoredObject & object) override;

    void removeObjectsIfExist( /// NOLINT
        const StoredObjects & objects_to_remove,
        StoredObjects * successful_objects = nullptr) override;

    ObjectMetadata getObjectMetadata(const std::string & path, bool with_tags) const override;

    std::optional<ObjectMetadata> tryGetObjectMetadata(const std::string & path, bool with_tags) const override;

    void copyObject( /// NOLINT
        const StoredObject & object_from,
        const StoredObject & object_to,
        const ReadSettings & read_settings,
        const WriteSettings & write_settings,
        std::optional<ObjectAttributes> object_to_attributes = {}) override;

    /// The logical objects (heads) whose key starts with `path`, without their metadata, which takes requests per
    /// object (`getObjectMetadata`). A listing walks every PG of the data pool, whatever the prefix (section 4.6), and
    /// its order is the hash order of RADOS, so `supportsPrefixListing` keeps its default `false`. `max_keys` = 0 lists
    /// all objects.
    void listObjects(const std::string & path, RelativePathsWithMetadata & children, size_t max_keys) const override;

    /// Lazily, as `listObjects`, in batches of `max_keys` objects (0: 1000). `start_after` is refused: there is no order
    /// of keys to resume in.
    ObjectStorageIteratorPtr iterate(
        const std::string & path_prefix,
        size_t max_keys,
        bool with_tags,
        const std::optional<std::string> & start_after) const override;

    /// As `iterate`, but only the logical objects of PG slice `slice_index` of `slice_count`, so that a caller lists
    /// the data pool in parallel, one slice per thread.
    ObjectStorageIteratorPtr iterateSlice(const std::string & path_prefix, size_t slice_index, size_t slice_count, size_t batch_size) const;

    /// Every RADOS object of PG slice `slice_index` of `slice_count` of the data pool, stripes and `.ch.layout`
    /// included: in the namespace of the disk, or with `all_namespaces` in every namespace of the pool (the orphan
    /// scan of section 5.6 and the leaked stripes of section 4.4).
    std::unique_ptr<RadosObjectLister> createLister(size_t slice_index, size_t slice_count, bool all_namespaces) const;

    ~RadosObjectStorage() override;

    void shutdown() override;

    /// The MergeTree insert path calls this before creating the part. Merges do not use the guard.
    void checkInsertSpace() const;
    /// Only for unpublished keys from a cancelled query. Never blocks on Ceph.
    void scheduleRollbackCleanup(const StoredObjects & blobs);

    void startup() override {}

    String getObjectsNamespace() const override { return settings.data_pool + "/" + settings.getNamespace(); }

    ObjectStorageKeyGeneratorPtr createKeyGenerator() const override;

    bool isRemote() const override { return true; }

    bool isReadOnly() const override { return settings.read_only; }

    /// Stripes are written in the background as they fill up, and once a file is pre-finalized the rest of its write is too
    /// (`WriteBufferFromRados`), so a delayed stream makes progress while others are written. Its memory is bounded by the
    /// window of `max_inflight_ops` stripes and the head, and is released as the writes complete.
    bool supportParallelWrite() const override { return true; }

    const RadosSettings & getSettings() const { return settings; }

    /// The I/O context of the meta pool in the namespace of the disk, for the meta store (section 5.15).
    rados_ioctx_t getMetaIoCtx() const;

    const RadosStripedObjects & getStripedObjects() const { return objects; }

    /// The same pools and namespace as the cephx user of the garbage collection (`gc_client_name`), with a cluster handle of its own,
    /// created on first use. Throws `INVALID_CONFIG_PARAMETER` if this server does not have the credential.
    std::shared_ptr<RadosObjectStorage> getGcObjectStorage() const;
    bool isForGc() const { return for_gc; }

private:
    static RadosStripedObjects connect(const String & disk_name, const RadosSettings & settings);

    const String disk_name;
    const RadosSettings settings;
    const bool for_gc;
    const RadosStripedObjects objects;
    mutable std::mutex gc_object_storage_mutex;
    mutable std::shared_ptr<RadosObjectStorage> gc_object_storage;

    void pollPoolUsage();
    /// No observation before the first poll. A failed poll does not overwrite the last valid sample.
    std::atomic<double> pool_used_ratio{-1.0};
    std::mutex poll_mutex;
    std::condition_variable poll_wakeup;
    bool stop_polling = false;
    ThreadFromGlobalPool poller;
    ThreadPool rollback_pool;
};

}
