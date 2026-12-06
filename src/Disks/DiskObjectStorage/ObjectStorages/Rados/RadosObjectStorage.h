#pragma once

#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage.h>
#include <Disks/DiskObjectStorage/ObjectStorages/Rados/RadosAPI.h>
#include <Common/MapWithMemoryTracking.h>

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
    String data_pool;
    /// For the meta store of the catalog engine (section 5.15); optional for `MergeTree` and `ReplicatedMergeTree`.
    String meta_pool;
    /// The namespace of the objects is `<namespace_prefix>/<tenant>` (section 4.10), or `<tenant>` without a prefix.
    String namespace_prefix;
    String tenant = "default";
    /// Size of one stripe of a logical object (section 4.4). Fixed for a namespace: reads and removals compute the
    /// stripes from it, so a disk refuses to start with a stripe size other than the one recorded in the namespace.
    UInt64 stripe_size = 4 * 1024 * 1024;
    /// Bound of the in-flight asynchronous operations of one buffer (`P1R.6`).
    UInt64 max_inflight_ops = 64;
    /// Applied before `rados_connect` as `rados_osd_op_timeout`, `rados_mon_op_timeout` and `client_mount_timeout`
    /// (section 4.7); 0 waits forever.
    UInt64 op_timeout_ms = 30000;
    /// Inserts are rejected above this used ratio of the data pool (`P1R.8`).
    double max_pool_used_ratio = 0.85;
    bool read_only = false;

    static RadosSettings fromConfig(const Poco::Util::AbstractConfiguration & config, const String & config_prefix);

    String getNamespace() const;
};

/// One `rados_t` cluster handle per disk (thread-safe, multiplexes the connections), and one `rados_ioctx_t` per
/// (pool, namespace), created on first use and kept until the handle is destroyed.
class RadosCluster
{
public:
    /// Creates the handle, applies the configuration and connects. Throws `RADOS_ERROR` if it cannot connect.
    explicit RadosCluster(const RadosSettings & settings);
    ~RadosCluster();

    RadosCluster(const RadosCluster &) = delete;
    RadosCluster & operator=(const RadosCluster &) = delete;

    const RadosAPI & api() const { return rados; }

    /// The I/O context of `pool` with its namespace set to `nspace`. Valid as long as this object.
    rados_ioctx_t getIoCtx(const String & pool, const String & nspace);

    String getFSID() const;

    /// The value of a configuration option of the handle, as librados reports it.
    String getConfigValue(const String & option) const;

private:
    const RadosAPI & rados;
    rados_t cluster = nullptr;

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

    /// A random ID for `ch.id`, which identifies one write of a head.
    static String generateObjectID();

    /// Writes stripe `index` >= 1 of `key`. Idempotent, so a timed out write is retried.
    void writeStripe(const String & key, UInt64 index, const char * data, size_t size) const;

    /// Writes the head of `key` with stripe 0 and the xattrs. A timed out write is retried; if a retry finds the
    /// head existing (`-EEXIST`), the head is read back: with `ch.id` equal to `id`, an earlier attempt was applied
    /// and the write is complete; otherwise it is a key collision, and an exception.
    void writeHead(const String & key, const char * data, size_t size, UInt64 total_size, UInt64 stripe_count, const String & id) const;

    /// Reads `n` bytes from `offset` of the logical object `key`; the range must be inside the object, whose size the
    /// caller knows, so no attribute is read. Throws `CANNOT_READ_ALL_DATA` if the object has fewer bytes.
    void read(const String & key, char * to, size_t n, UInt64 offset) const;

    /// The attributes of the head, or nullopt if there is no head.
    std::optional<RadosHeadAttributes> tryReadHead(const String & key) const;

    bool exists(const String & key) const;

    /// Removes the stripes N-1..1 and then the head, where N is computed from `size`, the logical size known to the
    /// caller; works without a head. A missing stripe is not an error. With an unknown size, it is read from the head;
    /// without a head it removes nothing. Returns whether the head existed.
    bool remove(const String & key, std::optional<UInt64> size) const;

    /// Records `stripe_size` in the namespace (the object `.ch.layout`) or checks that the recorded one is the same.
    void checkLayout(bool read_only) const;

    const String & getDescription() const { return description; }

    const RadosClusterPtr & getCluster() const { return cluster; }

private:
    [[noreturn]] void throwError(int code, const String & operation, const String & key) const;

    RadosClusterPtr cluster;
    const RadosAPI & rados;
    rados_ioctx_t ioctx;
    const UInt64 stripe_size;
    const String description;
};

/// `IObjectStorage` on RADOS through the librados C API loaded at run time (design section 4).
/// Supported only in builds with `USE_RADOS`: elsewhere the creation throws `SUPPORT_IS_DISABLED`.
///
/// The read and write buffers here are synchronous, one stripe at a time; `P1R.6` replaces them by
/// `ReadBufferFromRados` and `WriteBufferFromRados` with a bounded window of asynchronous operations.
class RadosObjectStorage : public IObjectStorage
{
public:
    RadosObjectStorage(String disk_name_, RadosSettings settings_);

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

    void shutdown() override {}

    void startup() override {}

    String getObjectsNamespace() const override { return settings.data_pool + "/" + settings.getNamespace(); }

    ObjectStorageKeyGeneratorPtr createKeyGenerator() const override;

    bool isRemote() const override { return true; }

    bool supportsCache() const override { return true; }

    bool isReadOnly() const override { return settings.read_only; }

    const RadosSettings & getSettings() const { return settings; }

    /// The I/O context of the meta pool in the namespace of the disk, for the meta store (section 5.15).
    rados_ioctx_t getMetaIoCtx() const;

    const RadosStripedObjects & getStripedObjects() const { return objects; }

private:
    static RadosStripedObjects connect(const String & disk_name, const RadosSettings & settings);

    const String disk_name;
    const RadosSettings settings;
    const RadosStripedObjects objects;
};

}
