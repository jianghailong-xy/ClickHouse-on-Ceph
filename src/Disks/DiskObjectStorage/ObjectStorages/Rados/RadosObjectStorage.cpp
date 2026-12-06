#include <Disks/DiskObjectStorage/ObjectStorages/Rados/RadosObjectStorage.h>

#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/ObjectStorageKeyGenerator.h>
#include <Common/PODArray.h>
#include <Common/logger_useful.h>
#include <Common/thread_local_rng.h>
#include <IO/ReadBufferFromFileBase.h>
#include <IO/ReadSettings.h>
#include <IO/WriteBufferFromFileBase.h>
#include <IO/WriteSettings.h>
#include <IO/copyData.h>

#include <Poco/Util/AbstractConfiguration.h>

#include <base/errnoToString.h>
#include <Common/Hex.h>

#include <fmt/format.h>

#include <cerrno>
#include <charconv>
#include <cstring>
#include <random>

namespace DB
{

namespace ErrorCodes
{
    extern const int ACCESS_DENIED;
    extern const int ARGUMENT_OUT_OF_BOUND;
    extern const int BAD_ARGUMENTS;
    extern const int CANNOT_READ_ALL_DATA;
    extern const int FILE_DOESNT_EXIST;
    extern const int LOGICAL_ERROR;
    extern const int NO_ELEMENTS_IN_CONFIG;
    extern const int NOT_ENOUGH_SPACE;
    extern const int NOT_IMPLEMENTED;
    extern const int RADOS_ERROR;
    extern const int SOCKET_TIMEOUT;
    extern const int TABLE_IS_READ_ONLY;
}

namespace FailPoints
{
    extern const char rados_head_write_lost_reply[];
    extern const char rados_head_write_retry_with_other_id[];
}

namespace
{

/// Attempts of one write when the operation times out (`-ETIMEDOUT`, with `op_timeout_ms`). A timed out write may
/// have been applied, which the head write recognizes by `ch.id` (design section 4.4).
constexpr size_t max_write_attempts = 3;

constexpr auto xattr_size = "ch.size";
constexpr auto xattr_stripe = "ch.stripe";
constexpr auto xattr_count = "ch.count";
constexpr auto xattr_id = "ch.id";

/// The object that records the stripe size of a namespace. Keys of logical objects never start with a dot.
constexpr auto layout_key = ".ch.layout";

int errorCodeFor(int rados_code)
{
    switch (-rados_code)
    {
        case ENOENT:
            return ErrorCodes::FILE_DOESNT_EXIST;
        case ENOSPC:
        case EDQUOT:
            return ErrorCodes::NOT_ENOUGH_SPACE;
        case ETIMEDOUT:
            return ErrorCodes::SOCKET_TIMEOUT;
        case EACCES:
        case EPERM:
            return ErrorCodes::ACCESS_DENIED;
        default:
            return ErrorCodes::RADOS_ERROR;
    }
}

/// Owns a `rados_write_op_t`.
class WriteOperation
{
public:
    explicit WriteOperation(const RadosAPI & rados_) : rados(rados_), op(rados.create_write_op())
    {
        if (!op)
            throw Exception(ErrorCodes::RADOS_ERROR, "Cannot create a RADOS write operation");
    }
    ~WriteOperation() { rados.release_write_op(op); }

    WriteOperation(const WriteOperation &) = delete;
    WriteOperation & operator=(const WriteOperation &) = delete;

    rados_write_op_t get() const { return op; }

private:
    const RadosAPI & rados;
    rados_write_op_t op;
};

std::optional<String> tryGetXattr(const RadosAPI & rados, rados_ioctx_t ioctx, const String & key, const char * name, int & error)
{
    char buffer[256];
    int rc = rados.getxattr(ioctx, key.c_str(), name, buffer, sizeof(buffer));
    if (rc < 0)
    {
        error = rc;
        return std::nullopt;
    }
    error = 0;
    return String(buffer, static_cast<size_t>(rc));
}

std::optional<UInt64> tryParseNumber(const String & value)
{
    UInt64 result = 0;
    auto [ptr, ec] = std::from_chars(value.data(), value.data() + value.size(), result);
    if (value.empty() || ec != std::errc() || ptr != value.data() + value.size())
        return std::nullopt;
    return result;
}

UInt64 parseXattrNumber(const String & value, const char * name, const String & key)
{
    auto result = tryParseNumber(value);
    if (!result)
        throw Exception(ErrorCodes::RADOS_ERROR, "The xattr {} of the RADOS object {} is not a number: '{}'", name, key, value);
    return *result;
}

}

RadosSettings RadosSettings::fromConfig(const Poco::Util::AbstractConfiguration & config, const String & config_prefix)
{
    RadosSettings settings;
    settings.ceph_conf = config.getString(config_prefix + ".ceph_conf", "");
    settings.mon_host = config.getString(config_prefix + ".mon_host", "");
    if (settings.ceph_conf.empty() && settings.mon_host.empty())
        settings.ceph_conf = "/etc/ceph/ceph.conf";
    settings.client_name = config.getString(config_prefix + ".client_name", settings.client_name);
    if (!settings.client_name.starts_with("client.") || settings.client_name.size() == strlen("client."))
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS, "The setting `client_name` of a rados disk must be a cephx name `client.<id>`, got '{}'", settings.client_name);
    settings.keyring = config.getString(config_prefix + ".keyring", "");
    settings.data_pool = config.getString(config_prefix + ".data_pool", "");
    if (settings.data_pool.empty())
        throw Exception(ErrorCodes::NO_ELEMENTS_IN_CONFIG, "The setting `data_pool` of a rados disk is required");
    settings.meta_pool = config.getString(config_prefix + ".meta_pool", "");
    settings.namespace_prefix = config.getString(config_prefix + ".namespace_prefix", "");
    settings.tenant = config.getString(config_prefix + ".tenant", settings.tenant);
    if (settings.tenant.empty() || settings.tenant.contains('/'))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The setting `tenant` of a rados disk must be non-empty and without '/', got '{}'", settings.tenant);
    settings.stripe_size = config.getUInt64(config_prefix + ".stripe_size", settings.stripe_size);
    if (settings.stripe_size == 0)
        throw Exception(ErrorCodes::ARGUMENT_OUT_OF_BOUND, "The setting `stripe_size` of a rados disk must be positive");
    settings.max_inflight_ops = config.getUInt64(config_prefix + ".max_inflight_ops", settings.max_inflight_ops);
    if (settings.max_inflight_ops == 0)
        throw Exception(ErrorCodes::ARGUMENT_OUT_OF_BOUND, "The setting `max_inflight_ops` of a rados disk must be positive");
    settings.op_timeout_ms = config.getUInt64(config_prefix + ".op_timeout_ms", settings.op_timeout_ms);
    settings.max_pool_used_ratio = config.getDouble(config_prefix + ".max_pool_used_ratio", settings.max_pool_used_ratio);
    if (!(settings.max_pool_used_ratio > 0 && settings.max_pool_used_ratio <= 1))
        throw Exception(
            ErrorCodes::ARGUMENT_OUT_OF_BOUND,
            "The setting `max_pool_used_ratio` of a rados disk must be in (0, 1], got {}",
            settings.max_pool_used_ratio);
    settings.read_only = config.getBool(config_prefix + ".readonly", false);
    return settings;
}

String RadosSettings::getNamespace() const
{
    return namespace_prefix.empty() ? tenant : namespace_prefix + "/" + tenant;
}


RadosCluster::RadosCluster(const RadosSettings & settings)
    : rados(RadosAPI::instance())
{
    if (int rc = rados.create2(&cluster, "ceph", settings.client_name.c_str(), 0); rc < 0)
        throw Exception(ErrorCodes::RADOS_ERROR, "Cannot create a RADOS cluster handle for {}: {}", settings.client_name, errnoToString(-rc));

    /// From here on the handle is shut down on an exception, before it is propagated.
    try
    {
        auto set = [&](const char * option, const String & value)
        {
            if (int rc = rados.conf_set(cluster, option, value.c_str()); rc < 0)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot set the Ceph option {} to '{}': {}", option, value, errnoToString(-rc));
        };

        if (!settings.ceph_conf.empty())
        {
            if (int rc = rados.conf_read_file(cluster, settings.ceph_conf.c_str()); rc < 0)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot read the Ceph configuration {}: {}", settings.ceph_conf, errnoToString(-rc));
        }
        if (!settings.mon_host.empty())
            set("mon_host", settings.mon_host);
        if (!settings.keyring.empty())
            set("keyring", settings.keyring);

        /// Before `rados_connect`: they apply to the whole handle (section 4.7). Ceph takes whole seconds.
        if (settings.op_timeout_ms)
        {
            const String seconds = std::to_string((settings.op_timeout_ms + 999) / 1000);
            set("rados_osd_op_timeout", seconds);
            set("rados_mon_op_timeout", seconds);
            set("client_mount_timeout", seconds);
        }

        if (int rc = rados.connect(cluster); rc < 0)
            throw Exception(
                errorCodeFor(rc) == ErrorCodes::SOCKET_TIMEOUT ? ErrorCodes::SOCKET_TIMEOUT : ErrorCodes::RADOS_ERROR,
                "Cannot connect to the Ceph cluster as {} (configuration '{}', monitors '{}'): {}",
                settings.client_name, settings.ceph_conf, settings.mon_host, errnoToString(-rc));
    }
    catch (...)
    {
        rados.shutdown(cluster);
        throw;
    }

    /// `libceph-common` loads its plugins itself while connecting (load-spike result, section 4, item 4).
    RadosAPI::refreshLoadedObjects();
}

RadosCluster::~RadosCluster()
{
    for (const auto & [_, ioctx] : ioctxs)
        rados.ioctx_destroy(ioctx);
    rados.shutdown(cluster);
}

rados_ioctx_t RadosCluster::getIoCtx(const String & pool, const String & nspace)
{
    std::lock_guard lock(mutex);
    auto key = std::make_pair(pool, nspace);
    if (auto it = ioctxs.find(key); it != ioctxs.end())
        return it->second;

    /// Allocated before the context is created, so that a refused allocation does not leak it.
    auto it = ioctxs.emplace(key, nullptr).first;
    rados_ioctx_t ioctx = nullptr;
    if (int rc = rados.ioctx_create(cluster, pool.c_str(), &ioctx); rc < 0)
    {
        ioctxs.erase(it);
        throw Exception(
            rc == -ENOENT ? ErrorCodes::BAD_ARGUMENTS : errorCodeFor(rc),
            "Cannot open the RADOS pool {}: {}", pool, errnoToString(-rc));
    }
    /// Set once, before the context is shared: the namespace is state of the context.
    rados.ioctx_set_namespace(ioctx, nspace.c_str());
    it->second = ioctx;
    return ioctx;
}

String RadosCluster::getFSID() const
{
    char buffer[64] = {};
    int rc = rados.cluster_fsid(cluster, buffer, sizeof(buffer));
    if (rc < 0)
        throw Exception(ErrorCodes::RADOS_ERROR, "Cannot get the fsid of the Ceph cluster: {}", errnoToString(-rc));
    return String(buffer, static_cast<size_t>(rc));
}

String RadosCluster::getConfigValue(const String & option) const
{
    char buffer[256] = {};
    if (int rc = rados.conf_get(cluster, option.c_str(), buffer, sizeof(buffer)); rc < 0)
        throw Exception(ErrorCodes::RADOS_ERROR, "Cannot get the Ceph option {}: {}", option, errnoToString(-rc));
    return String(buffer);
}


RadosStripedObjects::RadosStripedObjects(RadosClusterPtr cluster_, rados_ioctx_t ioctx_, UInt64 stripe_size_, String description_)
    : cluster(std::move(cluster_))
    , rados(cluster->api())
    , ioctx(ioctx_)
    , stripe_size(stripe_size_)
    , description(std::move(description_))
{
}

UInt64 RadosStripedObjects::getStripeCount(UInt64 size) const
{
    return size == 0 ? 1 : (size + stripe_size - 1) / stripe_size;
}

String RadosStripedObjects::getStripeKey(const String & key, UInt64 index)
{
    return index == 0 ? key : fmt::format("{}.{}", key, index);
}

String RadosStripedObjects::generateObjectID()
{
    std::uniform_int_distribution<UInt64> distribution;
    return getHexUIntLowercase(distribution(thread_local_rng)) + getHexUIntLowercase(distribution(thread_local_rng));
}

void RadosStripedObjects::throwError(int code, const String & operation, const String & key) const
{
    throw Exception(errorCodeFor(code), "RADOS {} of {} in {} failed: {}", operation, key, description, errnoToString(-code));
}

void RadosStripedObjects::writeStripe(const String & key, UInt64 index, const char * data, size_t size) const
{
    if (index == 0)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Stripe 0 of {} is written with the head", key);
    const String stripe_key = getStripeKey(key, index);
    int rc = 0;
    for (size_t attempt = 0; attempt < max_write_attempts; ++attempt)
    {
        WriteOperation op(rados);
        rados.write_op_write_full(op.get(), data, size);
        rc = rados.write_op_operate(op.get(), ioctx, stripe_key.c_str(), nullptr, LIBRADOS_OPERATION_FULL_TRY);
        if (rc != -ETIMEDOUT)
            break;
        LOG_INFO(getLogger("RadosObjectStorage"), "The write of {} in {} timed out, attempt {}", stripe_key, description, attempt + 1);
    }
    if (rc < 0)
        throwError(rc, "write", stripe_key);
}

void RadosStripedObjects::writeHead(
    const String & key, const char * data, size_t size, UInt64 total_size, UInt64 stripe_count, const String & id) const
{
    if (stripe_count != getStripeCount(total_size) || size > stripe_size)
        throw Exception(
            ErrorCodes::LOGICAL_ERROR, "Inconsistent head of {}: {} bytes of {} in {} stripes of {}", key, size, total_size, stripe_count, stripe_size);

    const String size_value = std::to_string(total_size);
    const String stripe_value = std::to_string(stripe_size);
    const String count_value = std::to_string(stripe_count);

    int rc = 0;
    for (size_t attempt = 0; attempt < max_write_attempts; ++attempt)
    {
        String attempt_id = id;
        /// As if another writer had created the same key, and the reply to this attempt was lost.
        fiu_do_on(FailPoints::rados_head_write_retry_with_other_id, { attempt_id = generateObjectID(); });

        WriteOperation op(rados);
        rados.write_op_create(op.get(), LIBRADOS_CREATE_EXCLUSIVE, nullptr);
        rados.write_op_write_full(op.get(), data, size);
        rados.write_op_setxattr(op.get(), xattr_size, size_value.data(), size_value.size());
        rados.write_op_setxattr(op.get(), xattr_stripe, stripe_value.data(), stripe_value.size());
        rados.write_op_setxattr(op.get(), xattr_count, count_value.data(), count_value.size());
        rados.write_op_setxattr(op.get(), xattr_id, attempt_id.data(), attempt_id.size());
        rc = rados.write_op_operate(op.get(), ioctx, key.c_str(), nullptr, LIBRADOS_OPERATION_FULL_TRY);

        if (attempt_id != id && rc == 0)
            rc = -ETIMEDOUT;
        /// The write was applied, but its reply is lost: the client sees a timeout.
        fiu_do_on(FailPoints::rados_head_write_lost_reply, { if (rc == 0) rc = -ETIMEDOUT; });

        if (rc == -EEXIST)
        {
            /// The head exists. If an earlier attempt of this write created it, its `ch.id` is ours.
            int error = 0;
            auto existing_id = tryGetXattr(rados, ioctx, key, xattr_id, error);
            if (!existing_id)
                throwError(error, "read of the xattr ch.id after -EEXIST", key);
            if (*existing_id == id)
            {
                LOG_INFO(getLogger("RadosObjectStorage"), "The head of {} in {} was written by an earlier attempt", key, description);
                return;
            }
            throw Exception(
                ErrorCodes::RADOS_ERROR,
                "The RADOS object {} in {} already exists with another ch.id ({}, this write has {}): a key collision",
                key, description, *existing_id, id);
        }
        if (rc != -ETIMEDOUT)
            break;
        LOG_INFO(getLogger("RadosObjectStorage"), "The head write of {} in {} timed out, attempt {}", key, description, attempt + 1);
    }
    if (rc < 0)
        throwError(rc, "head write", key);
}

void RadosStripedObjects::read(const String & key, char * to, size_t n, UInt64 offset) const
{
    while (n > 0)
    {
        const UInt64 index = offset / stripe_size;
        const UInt64 offset_in_stripe = offset % stripe_size;
        const size_t length = std::min<UInt64>(n, stripe_size - offset_in_stripe);
        const String stripe_key = getStripeKey(key, index);

        int rc = rados.read(ioctx, stripe_key.c_str(), to, length, offset_in_stripe);
        if (rc < 0)
            throwError(rc, "read", stripe_key);
        if (static_cast<size_t>(rc) != length)
            throw Exception(
                ErrorCodes::CANNOT_READ_ALL_DATA,
                "The RADOS object {} in {} is shorter than expected: read {} of {} bytes at offset {}",
                stripe_key, description, rc, length, offset_in_stripe);

        to += length;
        n -= length;
        offset += length;
    }
}

std::optional<RadosHeadAttributes> RadosStripedObjects::tryReadHead(const String & key) const
{
    RadosHeadAttributes result;
    UInt64 size = 0;
    if (int rc = rados.stat(ioctx, key.c_str(), &size, &result.mtime); rc < 0)
    {
        if (rc == -ENOENT)
            return std::nullopt;
        throwError(rc, "stat", key);
    }

    auto get = [&](const char * name) -> std::optional<String>
    {
        int error = 0;
        auto value = tryGetXattr(rados, ioctx, key, name, error);
        if (!value && error != -ENOENT)
            throwError(error, fmt::format("read of the xattr {}", name), key);
        return value;
    };
    auto size_value = get(xattr_size);
    auto stripe_value = get(xattr_stripe);
    auto count_value = get(xattr_count);
    auto id_value = get(xattr_id);
    /// Removed in between.
    if (!size_value || !stripe_value || !count_value || !id_value)
        return std::nullopt;

    result.size = parseXattrNumber(*size_value, xattr_size, key);
    result.stripe_size = parseXattrNumber(*stripe_value, xattr_stripe, key);
    result.stripe_count = parseXattrNumber(*count_value, xattr_count, key);
    result.id = std::move(*id_value);
    return result;
}

bool RadosStripedObjects::exists(const String & key) const
{
    UInt64 size = 0;
    time_t mtime = 0;
    int rc = rados.stat(ioctx, key.c_str(), &size, &mtime);
    if (rc == -ENOENT)
        return false;
    if (rc < 0)
        throwError(rc, "stat", key);
    return true;
}

bool RadosStripedObjects::remove(const String & key, std::optional<UInt64> size) const
{
    UInt64 stripe_count = 0;
    if (size)
    {
        stripe_count = getStripeCount(*size);
    }
    else
    {
        int error = 0;
        auto count_value = tryGetXattr(rados, ioctx, key, xattr_count, error);
        if (!count_value)
        {
            if (error == -ENOENT)
                return false;
            throwError(error, "read of the xattr ch.count", key);
        }
        stripe_count = parseXattrNumber(*count_value, xattr_count, key);
    }

    bool head_existed = false;
    /// The head last, so that an interrupted removal can be repeated with the size from the head.
    for (UInt64 index = stripe_count; index-- > 0;)
    {
        const String stripe_key = getStripeKey(key, index);
        WriteOperation op(rados);
        rados.write_op_remove(op.get());
        /// Without the flag a removal blocks on a full pool, and nothing could free it (`P1R.4`).
        int rc = rados.write_op_operate(op.get(), ioctx, stripe_key.c_str(), nullptr, LIBRADOS_OPERATION_FULL_TRY);
        if (rc < 0 && rc != -ENOENT)
            throwError(rc, "removal", stripe_key);
        if (index == 0)
            head_existed = rc == 0;
    }
    return head_existed;
}

void RadosStripedObjects::checkLayout(bool read_only) const
{
    const String stripe_value = std::to_string(stripe_size);
    int rc = -EEXIST;
    if (!read_only)
    {
        WriteOperation op(rados);
        rados.write_op_create(op.get(), LIBRADOS_CREATE_EXCLUSIVE, nullptr);
        rados.write_op_setxattr(op.get(), xattr_stripe, stripe_value.data(), stripe_value.size());
        rc = rados.write_op_operate(op.get(), ioctx, layout_key, nullptr, LIBRADOS_OPERATION_FULL_TRY);
    }
    if (rc == 0)
        return;
    if (rc != -EEXIST)
        throwError(rc, "creation", layout_key);

    int error = 0;
    auto recorded = tryGetXattr(rados, ioctx, layout_key, xattr_stripe, error);
    if (!recorded)
    {
        /// A read-only disk on a namespace that nothing has written to yet.
        if (read_only && error == -ENOENT)
            return;
        throwError(error, "read of the xattr ch.stripe", layout_key);
    }
    if (*recorded != stripe_value)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "The objects in {} are striped with stripe_size = {}, but the disk has stripe_size = {}. The stripe size of a "
            "namespace cannot change: reads and removals find the stripes of an object from it",
            description, *recorded, stripe_value);
}


namespace
{

/// Reads a striped object one buffer at a time, synchronously. Replaced by `ReadBufferFromRados` of `P1R.6`.
class RadosSyncReadBuffer : public ReadBufferFromFileBase
{
public:
    RadosSyncReadBuffer(
        const RadosStripedObjects & objects_,
        String key_,
        UInt64 size_,
        const ReadSettings & read_settings,
        bool use_external_buffer_)
        : ReadBufferFromFileBase(use_external_buffer_ ? 0 : read_settings.remote_fs_settings.buffer_size, nullptr, 0, size_)
        , objects(objects_)
        , key(std::move(key_))
        , size(size_)
        , use_external_buffer(use_external_buffer_)
    {
    }

    String getFileName() const override { return key; }

    off_t getPosition() override { return static_cast<off_t>(offset - available()); }

    off_t seek(off_t off, int whence) override
    {
        if (whence != SEEK_SET)
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Only SEEK_SET is supported by the reads of a rados disk");
        if (off < 0)
            throw Exception(ErrorCodes::ARGUMENT_OUT_OF_BOUND, "Seek position {} is negative", off);

        /// Inside the current buffer.
        const size_t buffer_begin = offset - working_buffer.size();
        if (!working_buffer.empty() && static_cast<size_t>(off) >= buffer_begin && static_cast<size_t>(off) <= offset)
        {
            pos = working_buffer.begin() + (off - buffer_begin);
            return off;
        }
        resetWorkingBuffer();
        offset = static_cast<size_t>(off);
        return off;
    }

    void setReadUntilPosition(size_t position) override
    {
        read_until_position = position;
        if (offset > position)
        {
            /// Drop what was read past the new bound, keeping the position.
            const size_t current = getPosition();
            resetWorkingBuffer();
            offset = current;
        }
    }

    void setReadUntilEnd() override { read_until_position.reset(); }

    bool supportsRightBoundedReads() const override { return true; }

    bool supportsExternalBufferMode() const override { return use_external_buffer; }

    bool supportsReadAt() override { return true; }

    size_t readBigAt(char * to, size_t n, size_t range_begin, const std::function<bool(size_t)> & progress_callback) const override
    {
        if (range_begin >= size)
            return 0;
        n = std::min<size_t>(n, size - range_begin);
        objects.read(key, to, n, range_begin);
        if (progress_callback)
            progress_callback(n);
        return n;
    }

private:
    bool nextImpl() override
    {
        const size_t end = std::min<size_t>(size, read_until_position.value_or(size));
        if (offset >= end)
            return false;

        if (use_external_buffer)
            working_buffer = internal_buffer;
        else
            working_buffer = Buffer(memory.data(), memory.data() + memory.size());

        const size_t n = std::min<size_t>(working_buffer.size(), end - offset);
        objects.read(key, working_buffer.begin(), n, offset);
        working_buffer.resize(n);
        offset += n;
        return true;
    }

    void resetWorkingBuffer()
    {
        working_buffer.resize(0);
        pos = working_buffer.end();
    }

    const RadosStripedObjects & objects;
    const String key;
    const UInt64 size;
    const bool use_external_buffer;
    /// The position in the object after the end of `working_buffer`.
    size_t offset = 0;
    std::optional<size_t> read_until_position;
};

/// Writes a striped object synchronously: stripes 1..N-1 when they are full, then the head with stripe 0.
/// Memory grows with the data, up to two stripes. Replaced by `WriteBufferFromRados` of `P1R.6`.
class RadosSyncWriteBuffer : public WriteBufferFromFileBase
{
public:
    RadosSyncWriteBuffer(const RadosStripedObjects & objects_, String key_, size_t buf_size)
        : WriteBufferFromFileBase(std::min<size_t>(buf_size, objects_.getStripeSize()), nullptr, 0)
        , objects(objects_)
        , key(std::move(key_))
        , id(RadosStripedObjects::generateObjectID())
    {
    }

    std::string getFileName() const override { return key; }

    void sync() override { next(); }

private:
    void nextImpl() override
    {
        const char * data = working_buffer.begin();
        size_t remaining = offset();
        while (remaining > 0)
        {
            if (current.size() == objects.getStripeSize())
                emitCurrent();
            const size_t n = std::min<size_t>(remaining, objects.getStripeSize() - current.size());
            current.insert(data, data + n);
            data += n;
            remaining -= n;
            total_size += n;
        }
    }

    void finalizeImpl() override
    {
        next();
        if (!current.empty() || stripes_emitted == 0)
            emitCurrent();
        objects.writeHead(key, head.data(), head.size(), total_size, stripes_emitted, id);
    }

    void emitCurrent()
    {
        if (stripes_emitted == 0)
            head.swap(current);
        else
            objects.writeStripe(key, stripes_emitted, current.data(), current.size());
        current.clear();
        ++stripes_emitted;
    }

    const RadosStripedObjects & objects;
    const String key;
    const String id;
    PODArray<char> head;
    PODArray<char> current;
    UInt64 stripes_emitted = 0;
    UInt64 total_size = 0;
};

}


RadosObjectStorage::RadosObjectStorage(String disk_name_, RadosSettings settings_)
    : disk_name(std::move(disk_name_))
    , settings(std::move(settings_))
    , objects(connect(disk_name, settings))
{
    objects.checkLayout(settings.read_only);
}

RadosStripedObjects RadosObjectStorage::connect(const String & disk_name, const RadosSettings & settings)
{
    auto cluster = std::make_shared<RadosCluster>(settings);

    /// A full write larger than `osd_max_write_size` (MiB) is refused by the OSDs (section 4.4).
    const String max_write_size_value = cluster->getConfigValue("osd_max_write_size");
    const auto max_write_size_mib = tryParseNumber(max_write_size_value);
    if (!max_write_size_mib)
        throw Exception(ErrorCodes::RADOS_ERROR, "The Ceph option osd_max_write_size is not a number of MiB: '{}'", max_write_size_value);
    const UInt64 max_write_size = *max_write_size_mib * 1024 * 1024;
    if (settings.stripe_size >= max_write_size)
        throw Exception(
            ErrorCodes::ARGUMENT_OUT_OF_BOUND,
            "The setting `stripe_size` ({}) of the rados disk {} must be below `osd_max_write_size` ({} bytes)",
            settings.stripe_size, disk_name, max_write_size);

    rados_ioctx_t ioctx = cluster->getIoCtx(settings.data_pool, settings.getNamespace());
    String description = fmt::format("rados://{}/{}/{}", cluster->getFSID(), settings.data_pool, settings.getNamespace());
    LOG_INFO(getLogger("RadosObjectStorage"), "The disk {} uses {} as {}, stripe size {}", disk_name, description, settings.client_name, settings.stripe_size);
    return RadosStripedObjects(std::move(cluster), ioctx, settings.stripe_size, std::move(description));
}

rados_ioctx_t RadosObjectStorage::getMetaIoCtx() const
{
    if (settings.meta_pool.empty())
        throw Exception(ErrorCodes::NO_ELEMENTS_IN_CONFIG, "The rados disk {} has no `meta_pool`", disk_name);
    return objects.getCluster()->getIoCtx(settings.meta_pool, settings.getNamespace());
}

bool RadosObjectStorage::exists(const StoredObject & object) const
{
    return objects.exists(object.remote_path);
}

std::unique_ptr<ReadBufferFromFileBase> RadosObjectStorage::readObject( /// NOLINT
    const StoredObject & object,
    const ReadSettings & read_settings,
    std::optional<size_t> /* read_hint */,
    bool use_external_buffer,
    bool /* restrict_seek */) const
{
    UInt64 size = object.bytes_size;
    if (size == StoredObject::UnknownSize)
    {
        auto head = objects.tryReadHead(object.remote_path);
        if (!head)
            throw Exception(ErrorCodes::FILE_DOESNT_EXIST, "The RADOS object {} does not exist in {}", object.remote_path, getDescription());
        size = head->size;
    }
    return std::make_unique<RadosSyncReadBuffer>(objects, object.remote_path, size, patchSettings(read_settings), use_external_buffer);
}

std::unique_ptr<WriteBufferFromFileBase> RadosObjectStorage::writeObject( /// NOLINT
    const StoredObject & object,
    WriteMode mode,
    std::optional<ObjectAttributes> /* attributes */,
    size_t buf_size,
    const WriteSettings & /* write_settings */)
{
    if (settings.read_only)
        throw Exception(ErrorCodes::TABLE_IS_READ_ONLY, "The rados disk {} is read-only", disk_name);
    if (mode != WriteMode::Rewrite)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Objects of a rados disk are written once and never appended to");
    return std::make_unique<RadosSyncWriteBuffer>(objects, object.remote_path, buf_size);
}

void RadosObjectStorage::removeObjectIfExists(const StoredObject & object)
{
    if (settings.read_only)
        throw Exception(ErrorCodes::TABLE_IS_READ_ONLY, "The rados disk {} is read-only", disk_name);
    std::optional<UInt64> size;
    if (object.bytes_size != StoredObject::UnknownSize)
        size = object.bytes_size;
    objects.remove(object.remote_path, size);
}

void RadosObjectStorage::removeObjectsIfExist(const StoredObjects & objects_to_remove, StoredObjects * successful_objects)
{
    for (const auto & object : objects_to_remove)
    {
        removeObjectIfExists(object);
        if (successful_objects)
            successful_objects->push_back(object);
    }
}

std::optional<ObjectMetadata> RadosObjectStorage::tryGetObjectMetadata(const std::string & path, bool /* with_tags */) const
{
    auto head = objects.tryReadHead(path);
    if (!head)
        return std::nullopt;
    ObjectMetadata metadata;
    metadata.size_bytes = head->size;
    metadata.last_modified = Poco::Timestamp::fromEpochTime(head->mtime);
    /// Objects are never overwritten under the same key, and `ch.id` is new for every write (section 4.9).
    metadata.etag = head->id;
    return metadata;
}

ObjectMetadata RadosObjectStorage::getObjectMetadata(const std::string & path, bool with_tags) const
{
    auto metadata = tryGetObjectMetadata(path, with_tags);
    if (!metadata)
        throw Exception(ErrorCodes::FILE_DOESNT_EXIST, "The RADOS object {} does not exist in {}", path, getDescription());
    return std::move(*metadata);
}

void RadosObjectStorage::copyObject( /// NOLINT
    const StoredObject & object_from,
    const StoredObject & object_to,
    const ReadSettings & read_settings,
    const WriteSettings & write_settings,
    std::optional<ObjectAttributes> object_to_attributes)
{
    /// A streaming read and write: copies are rare (section 4.9).
    auto in = readObject(object_from, read_settings);
    auto out = writeObject(object_to, WriteMode::Rewrite, object_to_attributes, DBMS_DEFAULT_BUFFER_SIZE, write_settings);
    copyData(*in, *out);
    out->finalize();
}

ObjectStorageKeyGeneratorPtr RadosObjectStorage::createKeyGenerator() const
{
    /// Random keys spread the objects over the placement groups; they never contain a dot, which separates the
    /// number of a stripe.
    return createObjectStorageKeyGeneratorByTemplate("[a-z]{3}/[a-z]{29}");
}

}
