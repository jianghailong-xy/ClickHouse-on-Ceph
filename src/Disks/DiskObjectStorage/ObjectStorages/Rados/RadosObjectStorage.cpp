#include <Disks/DiskObjectStorage/ObjectStorages/Rados/RadosObjectStorage.h>

#include <Disks/DiskObjectStorage/ObjectStorages/Rados/RadosException.h>
#include <Disks/DiskObjectStorage/ObjectStorages/Rados/RadosRequest.h>
#include <Disks/DiskObjectStorage/ObjectStorages/Rados/ReadBufferFromRados.h>
#include <Disks/DiskObjectStorage/ObjectStorages/Rados/WriteBufferFromRados.h>

#include <Disks/DiskObjectStorage/ObjectStorages/ObjectStorageIterator.h>
#include <Common/CurrentMetrics.h>
#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/ProfileEvents.h>
#include <Common/ObjectStorageKeyGenerator.h>
#include <Common/logger_useful.h>
#include <Common/noexcept_scope.h>
#include <Common/setThreadName.h>
#include <Common/threadPoolCallbackRunner.h>
#include <Common/thread_local_rng.h>
#include <Formats/FormatSettings.h>
#include <IO/ReadBufferFromFileBase.h>
#include <IO/ReadSettings.h>
#include <IO/WriteBufferFromFileBase.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <IO/WriteSettings.h>
#include <IO/copyData.h>

#include <Poco/JSON/Object.h>
#include <Poco/JSON/Parser.h>
#include <Poco/Util/AbstractConfiguration.h>

#include <base/errnoToString.h>
#include <base/scope_guard.h>
#include <Common/Hex.h>

#include <fmt/format.h>

#include <algorithm>
#include <cerrno>
#include <charconv>
#include <cstring>
#include <random>

#include <unistd.h>

namespace CurrentMetrics
{
    extern const Metric RadosRollbackThreads;
    extern const Metric RadosRollbackThreadsActive;
    extern const Metric RadosRollbackThreadsScheduled;
}

namespace ProfileEvents
{
    extern const Event RadosReadRequests;
    extern const Event RadosWriteRequests;
    extern const Event RadosRemoveRequests;
    extern const Event RadosMetadataRequests;
    extern const Event RadosListRequests;
    extern const Event RadosReadBytes;
    extern const Event RadosWriteBytes;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int ARGUMENT_OUT_OF_BOUND;
    extern const int BAD_ARGUMENTS;
    extern const int CANNOT_READ_ALL_DATA;
    extern const int FILE_DOESNT_EXIST;
    extern const int INVALID_CONFIG_PARAMETER;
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

constexpr auto xattr_size = "ch.size";
constexpr auto xattr_stripe = "ch.stripe";
constexpr auto xattr_count = "ch.count";
constexpr auto xattr_id = "ch.id";

/// The object that records the stripe size of a namespace. Keys of logical objects never start with a dot.
constexpr auto layout_key = ".ch.layout";

/// Objects per request of a listing without an explicit batch size.
constexpr size_t default_list_batch_size = 1000;

std::optional<String> tryGetXattr(const RadosAPI & rados, rados_ioctx_t ioctx, const String & key, const char * name, int & error)
{
    char buffer[256];
    int rc = radosRequest(ProfileEvents::RadosMetadataRequests, [&] { return rados.getxattr(ioctx, key.c_str(), name, buffer, sizeof(buffer)); });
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
    settings.gc_client_name = config.getString(config_prefix + ".gc_client_name", "");
    settings.gc_keyring = config.getString(config_prefix + ".gc_keyring", "");
    if (settings.gc_client_name.empty() != settings.gc_keyring.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The settings `gc_client_name` and `gc_keyring` of a rados disk must be set together");
    if (!settings.gc_client_name.empty() && (!settings.gc_client_name.starts_with("client.") || settings.gc_client_name.size() == strlen("client.")))
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS, "The setting `gc_client_name` of a rados disk must be a cephx name `client.<id>`, got '{}'", settings.gc_client_name);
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
    if (!settings.op_timeout_ms)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The setting `op_timeout_ms` of a rados disk must be positive");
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

bool RadosSettings::hasGcCredential(String & reason) const
{
    if (gc_client_name.empty())
    {
        reason = "it has no `gc_client_name` and `gc_keyring`";
        return false;
    }
    if (0 != access(gc_keyring.c_str(), R_OK))
    {
        reason = fmt::format("its `gc_keyring` {} cannot be read: {}", gc_keyring, errnoToString());
        return false;
    }
    return true;
}


RadosCluster::RadosCluster(const RadosSettings & settings, const RadosAPI & rados_)
    : rados(rados_)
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

        /// Also before the file: reading it builds the cephx key registry, which otherwise searches the default
        /// keyrings in /etc/ceph and complains on stderr when they are missing. Set again after the file, which wins.
        if (!settings.keyring.empty())
            set("keyring", settings.keyring);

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
        const String seconds = std::to_string(settings.op_timeout_ms / 1000 + (settings.op_timeout_ms % 1000 != 0));
        set("rados_osd_op_timeout", seconds);
        set("rados_mon_op_timeout", seconds);
        set("client_mount_timeout", seconds);

        if (int rc = rados.connect(cluster); rc < 0)
            throw Exception(
                radosErrorCode(rc) == ErrorCodes::SOCKET_TIMEOUT ? ErrorCodes::SOCKET_TIMEOUT : ErrorCodes::RADOS_ERROR,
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

    try
    {
        reaper = std::make_unique<RadosAioReaper>();
    }
    catch (...)
    {
        rados.shutdown(cluster);
        throw;
    }
}

RadosCluster::~RadosCluster()
{
    /// Waits for the operations that buffers gave up on: their completions need the handle and the I/O contexts.
    reaper.reset();
    for (const auto & [_, ioctx] : ioctxs)
        rados.ioctx_destroy(ioctx);
    rados.shutdown(cluster);
}

UInt64 RadosCluster::getPoolObjectCount(rados_ioctx_t ioctx) const
{
    rados_pool_stat_t usage{};
    if (int rc = rados.ioctx_pool_stat(ioctx, &usage); rc < 0)
        throw RadosException(rc, "Cannot get the usage of a RADOS pool: {}", errnoToString(-rc));
    return usage.num_objects;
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
            rc == -ENOENT ? ErrorCodes::BAD_ARGUMENTS : radosErrorCode(rc),
            "Cannot open the RADOS pool {}: {}", pool, errnoToString(-rc));
    }
    /// Set once, before the context is shared: the namespace is state of the context.
    rados.ioctx_set_namespace(ioctx, nspace.c_str());
    it->second = ioctx;
    return ioctx;
}

double RadosCluster::getPoolUsedRatio(const String & pool, rados_ioctx_t ioctx) const
{
    WriteBufferFromOwnString command;
    writeString(R"({"prefix":"osd pool get-quota","pool":)", command);
    writeJSONString(pool, command, {});
    writeString(R"(,"format":"json"})", command);
    const char * command_ptr = command.str().c_str();
    char * reply = nullptr;
    size_t reply_size = 0;
    SCOPE_EXIT(if (reply) rados.buffer_free(reply));
    int rc = rados.mon_command(cluster, &command_ptr, 1, nullptr, 0, &reply, &reply_size, nullptr, nullptr);
    if (rc < 0)
        throw RadosException(rc, "Cannot get the quota of RADOS pool '{}': {}", pool, errnoToString(-rc));
    if (!reply || !reply_size)
        throw Exception(ErrorCodes::RADOS_ERROR, "Ceph returned an empty quota for RADOS pool '{}'", pool);

    Poco::JSON::Parser parser;
    const auto quota = parser.parse(String(reply, reply_size)).extract<Poco::JSON::Object::Ptr>();
    if (!quota)
        throw Exception(ErrorCodes::RADOS_ERROR, "Ceph returned an invalid quota for RADOS pool '{}'", pool);
    const auto byte_limit = quota->getValue<UInt64>("quota_max_bytes");
    const auto object_limit = quota->getValue<UInt64>("quota_max_objects");
    double byte_ratio = 0;
    if (byte_limit)
    {
        /// Ceph enforces byte quotas on logical bytes, not the raw allocation reported by the pool stats.
        byte_ratio = static_cast<double>(quota->getValue<UInt64>("current_num_bytes")) / static_cast<double>(byte_limit);
    }
    else
    {
        rados_pool_stat_t usage{};
        rc = rados.ioctx_pool_stat(ioctx, &usage);
        if (rc < 0)
            throw RadosException(rc, "Cannot get RADOS pool '{}' usage: {}", pool, errnoToString(-rc));
        rados_cluster_stat_t capacity{};
        rc = rados.cluster_stat(cluster, &capacity);
        if (rc < 0)
            throw RadosException(rc, "Cannot get RADOS cluster capacity: {}", errnoToString(-rc));
        if (!capacity.kb)
            throw Exception(ErrorCodes::RADOS_ERROR, "Ceph reports zero cluster capacity");
        byte_ratio = static_cast<double>(usage.num_bytes) / (1024.0 * static_cast<double>(capacity.kb));
    }
    const double object_ratio = object_limit
        ? static_cast<double>(quota->getValue<UInt64>("current_num_objects")) / static_cast<double>(object_limit)
        : 0.0;
    return std::max(byte_ratio, object_ratio);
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

bool RadosStripedObjects::isHeadKey(const String & key)
{
    if (key.empty() || key.front() == '.')
        return false;
    const size_t dot = key.rfind('.');
    if (dot == String::npos || dot + 1 == key.size())
        return true;
    return !std::all_of(key.begin() + dot + 1, key.end(), [](char c) { return c >= '0' && c <= '9'; });
}

String RadosStripedObjects::generateObjectID()
{
    std::uniform_int_distribution<UInt64> distribution;
    return getHexUIntLowercase(distribution(thread_local_rng)) + getHexUIntLowercase(distribution(thread_local_rng));
}

void RadosStripedObjects::throwError(int code, const String & operation, const String & key) const
{
    throw RadosException(code, "RADOS {} of {} in {} failed: {}", operation, key, description, errnoToString(-code));
}

void RadosStripedObjects::startRead(
    RadosAioOperation & operation, const String & key, UInt64 index, UInt64 offset_in_stripe, size_t length) const
{
    if (offset_in_stripe + length > stripe_size)
        throw Exception(
            ErrorCodes::LOGICAL_ERROR, "A read of {} bytes at offset {} of stripe {} of {} crosses the stripe size {}",
            length, offset_in_stripe, index, key, stripe_size);
    operation.object_key = getStripeKey(key, index);
    operation.stripe_index = index;
    operation.offset_in_stripe = offset_in_stripe;
    operation.buffer.resize(length);
    operation.start(ProfileEvents::RadosReadRequests, [&](rados_completion_t completion)
    {
        return rados.aio_read(ioctx, operation.object_key.c_str(), completion, operation.buffer.data(), length, offset_in_stripe);
    });
}

void RadosStripedObjects::checkRead(const RadosAioOperation & operation, int rc) const
{
    if (rc < 0)
        throwError(rc, "read", operation.object_key);
    ProfileEvents::increment(ProfileEvents::RadosReadBytes, rc);
    if (static_cast<size_t>(rc) != operation.buffer.size())
        throw Exception(
            ErrorCodes::CANNOT_READ_ALL_DATA,
            "The RADOS object {} in {} is shorter than expected: read {} of {} bytes at offset {}",
            operation.object_key, description, rc, operation.buffer.size(), operation.offset_in_stripe);
}

void RadosStripedObjects::startStripeWrite(RadosAioOperation & operation, const String & key, UInt64 index) const
{
    if (index == 0)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Stripe 0 of {} is written with the head", key);
    if (operation.buffer.size() > stripe_size)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Stripe {} of {} has {} bytes, more than the stripe size {}", index, key, operation.buffer.size(), stripe_size);
    operation.object_key = getStripeKey(key, index);
    operation.stripe_index = index;
    operation.offset_in_stripe = 0;
    rados_write_op_t write_op = operation.newWriteOperation();
    rados.write_op_write_full(write_op, operation.buffer.data(), operation.buffer.size());
    operation.start(ProfileEvents::RadosWriteRequests, [&](rados_completion_t completion)
    {
        return rados.aio_write_op_operate(write_op, ioctx, completion, operation.object_key.c_str(), nullptr, LIBRADOS_OPERATION_FULL_TRY);
    });
}

void RadosStripedObjects::checkStripeWrite(const RadosAioOperation & operation, int rc) const
{
    if (rc < 0)
        throwError(rc, "write", operation.object_key);
    ProfileEvents::increment(ProfileEvents::RadosWriteBytes, operation.buffer.size());
}

void RadosStripedObjects::writeHead(
    RadosAioOperation & operation, const String & key, UInt64 total_size, UInt64 stripe_count, const String & id) const
{
    const char * data = operation.buffer.data();
    const size_t size = operation.buffer.size();
    if (stripe_count != getStripeCount(total_size) || size > stripe_size)
        throw Exception(
            ErrorCodes::LOGICAL_ERROR, "Inconsistent head of {}: {} bytes of {} in {} stripes of {}", key, size, total_size, stripe_count, stripe_size);

    const String size_value = std::to_string(total_size);
    const String stripe_value = std::to_string(stripe_size);
    const String count_value = std::to_string(stripe_count);
    operation.object_key = key;
    operation.stripe_index = 0;
    operation.offset_in_stripe = 0;

    int rc = 0;
    for (size_t attempt = 0; attempt < max_write_attempts; ++attempt)
    {
        String attempt_id = id;
        /// As if another writer had created the same key, and the reply to this attempt was lost.
        fiu_do_on(FailPoints::rados_head_write_retry_with_other_id, { attempt_id = generateObjectID(); });

        rados_write_op_t write_op = operation.newWriteOperation();
        rados.write_op_create(write_op, LIBRADOS_CREATE_EXCLUSIVE, nullptr);
        rados.write_op_write_full(write_op, data, size);
        rados.write_op_setxattr(write_op, xattr_size, size_value.data(), size_value.size());
        rados.write_op_setxattr(write_op, xattr_stripe, stripe_value.data(), stripe_value.size());
        rados.write_op_setxattr(write_op, xattr_count, count_value.data(), count_value.size());
        rados.write_op_setxattr(write_op, xattr_id, attempt_id.data(), attempt_id.size());
        operation.start(ProfileEvents::RadosWriteRequests, [&](rados_completion_t completion)
        {
            return rados.aio_write_op_operate(write_op, ioctx, completion, key.c_str(), nullptr, LIBRADOS_OPERATION_FULL_TRY);
        });
        rc = operation.wait();
        if (rc == 0)
            ProfileEvents::increment(ProfileEvents::RadosWriteBytes, size);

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

std::optional<RadosHeadAttributes> RadosStripedObjects::tryReadHead(const String & key) const
{
    RadosHeadAttributes result;
    UInt64 size = 0;
    if (int rc = radosRequest(ProfileEvents::RadosMetadataRequests, [&] { return rados.stat(ioctx, key.c_str(), &size, &result.mtime); }); rc < 0)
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
    int rc = radosRequest(ProfileEvents::RadosMetadataRequests, [&] { return rados.stat(ioctx, key.c_str(), &size, &mtime); });
    if (rc == -ENOENT)
        return false;
    if (rc < 0)
        throwError(rc, "stat", key);
    return true;
}

void RadosStripedObjects::startRemove(RadosAioOperation & operation, const String & key, UInt64 index) const
{
    operation.object_key = getStripeKey(key, index);
    operation.stripe_index = index;
    operation.offset_in_stripe = 0;
    rados_write_op_t write_op = operation.newWriteOperation();
    rados.write_op_remove(write_op);
    /// Without the flag a removal blocks on a full pool, and nothing could free it (`P1R.4`).
    operation.start(ProfileEvents::RadosRemoveRequests, [&](rados_completion_t completion)
    {
        return rados.aio_write_op_operate(write_op, ioctx, completion, operation.object_key.c_str(), nullptr, LIBRADOS_OPERATION_FULL_TRY);
    });
}

void RadosStripedObjects::remove(
    const VectorWithMemoryTracking<Removal> & removals, size_t max_in_flight, const std::function<void(size_t)> & on_removed) const
{
    /// The stripes of each object whose removal has not completed yet: its head is removed once this drops to 0.
    VectorWithMemoryTracking<UInt64> stripes_left(removals.size());
    /// Declared after everything the operations in it use; destroying it hands the removals in flight to the reaper.
    RadosAioWindow window(cluster->getReaper(), max_in_flight);

    auto start = [&](size_t batch_index, UInt64 index)
    {
        RadosAioOperation & operation = window.add(rados, ioctx);
        operation.batch_index = batch_index;
        startRemove(operation, removals[batch_index].key, index);
    };

    /// Waits for the oldest removal. When it was the last stripe of its object, the head of the object is removed next,
    /// with the same record, in the place it frees.
    auto complete_oldest = [&]
    {
        const int rc = window.front().wait();
        RadosAioOperationPtr operation = window.popFront();
        if (rc < 0 && rc != -ENOENT)
            throwError(rc, "removal", operation->object_key);
        const size_t batch_index = operation->batch_index;
        if (operation->stripe_index == 0)
        {
            on_removed(batch_index);
            return;
        }
        if (--stripes_left[batch_index] == 0)
            startRemove(window.add(std::move(operation)), removals[batch_index].key, 0);
    };

    for (size_t i = 0; i < removals.size(); ++i)
    {
        const auto & [key, size] = removals[i];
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
                if (error != -ENOENT)
                    throwError(error, "read of the xattr ch.count", key);
                /// Without a head the stripes are unknown; such an object has nothing more to remove.
                on_removed(i);
                continue;
            }
            /// At least the head, even if the head is damaged.
            stripe_count = std::max<UInt64>(parseXattrNumber(*count_value, xattr_count, key), 1);
        }

        stripes_left[i] = stripe_count - 1;
        /// The stripes from the last one down, then (`complete_oldest`) the head after all of them.
        for (UInt64 index = stripe_count - 1; index > 0; --index)
        {
            while (window.full())
                complete_oldest();
            start(i, index);
        }
        if (stripe_count <= 1)
        {
            while (window.full())
                complete_oldest();
            start(i, 0);
        }
    }

    while (!window.empty())
        complete_oldest();
}

void RadosStripedObjects::checkLayout(bool read_only) const
{
    const String stripe_value = std::to_string(stripe_size);
    int error = 0;
    auto recorded = tryGetXattr(rados, ioctx, layout_key, xattr_stripe, error);
    if (!recorded && error == -ENOENT)
    {
        if (read_only)
            return;

        RadosWriteOperation op(rados);
        rados.write_op_create(op.get(), LIBRADOS_CREATE_EXCLUSIVE, nullptr);
        rados.write_op_setxattr(op.get(), xattr_stripe, stripe_value.data(), stripe_value.size());
        const int rc = radosRequest(ProfileEvents::RadosWriteRequests, [&]
            { return rados.write_op_operate(op.get(), ioctx, layout_key, nullptr, LIBRADOS_OPERATION_FULL_TRY); });
        if (rc == 0)
            return;
        if (rc != -EEXIST)
            throwError(rc, "creation", layout_key);

        /// Another disk initialized the namespace. Check its layout before using it.
        recorded = tryGetXattr(rados, ioctx, layout_key, xattr_stripe, error);
    }
    if (!recorded)
        throwError(error, "read of the xattr ch.stripe", layout_key);
    if (*recorded != stripe_value)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "The objects in {} are striped with stripe_size = {}, but the disk has stripe_size = {}. The stripe size of a "
            "namespace cannot change: reads and removals find the stripes of an object from it",
            description, *recorded, stripe_value);
}


RadosObjectLister::RadosObjectLister(
    RadosClusterPtr cluster_, rados_ioctx_t ioctx_, size_t slice_index, size_t slice_count, String description_)
    : cluster(std::move(cluster_))
    , rados(cluster->api())
    , ioctx(ioctx_)
    , description(std::move(description_))
{
    if (slice_count == 0 || slice_index >= slice_count)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid PG slice {} of {} for a listing of {}", slice_index, slice_count, description);

    /// The cursors of the whole pool, needed only to compute the slice.
    rados_object_list_cursor pool_begin = rados.object_list_begin(ioctx);
    SCOPE_EXIT(rados.object_list_cursor_free(ioctx, pool_begin));
    rados_object_list_cursor pool_end = rados.object_list_end(ioctx);
    SCOPE_EXIT(rados.object_list_cursor_free(ioctx, pool_end));

    /// `rados_object_list_slice` writes into existing cursors: uninitialised ones crash librados (`P1R.4`).
    current = rados.object_list_begin(ioctx);
    finish = rados.object_list_end(ioctx);
    rados.object_list_slice(ioctx, pool_begin, pool_end, slice_index, slice_count, &current, &finish);
}

RadosObjectLister::~RadosObjectLister()
{
    rados.object_list_cursor_free(ioctx, current);
    rados.object_list_cursor_free(ioctx, finish);
}

bool RadosObjectLister::nextBatch(VectorWithMemoryTracking<RadosListedObject> & out, size_t max_objects)
{
    if (max_objects == 0)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "A listing batch of {} must have a positive size", description);

    VectorWithMemoryTracking<rados_object_list_item> items(max_objects);
    /// A request returns no object when the PGs it walked hold no object of the namespace, but it always advances
    /// `current`, until it reaches `finish`.
    while (rados.object_list_cursor_cmp(ioctx, current, finish) < 0)
    {
        std::memset(items.data(), 0, items.size() * sizeof(rados_object_list_item));
        const int count = radosRequest(ProfileEvents::RadosListRequests, [&]
            { return rados.object_list(ioctx, current, finish, items.size(), nullptr, 0, items.data(), &current); });
        if (count < 0)
            throw RadosException(count, "RADOS listing of {} failed: {}", description, errnoToString(-count));
        /// The strings of the items belong to librados.
        SCOPE_EXIT(rados.object_list_free(static_cast<size_t>(count), items.data()));

        if (count == 0)
            continue;
        out.reserve(out.size() + count);
        for (int i = 0; i < count; ++i)
        {
            const auto & item = items[i];
            out.push_back(RadosListedObject{
                .nspace = String(item.nspace ? item.nspace : "", item.nspace_length),
                .key = String(item.oid, item.oid_length)});
        }
        return true;
    }
    return false;
}


namespace
{

/// The logical objects (heads) with a key prefix, of a range of PG slices listed one after another.
class RadosObjectStorageIterator final : public IObjectStorageIterator
{
public:
    RadosObjectStorageIterator(
        const RadosStripedObjects & objects_,
        String prefix_,
        size_t first_slice_,
        size_t end_slice_,
        size_t slice_count_,
        size_t batch_size_)
        : cluster(objects_.getCluster())
        , ioctx(objects_.getIoCtx())
        , description(objects_.getDescription())
        , prefix(std::move(prefix_))
        , next_slice(first_slice_)
        , end_slice(end_slice_)
        , slice_count(slice_count_)
        , batch_size(batch_size_ ? batch_size_ : default_list_batch_size)
    {
        loadNextBatch();
    }

    void next() override
    {
        if (!isValid())
            return;
        ++position;
        if (position == batch.size())
            loadNextBatch();
    }

    bool isValid() override { return position < batch.size(); }

    RelativePathWithMetadataPtr current() override
    {
        if (!isValid())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Trying to access an invalid iterator over {}", description);
        return batch[position];
    }

    std::optional<RelativePathsWithMetadata> getCurrentBatchAndScheduleNext() override
    {
        if (!isValid())
            return std::nullopt;
        RelativePathsWithMetadata result(batch.begin() + position, batch.end());
        loadNextBatch();
        return result;
    }

    size_t getAccumulatedSize() const override { return accumulated_size; }

private:
    void nextBatch() override { loadNextBatch(); }

    RelativePathsWithMetadata currentBatch() override { return batch; }

    /// Replaces the batch with the next logical objects with the prefix; leaves it empty at the end.
    void loadNextBatch()
    {
        batch.clear();
        position = 0;
        VectorWithMemoryTracking<RadosListedObject> listed;
        while (batch.empty())
        {
            if (!lister)
            {
                if (next_slice == end_slice)
                    return;
                lister = std::make_unique<RadosObjectLister>(cluster, ioctx, next_slice, slice_count, description);
                ++next_slice;
            }
            listed.clear();
            if (!lister->nextBatch(listed, batch_size))
            {
                lister.reset();
                continue;
            }
            for (auto & object : listed)
                if (object.key.starts_with(prefix) && RadosStripedObjects::isHeadKey(object.key))
                    batch.push_back(std::make_shared<RelativePathWithMetadata>(std::move(object.key)));
        }
        accumulated_size += batch.size();
    }

    const RadosClusterPtr cluster;
    const rados_ioctx_t ioctx;
    const String description;
    const String prefix;
    size_t next_slice;
    const size_t end_slice;
    const size_t slice_count;
    const size_t batch_size;

    std::unique_ptr<RadosObjectLister> lister;
    RelativePathsWithMetadata batch;
    size_t position = 0;
    size_t accumulated_size = 0;
};

}


RadosObjectStorage::RadosObjectStorage(String disk_name_, RadosSettings settings_, bool for_gc_)
    : disk_name(std::move(disk_name_))
    , settings(std::move(settings_))
    , for_gc(for_gc_)
    , objects(connect(disk_name, settings))
    , rollback_pool(
        CurrentMetrics::RadosRollbackThreads,
        CurrentMetrics::RadosRollbackThreadsActive,
        CurrentMetrics::RadosRollbackThreadsScheduled,
        1, 1, 64)
{
    objects.checkLayout(settings.read_only);
    if (!settings.read_only && settings.max_pool_used_ratio < 1.0)
        poller = ThreadFromGlobalPool([this] { pollPoolUsage(); });
}

RadosObjectStorage::~RadosObjectStorage()
{
    shutdown();
    NOEXCEPT_SCOPE({ rollback_pool.wait(); });
}

void RadosObjectStorage::shutdown()
{
    {
        std::lock_guard lock(poll_mutex);
        stop_polling = true;
    }
    poll_wakeup.notify_one();
    if (poller.joinable())
        poller.join();
}

void RadosObjectStorage::pollPoolUsage()
{
    std::unique_lock lock(poll_mutex);
    while (!stop_polling)
    {
        lock.unlock();
        try
        {
            pool_used_ratio.store(objects.getCluster()->getPoolUsedRatio(settings.data_pool, objects.getIoCtx()), std::memory_order_relaxed);
        }
        catch (...)
        {
            tryLogCurrentException(getLogger("RadosObjectStorage"), "Cannot refresh RADOS pool usage for disk " + disk_name);
        }
        lock.lock();
        poll_wakeup.wait_for(lock, std::chrono::seconds(5), [this] { return stop_polling; });
    }
}

void RadosObjectStorage::checkInsertSpace() const
{
    const double ratio = pool_used_ratio.load(std::memory_order_relaxed);
    if (ratio > settings.max_pool_used_ratio)
        throw Exception(
            ErrorCodes::NOT_ENOUGH_SPACE,
            "RADOS disk '{}' pool '{}' used ratio {} exceeds max_pool_used_ratio {}",
            disk_name, settings.data_pool, ratio, settings.max_pool_used_ratio);
}

void RadosObjectStorage::scheduleRollbackCleanup(const StoredObjects & blobs)
{
    if (blobs.empty())
        return;

    /// Rollback owns these unpublished keys. Do not let an unavailable OSD hold a cancelled query
    /// for a timeout on every removal. The pool is joined before the striped object store is destroyed.
    if (!rollback_pool.trySchedule([this, blobs]
    {
        try
        {
            removeObjectsIfExist(blobs);
        }
        catch (...)
        {
            tryLogCurrentException(getLogger("RadosObjectStorage"), "Asynchronous rollback failed for disk " + disk_name);
        }
    }))
        throw Exception(ErrorCodes::RADOS_ERROR, "RADOS disk '{}' could not enqueue rollback cleanup", disk_name);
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

std::shared_ptr<RadosObjectStorage> RadosObjectStorage::getGcObjectStorage() const
{
    std::lock_guard lock(gc_object_storage_mutex);
    if (!gc_object_storage)
    {
        String reason;
        if (!settings.hasGcCredential(reason))
            throw Exception(
                ErrorCodes::INVALID_CONFIG_PARAMETER,
                "Garbage collection cannot use the rados disk `{}` on this server, because {}", disk_name, reason);
        RadosSettings gc_settings = settings;
        gc_settings.client_name = settings.gc_client_name;
        gc_settings.keyring = settings.gc_keyring;
        /// GC inserts no data, so it does not need the usage of the pool.
        gc_settings.max_pool_used_ratio = 1;
        gc_object_storage = std::make_shared<RadosObjectStorage>(disk_name, std::move(gc_settings), /*for_gc_=*/ true);
    }
    return gc_object_storage;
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
    return std::make_unique<ReadBufferFromRados>(
        objects, object.remote_path, size, patchSettings(read_settings), use_external_buffer, settings.max_inflight_ops);
}

std::unique_ptr<WriteBufferFromFileBase> RadosObjectStorage::writeObject( /// NOLINT
    const StoredObject & object,
    WriteMode mode,
    std::optional<ObjectAttributes> /* attributes */,
    size_t buf_size,
    const WriteSettings & write_settings)
{
    if (settings.read_only)
        throw Exception(ErrorCodes::TABLE_IS_READ_ONLY, "The rados disk {} is read-only", disk_name);
    if (mode != WriteMode::Rewrite)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Objects of a rados disk are written once and never appended to");
    if (!RadosStripedObjects::isHeadKey(object.remote_path))
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "The key '{}' cannot be the key of an object of the rados disk {}: keys must not be empty, start with a dot, or "
            "end with a dot and a number, as the keys of stripes do",
            object.remote_path, disk_name);
    /// The end of each write (the last stripes, then the head) runs on the writer pool once the file is pre-finalized,
    /// as the uploads of the `s3` disk do, instead of on the thread that produces the data.
    return std::make_unique<WriteBufferFromRados>(
        objects, object.remote_path, buf_size, patchSettings(write_settings), settings.max_inflight_ops,
        threadPoolCallbackRunnerUnsafe<void>(getThreadPoolWriter(), ThreadName::REMOTE_FS_WRITE_THREAD_POOL));
}

void RadosObjectStorage::removeObjectIfExists(const StoredObject & object)
{
    removeObjectsIfExist({object});
}

void RadosObjectStorage::removeObjectsIfExist(const StoredObjects & objects_to_remove, StoredObjects * successful_objects)
{
    if (settings.read_only)
        throw Exception(ErrorCodes::TABLE_IS_READ_ONLY, "The rados disk {} is read-only", disk_name);

    VectorWithMemoryTracking<RadosStripedObjects::Removal> removals;
    removals.reserve(objects_to_remove.size());
    for (const auto & object : objects_to_remove)
    {
        std::optional<UInt64> size;
        if (object.bytes_size != StoredObject::UnknownSize)
            size = object.bytes_size;
        removals.push_back({object.remote_path, size});
    }

    /// One window for the whole batch (a blob-killer task of `blobs_in_task` blobs): the RADOS removals of all its
    /// objects run concurrently, where `s3` sends one `DeleteObjects` request.
    objects.remove(removals, settings.max_inflight_ops, [&](size_t i)
    {
        if (successful_objects)
            successful_objects->push_back(objects_to_remove[i]);
    });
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

void RadosObjectStorage::listObjects(const std::string & path, RelativePathsWithMetadata & children, size_t max_keys) const
{
    auto it = iterate(path, max_keys, /* with_tags= */ false, /* start_after= */ std::nullopt);
    for (; it->isValid(); it->next())
    {
        if (max_keys && children.size() >= max_keys)
            return;
        children.push_back(it->current());
    }
}

ObjectStorageIteratorPtr RadosObjectStorage::iterate(
    const std::string & path_prefix,
    size_t max_keys,
    bool /* with_tags */,
    const std::optional<std::string> & start_after) const
{
    if (start_after)
        throw Exception(
            ErrorCodes::NOT_IMPLEMENTED,
            "A listing of the rados disk {} cannot start after a key: RADOS lists objects in hash order (section 4.6)",
            disk_name);
    return std::make_shared<RadosObjectStorageIterator>(objects, path_prefix, 0, 1, 1, max_keys);
}

ObjectStorageIteratorPtr RadosObjectStorage::iterateSlice(
    const std::string & path_prefix, size_t slice_index, size_t slice_count, size_t batch_size) const
{
    if (slice_count == 0 || slice_index >= slice_count)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid PG slice {} of {} for a listing of the rados disk {}", slice_index, slice_count, disk_name);
    return std::make_shared<RadosObjectStorageIterator>(objects, path_prefix, slice_index, slice_index + 1, slice_count, batch_size);
}

std::unique_ptr<RadosObjectLister> RadosObjectStorage::createLister(size_t slice_index, size_t slice_count, bool all_namespaces) const
{
    if (!all_namespaces)
        return std::make_unique<RadosObjectLister>(objects.getCluster(), objects.getIoCtx(), slice_index, slice_count, getDescription());
    /// Its own I/O context, because the namespace is state of the context.
    rados_ioctx_t ioctx = objects.getCluster()->getIoCtx(settings.data_pool, LIBRADOS_ALL_NSPACES);
    return std::make_unique<RadosObjectLister>(
        objects.getCluster(), ioctx, slice_index, slice_count, fmt::format("rados://{}/{}/<all namespaces>", objects.getCluster()->getFSID(), settings.data_pool));
}

ObjectStorageKeyGeneratorPtr RadosObjectStorage::createKeyGenerator() const
{
    /// Random keys spread the objects over the placement groups; they never contain a dot, which separates the
    /// number of a stripe.
    return createObjectStorageKeyGeneratorByTemplate("[a-z]{3}/[a-z]{29}");
}

}
