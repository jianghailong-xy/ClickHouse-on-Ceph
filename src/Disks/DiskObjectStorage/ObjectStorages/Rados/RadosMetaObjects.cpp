#include <Disks/DiskObjectStorage/ObjectStorages/Rados/RadosMetaObjects.h>

#include <Disks/DiskObjectStorage/ObjectStorages/Rados/RadosException.h>
#include <Disks/DiskObjectStorage/ObjectStorages/Rados/RadosRequest.h>

#include <Common/Exception.h>
#include <Common/logger_useful.h>
#include <base/errnoToString.h>
#include <base/scope_guard.h>

#include <algorithm>
#include <ctime>

namespace ProfileEvents
{
    extern const Event RadosReadRequests;
    extern const Event RadosWriteRequests;
    extern const Event RadosRemoveRequests;
    extern const Event RadosMetadataRequests;
    extern const Event RadosReadBytes;
    extern const Event RadosWriteBytes;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int CANNOT_READ_ALL_DATA;
    extern const int FILE_DOESNT_EXIST;
}

namespace
{

/// Identifies the operation that created an object, as for the heads of `RadosStripedObjects`.
constexpr auto xattr_id = "ch.id";

/// Bytes per read request. An object is below `osd_max_write_size` (90 MiB by default).
constexpr size_t max_read_size = 16 * 1024 * 1024;

/// Pointers and lengths of names and values, as the omap calls take them. The strings must outlive it.
struct OmapArguments
{
    VectorWithMemoryTracking<const char *> names;
    VectorWithMemoryTracking<size_t> name_lengths;
    VectorWithMemoryTracking<const char *> values;
    VectorWithMemoryTracking<size_t> value_lengths;
    size_t bytes = 0;

    void addName(const String & name)
    {
        /// The names between the pages of `getOmap` are passed to librados as null-terminated strings.
        if (name.empty() || name.contains('\0'))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The name of an omap entry must not be empty or contain a zero byte");
        names.push_back(name.data());
        name_lengths.push_back(name.size());
        bytes += name.size();
    }

    void add(const String & name, const String & value)
    {
        addName(name);
        values.push_back(value.data());
        value_lengths.push_back(value.size());
        bytes += value.size();
    }

    void setIn(const RadosAPI & rados, rados_write_op_t op) const
    {
        if (!names.empty())
            rados.write_op_omap_set2(op, names.data(), values.data(), name_lengths.data(), value_lengths.data(), names.size());
    }
};

}

RadosMetaObjects::RadosMetaObjects(RadosClusterPtr cluster_, rados_ioctx_t ioctx_, String description_)
    : cluster(std::move(cluster_))
    , rados(cluster->api())
    , ioctx(ioctx_)
    , description(std::move(description_))
{
}

void RadosMetaObjects::throwError(int code, const String & operation, const String & key) const
{
    throw RadosException(code, "RADOS {} of {} in {} failed: {}", operation, key, description, errnoToString(-code));
}

template <typename Fill>
size_t RadosMetaObjects::write(ProfileEvents::Event requests, const String & key, int & rc, Fill && fill) const
{
    size_t timed_out = 0;
    while (true)
    {
        RadosWriteOperation op(rados);
        fill(op.get());
        rc = radosRequest(requests, [&] { return rados.write_op_operate(op.get(), ioctx, key.c_str(), nullptr, LIBRADOS_OPERATION_FULL_TRY); });
        if (rc != -ETIMEDOUT || timed_out + 1 == RadosStripedObjects::max_write_attempts)
            return timed_out;
        ++timed_out;
        LOG_INFO(getLogger("RadosMetaObjects"), "A write of {} in {} timed out, attempt {}", key, description, timed_out);
    }
}

std::optional<String> RadosMetaObjects::getObjectID(const String & key) const
{
    char buffer[256];
    const int rc = radosRequest(ProfileEvents::RadosMetadataRequests, [&] { return rados.getxattr(ioctx, key.c_str(), xattr_id, buffer, sizeof(buffer)); });
    /// Without the object, or with one that was not made by `create`.
    if (rc == -ENOENT || rc == -ENODATA)
        return std::nullopt;
    if (rc < 0)
        throwError(rc, "read of the xattr ch.id", key);
    return String(buffer, static_cast<size_t>(rc));
}

bool RadosMetaObjects::create(const String & key, const String & payload, const Omap & entries) const
{
    OmapArguments arguments;
    for (const auto & [name, value] : entries)
        arguments.add(name, value);

    const String id = RadosStripedObjects::generateObjectID();
    int rc = 0;
    const size_t timed_out = write(ProfileEvents::RadosWriteRequests, key, rc, [&](rados_write_op_t op)
    {
        rados.write_op_create(op, LIBRADOS_CREATE_EXCLUSIVE, nullptr);
        rados.write_op_write_full(op, payload.data(), payload.size());
        rados.write_op_setxattr(op, xattr_id, id.data(), id.size());
        arguments.setIn(rados, op);
    });
    if (rc == -EEXIST)
        return timed_out > 0 && getObjectID(key) == id;
    if (rc < 0)
        throwError(rc, "creation", key);
    ProfileEvents::increment(ProfileEvents::RadosWriteBytes, payload.size() + arguments.bytes);
    return true;
}

std::optional<UInt64> RadosMetaObjects::size(const String & key) const
{
    UInt64 size = 0;
    time_t mtime = 0;
    const int rc = radosRequest(ProfileEvents::RadosMetadataRequests, [&] { return rados.stat(ioctx, key.c_str(), &size, &mtime); });
    if (rc == -ENOENT)
        return std::nullopt;
    if (rc < 0)
        throwError(rc, "stat", key);
    return size;
}

std::optional<Int64> RadosMetaObjects::lastModifiedMilliseconds(const String & key) const
{
    UInt64 size = 0;
    timespec mtime{};
    const int rc = radosRequest(ProfileEvents::RadosMetadataRequests, [&] { return rados.stat2(ioctx, key.c_str(), &size, &mtime); });
    if (rc == -ENOENT)
        return std::nullopt;
    if (rc < 0)
        throwError(rc, "stat", key);
    return static_cast<Int64>(mtime.tv_sec) * 1000 + mtime.tv_nsec / 1'000'000;
}

String RadosMetaObjects::read(const String & key, UInt64 offset, UInt64 length) const
{
    String result(length, '\0');
    for (UInt64 done = 0; done < length;)
    {
        const size_t part = std::min<UInt64>(length - done, max_read_size);
        const int rc = radosRequest(ProfileEvents::RadosReadRequests, [&]
            { return rados.read(ioctx, key.c_str(), result.data() + done, part, offset + done); });
        if (rc < 0)
            throwError(rc, "read", key);
        ProfileEvents::increment(ProfileEvents::RadosReadBytes, rc);
        if (static_cast<size_t>(rc) != part)
            throw Exception(ErrorCodes::CANNOT_READ_ALL_DATA, "The RADOS object {} in {} is shorter than expected: read {} of {} bytes at offset {}",
                key, description, rc, part, offset + done);
        done += part;
    }
    return result;
}

bool RadosMetaObjects::remove(const String & key) const
{
    int rc = 0;
    const size_t timed_out = write(ProfileEvents::RadosRemoveRequests, key, rc, [&](rados_write_op_t op) { rados.write_op_remove(op); });
    if (rc == -ENOENT)
        return timed_out > 0;
    if (rc < 0)
        throwError(rc, "removal", key);
    return true;
}

void RadosMetaObjects::setOmap(const String & key, const Omap & entries) const
{
    for (auto it = entries.begin(); it != entries.end();)
    {
        OmapArguments arguments;
        for (; it != entries.end() && arguments.names.size() < max_entries_per_operation
             && (arguments.names.empty() || arguments.bytes + it->first.size() + it->second.size() <= max_bytes_per_operation); ++it)
            arguments.add(it->first, it->second);

        int rc = 0;
        write(ProfileEvents::RadosWriteRequests, key, rc, [&](rados_write_op_t op) { arguments.setIn(rados, op); });
        if (rc < 0)
            throwError(rc, "omap write", key);
        ProfileEvents::increment(ProfileEvents::RadosWriteBytes, arguments.bytes);
    }
}

template <typename Add>
int RadosMetaObjects::readOmap(const String & key, Omap & result, Add && add) const
{
    rados_read_op_t op = rados.create_read_op();
    SCOPE_EXIT(rados.release_read_op(op));
    rados_omap_iter_t iterator = nullptr;
    /// The names and values belong to the iterator.
    SCOPE_EXIT(if (iterator) rados.omap_get_end(iterator));
    int omap_rc = 0;
    add(op, &iterator, &omap_rc);
    const int rc = radosRequest(ProfileEvents::RadosReadRequests, [&] { return rados.read_op_operate(op, ioctx, key.c_str(), LIBRADOS_OPERATION_NOFLAG); });
    if (rc < 0)
        return rc;
    if (omap_rc < 0)
        return omap_rc;

    size_t bytes = 0;
    while (true)
    {
        char * name = nullptr;
        char * value = nullptr;
        size_t name_length = 0;
        size_t value_length = 0;
        if (const int next_rc = rados.omap_get_next2(iterator, &name, &value, &name_length, &value_length); next_rc < 0)
            return next_rc;
        if (!name)
            break;
        bytes += name_length + value_length;
        result.insert_or_assign(String(name, name_length), String(value, value_length));
    }
    ProfileEvents::increment(ProfileEvents::RadosReadBytes, bytes);
    return 0;
}

std::optional<RadosMetaObjects::Omap> RadosMetaObjects::getOmap(const String & key) const
{
    Omap result;
    String start_after;
    for (bool first = true;; first = false)
    {
        const size_t size_before = result.size();
        unsigned char more = 0;
        const int rc = readOmap(key, result, [&](rados_read_op_t op, rados_omap_iter_t * iterator, int * omap_rc)
        {
            rados.read_op_omap_get_vals2(op, start_after.c_str(), "", max_entries_per_operation, iterator, &more, omap_rc);
        });
        if (rc == -ENOENT && first)
            return std::nullopt;
        if (rc == -ENOENT)
            throw Exception(ErrorCodes::FILE_DOESNT_EXIST, "The RADOS object {} in {} was removed while its omap was read", key, description);
        if (rc < 0)
            throwError(rc, "omap read", key);
        if (!more)
            return result;
        /// The names come in order, so the last page ends with the greatest one.
        if (result.size() == size_before)
            throw Exception(ErrorCodes::CANNOT_READ_ALL_DATA, "RADOS returned no omap entries of {} in {} after `{}`, although there are more",
                key, description, start_after);
        start_after = result.rbegin()->first;
    }
}

std::optional<RadosMetaObjects::Omap> RadosMetaObjects::getOmapByNames(const String & key, const VectorWithMemoryTracking<String> & names) const
{
    Omap result;
    if (names.empty() && !size(key))
        return std::nullopt;
    for (size_t begin = 0; begin < names.size(); begin += max_entries_per_operation)
    {
        OmapArguments arguments;
        for (size_t i = begin; i < std::min(names.size(), begin + max_entries_per_operation); ++i)
            arguments.addName(names[i]);
        const int rc = readOmap(key, result, [&](rados_read_op_t op, rados_omap_iter_t * iterator, int * omap_rc)
        {
            rados.read_op_omap_get_vals_by_keys2(op, arguments.names.data(), arguments.names.size(), arguments.name_lengths.data(), iterator, omap_rc);
        });
        if (rc == -ENOENT)
            return std::nullopt;
        if (rc < 0)
            throwError(rc, "omap read", key);
    }
    return result;
}

void RadosMetaObjects::removeOmapEntries(const String & key, const VectorWithMemoryTracking<String> & names) const
{
    for (size_t begin = 0; begin < names.size(); begin += max_entries_per_operation)
    {
        OmapArguments arguments;
        for (size_t i = begin; i < std::min(names.size(), begin + max_entries_per_operation); ++i)
            arguments.addName(names[i]);
        int rc = 0;
        write(ProfileEvents::RadosWriteRequests, key, rc, [&](rados_write_op_t op)
        {
            rados.write_op_omap_rm_keys2(op, arguments.names.data(), arguments.name_lengths.data(), arguments.names.size());
        });
        if (rc == -ENOENT)
            return;
        if (rc < 0)
            throwError(rc, "removal of omap entries", key);
    }
}

bool RadosMetaObjects::raiseOmapEntry(const String & key, const String & name, const String & value) const
{
    if (value.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The omap entry `{}` of {} cannot be raised to an empty value", name, key);
    OmapArguments arguments;
    arguments.add(name, value);

    while (true)
    {
        int rc = 0;
        /// If an attempt that timed out was applied, the comparison of the next one does not hold, and the value is as asked.
        const size_t timed_out = write(ProfileEvents::RadosWriteRequests, key, rc, [&](rados_write_op_t op)
        {
            /// The result of the comparison is that of the operation, so it is not needed on its own.
            rados.write_op_omap_cmp2(op, name.data(), LIBRADOS_CMPXATTR_OP_LT, value.data(), name.size(), value.size(), nullptr);
            arguments.setIn(rados, op);
        });
        if (rc == 0)
            return true;
        if (rc == -ECANCELED)
            return timed_out > 0 && getOmapByNames(key, {name}) == Omap{{name, value}};
        if (rc != -ENOENT)
            throwError(rc, "omap compare and write", key);
        /// A comparison needs an object. If another writer creates it first, its value is compared.
        if (create(key, "", {{name, value}}))
            return true;
    }
}

}
