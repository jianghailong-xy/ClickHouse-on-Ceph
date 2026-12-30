#pragma once

#include <Disks/DiskObjectStorage/ObjectStorages/Rados/RadosAPI.h>
#include <Common/SipHash.h>

#include <algorithm>
#include <cerrno>
#include <cstring>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <vector>

/// A librados in memory, for the unit tests: they run in builds without `USE_RADOS` too, and can lose the replies of requests.
/// It has what `RadosCluster`, `RadosMetaObjects`, `RadosObjectLister` and the removals of `RadosStripedObjects` use, with the
/// semantics that were verified against Ceph Reef. The stateless tests of the `rados` disk use a real cluster.
namespace DB
{

class FakeRados
{
public:
    /// What happens to a write request.
    enum class Fault
    {
        None,
        /// Applied, and the client sees a timeout.
        LostReply,
        /// Not applied, and the client sees a timeout.
        LostRequest,
        /// The client sees a timeout, and `applyLateRequests` applies the request.
        Late,
    };

    /// Asked for every write request, with the name of the object. Called under the lock of the cluster.
    std::function<Fault(const std::string &)> write_fault;
    /// `osd_max_omap_entries_per_request`.
    size_t max_omap_entries_per_request = 1024;
    size_t write_requests = 0;
    size_t read_requests = 0;
    size_t list_requests = 0;
    /// The error of a read of the object with this name, or 0.
    std::function<int(const std::string &)> read_error;
    /// The error of every request of a listing, or 0.
    int list_error = 0;

    /// The functions. Every `create2` makes a cluster of its own, with any pool that is asked for.
    static const RadosAPI & api()
    {
        static const RadosAPI table = makeTable();
        return table;
    }

    /// The cluster behind an I/O context of `api`.
    static FakeRados & of(rados_ioctx_t io) { return *context(io).cluster; }

    void applyLateRequests()
    {
        std::lock_guard lock(mutex);
        for (auto & request : late_requests)
            request();
        late_requests.clear();
    }

private:
    struct Object
    {
        std::string payload;
        std::map<std::string, std::string> xattrs;
        std::map<std::string, std::string> omap;
        timespec mtime{};
    };
    /// By namespace and name.
    using Objects = std::map<std::pair<std::string, std::string>, Object>;

    struct Context
    {
        FakeRados * cluster = nullptr;
        std::string pool;
        std::string nspace;
    };

    /// A step returns a negative code, which makes the whole operation fail, and works on a copy of the object.
    using Step = std::function<int(std::optional<Object> &)>;
    struct WriteOp
    {
        std::vector<Step> steps;
    };

    struct OmapIterator
    {
        std::vector<std::pair<std::string, std::string>> entries;
        size_t position = 0;
    };
    using ReadStep = std::function<void(const FakeRados &, const Object &)>;
    struct ReadOp
    {
        std::vector<ReadStep> steps;
    };

    struct Completion
    {
        void * arg = nullptr;
        rados_callback_t callback = nullptr;
        int rc = 0;
    };

    /// A position in the hash space of a pool, whose end is 2^64.
    using Cursor = unsigned __int128;
    static constexpr Cursor hash_space = static_cast<Cursor>(1) << 64;

    std::mutex mutex;
    std::map<std::string, Objects> pools;
    std::vector<std::function<void()>> late_requests;

    static Context & context(rados_ioctx_t io) { return *static_cast<Context *>(io); }
    static Cursor & cursor(rados_object_list_cursor value) { return *static_cast<Cursor *>(value); }

    static Cursor position(const std::pair<std::string, std::string> & name)
    {
        SipHash hash;
        hash.update(name.first);
        hash.update(name.second);
        return hash.get64();
    }

    static int apply(const std::vector<Step> & steps, Objects & objects, const std::pair<std::string, std::string> & name)
    {
        std::optional<Object> object;
        if (const auto it = objects.find(name); it != objects.end())
            object = it->second;
        for (const auto & step : steps)
            if (const int rc = step(object); rc < 0)
                return rc;
        if (object)
        {
            clock_gettime(CLOCK_REALTIME, &object->mtime);
            objects[name] = std::move(*object);
        }
        else
            objects.erase(name);
        return 0;
    }

    static int operate(const WriteOp & op, Context & io, const char * oid)
    {
        auto & cluster = *io.cluster;
        std::lock_guard lock(cluster.mutex);
        ++cluster.write_requests;
        auto & objects = cluster.pools[io.pool];
        const std::pair name(io.nspace, std::string(oid));
        switch (cluster.write_fault ? cluster.write_fault(name.second) : Fault::None)
        {
            case Fault::None:
                return apply(op.steps, objects, name);
            case Fault::LostReply:
                apply(op.steps, objects, name);
                return -ETIMEDOUT;
            case Fault::LostRequest:
                return -ETIMEDOUT;
            case Fault::Late:
                cluster.late_requests.push_back([steps = op.steps, &objects, name] { apply(steps, objects, name); });
                return -ETIMEDOUT;
        }
    }

    /// Calls `read` with the object under the lock.
    template <typename Read>
    static int withObject(rados_ioctx_t io, const char * oid, Read && read)
    {
        auto & cluster = of(io);
        std::lock_guard lock(cluster.mutex);
        ++cluster.read_requests;
        if (const int error = cluster.read_error ? cluster.read_error(oid) : 0)
            return error;
        const auto & objects = cluster.pools[context(io).pool];
        const auto it = objects.find({context(io).nspace, oid});
        return it == objects.end() ? -ENOENT : read(it->second);
    }

    static char * copyOf(const std::string & value)
    {
        char * result = new char[value.size() + 1];
        std::memcpy(result, value.c_str(), value.size() + 1);
        return result;
    }

    static RadosAPI makeTable()
    {
        RadosAPI table;
        table.create2 = [](rados_t * cluster, const char *, const char *, uint64_t) { *cluster = new FakeRados; return 0; };
        table.conf_set = [](rados_t, const char *, const char *) { return 0; };
        table.connect = [](rados_t) { return 0; };
        table.shutdown = [](rados_t cluster) { delete static_cast<FakeRados *>(cluster); };
        table.cluster_fsid = [](rados_t, char * buf, size_t len)
        {
            const std::string fsid = "00000000-0000-0000-0000-000000000001";
            if (len <= fsid.size())
                return -ERANGE;
            std::memcpy(buf, fsid.c_str(), fsid.size() + 1);
            return static_cast<int>(fsid.size());
        };
        table.ioctx_create = [](rados_t cluster, const char * pool, rados_ioctx_t * io)
        {
            *io = new Context{static_cast<FakeRados *>(cluster), pool, ""};
            return 0;
        };
        table.ioctx_destroy = [](rados_ioctx_t io) { delete &context(io); };
        table.ioctx_set_namespace = [](rados_ioctx_t io, const char * nspace) { context(io).nspace = nspace; };
        table.ioctx_pool_stat = [](rados_ioctx_t io, rados_pool_stat_t * stats)
        {
            std::lock_guard lock(of(io).mutex);
            *stats = {};
            stats->num_objects = of(io).pools[context(io).pool].size();
            return 0;
        };

        table.stat2 = [](rados_ioctx_t io, const char * oid, uint64_t * size, timespec * mtime)
        {
            return withObject(io, oid, [&](const Object & object) { *size = object.payload.size(); *mtime = object.mtime; return 0; });
        };
        table.stat = [](rados_ioctx_t io, const char * oid, uint64_t * size, time_t * mtime)
        {
            return withObject(io, oid, [&](const Object & object) { *size = object.payload.size(); *mtime = object.mtime.tv_sec; return 0; });
        };
        table.read = [](rados_ioctx_t io, const char * oid, char * buf, size_t len, uint64_t offset)
        {
            return withObject(io, oid, [&](const Object & object)
            {
                if (offset >= object.payload.size())
                    return 0;
                return static_cast<int>(object.payload.copy(buf, len, offset));
            });
        };
        table.getxattr = [](rados_ioctx_t io, const char * oid, const char * name, char * buf, size_t len)
        {
            return withObject(io, oid, [&](const Object & object)
            {
                const auto it = object.xattrs.find(name);
                if (it == object.xattrs.end())
                    return -ENODATA;
                if (it->second.size() > len)
                    return -ERANGE;
                return static_cast<int>(it->second.copy(buf, len));
            });
        };

        table.create_write_op = []() -> rados_write_op_t { return new WriteOp; };
        table.release_write_op = [](rados_write_op_t op) { delete static_cast<WriteOp *>(op); };
        table.write_op_create = [](rados_write_op_t op, int exclusive, const char *)
        {
            static_cast<WriteOp *>(op)->steps.push_back([exclusive](std::optional<Object> & object)
            {
                if (object)
                    return exclusive ? -EEXIST : 0;
                object.emplace();
                return 0;
            });
        };
        table.write_op_write_full = [](rados_write_op_t op, const char * buffer, size_t len)
        {
            static_cast<WriteOp *>(op)->steps.push_back([payload = std::string(buffer, len)](std::optional<Object> & object)
            {
                if (!object)
                    object.emplace();
                object->payload = payload;
                return 0;
            });
        };
        table.write_op_setxattr = [](rados_write_op_t op, const char * name, const char * value, size_t len)
        {
            static_cast<WriteOp *>(op)->steps.push_back([xattr = std::string(name), content = std::string(value, len)](std::optional<Object> & object)
            {
                if (!object)
                    object.emplace();
                object->xattrs[xattr] = content;
                return 0;
            });
        };
        table.write_op_remove = [](rados_write_op_t op)
        {
            static_cast<WriteOp *>(op)->steps.push_back([](std::optional<Object> & object)
            {
                if (!object)
                    return -ENOENT;
                object.reset();
                return 0;
            });
        };
        table.write_op_omap_set2 = [](rados_write_op_t op, char const * const * keys, char const * const * vals, const size_t * key_lens, const size_t * val_lens, size_t num)
        {
            std::vector<std::pair<std::string, std::string>> entries;
            for (size_t i = 0; i < num; ++i)
                entries.emplace_back(std::string(keys[i], key_lens[i]), std::string(vals[i], val_lens[i]));
            static_cast<WriteOp *>(op)->steps.push_back([to_set = std::move(entries)](std::optional<Object> & object)
            {
                if (!object)
                    object.emplace();
                for (const auto & [name, value] : to_set)
                    object->omap[name] = value;
                return 0;
            });
        };
        table.write_op_omap_rm_keys2 = [](rados_write_op_t op, char const * const * keys, const size_t * key_lens, size_t num)
        {
            std::vector<std::string> names;
            for (size_t i = 0; i < num; ++i)
                names.emplace_back(keys[i], key_lens[i]);
            static_cast<WriteOp *>(op)->steps.push_back([to_remove = std::move(names)](std::optional<Object> & object)
            {
                if (!object)
                    return -ENOENT;
                for (const auto & name : to_remove)
                    object->omap.erase(name);
                return 0;
            });
        };
        table.write_op_omap_cmp2 = [](rados_write_op_t op, const char * key, uint8_t comparison, const char * val, size_t key_len, size_t val_len, int *)
        {
            static_cast<WriteOp *>(op)->steps.push_back(
                [name = std::string(key, key_len), operand = std::string(val, val_len), comparison](std::optional<Object> & object)
            {
                if (!object)
                    return -ENOENT;
                const auto it = object->omap.find(name);
                const std::string current = it == object->omap.end() ? "" : it->second;
                const bool holds = comparison == LIBRADOS_CMPXATTR_OP_LT ? current < operand : current == operand;
                return holds ? 0 : -ECANCELED;
            });
        };
        table.write_op_operate = [](rados_write_op_t op, rados_ioctx_t io, const char * oid, time_t *, int)
        {
            return operate(*static_cast<WriteOp *>(op), context(io), oid);
        };

        table.create_read_op = []() -> rados_read_op_t { return new ReadOp; };
        table.release_read_op = [](rados_read_op_t op) { delete static_cast<ReadOp *>(op); };
        table.read_op_omap_get_vals2 = [](rados_read_op_t op, const char * start_after, const char * prefix, uint64_t max_return, rados_omap_iter_t * iter, unsigned char * more, int * rc)
        {
            static_cast<ReadOp *>(op)->steps.push_back(
                [after = std::string(start_after), filter = std::string(prefix), max_return, iter, more, rc](const FakeRados & cluster, const Object & object)
            {
                auto result = std::make_unique<OmapIterator>();
                const size_t limit = std::min<size_t>(max_return, cluster.max_omap_entries_per_request);
                auto it = object.omap.upper_bound(after);
                for (; it != object.omap.end() && result->entries.size() < limit; ++it)
                    if (it->first.starts_with(filter))
                        result->entries.emplace_back(it->first, it->second);
                *more = it != object.omap.end();
                *rc = 0;
                *iter = result.release();
            });
        };
        table.read_op_omap_get_vals_by_keys2 = [](rados_read_op_t op, char const * const * keys, size_t num, const size_t * key_lens, rados_omap_iter_t * iter, int * rc)
        {
            std::vector<std::string> names;
            for (size_t i = 0; i < num; ++i)
                names.emplace_back(keys[i], key_lens[i]);
            static_cast<ReadOp *>(op)->steps.push_back([wanted = std::move(names), iter, rc](const FakeRados &, const Object & object)
            {
                auto result = std::make_unique<OmapIterator>();
                for (const auto & name : wanted)
                    if (const auto it = object.omap.find(name); it != object.omap.end())
                        result->entries.emplace_back(it->first, it->second);
                *rc = 0;
                *iter = result.release();
            });
        };
        table.read_op_operate = [](rados_read_op_t op, rados_ioctx_t io, const char * oid, int)
        {
            return withObject(io, oid, [&](const Object & object)
            {
                for (const auto & step : static_cast<ReadOp *>(op)->steps)
                    step(of(io), object);
                return 0;
            });
        };
        table.omap_get_next2 = [](rados_omap_iter_t iter, char ** key, char ** val, size_t * key_len, size_t * val_len)
        {
            auto & iterator = *static_cast<OmapIterator *>(iter);
            *key = nullptr;
            *val = nullptr;
            *key_len = 0;
            *val_len = 0;
            if (iterator.position < iterator.entries.size())
            {
                auto & [name, value] = iterator.entries[iterator.position++];
                *key = name.data();
                *key_len = name.size();
                *val = value.data();
                *val_len = value.size();
            }
            return 0;
        };
        table.omap_get_end = [](rados_omap_iter_t iter) { delete static_cast<OmapIterator *>(iter); };

        table.object_list_begin = [](rados_ioctx_t) -> rados_object_list_cursor { return new Cursor(0); };
        table.object_list_end = [](rados_ioctx_t) -> rados_object_list_cursor { return new Cursor(hash_space); };
        table.object_list_cursor_free = [](rados_ioctx_t, rados_object_list_cursor cur) { delete &cursor(cur); };
        table.object_list_cursor_cmp = [](rados_ioctx_t, rados_object_list_cursor lhs, rados_object_list_cursor rhs)
        {
            return cursor(lhs) < cursor(rhs) ? -1 : (cursor(rhs) < cursor(lhs) ? 1 : 0);
        };
        table.object_list_slice = [](rados_ioctx_t, const rados_object_list_cursor, const rados_object_list_cursor, const size_t n, const size_t m,
                                      rados_object_list_cursor * split_start, rados_object_list_cursor * split_finish)
        {
            cursor(*split_start) = hash_space * n / m;
            cursor(*split_finish) = hash_space * (n + 1) / m;
        };
        /// As a real pool, a request may walk objects of other namespaces only, and return nothing.
        table.object_list = [](rados_ioctx_t io, const rados_object_list_cursor start, const rados_object_list_cursor finish, const size_t result_size,
                                 const char *, const size_t, rados_object_list_item * results, rados_object_list_cursor * next)
        {
            std::lock_guard lock(of(io).mutex);
            ++of(io).list_requests;
            if (of(io).list_error)
                return of(io).list_error;
            std::map<Cursor, std::pair<std::string, std::string>> walked;
            for (const auto & [name, _] : of(io).pools[context(io).pool])
                if (const Cursor at = position(name); at >= cursor(start) && at < cursor(finish))
                    walked.emplace(at, name);
            const Cursor end = cursor(finish);
            cursor(*next) = end;
            int count = 0;
            size_t looked_at = 0;
            for (const auto & [at, name] : walked)
            {
                if (looked_at++ == result_size)
                {
                    cursor(*next) = at;
                    break;
                }
                if (context(io).nspace != LIBRADOS_ALL_NSPACES && context(io).nspace != name.first)
                    continue;
                auto & item = results[count++];
                item = {};
                item.nspace = copyOf(name.first);
                item.nspace_length = name.first.size();
                item.oid = copyOf(name.second);
                item.oid_length = name.second.size();
            }
            return count;
        };
        table.object_list_free = [](const size_t count, rados_object_list_item * results)
        {
            for (size_t i = 0; i < count; ++i)
            {
                delete[] results[i].nspace;
                delete[] results[i].oid;
            }
        };

        table.aio_create_completion2 = [](void * arg, rados_callback_t callback, rados_completion_t * completion)
        {
            *completion = new Completion{arg, callback, 0};
            return 0;
        };
        table.aio_release = [](rados_completion_t completion) { delete static_cast<Completion *>(completion); };
        table.aio_get_return_value = [](rados_completion_t completion) { return static_cast<Completion *>(completion)->rc; };
        table.aio_write_op_operate = [](rados_write_op_t op, rados_ioctx_t io, rados_completion_t completion, const char * oid, time_t *, int)
        {
            auto & state = *static_cast<Completion *>(completion);
            state.rc = operate(*static_cast<WriteOp *>(op), context(io), oid);
            state.callback(completion, state.arg);
            return 0;
        };
        return table;
    }
};

}
