#include <Disks/DiskObjectStorage/ObjectStorages/Rados/RadosAPI.h>

#include <Common/Exception.h>
#include "config.h"

#if USE_RADOS
#    include <base/phdr_cache.h>
#    include <Common/SymbolIndex.h>
#    include <Common/logger_useful.h>

#    include <dlfcn.h>

#    include <mutex>
#    include <string>
#endif

namespace DB
{

namespace ErrorCodes
{
    extern const int SUPPORT_IS_DISABLED;
    extern const int CANNOT_DLOPEN;
    extern const int CANNOT_DLSYM;
}

#if USE_RADOS

RadosAPI RadosAPI::fromResolver(SymbolResolver resolve, void * context)
{
    RadosAPI api;
    std::string missing;

    auto bind = [&](auto & member, const char * name)
    {
        void * symbol = resolve(context, name);
        if (!symbol)
        {
            if (!missing.empty())
                missing += ", ";
            missing += name;
            return;
        }
        member = reinterpret_cast<std::remove_reference_t<decltype(member)>>(symbol);
    };

    bind(api.version, "rados_version");
    bind(api.create, "rados_create");
    bind(api.create2, "rados_create2");
    bind(api.conf_read_file, "rados_conf_read_file");
    bind(api.conf_set, "rados_conf_set");
    bind(api.conf_get, "rados_conf_get");
    bind(api.ioctx_pool_stat, "rados_ioctx_pool_stat");
    bind(api.cluster_stat, "rados_cluster_stat");
    bind(api.mon_command, "rados_mon_command");
    bind(api.buffer_free, "rados_buffer_free");
    bind(api.connect, "rados_connect");
    bind(api.shutdown, "rados_shutdown");
    bind(api.cluster_fsid, "rados_cluster_fsid");
    bind(api.ioctx_create, "rados_ioctx_create");
    bind(api.ioctx_destroy, "rados_ioctx_destroy");
    bind(api.ioctx_set_namespace, "rados_ioctx_set_namespace");
    bind(api.write_full, "rados_write_full");
    bind(api.read, "rados_read");
    bind(api.remove, "rados_remove");
    bind(api.stat, "rados_stat");
    bind(api.stat2, "rados_stat2");
    bind(api.getxattr, "rados_getxattr");

    bind(api.create_write_op, "rados_create_write_op");
    bind(api.release_write_op, "rados_release_write_op");
    bind(api.write_op_create, "rados_write_op_create");
    bind(api.write_op_write_full, "rados_write_op_write_full");
    bind(api.write_op_setxattr, "rados_write_op_setxattr");
    bind(api.write_op_remove, "rados_write_op_remove");
    bind(api.write_op_operate, "rados_write_op_operate");

    bind(api.write_op_omap_set2, "rados_write_op_omap_set2");
    bind(api.write_op_omap_rm_keys2, "rados_write_op_omap_rm_keys2");
    bind(api.write_op_omap_cmp2, "rados_write_op_omap_cmp2");
    bind(api.create_read_op, "rados_create_read_op");
    bind(api.release_read_op, "rados_release_read_op");
    bind(api.read_op_operate, "rados_read_op_operate");
    bind(api.read_op_omap_get_vals2, "rados_read_op_omap_get_vals2");
    bind(api.read_op_omap_get_vals_by_keys2, "rados_read_op_omap_get_vals_by_keys2");
    bind(api.omap_get_next2, "rados_omap_get_next2");
    bind(api.omap_get_end, "rados_omap_get_end");

    bind(api.object_list_begin, "rados_object_list_begin");
    bind(api.object_list_end, "rados_object_list_end");
    bind(api.object_list_cursor_free, "rados_object_list_cursor_free");
    bind(api.object_list_cursor_cmp, "rados_object_list_cursor_cmp");
    bind(api.object_list_slice, "rados_object_list_slice");
    bind(api.object_list, "rados_object_list");
    bind(api.object_list_free, "rados_object_list_free");

    bind(api.aio_create_completion2, "rados_aio_create_completion2");
    bind(api.aio_release, "rados_aio_release");
    bind(api.aio_get_return_value, "rados_aio_get_return_value");
    bind(api.aio_read, "rados_aio_read");
    bind(api.aio_write_op_operate, "rados_aio_write_op_operate");

    /// Not required: checked at load time, and used where present (present on Reef, `P1R.4`).
    api.aio_cancel = reinterpret_cast<rados_aio_cancel_fn>(resolve(context, "rados_aio_cancel"));

    if (!missing.empty())
        throw Exception(
            ErrorCodes::CANNOT_DLSYM,
            "The librados library does not export the required symbols: {}. The Ceph release is too old or not supported",
            missing);
    return api;
}

const RadosAPI * RadosAPI::tryInstance(String & dlopen_error, const String & library)
{
    static RadosAPI api;

    /// A failure is not cached: the next call tries again, so that an operator can fix the installation.
    static std::mutex mutex;
    std::lock_guard lock(mutex);
    if (api.version)
        return &api;

    const String name = library.empty() ? "librados.so.2" : library;
    /// `RTLD_LOCAL`, never `RTLD_DEEPBIND`; never `dlclose`.
    void * handle = dlopen(name.c_str(), RTLD_NOW | RTLD_LOCAL);
    if (!handle)
    {
        const char * reason = dlerror();
        dlopen_error = fmt::format("Cannot load {}: {}", name, reason ? reason : "unknown error");
        return nullptr;
    }

    /// Make the new objects visible to the lock-free `dl_iterate_phdr` that C++ exception unwinding uses, and to
    /// the symbol index.
    refreshLoadedObjects();

    api = fromResolver([](void * h, const char * symbol) { return dlsym(h, symbol); }, handle);
    return &api;
}

const RadosAPI & RadosAPI::instance(const String & library)
{
    String dlopen_error;
    const RadosAPI * api = tryInstance(dlopen_error, library);
    if (!api)
        throw Exception(ErrorCodes::CANNOT_DLOPEN, "{}", dlopen_error);
    return *api;
}

void RadosAPI::refreshLoadedObjects()
{
    updatePHDRCache();
    const SymbolIndex * before = SymbolIndex::instanceIfInitialized();
    SymbolIndex::reload();
    const SymbolIndex * after = SymbolIndex::instanceIfInitialized();
    LOG_DEBUG(
        getLogger("RadosAPI"),
        "Refreshed the loaded objects: the symbol index is {}",
        !after ? "not built yet" : (after == before ? fmt::format("unchanged, {} objects", after->objects().size())
                                                    : fmt::format("rebuilt, {} objects", after->objects().size())));
}

String RadosAPI::versionString() const
{
    int major = 0;
    int minor = 0;
    int extra = 0;
    version(&major, &minor, &extra);
    return std::to_string(major) + "." + std::to_string(minor) + "." + std::to_string(extra);
}

#else

[[noreturn]] static void throwDisabled()
{
    throw Exception(
        ErrorCodes::SUPPORT_IS_DISABLED,
        "The rados disk is not supported in this build: it needs a glibc build with ENABLE_RADOS=1 (not USE_MUSL)");
}

RadosAPI RadosAPI::fromResolver(SymbolResolver, void *)
{
    throwDisabled();
}

const RadosAPI & RadosAPI::instance(const String &)
{
    throwDisabled();
}

const RadosAPI * RadosAPI::tryInstance(String &, const String &)
{
    throwDisabled();
}

String RadosAPI::versionString() const
{
    return {};
}

void RadosAPI::refreshLoadedObjects()
{
}

#endif

}
