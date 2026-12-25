#pragma once

#include <base/types.h>

#include <rados/librados.h>

namespace DB
{

/// The librados calls ClickHouse uses, resolved with `dlsym` from a `librados.so.2` loaded at run time (design 4.2).
///
/// Supported only in builds with `USE_RADOS`, which needs glibc: the default musl binary cannot `dlopen`.
/// In other builds `RadosAPI::instance` throws `SUPPORT_IS_DISABLED`.
///
/// The library is never unloaded (`dlclose`), and `updatePHDRCache` is called after the load.
/// No exception may cross a librados frame: every callback passed to librados must be `noexcept`.
struct RadosAPI
{
    rados_version_fn version = nullptr;
    rados_create_fn create = nullptr;
    rados_create2_fn create2 = nullptr;
    rados_conf_read_file_fn conf_read_file = nullptr;
    rados_conf_set_fn conf_set = nullptr;
    rados_conf_get_fn conf_get = nullptr;
    rados_connect_fn connect = nullptr;
    rados_shutdown_fn shutdown = nullptr;
    rados_ioctx_pool_stat_fn ioctx_pool_stat = nullptr;
    rados_cluster_stat_fn cluster_stat = nullptr;
    rados_mon_command_fn mon_command = nullptr;
    rados_buffer_free_fn buffer_free = nullptr;
    rados_cluster_fsid_fn cluster_fsid = nullptr;
    rados_ioctx_create_fn ioctx_create = nullptr;
    rados_ioctx_destroy_fn ioctx_destroy = nullptr;
    rados_ioctx_set_namespace_fn ioctx_set_namespace = nullptr;
    rados_write_full_fn write_full = nullptr;
    rados_read_fn read = nullptr;
    rados_remove_fn remove = nullptr;
    rados_stat_fn stat = nullptr;
    rados_stat2_fn stat2 = nullptr;
    rados_getxattr_fn getxattr = nullptr;

    rados_create_write_op_fn create_write_op = nullptr;
    rados_release_write_op_fn release_write_op = nullptr;
    rados_write_op_create_fn write_op_create = nullptr;
    rados_write_op_write_full_fn write_op_write_full = nullptr;
    rados_write_op_setxattr_fn write_op_setxattr = nullptr;
    rados_write_op_remove_fn write_op_remove = nullptr;
    rados_write_op_operate_fn write_op_operate = nullptr;

    rados_write_op_omap_set2_fn write_op_omap_set2 = nullptr;
    rados_write_op_omap_rm_keys2_fn write_op_omap_rm_keys2 = nullptr;
    rados_write_op_omap_cmp2_fn write_op_omap_cmp2 = nullptr;
    rados_create_read_op_fn create_read_op = nullptr;
    rados_release_read_op_fn release_read_op = nullptr;
    rados_read_op_operate_fn read_op_operate = nullptr;
    rados_read_op_omap_get_vals2_fn read_op_omap_get_vals2 = nullptr;
    rados_read_op_omap_get_vals_by_keys2_fn read_op_omap_get_vals_by_keys2 = nullptr;
    rados_omap_get_next2_fn omap_get_next2 = nullptr;
    rados_omap_get_end_fn omap_get_end = nullptr;

    rados_object_list_begin_fn object_list_begin = nullptr;
    rados_object_list_end_fn object_list_end = nullptr;
    rados_object_list_cursor_free_fn object_list_cursor_free = nullptr;
    rados_object_list_cursor_cmp_fn object_list_cursor_cmp = nullptr;
    rados_object_list_slice_fn object_list_slice = nullptr;
    rados_object_list_fn object_list = nullptr;
    rados_object_list_free_fn object_list_free = nullptr;

    rados_aio_create_completion2_fn aio_create_completion2 = nullptr;
    rados_aio_release_fn aio_release = nullptr;
    rados_aio_get_return_value_fn aio_get_return_value = nullptr;
    rados_aio_read_fn aio_read = nullptr;
    rados_aio_write_op_operate_fn aio_write_op_operate = nullptr;
    /// Optional (design section 4.2): null if the library does not export it. Then abandoned operations are not
    /// cancelled, and the reaper releases them when they complete or time out.
    rados_aio_cancel_fn aio_cancel = nullptr;

    /// Loads `library` (default `librados.so.2`) on the first call and returns the table.
    /// Throws `SUPPORT_IS_DISABLED` in unsupported builds, `CANNOT_DLOPEN` if the library does not load, and
    /// `CANNOT_DLSYM` naming all missing symbols if the library lacks any function of the table.
    /// The library name of the first call wins: later calls with another name are ignored.
    static const RadosAPI & instance(const String & library = {});

    /// The same as `instance`, except that a library that does not load returns null and sets `dlopen_error` to the
    /// reason, so that the caller can say why it may be missing (a `rados` disk created by a query in an isolated
    /// filesystem, design section 4.2). The other exceptions are thrown as by `instance`.
    static const RadosAPI * tryInstance(String & dlopen_error, const String & library = {});

    /// `major.minor.extra` of the loaded library.
    String versionString() const;

    /// Makes the objects loaded since the start (`librados.so.2` and its dependencies, and the plugins that
    /// `libceph-common` loads itself when it connects) visible to the unwinder (`updatePHDRCache`) and to
    /// `SymbolIndex` (load-spike result, section 4, items 3 and 4). Called after the load and after each connect.
    static void refreshLoadedObjects();

    using SymbolResolver = void * (*)(void * context, const char * name);

    /// Fills the table through `resolve(context, name)` (null for a missing symbol) and throws `CANNOT_DLSYM`
    /// naming every missing symbol. Public so that the check can be tested against a fake library.
    static RadosAPI fromResolver(SymbolResolver resolve, void * context);
};

}
