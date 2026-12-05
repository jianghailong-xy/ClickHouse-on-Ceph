/// P1R.3: the subset of the librados C API (Ceph, LGPL-2.1, stable `LIBRADOS_*` ABI) that ClickHouse declares.
/// Only declarations: nothing is linked. The functions are resolved with `dlsym` by `RadosAPI`.
#pragma once

#include <stddef.h>
#include <stdint.h>
#include <time.h>

#ifdef __cplusplus
extern "C"
{
#endif

typedef void * rados_t;
typedef void * rados_ioctx_t;
typedef void * rados_completion_t;
typedef void (*rados_callback_t)(rados_completion_t cb, void * arg);

/// Function types of the calls ClickHouse makes. `RadosAPI` resolves each by name with `dlsym`.
typedef void (*rados_version_fn)(int * major, int * minor, int * extra);
typedef int (*rados_create_fn)(rados_t * cluster, const char * id);
typedef int (*rados_conf_read_file_fn)(rados_t cluster, const char * path);
typedef int (*rados_conf_set_fn)(rados_t cluster, const char * option, const char * value);
typedef int (*rados_connect_fn)(rados_t cluster);
typedef void (*rados_shutdown_fn)(rados_t cluster);
typedef int (*rados_ioctx_create_fn)(rados_t cluster, const char * pool_name, rados_ioctx_t * ioctx);
typedef void (*rados_ioctx_destroy_fn)(rados_ioctx_t io);
typedef void (*rados_ioctx_set_namespace_fn)(rados_ioctx_t io, const char * nspace);
typedef int (*rados_write_full_fn)(rados_ioctx_t io, const char * oid, const char * buf, size_t len);
typedef int (*rados_read_fn)(rados_ioctx_t io, const char * oid, char * buf, size_t len, uint64_t off);
typedef int (*rados_remove_fn)(rados_ioctx_t io, const char * oid);
typedef int (*rados_stat_fn)(rados_ioctx_t io, const char * oid, uint64_t * psize, time_t * pmtime);

#ifdef __cplusplus
}
#endif
