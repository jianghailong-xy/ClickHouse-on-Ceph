/// P1R.3, P1R.5: the subset of the librados C API (Ceph, LGPL-2.1, stable `LIBRADOS_*` ABI) that ClickHouse declares,
/// with the declarations as in `src/include/rados/librados.h` of Ceph v18.2 (Reef, the minimum release).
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
typedef void * rados_write_op_t;
typedef void * rados_read_op_t;
typedef void (*rados_callback_t)(rados_completion_t cb, void * arg);

/// Flags of `rados_write_op_operate` and `rados_read_op_operate`.
#define LIBRADOS_OPERATION_NOFLAG 0
/// Fail with `-ENOSPC` / `-EDQUOT` on a full pool instead of blocking (verified in P1R.4).
#define LIBRADOS_OPERATION_FULL_TRY 64

/// Modes of `rados_write_op_create`.
#define LIBRADOS_CREATE_EXCLUSIVE 1
#define LIBRADOS_CREATE_IDEMPOTENT 0

/// Function types of the calls ClickHouse makes. `RadosAPI` resolves each by name with `dlsym`.
typedef void (*rados_version_fn)(int * major, int * minor, int * extra);
typedef int (*rados_create_fn)(rados_t * cluster, const char * id);
typedef int (*rados_create2_fn)(rados_t * cluster, const char * const clustername, const char * const name, uint64_t flags);
typedef int (*rados_conf_read_file_fn)(rados_t cluster, const char * path);
typedef int (*rados_conf_set_fn)(rados_t cluster, const char * option, const char * value);
typedef int (*rados_conf_get_fn)(rados_t cluster, const char * option, char * buf, size_t len);
typedef int (*rados_connect_fn)(rados_t cluster);
typedef void (*rados_shutdown_fn)(rados_t cluster);
typedef int (*rados_cluster_fsid_fn)(rados_t cluster, char * buf, size_t len);
typedef int (*rados_ioctx_create_fn)(rados_t cluster, const char * pool_name, rados_ioctx_t * ioctx);
typedef void (*rados_ioctx_destroy_fn)(rados_ioctx_t io);
typedef void (*rados_ioctx_set_namespace_fn)(rados_ioctx_t io, const char * nspace);
typedef int (*rados_write_full_fn)(rados_ioctx_t io, const char * oid, const char * buf, size_t len);
typedef int (*rados_read_fn)(rados_ioctx_t io, const char * oid, char * buf, size_t len, uint64_t off);
typedef int (*rados_remove_fn)(rados_ioctx_t io, const char * oid);
typedef int (*rados_stat_fn)(rados_ioctx_t io, const char * oid, uint64_t * psize, time_t * pmtime);
typedef int (*rados_getxattr_fn)(rados_ioctx_t io, const char * oid, const char * name, char * buf, size_t len);

typedef rados_write_op_t (*rados_create_write_op_fn)(void);
typedef void (*rados_release_write_op_fn)(rados_write_op_t write_op);
typedef void (*rados_write_op_create_fn)(rados_write_op_t write_op, int exclusive, const char * category);
typedef void (*rados_write_op_write_full_fn)(rados_write_op_t write_op, const char * buffer, size_t len);
typedef void (*rados_write_op_setxattr_fn)(rados_write_op_t write_op, const char * name, const char * value, size_t value_len);
typedef void (*rados_write_op_remove_fn)(rados_write_op_t write_op);
typedef int (*rados_write_op_operate_fn)(rados_write_op_t write_op, rados_ioctx_t io, const char * oid, time_t * mtime, int flags);

#ifdef __cplusplus
}
#endif
