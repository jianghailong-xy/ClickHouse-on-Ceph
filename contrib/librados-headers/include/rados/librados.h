/// P1R.3, P1R.5, P1R.6, P1R.7: the subset of the librados C API (Ceph, LGPL-2.1, stable `LIBRADOS_*` ABI) that ClickHouse declares,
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
typedef void * rados_object_list_cursor;
typedef void (*rados_callback_t)(rados_completion_t cb, void * arg);

/// One entry of `rados_object_list`. The strings are not null-terminated and belong to librados until
/// `rados_object_list_free`.
typedef struct
{
    size_t oid_length;
    char * oid;
    size_t nspace_length;
    char * nspace;
    size_t locator_length;
    char * locator;
} rados_object_list_item;

/// The namespace of an I/O context that lists the objects of all namespaces (`rados_types.h`; verified in P1R.4).
#define LIBRADOS_ALL_NSPACES "\001"

/// Flags of `rados_write_op_operate` and `rados_read_op_operate`.
#define LIBRADOS_OPERATION_NOFLAG 0
/// Fail with `-ENOSPC` / `-EDQUOT` on a full pool instead of blocking (verified in P1R.4).
#define LIBRADOS_OPERATION_FULL_TRY 64

/// Modes of `rados_write_op_create`.
#define LIBRADOS_CREATE_EXCLUSIVE 1
#define LIBRADOS_CREATE_IDEMPOTENT 0

struct rados_pool_stat_t
{
    uint64_t num_bytes;
    uint64_t num_kb;
    uint64_t num_objects;
    uint64_t num_object_clones;
    uint64_t num_object_copies;
    uint64_t num_objects_missing_on_primary;
    uint64_t num_objects_unfound;
    uint64_t num_objects_degraded;
    uint64_t num_rd;
    uint64_t num_rd_kb;
    uint64_t num_wr;
    uint64_t num_wr_kb;
    uint64_t num_user_bytes;
    uint64_t compressed_bytes_orig;
    uint64_t compressed_bytes;
    uint64_t compressed_bytes_alloc;
};

struct rados_cluster_stat_t
{
    uint64_t kb;
    uint64_t kb_used;
    uint64_t kb_avail;
    uint64_t num_objects;
};

typedef int (*rados_ioctx_pool_stat_fn)(rados_ioctx_t io, struct rados_pool_stat_t * stats);
typedef int (*rados_cluster_stat_fn)(rados_t cluster, struct rados_cluster_stat_t * stats);
typedef int (*rados_mon_command_fn)(
    rados_t cluster, const char ** cmd, size_t cmdlen, const char * inbuf, size_t inbuflen,
    char ** outbuf, size_t * outbuflen, char ** outs, size_t * outslen);
typedef void (*rados_buffer_free_fn)(char * buf);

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

/// Listing by PG slices (design section 4.6). `rados_object_list_slice` writes into existing cursors, so the output
/// cursors must be created first (P1R.4); `rados_object_list` likewise updates the existing cursor `*next` in place.
typedef rados_object_list_cursor (*rados_object_list_begin_fn)(rados_ioctx_t io);
typedef rados_object_list_cursor (*rados_object_list_end_fn)(rados_ioctx_t io);
typedef void (*rados_object_list_cursor_free_fn)(rados_ioctx_t io, rados_object_list_cursor cur);
typedef int (*rados_object_list_cursor_cmp_fn)(rados_ioctx_t io, rados_object_list_cursor lhs, rados_object_list_cursor rhs);
typedef void (*rados_object_list_slice_fn)(
    rados_ioctx_t io,
    const rados_object_list_cursor start,
    const rados_object_list_cursor finish,
    const size_t n,
    const size_t m,
    rados_object_list_cursor * split_start,
    rados_object_list_cursor * split_finish);
typedef int (*rados_object_list_fn)(
    rados_ioctx_t io,
    const rados_object_list_cursor start,
    const rados_object_list_cursor finish,
    const size_t result_size,
    const char * filter_buf,
    const size_t filter_buf_len,
    rados_object_list_item * results,
    rados_object_list_cursor * next);
typedef void (*rados_object_list_free_fn)(const size_t result_size, rados_object_list_item * results);

/// Asynchronous operations (P1R.6, design section 4.2). The callback of a completion runs on a librados finisher
/// thread. `rados_aio_read` reads into the caller's buffer when the reply arrives, so the buffer must stay valid until
/// the completion completes, also after `rados_aio_cancel`, which completes the operation with `-ECANCELED`.
typedef int (*rados_aio_create_completion2_fn)(void * cb_arg, rados_callback_t cb_complete, rados_completion_t * pc);
typedef void (*rados_aio_release_fn)(rados_completion_t c);
typedef int (*rados_aio_get_return_value_fn)(rados_completion_t c);
typedef int (*rados_aio_read_fn)(rados_ioctx_t io, const char * oid, rados_completion_t completion, char * buf, size_t len, uint64_t off);
typedef int (*rados_aio_write_op_operate_fn)(
    rados_write_op_t write_op, rados_ioctx_t io, rados_completion_t completion, const char * oid, time_t * mtime, int flags);
typedef int (*rados_aio_cancel_fn)(rados_ioctx_t io, rados_completion_t completion);

#ifdef __cplusplus
}
#endif
