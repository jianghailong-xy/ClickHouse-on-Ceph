/// P1R.3: the subset of the librados C API (Ceph, LGPL-2.1, stable `LIBRADOS_*` ABI) that ClickHouse declares.
/// Only declarations: nothing is linked. The functions are resolved with `dlsym` by `RadosAPI`.
#pragma once

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C"
{
#endif

typedef void * rados_t;
typedef void * rados_ioctx_t;
typedef void * rados_completion_t;
typedef void (*rados_callback_t)(rados_completion_t cb, void * arg);

#ifdef __cplusplus
}
#endif
