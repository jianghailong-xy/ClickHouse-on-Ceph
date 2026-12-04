# The `rados` disk (native Ceph through librados, design/clickhouse-on-ceph.md section 4.2).
#
# librados is not linked: it is loaded with `dlopen` at run time (`RadosAPI`). The default Linux build is a fully
# static musl binary, where `dlopen` fails ("Dynamic loading not supported"), so the `rados` disk needs a glibc
# build (decision D1). The C header is vendored in contrib/librados-headers.
#
# `USE_RADOS` also lifts the `dlopen` stub of `programs/main.cpp` and `programs/keeper/keeper_main.cpp`.
# Builds without it keep the stub.

option (ENABLE_RADOS "Enable the rados disk (librados loaded with dlopen); needs a glibc build" OFF)

if (ENABLE_RADOS)
    if (NOT OS_LINUX OR NOT (ARCH_AMD64 OR ARCH_AARCH64))
        message (FATAL_ERROR "ENABLE_RADOS is only supported on Linux x86_64 and aarch64.")
    endif ()
    if (USE_MUSL)
        message (FATAL_ERROR "ENABLE_RADOS is incompatible with USE_MUSL: a static musl binary cannot dlopen librados. Configure with -DUSE_MUSL=OFF.")
    endif ()
    set (USE_RADOS 1)
else ()
    set (USE_RADOS 0)
endif ()
