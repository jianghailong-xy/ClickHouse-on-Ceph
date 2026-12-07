# P1R.4: functional verification of the open librados items against a live Ceph cluster, built only with
# `-DENABLE_RADOS_VERIFY=1`, not part of any package. It loads `librados.so.2` with `dlopen` at runtime
# (like `RadosAPI`), so it links against nothing but libc and libdl.
add_executable (rados_verify rados_verify.c)
target_link_libraries (rados_verify PRIVATE ${CMAKE_DL_LIBS})
# The harness is plain C11; the codebase-wide C89 style warning does not apply to it.
target_compile_options (rados_verify PRIVATE -Wno-error=declaration-after-statement)

if (ENABLE_RADOS)
    clickhouse_add_executable (rados_read_big_at rados_read_big_at.cpp)
    target_link_libraries (rados_read_big_at PRIVATE dbms)
endif ()
