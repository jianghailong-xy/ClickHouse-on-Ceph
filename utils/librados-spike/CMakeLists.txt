# P1R.1 throwaway load-time spike: built only with `-DENABLE_LIBRADOS_SPIKE=1`, not part of any package.
# `clickhouse_add_executable` links it like the main binary: `clickhouse_malloc`, `clickhouse_new_delete`, jemalloc.
clickhouse_add_executable (librados_spike librados_spike.cpp)
target_link_libraries (librados_spike PRIVATE clickhouse_common_io)
