# P1R.3: checks the symbol presence check of `RadosAPI` against fake resolvers. Built only with `-DENABLE_RADOS=1`.
clickhouse_add_executable (rados_api_test rados_api_test.cpp ${ClickHouse_SOURCE_DIR}/src/Disks/DiskObjectStorage/ObjectStorages/Rados/RadosAPI.cpp)
target_include_directories (rados_api_test SYSTEM PRIVATE "${ClickHouse_SOURCE_DIR}/contrib/librados-headers/include")
target_link_libraries (rados_api_test PRIVATE clickhouse_common_io)
