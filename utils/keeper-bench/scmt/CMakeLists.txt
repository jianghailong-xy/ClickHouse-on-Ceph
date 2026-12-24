# P1.25: built only with `-DENABLE_SCMT_KEEPER_BENCH=1`, not part of any package. See README.md.
clickhouse_add_executable (scmt_keeper_bench scmt_keeper_bench.cpp)
target_link_libraries (scmt_keeper_bench PRIVATE
    clickhouse_functions
    clickhouse_aggregate_functions
    clickhouse_parsers
    clickhouse_storages_system
    dbms
    clickhouse_common_zookeeper_base
    clickhouse_common_config
    clickhouse_common_zookeeper)
