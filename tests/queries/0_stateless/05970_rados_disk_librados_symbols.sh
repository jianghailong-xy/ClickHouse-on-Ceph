#!/usr/bin/env bash
# Tags: rados, no-fasttest, no-asan, no-tsan, no-msan, no-ubsan, no-llvm-coverage
# rados: needs the Ceph cluster of the optional `rados` configuration (`tests/config/install.sh --rados`,
# `clickhouse-test --rados`, ci/jobs/scripts/functional_tests/setup_ceph.sh) and a glibc build with ENABLE_RADOS.
# no-asan, no-tsan, no-msan, no-ubsan, no-llvm-coverage: those builds do not symbolize `system.trace_log`
# (tests/config/config.d/trace_log_no_symbolize.xml).

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# librados is loaded with `dlopen` after the start, and `libceph-common` loads plugins when it connects. The unwinder
# must get through their frames, and `SymbolIndex` must know them (load-spike result, section 4, items 3 and 4), so the
# samples of the query profiler taken while a query thread is inside librados name librados frames. Reads are
# asynchronous (P1R.6): a reading thread is inside librados while it starts a read (`rados_aio_read`), and 1000-byte
# stripes make many of them.

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE t (n UInt64, s String) ENGINE = MergeTree ORDER BY n
    SETTINGS storage_policy = 'rados_small_stripes', min_bytes_for_wide_part = 0"
$CLICKHOUSE_CLIENT -q "INSERT INTO t SELECT number, toString(cityHash64(number)) FROM numbers(100000)"

query_id="${CLICKHOUSE_DATABASE}_read_$RANDOM"
$CLICKHOUSE_CLIENT --query_id "$query_id" -q "
    SELECT sum(cityHash64(s)) = (SELECT sum(cityHash64(toString(cityHash64(number)))) FROM numbers(100000)) FROM t
    SETTINGS query_profiler_real_time_period_ns = 1000000, query_profiler_cpu_time_period_ns = 0, max_threads = 1,
        use_uncompressed_cache = 0, use_page_cache_for_disks_without_file_cache = 0"
$CLICKHOUSE_CLIENT -q "SYSTEM FLUSH LOGS trace_log"
$CLICKHOUSE_CLIENT -q "
    SELECT countIf(arrayExists(x -> x LIKE '%rados_aio_read%', symbols)) > 0
    FROM system.trace_log WHERE event_date >= yesterday() AND query_id = '$query_id' AND trace_type = 'Real'"

$CLICKHOUSE_CLIENT -q "DROP TABLE t SYNC"
