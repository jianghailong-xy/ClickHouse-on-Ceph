#!/usr/bin/env bash
# Tags: rados, no-fasttest, no-asan, no-tsan, no-msan, no-ubsan, no-llvm-coverage
# rados: needs the Ceph cluster of the optional `rados` configuration (`tests/config/install.sh --rados`,
# `clickhouse-test --rados`, ci/jobs/scripts/functional_tests/setup_ceph.sh) and a glibc build with ENABLE_RADOS.
# no-asan, no-tsan, no-msan, no-ubsan, no-llvm-coverage: those builds do not symbolize `system.trace_log`
# (tests/config/config.d/trace_log_no_symbolize.xml).

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The test is about the disk, which also other engines use: the tables are `MergeTree` ones also where the test runner
# replaces the engine in the statements. The disks here have no `meta_pool`, which `SharedCatalogMergeTree` needs.
TABLE_ENGINE="MergeTree"
CLICKHOUSE_CLIENT="$CLICKHOUSE_CLIENT --scmt_forbid_non_replaced_merge_tree=0"

# librados is loaded with `dlopen` after the start, and `libceph-common` loads plugins when it connects. The unwinder
# must get through their frames, and `SymbolIndex` must know them (load-spike result, section 4, items 3 and 4), so the
# samples of the query profiler taken while a query thread is inside librados name librados frames. Reads are
# asynchronous (P1R.6): a reading thread is inside librados only while it starts a read (`rados_aio_read`), which is
# about one sample in a hundred with 1000-byte stripes. So the read is repeated, each time as its own query, until a
# sample of one of them is inside `rados_aio_read`: one or two reads usually, and missing in 50 is improbable.

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE t (n UInt64, s String) ENGINE = $TABLE_ENGINE ORDER BY n
    SETTINGS storage_policy = 'rados_small_stripes', min_bytes_for_wide_part = 0"
$CLICKHOUSE_CLIENT -q "INSERT INTO t SELECT number, toString(cityHash64(number)) FROM numbers(20000)"

prefix="${CLICKHOUSE_DATABASE}_read_${RANDOM}_"
for i in $(seq 50); do
    $CLICKHOUSE_CLIENT --query_id "$prefix$i" -q "
        SELECT sum(cityHash64(s)) = (SELECT sum(cityHash64(toString(cityHash64(number)))) FROM numbers(20000)) FROM t
        SETTINGS query_profiler_real_time_period_ns = 1000000, query_profiler_cpu_time_period_ns = 0, max_threads = 1,
            use_uncompressed_cache = 0, use_columns_cache = 0, use_page_cache_for_disks_without_file_cache = 0" \
        > "$CLICKHOUSE_TMP/${prefix}result"
    $CLICKHOUSE_CLIENT -q "SYSTEM FLUSH LOGS trace_log"
    found=$($CLICKHOUSE_CLIENT -q "
        SELECT countIf(arrayExists(x -> x LIKE '%rados_aio_read%', symbols)) > 0
        FROM system.trace_log WHERE event_date >= yesterday() AND startsWith(query_id, '$prefix') AND trace_type = 'Real'")
    [ "$found" = 1 ] && break
done
cat "$CLICKHOUSE_TMP/${prefix}result"
rm -f "$CLICKHOUSE_TMP/${prefix}result"
echo "$found"

$CLICKHOUSE_CLIENT -q "DROP TABLE t SYNC"
