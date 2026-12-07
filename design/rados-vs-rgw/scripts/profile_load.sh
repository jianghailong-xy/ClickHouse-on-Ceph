#!/usr/bin/env bash
# P1R.15 diagnosis: where the bulk load into each configuration spends its time. Runs one load of hits per
# configuration with the real-time query profiler at 10 ms and prints the top frames of `system.trace_log`
# (with the server of run_rados_bench.sh started, after the `load` phase or alone).
# Usage: profile_load.sh [out file]   (default $WORK/results/profile_load.txt)
set -euo pipefail
WORK="${WORK:-/work/p1r15/bench}"
CH="${CH:-$WORK/bin/clickhouse}"
OUT="${1:-$WORK/results/profile_load.txt}"
COLUMNS_SQL="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)/design/perf-baseline/scripts/sql/hits_columns.sql"
client() { "$CH" client --max_memory_usage 0 "$@"; }
: > "$OUT"
for db in rados rgw_s3; do
    client -q "DROP TABLE IF EXISTS $db.prof SYNC"
    client -q "CREATE TABLE $db.prof $(grep -v '^--' "$COLUMNS_SQL") ENGINE = MergeTree SETTINGS storage_policy = '$db'"
    qid="p1r15-profile-$db-$(date +%s%N)"
    client --query_id "$qid" --query_profiler_real_time_period_ns 10000000 --query_profiler_cpu_time_period_ns 0 \
        -q "INSERT INTO $db.prof SELECT * FROM file('hits.native', Native)"
    client -q "SYSTEM FLUSH LOGS"
    {
        echo "== $db: $(client -q "SELECT query_duration_ms, ProfileEvents['RadosRequestMicroseconds'], ProfileEvents['WriteBufferFromS3Microseconds'], ProfileEvents['RealTimeMicroseconds'] FROM system.query_log WHERE query_id = '$qid' AND type = 'QueryFinish'" | awk '{ printf "duration %s ms, RADOS request time %s us, S3 write time %s us, thread real time %s us", $1, $2, $3, $4 }')"
        echo "-- samples by thread name"
        client -q "SELECT thread_name, count() AS c FROM system.trace_log WHERE query_id = '$qid' AND trace_type = 'Real' GROUP BY thread_name ORDER BY c DESC LIMIT 10 FORMAT TSV"
        echo "-- top innermost ClickHouse/librados frames (real-time samples)"
        client --allow_introspection_functions 1 -q "
            SELECT count() AS c, arrayFirst(s -> s NOT LIKE '%syscall%' AND s NOT LIKE '%futex%' AND s NOT LIKE '%pthread_cond%' AND s NOT LIKE '%Poco::Event%' AND s NOT LIKE '%std::__1::condition_variable%' AND s != '', arrayMap(a -> demangle(addressToSymbol(a)), trace)) AS frame
            FROM system.trace_log WHERE query_id = '$qid' AND trace_type = 'Real'
            GROUP BY frame ORDER BY c DESC LIMIT 25 FORMAT TSV" | cut -c1-200
    } >> "$OUT"
    client -q "DROP TABLE $db.prof SYNC"
done
cat "$OUT"
