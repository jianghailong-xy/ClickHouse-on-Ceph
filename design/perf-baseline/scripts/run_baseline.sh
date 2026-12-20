#!/usr/bin/env bash
# P0.11 performance baseline driver.
#
# Two storage configurations, one database each, on one server:
#   mt_local - `MergeTree` on the local disk;
#   rmt_s3   - `ReplicatedMergeTree` (embedded Keeper) on an `s3` disk (MinIO) behind a filesystem cache.
#
# Usage: run_baseline.sh <phase> [<phase> ...]
#   env       record hardware, OS, binary and commit into $OUT/env.txt
#   minio     take the pinned MinIO out of the `clickhouse/minio-minio` image (needs Docker) into $WORK/bin/minio
#   setup     run `minio`; download the hits partitions and TPC-H SF1; install the Python modules perf.py needs
#   start     start MinIO and clickhouse-server; stop: stop both; cleanup: kill any leftover server and MinIO
#   load      create the tables of both configurations and load hits and TPC-H (bulk insert timings)
#   queries   ClickBench and TPC-H: per query one cold run and $RUNS hot runs per configuration
#   perfpy    ClickBench through tests/performance/scripts/perf.py (TSV comparable with compare_perf_tsv.py)
#   insert    insert throughput, batched and unbatched, with clickhouse-benchmark
#   merge     merge throughput: OPTIMIZE FINAL of $MERGE_PARTS parts, $REPS times
#   startup   server startup time with $STARTUP_PARTS parts per configuration, cold and warm cache
#
# Environment (defaults in brackets):
#   CH            clickhouse binary [$WORK/bin/clickhouse]
#   REPO          repository root (for the query sets and perf.py) [two levels above this script's directory]
#   WORK          working directory for data, server and MinIO [/work/perf]
#   OUT           results directory [$WORK/results]
#   HITS_PARTS    number of ClickBench `hits_N.parquet` partitions to load, about 1M rows each [10]
#   RUNS          hot runs per query [5]
#   REPS          repetitions of the insert and merge measurements [3]
#   STARTUP_PARTS parts of the startup table [10000]
#   STARTUP_REPS  restarts per startup measurement [3]
#   S3_CACHE_SIZE filesystem cache size [2Gi]
#   MAX_SERVER_MEMORY max_server_memory_usage in bytes [5000000000]
#   MERGE_PARTS   parts merged by the merge measurement [10]
#   INSERT_ONLY  names of the insert workloads to run [all]
#   INSERT_DIVISOR divide the INSERT counts of the insert workloads (for dry runs) [1]
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO="${REPO:-$(cd "$SCRIPT_DIR/../../.." && pwd)}"
WORK="${WORK:-/work/perf}"
OUT="${OUT:-$WORK/results}"
CH="${CH:-$WORK/bin/clickhouse}"
HITS_PARTS="${HITS_PARTS:-10}"
RUNS="${RUNS:-5}"
REPS="${REPS:-3}"
STARTUP_PARTS="${STARTUP_PARTS:-10000}"
STARTUP_REPS="${STARTUP_REPS:-3}"
S3_CACHE_SIZE="${S3_CACHE_SIZE:-2Gi}"
MAX_SERVER_MEMORY="${MAX_SERVER_MEMORY:-5000000000}"
INSERT_DIVISOR="${INSERT_DIVISOR:-1}"
CONFIGS=(mt_local rmt_s3)

mkdir -p "$WORK" "$OUT"

client() { "$CH" client --max_memory_usage 0 "$@"; }
log() { echo "$(date -u +%FT%TZ) $*" >&2; }
now() { date +%s.%N; }

engine_for() {
    case "$1" in
        mt_local) echo "ENGINE = MergeTree" ;;
        rmt_s3) echo "ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/{table}', '{replica}')" ;;
    esac
}
settings_for() {
    case "$1" in
        mt_local) echo "" ;;
        rmt_s3) echo "storage_policy = 's3_cache'" ;;
    esac
}
# `SETTINGS a, b` from a list of non-empty items.
join_settings() {
    local out="" s
    for s in "$@"; do
        [ -z "$s" ] && continue
        out="${out:+$out, }$s"
    done
    [ -n "$out" ] && echo "SETTINGS $out"
    return 0
}

drop_caches() {
    client -q "SYSTEM DROP MARK CACHE" -q "SYSTEM DROP UNCOMPRESSED CACHE" -q "SYSTEM DROP PRIMARY INDEX CACHE" \
        -q "SYSTEM DROP QUERY CONDITION CACHE" -q "SYSTEM DROP QUERY CACHE" -q "SYSTEM DROP FILESYSTEM CACHE" \
        -q "SYSTEM DROP PAGE CACHE" >/dev/null 2>&1 || client -q "SYSTEM DROP MARK CACHE" -q "SYSTEM DROP UNCOMPRESSED CACHE" -q "SYSTEM DROP FILESYSTEM CACHE"
    sync
    # The OS page cache can only be dropped where /proc/sys is writable; env.txt records whether it was.
    { echo 3 > /proc/sys/vm/drop_caches; } 2>/dev/null || true
}

phase_env() {
    {
        echo "date_utc: $(date -u +%FT%TZ)"
        echo "commit: $(git -C "$REPO" rev-parse HEAD 2>/dev/null || cat "$WORK/bin/COMMIT")"
        echo "binary_sha256: $(sha256sum "$CH" | cut -d' ' -f1)"
        echo "binary_version: $("$CH" local -q 'SELECT version()')"
        echo "build_options:"; "$CH" local -q "SELECT name, value FROM system.build_options WHERE name IN ('BUILD_TYPE', 'CXX_COMPILER', 'GIT_HASH', 'GIT_BRANCH', 'SYSTEM')" | sed 's/^/  /'
        echo "uname: $(uname -a)"
        echo "nproc: $(nproc)"
        echo "cgroup_cpu_max: $(cat /sys/fs/cgroup/cpu.max 2>/dev/null || echo n/a)"
        echo "cgroup_memory_max: $(cat /sys/fs/cgroup/memory.max 2>/dev/null || echo n/a)"
        echo "meminfo:"; grep -E 'MemTotal|MemAvailable|SwapTotal' /proc/meminfo | sed 's/^/  /'
        echo "lscpu:"; lscpu | grep -E 'Model name|^CPU\(s\)|Thread|Core|Socket|MHz|L1d|L2|L3|Hypervisor|Virtualization' | sed 's/^/  /'
        echo "disk (WORK=$WORK):"; df -hT "$WORK" | sed 's/^/  /'
        echo "block devices:"; lsblk -d -o NAME,ROTA,SIZE,MODEL 2>/dev/null | sed 's/^/  /' || true
        if { echo 3 > /proc/sys/vm/drop_caches; } 2>/dev/null; then echo "os_page_cache_drop: yes"; else echo "os_page_cache_drop: no (read-only /proc/sys)"; fi
        echo "disk_write_1GiB_direct:"; dd if=/dev/zero of="$WORK/dd.test" bs=1M count=1024 oflag=direct 2>&1 | tail -1 | sed 's/^/  /'
        echo "disk_read_1GiB_direct:"; dd if="$WORK/dd.test" of=/dev/null bs=1M iflag=direct 2>&1 | tail -1 | sed 's/^/  /'
        rm -f "$WORK/dd.test"
        echo "parameters: HITS_PARTS=$HITS_PARTS RUNS=$RUNS REPS=$REPS STARTUP_PARTS=$STARTUP_PARTS STARTUP_REPS=$STARTUP_REPS MERGE_PARTS=$MERGE_PARTS S3_CACHE_SIZE=$S3_CACHE_SIZE MAX_SERVER_MEMORY=$MAX_SERVER_MEMORY"
    } > "$OUT/env.txt" 2>&1
    cat "$OUT/env.txt"
}

# The pinned MinIO release is taken out of the `clickhouse/minio-minio` image (the mirror the integration tests use).
MINIO_RELEASE="${MINIO_RELEASE:-RELEASE.2026-08-04T00-00-00Z}"
MINIO_IMAGE="clickhouse/minio-minio:$MINIO_RELEASE"

install_minio() {
    mkdir -p "$WORK/bin"
    if [ ! -x "$WORK/bin/minio" ]; then
        if ! command -v docker >/dev/null 2>&1 || ! docker info >/dev/null 2>&1; then
            echo "error: Docker is required to obtain MinIO $MINIO_RELEASE from the image $MINIO_IMAGE, but it is not available." >&2
            echo "       Install Docker, or place that MinIO binary at $WORK/bin/minio and re-run." >&2
            return 1
        fi
        local cid
        cid="$(docker create "$MINIO_IMAGE")"
        if ! docker cp "$cid:/usr/bin/minio" "$WORK/bin/minio.tmp"; then
            docker rm "$cid" >/dev/null
            return 1
        fi
        docker rm "$cid" >/dev/null
        chmod +x "$WORK/bin/minio.tmp"
        mv "$WORK/bin/minio.tmp" "$WORK/bin/minio"
    fi
    local version
    version="$("$WORK/bin/minio" --version | head -1)"
    case "$version" in
        *"$MINIO_RELEASE"*) ;;
        *) echo "error: $WORK/bin/minio is '$version', expected $MINIO_RELEASE" >&2; return 1 ;;
    esac
    echo "MinIO installed: $version"
}

phase_minio() { install_minio; }

phase_setup() {
    mkdir -p "$WORK/data/hits" "$WORK/data/tpch"
    install_minio
    local i
    for ((i = 0; i < HITS_PARTS; i++)); do
        [ -s "$WORK/data/hits/hits_$i.parquet" ] && continue
        curl -fsSL -o "$WORK/data/hits/hits_$i.parquet.tmp" "https://datasets.clickhouse.com/hits_compatible/athena_partitioned/hits_$i.parquet"
        mv "$WORK/data/hits/hits_$i.parquet.tmp" "$WORK/data/hits/hits_$i.parquet"
    done
    local t
    for t in nation region part supplier partsupp customer orders lineitem; do
        [ -s "$WORK/data/tpch/$t.tbl" ] && continue
        curl -fsSL -o "$WORK/data/tpch/$t.tbl.tmp" "https://clickhouse-datasets.s3.amazonaws.com/h/1/$t.tbl"
        mv "$WORK/data/tpch/$t.tbl.tmp" "$WORK/data/tpch/$t.tbl"
    done
    python3 -c 'import clickhouse_driver, scipy' 2>/dev/null || pip3 install --quiet --break-system-packages clickhouse-driver scipy 2>/dev/null || pip3 install --quiet clickhouse-driver scipy
    du -sh "$WORK/data/hits" "$WORK/data/tpch"
}

wait_ready() {
    local deadline=$(( $(date +%s) + ${1:-600} ))
    until client -q "SELECT 1" >/dev/null 2>&1; do
        [ "$(date +%s)" -gt "$deadline" ] && { log "server did not start"; tail -50 "$WORK/ch/log/clickhouse-server.err.log" >&2; return 1; }
        sleep 0.05
    done
}

start_minio() {
    if ! curl -fs http://127.0.0.1:11111/minio/health/live >/dev/null 2>&1; then
        mkdir -p "$WORK/minio/data/perf-baseline"
        GOMEMLIMIT=1GiB MINIO_ROOT_USER=clickhouse MINIO_ROOT_PASSWORD=clickhouse nohup "$WORK/bin/minio" server --address 127.0.0.1:11111 \
            --console-address 127.0.0.1:11112 "$WORK/minio/data" > "$WORK/minio/minio.log" 2>&1 &
        until curl -fs http://127.0.0.1:11111/minio/health/live >/dev/null 2>&1; do sleep 0.2; done
    fi
}

start_server() {
    # Never measure against a server left over from an earlier run.
    if client -q "SELECT 1" >/dev/null 2>&1; then
        log "a server already answers on port 9000; stop it first"
        return 1
    fi
    mkdir -p "$WORK/ch/etc/config.d" "$WORK/ch/log"
    cp "$REPO/programs/server/config.xml" "$REPO/programs/server/users.xml" "$WORK/ch/etc/"
    sed -e "s|\${WORK}|$WORK|g" -e "s|\${S3_CACHE_SIZE}|$S3_CACHE_SIZE|g" -e "s|\${MAX_SERVER_MEMORY}|$MAX_SERVER_MEMORY|g" \
        "$SCRIPT_DIR/server/config.d/perf_baseline.xml" > "$WORK/ch/etc/config.d/perf_baseline.xml"
    rm -f "$WORK/ch/server.pid"
    cd "$WORK/ch"
    # The server writes its own pid: `$!` of a background job can be a wrapping subshell instead.
    nohup "$CH" server --config-file "$WORK/ch/etc/config.xml" --pid-file "$WORK/ch/server.pid" > "$WORK/ch/log/stdout.log" 2>&1 &
    cd - >/dev/null
    wait_ready "${1:-600}"
}

stop_server() {
    if [ -f "$WORK/ch/server.pid" ]; then
        local pid
        pid=$(cat "$WORK/ch/server.pid")
        kill -TERM "$pid" 2>/dev/null || true
        while kill -0 "$pid" 2>/dev/null; do sleep 0.1; done
        rm -f "$WORK/ch/server.pid"
    fi
    if client -q "SELECT 1" >/dev/null 2>&1; then
        log "a server still answers on port 9000 after stop"
        return 1
    fi
}

# Tables load asynchronously after the server answers (finished jobs stay in `system.asynchronous_loader` as `OK`); DDL in a database that is still loading waits for it
# (10,000 parts of `rmt_s3.startup_t` take minutes). Measurements other than startup begin once loading is done.
wait_tables_loaded() {
    until [ "$(client -q "SELECT count() FROM system.asynchronous_loader WHERE status = 'PENDING'")" = 0 ]; do
        sleep 1
    done
}
phase_start() { start_minio; start_server; wait_tables_loaded; log "server and MinIO are up, tables loaded"; }
phase_stop() { stop_server; pkill -f "$WORK/bin/minio" || true; }
# Kill every clickhouse server and MinIO on the machine, e.g. left over from an interrupted run.
phase_cleanup() {
    pkill -f "[c]lickhouse server" || true
    pkill -f "bin/[m]inio server" || true
    while pgrep -f "[c]lickhouse server" >/dev/null || pgrep -f "bin/[m]inio server" >/dev/null; do sleep 0.2; done
    rm -f "$WORK/ch/server.pid"
}

create_hits() {
    local db=$1 name=$2 extra=${3:-}
    client -q "CREATE TABLE IF NOT EXISTS $db.$name $(grep -v '^--' "$SCRIPT_DIR/sql/hits_columns.sql") $(engine_for "$db") $(join_settings "$(settings_for "$db")" "$extra")"
}

phase_load() {
    local db t start end
    echo -e "config\ttable\trows\tseconds\trows_per_second\tbytes_on_disk\tbytes_uncompressed" > "$OUT/load.tsv"
    for db in "${CONFIGS[@]}"; do
        client -q "CREATE DATABASE IF NOT EXISTS $db"
        create_hits "$db" hits
        if [ "$(client -q "SELECT count() FROM $db.hits")" = 0 ]; then
            start=$(now)
            client -q "INSERT INTO $db.hits SELECT * FROM file('hits/hits_{0..$((HITS_PARTS - 1))}.parquet', Parquet)"
            end=$(now)
            client -q "SELECT '$db', 'hits', sum(rows), $end - $start, sum(rows) / ($end - $start), sum(bytes_on_disk), sum(data_uncompressed_bytes) FROM system.parts WHERE database = '$db' AND table = 'hits' AND active" >> "$OUT/load.tsv"
        fi
        # TPC-H SF1, schema from tests/benchmarks/tpc-h/init.sql with the engine of this configuration.
        python3 - "$REPO/tests/benchmarks/tpc-h/init.sql" "$db" "$(engine_for "$db")" "$(settings_for "$db")" <<'PY' | client -m
import re, sys
path, db, engine, settings = sys.argv[1:]
sql = "\n".join(l for l in open(path) if not l.lstrip().startswith("--"))
for stmt in filter(None, (s.strip() for s in sql.split(";"))):
    stmt = re.sub(r"^CREATE TABLE (\w+)", rf"CREATE TABLE IF NOT EXISTS {db}.\1", stmt)
    # The schema has no ENGINE clause (it relies on `default_table_engine`): put it before PRIMARY KEY.
    stmt = re.sub(r"\bPRIMARY KEY\b", engine + " PRIMARY KEY", stmt, count=1)
    if settings:
        stmt += (", " if re.search(r"\bSETTINGS\b", stmt) else " SETTINGS ") + settings
    print(stmt + ";")
PY
        for t in nation region part supplier partsupp customer orders lineitem; do
            [ "$(client -q "SELECT count() FROM $db.$t")" != 0 ] && continue
            start=$(now)
            client -q "INSERT INTO $db.$t SELECT * FROM file('tpch/$t.tbl', CSV) SETTINGS format_csv_delimiter = '|', input_format_defaults_for_omitted_fields = 1, input_format_csv_empty_as_default = 1"
            end=$(now)
            client -q "SELECT '$db', '$t', sum(rows), $end - $start, sum(rows) / ($end - $start), sum(bytes_on_disk), sum(data_uncompressed_bytes) FROM system.parts WHERE database = '$db' AND table = '$t' AND active" >> "$OUT/load.tsv"
        done
    done
    cat "$OUT/load.tsv"
}

# Query sets: one query per line, written to $WORK/queries/{clickbench,tpch}.sql.
make_query_sets() {
    mkdir -p "$WORK/queries"
    python3 - "$REPO" "$WORK/queries" <<'PY'
import os, re, sys
import xml.etree.ElementTree as et
repo, out = sys.argv[1:]
root = et.parse(os.path.join(repo, "tests/performance/clickbench.xml")).getroot()
with open(os.path.join(out, "clickbench.sql"), "w") as f:
    for q in root.findall("query"):
        # The XML targets `hits_100m_single`, whose column `Refresh` is `IsRefresh` in the ClickBench schema.
        text = re.sub(r"\bRefresh\b", "IsRefresh", q.text.replace("{table}", "hits"))
        f.write(" ".join(text.split()) + "\n")
qdir = os.path.join(repo, "tests/benchmarks/tpc-h/queries")
with open(os.path.join(out, "tpch.sql"), "w") as f:
    for n in range(1, 23):
        text = open(os.path.join(qdir, f"query_{n:02d}.sql")).read()
        text = "\n".join(l for l in text.splitlines() if not l.strip().startswith("--"))
        f.write(" ".join(text.split()).rstrip(";") + "\n")
PY
}

# Run every query of a set: one cold run (all caches dropped) and $RUNS hot runs, per configuration.
# Times are the server-side `query_duration_ms` from `system.query_log`.
run_query_set() {
    local set=$1 extra=$2 db n q run qid status
    local runs_file="$OUT/${set}_runs.tsv"
    echo -e "config\tquery\trun\tkind\tquery_id\tstatus" > "$runs_file"
    for db in "${CONFIGS[@]}"; do
        n=0
        while IFS= read -r q; do
            n=$((n + 1))
            for ((run = 0; run <= RUNS; run++)); do
                [ "$run" = 0 ] && drop_caches
                qid="p011-${set}-${db}-q${n}-r${run}-$(date +%s%N)"
                if client --database "$db" --query_id "$qid" --format Null $extra -q "$q" 2>"$WORK/last_error.txt"; then
                    status=ok
                else
                    status="error: $(head -c 200 "$WORK/last_error.txt" | tr '\t\n' '  ')"
                    log "$set $db q$n: $status"
                fi
                echo -e "$db\t$n\t$run\t$([ "$run" = 0 ] && echo cold || echo hot)\t$qid\t$status" >> "$runs_file"
                [ "$status" = ok ] || break
            done
        done < "$WORK/queries/$set.sql"
    done
    client -q "SYSTEM FLUSH LOGS"
    client -q "SELECT query_id, query_duration_ms, read_rows, read_bytes,
                      ProfileEvents['S3GetObject'] AS s3_get, ProfileEvents['ReadBufferFromS3Bytes'] AS s3_bytes,
                      ProfileEvents['CachedReadBufferReadFromCacheBytes'] AS cache_bytes, memory_usage
               FROM system.query_log
               WHERE type = 'QueryFinish' AND query_id LIKE 'p011-${set}-%'
               FORMAT TSVWithNames" > "$OUT/${set}_query_log.tsv"
}

phase_queries() {
    make_query_sets
    run_query_set clickbench ""
    run_query_set tpch "--join_use_nulls 1"
}

phase_perfpy() {
    local db
    for db in "${CONFIGS[@]}"; do
        python3 - "$REPO/tests/performance/clickbench.xml" "$WORK/clickbench_$db.xml" "$db" <<'PY'
import re, sys
src, dst, db = sys.argv[1:]
text = open(src).read().replace("<value>hits_100m_single</value>", f"<value>{db}.hits</value>")
text = re.sub(r"\bRefresh\b", "IsRefresh", text)
open(dst, "w").write(text)
PY
        python3 "$REPO/tests/performance/scripts/perf.py" --host localhost --port 9000 --binary "$CH" \
            --use-existing-tables --runs "$RUNS" --max-query-seconds 60 "$WORK/clickbench_$db.xml" \
            > "$OUT/perfpy_clickbench_$db.tsv" 2> "$OUT/perfpy_clickbench_$db.err"
    done
}

# Insert workloads: name, rows per INSERT, concurrency, number of INSERTs, extra client settings.
INSERT_WORKLOADS=(
    "sync_1000rows 1000 4 1000"
    "sync_10rows 10 4 1000"
    "async_10rows 10 16 10000 --async_insert=1 --wait_for_async_insert=1"
    # `async_insert` is enabled by default, so the `sync_*` workloads above are batched by the server too and their
    # latency includes the wait of the async insert queue. These two write one part per INSERT (`P0.12`).
    "strictsync_1000rows 1000 4 1000 --async_insert=0"
    "strictsync_10rows 10 4 1000 --async_insert=0"
)

# INSERT_ONLY="name name ..." restricts the insert phase to those workloads.
insert_selected() { [ -z "${INSERT_ONLY:-}" ] || [[ " $INSERT_ONLY " == *" $1 "* ]]; }

phase_insert() {
    local db w name rows conc count extra rep prefix start end
    mkdir -p "$WORK/insert"
    # Where an INSERT spends its time: per-query Keeper and S3 counters (for batched inserts they belong to the
    # flush, not to the INSERT, so those columns are near zero there).
    echo -e "config\tworkload\trep\tqueries\tasync_inserts\tkeeper_requests_mean\tkeeper_multi_mean\tkeeper_wait_p50_ms\tkeeper_wait_p99_ms\ts3_write_requests_mean\ts3_write_p50_ms\ts3_write_p99_ms" > "$OUT/insert_events.tsv"
    echo -e "config\tworkload\trep\tinserts\trows\tseconds\tinserts_per_second\trows_per_second\tp50_ms\tp95_ms\tp99_ms\tparts_after\tfailed" > "$OUT/insert.tsv"
    for w in "${INSERT_WORKLOADS[@]}"; do
        read -r name rows conc count extra <<< "$w"
        insert_selected "$name" || continue
        count=$((count / INSERT_DIVISOR))
        # Distinct random rows per INSERT, so that no block is deduplicated.
        python3 - "$rows" "$count" > "$WORK/insert/$name.sql" <<'PY'
import random, sys
rows, count = map(int, sys.argv[1:])
rnd = random.Random(11)
for i in range(count):
    values = ",".join(
        f"({1700000000 + rnd.randrange(86400 * 30)},{rnd.randrange(1 << 62)},'{rnd.randrange(1 << 40):x}',{rnd.random():.6f})"
        for _ in range(rows))
    print(f"INSERT INTO ins (ts, k, s, x) VALUES {values}")
PY
    done
    for db in "${CONFIGS[@]}"; do
        client -q "CREATE TABLE IF NOT EXISTS $db.ins (ts DateTime, k UInt64, s String, x Float64) $(engine_for "$db") ORDER BY (k, ts) $(join_settings "$(settings_for "$db")" "parts_to_throw_insert = 100000" "parts_to_delay_insert = 100000")"
        for w in "${INSERT_WORKLOADS[@]}"; do
            read -r name rows conc count extra <<< "$w"
            insert_selected "$name" || continue
            count=$((count / INSERT_DIVISOR))
            for ((rep = 1; rep <= REPS; rep++)); do
                client -q "TRUNCATE TABLE $db.ins SYNC"
                prefix="p011-insert-$db-$name-$rep-$(date +%s%N)-"
                start=$(now)
                "$CH" benchmark --database "$db" -c "$conc" -i "$count" --delay 0 --query_id_prefix "$prefix" $extra \
                    < "$WORK/insert/$name.sql" > "$WORK/insert/$db-$name-$rep.out" 2>&1
                end=$(now)
                client -q "SYSTEM FLUSH LOGS"
                client -q "SELECT '$db', '$name', $rep, countIf(type = 'QueryFinish'), sumIf(written_rows, type = 'QueryFinish'),
                                  $end - $start, countIf(type = 'QueryFinish') / ($end - $start), sumIf(written_rows, type = 'QueryFinish') / ($end - $start),
                                  quantileExactIf(0.5)(query_duration_ms, type = 'QueryFinish'), quantileExactIf(0.95)(query_duration_ms, type = 'QueryFinish'),
                                  quantileExactIf(0.99)(query_duration_ms, type = 'QueryFinish'),
                                  (SELECT count() FROM system.parts WHERE database = '$db' AND table = 'ins' AND active),
                                  countIf(type != 'QueryFinish')
                           FROM system.query_log WHERE query_id LIKE '$prefix%' AND type != 'QueryStart'" >> "$OUT/insert.tsv"
                tail -1 "$OUT/insert.tsv" >&2
                client -q "SELECT '$db', '$name', $rep, count(), sum(ProfileEvents['AsyncInsertQuery']),
                                  avg(ProfileEvents['ZooKeeperTransactions']), avg(ProfileEvents['ZooKeeperMulti']),
                                  quantileExact(0.5)(ProfileEvents['ZooKeeperWaitMicroseconds']) / 1000,
                                  quantileExact(0.99)(ProfileEvents['ZooKeeperWaitMicroseconds']) / 1000,
                                  avg(ProfileEvents['S3WriteRequestsCount']),
                                  quantileExact(0.5)(ProfileEvents['S3WriteMicroseconds']) / 1000,
                                  quantileExact(0.99)(ProfileEvents['S3WriteMicroseconds']) / 1000
                           FROM system.query_log WHERE query_id LIKE '$prefix%' AND type = 'QueryFinish'" >> "$OUT/insert_events.tsv"
            done
        done
    done
}

MERGE_PARTS="${MERGE_PARTS:-10}"

phase_merge() {
    local db rep j start end
    echo -e "config\trep\tparts_before\trows\toptimize_seconds\tmerge_duration_ms\tmerge_rows\tmerge_read_bytes\tresult_bytes_on_disk\trows_per_second\tuncompressed_mib_per_second" > "$OUT/merge.tsv"
    for db in "${CONFIGS[@]}"; do
        for ((rep = 1; rep <= REPS; rep++)); do
            client -q "DROP TABLE IF EXISTS $db.merge_t SYNC"
            # No background merge may combine the inserted parts before the measured `OPTIMIZE FINAL`,
            # which is not bound by this limit and merges all of them at once.
            create_hits "$db" merge_t "max_bytes_to_merge_at_max_space_in_pool = 1"
            for ((j = 0; j < MERGE_PARTS; j++)); do
                client -q "INSERT INTO $db.merge_t SELECT * FROM $db.hits WHERE WatchID % 20 = $j SETTINGS max_insert_block_size = 100000000, min_insert_block_size_rows = 100000000, min_insert_block_size_bytes = 0, max_threads = 1"
            done
            drop_caches
            start=$(now)
            client -q "OPTIMIZE TABLE $db.merge_t FINAL"
            end=$(now)
            client -q "SYSTEM FLUSH LOGS"
            client -q "SELECT '$db', $rep, length(merged_from), rows, $end - $start, duration_ms, rows, read_bytes, size_in_bytes,
                              rows / (duration_ms / 1000), read_bytes / 1048576 / (duration_ms / 1000)
                       FROM system.part_log
                       WHERE event_type = 'MergeParts' AND database = '$db' AND table = 'merge_t' AND event_time >= toDateTime($start) - 1
                       ORDER BY event_time DESC LIMIT 1" >> "$OUT/merge.tsv"
            tail -1 "$OUT/merge.tsv" >&2
        done
        client -q "DROP TABLE IF EXISTS $db.merge_t SYNC"
    done
}

phase_startup() {
    local db rep mode t0 t_ready t_loaded
    for db in "${CONFIGS[@]}"; do
        client -q "CREATE TABLE IF NOT EXISTS $db.startup_t (p UInt32, x UInt64) $(engine_for "$db") PARTITION BY p ORDER BY x $(join_settings "$(settings_for "$db")")"
        # One part per partition, so no merge changes the part count. Batches of 500 partitions keep each
        # INSERT short on `ReplicatedMergeTree`; partitions already present are skipped.
        local first
        for ((first = 0; first < STARTUP_PARTS; first += 500)); do
            client --receive_timeout 3600 -q "INSERT INTO $db.startup_t SELECT number, number FROM numbers($first, least(500, $STARTUP_PARTS - $first))
                       WHERE number NOT IN (SELECT p FROM $db.startup_t)
                       SETTINGS max_partitions_per_insert_block = 0, throw_on_max_partitions_per_insert_block = 0, max_insert_threads = 1"
        done
    done
    client -q "SELECT database, count() FROM system.parts WHERE table = 'startup_t' AND active GROUP BY database" >&2
    echo -e "mode\trep\tready_seconds\tstartup_tables_loaded_seconds\tconfig\tparts\ttable_load_seconds" > "$OUT/startup.tsv"
    # The part loading time is logged at debug level: raise the log level for the restarts of this phase only.
    echo "<clickhouse><logger><level>debug</level></logger></clickhouse>" > "$WORK/ch/etc/config.d/zz_startup_debug.xml"
    for mode in cold warm; do
        for ((rep = 1; rep <= STARTUP_REPS; rep++)); do
            # cold: the filesystem cache of the s3 disk is empty, so part metadata is read from MinIO.
            [ "$mode" = cold ] && client -q "SYSTEM DROP FILESYSTEM CACHE"
            stop_server
            sync
            { echo 3 > /proc/sys/vm/drop_caches; } 2>/dev/null || true
            : > "$WORK/ch/log/clickhouse-server.log"
            t0=$(now)
            start_server
            t_ready=$(awk -v a="$(now)" -v b="$t0" "BEGIN { printf \"%.3f\", a - b }")
            for db in "${CONFIGS[@]}"; do
                client --receive_timeout 7200 -q "SELECT count() FROM $db.startup_t" >/dev/null
            done
            t_loaded=$(awk -v a="$(now)" -v b="$t0" "BEGIN { printf \"%.3f\", a - b }")
            wait_tables_loaded
            # Per-table part loading time from the server log (`MergeTreeData::loadDataParts`, debug level).
            for db in "${CONFIGS[@]}"; do
                local secs
                secs=$(grep -E "$db\.startup_t.*Loaded data parts \([0-9]+ items\) took" "$WORK/ch/log/clickhouse-server.log" | tail -1 \
                    | sed -nE 's/.*Loaded data parts \(([0-9]+) items\) took ([0-9.]+) seconds.*/\1\t\2/p' || true)
                echo -e "$mode\t$rep\t$t_ready\t$t_loaded\t$db\t${secs:-NA\tNA}" >> "$OUT/startup.tsv"
            done
            tail -2 "$OUT/startup.tsv" >&2
        done
    done
    rm -f "$WORK/ch/etc/config.d/zz_startup_debug.xml"
}

[ $# -gt 0 ] || { sed -n '2,30p' "$0"; exit 1; }
for phase in "$@"; do
    log "phase $phase"
    "phase_$phase"
done
