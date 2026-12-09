#!/usr/bin/env bash
# P1R.15 throughput benchmark: the `rados` disk against an `s3` disk on the RADOS Gateway of the same Ceph cluster.
#
# One clickhouse-server (a glibc build with ENABLE_RADOS), no Keeper, two configurations of plain `MergeTree`:
#   rados   - storage policy `rados`: the `rados` disk (librados, design section 4), 4 MiB stripes;
#   rgw_s3  - storage policy `rgw_s3`: an `s3` disk whose endpoint is the RADOS Gateway (which stripes at 4 MiB too).
# Both write to the same single-OSD cluster, so the difference is the access path (librados in process against
# HTTP + RGW), not the hardware. Neither disk has a filesystem cache: every read of part data goes to Ceph.
#
# Usage: run_rados_bench.sh <phase> [<phase> ...]   (as root: it starts Ceph daemons and drops the OS page cache)
#   ceph      start a fresh single-host Ceph cluster (ci/jobs/scripts/functional_tests/setup_ceph.sh) with its OSD
#             on $CEPH_DEVICE (formatted and mounted at $CEPH_ROOT); equal placement group counts for the pools of
#             both paths; ceph_stop stops it
#   env       record hardware, OS, binary, commit and Ceph into $OUT/env.txt
#   data      download the hits partitions and convert them to one Native file with $CH_PARQUET (the glibc build
#             of this benchmark has no Parquet)
#   start     start clickhouse-server; stop: stop it
#   smoke     write, read and drop a small table on every disk (checks the setup before a long run)
#   load      bulk load of hits (10 M rows) into both configurations, $REPS times; the last copy stays as `hits`
#             and is merged into one part, so that both configurations query the same part layout
#   queries   ClickBench (43 queries) and two full scans: per query one cold run (ClickHouse caches, the OS page
#             cache and the BlueStore cache of the OSD dropped) and $RUNS warm runs
#   insert    small INSERTs with clickhouse-benchmark (as P0.11): sync 1000 rows, sync 10 rows, async 10 rows
#   merge     OPTIMIZE FINAL of $MERGE_PARTS parts (5 M hits rows), caches dropped before, $REPS times
#   removal   DROP TABLE ... SYNC of a one-part copy of hits, of a table with 1000 small parts and of a one-part
#             table of 30 hits columns (87 objects, fewer than 100), $REPS times; objects and RADOS objects (stripes)
#             counted before the drop
#   slow_osd  delay every packet to an OSD by $OSD_DELAY_MS on the loopback (a slow pool); fast_osd removes it
#
# Environment (defaults in brackets):
#   CH            clickhouse binary under test [$WORK/bin/clickhouse]
#   CH_PARQUET    clickhouse binary that reads Parquet, for `data` [/work/perf/bin/clickhouse]
#   REPO          repository root [three levels above this script's directory]
#   WORK          working directory for data and the server [/work/p1r15/bench]
#   OUT           results directory [$WORK/results]
#   CEPH_DEVICE   block device for the OSD's file system; empty keeps /var/lib/ceph where it is [/dev/nvme0n2]
#   CEPH_ROOT     mount point of $CEPH_DEVICE [/ceph]
#   CEPH_OSD_SIZE size of the BlueStore block file [300G]
#   PG_NUM        placement groups of the `rados` data pool and of the RGW data pool [32]
#   HITS_PARTS    hits_N.parquet partitions, about 1 M rows each [10]
#   RUNS          warm runs per query [3]
#   REPS          repetitions of load, insert, merge and removal [3]
#   MERGE_PARTS   parts merged by the merge measurement [10]
#   MAX_SERVER_MEMORY max_server_memory_usage in bytes [20000000000]; the 5 GB of P0.11 is too little for the
#                 parallel Native load of 10 M rows next to background merges
#   OSD_DELAY_MS  delay of slow_osd in milliseconds [50]
#   DROP_OSD_DELAY_MS if set, the `removal` phase applies slow_osd with this delay around each measured DROP only, so
#                 that the tables are written at full speed and only their removal sees a slow pool []
#   INSERT_DIVISOR divide the INSERT counts of the insert workloads (for dry runs) [1]
#   CONFIGS       configurations to measure ["rados rgw_s3"]
#   REMOVAL_CONFIGS configurations of the `removal` phase ["rados rgw_s3 rados_par"]; `rados_par` is the `rados` disk
#                 with one blob per removal task (server config), and copies hits from `rados`
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO="${REPO:-$(cd "$SCRIPT_DIR/../../.." && pwd)}"
WORK="${WORK:-/work/p1r15/bench}"
OUT="${OUT:-$WORK/results}"
CH="${CH:-$WORK/bin/clickhouse}"
CH_PARQUET="${CH_PARQUET:-/work/perf/bin/clickhouse}"
CEPH_DEVICE="${CEPH_DEVICE-/dev/nvme0n2}"
CEPH_ROOT="${CEPH_ROOT:-/ceph}"
CEPH_OSD_SIZE="${CEPH_OSD_SIZE:-300G}"
PG_NUM="${PG_NUM:-32}"
HITS_PARTS="${HITS_PARTS:-10}"
RUNS="${RUNS:-3}"
REPS="${REPS:-3}"
MERGE_PARTS="${MERGE_PARTS:-10}"
MAX_SERVER_MEMORY="${MAX_SERVER_MEMORY:-20000000000}"
INSERT_DIVISOR="${INSERT_DIVISOR:-1}"
OSD_DELAY_MS="${OSD_DELAY_MS:-50}"
DROP_OSD_DELAY_MS="${DROP_OSD_DELAY_MS:-}"
read -r -a CONFIGS <<< "${CONFIGS:-rados rgw_s3}"
read -r -a REMOVAL_CONFIGS <<< "${REMOVAL_CONFIGS:-rados rgw_s3 rados_par}"
HITS_COLUMNS="$REPO/design/perf-baseline/scripts/sql/hits_columns.sql"
SETUP_CEPH="$REPO/ci/jobs/scripts/functional_tests/setup_ceph.sh"

mkdir -p "$WORK" "$OUT"

client() { "$CH" client --max_memory_usage 0 "$@"; }
log() { echo "$(date -u +%FT%TZ) $*" >&2; }
now() { date +%s.%N; }

# The column list of hits and the primary key, for `CREATE TABLE`.
hits_schema() { grep -v '^--' "$HITS_COLUMNS"; }
create_table() {
    local db=$1 name=$2 extra=${3:-}
    client -q "CREATE TABLE IF NOT EXISTS $db.$name $(hits_schema) ENGINE = MergeTree SETTINGS storage_policy = '$db'${extra:+, $extra}"
}

drop_caches() {
    client -q "SYSTEM DROP MARK CACHE" -q "SYSTEM DROP UNCOMPRESSED CACHE" -q "SYSTEM DROP PRIMARY INDEX CACHE" \
        -q "SYSTEM DROP QUERY CONDITION CACHE" -q "SYSTEM DROP QUERY CACHE" -q "SYSTEM DROP PAGE CACHE" >/dev/null
    # The OSD reads with buffered BlueStore reads (`bluestore_default_buffered_read`): drop its onode and data cache,
    # or a "cold" read is served from OSD memory.
    ceph tell 'osd.*' cache drop >/dev/null
    sync
    echo 3 > /proc/sys/vm/drop_caches
}

phase_ceph() {
    "$SETUP_CEPH" --stop
    pkill -x ceph-mon || true; pkill -x ceph-mgr || true; pkill -x ceph-osd || true; pkill -x radosgw || true
    while pgrep -x 'ceph-mon|ceph-mgr|ceph-osd|radosgw' >/dev/null; do sleep 0.2; done
    # A fresh cluster every time: no objects of an earlier run, a new fsid.
    if [ -n "$CEPH_DEVICE" ]; then
        if ! mountpoint -q "$CEPH_ROOT"; then
            blkid "$CEPH_DEVICE" >/dev/null || mkfs.ext4 -q "$CEPH_DEVICE"
            mkdir -p "$CEPH_ROOT"
            mount "$CEPH_DEVICE" "$CEPH_ROOT"
        fi
        mountpoint -q /var/lib/ceph && umount /var/lib/ceph
        rm -rf "$CEPH_ROOT/lib"
        mkdir -p "$CEPH_ROOT/lib" /var/lib/ceph
        mount --bind "$CEPH_ROOT/lib" /var/lib/ceph
    else
        rm -rf /var/lib/ceph/mon /var/lib/ceph/mgr /var/lib/ceph/osd /var/lib/ceph/radosgw
    fi
    rm -f /etc/ceph/ceph.conf /etc/ceph/ceph.client.*.keyring /etc/ceph/rgw.env /etc/ceph/ready
    # start_ceph.sh expects a fresh container: outside one, its bootstrap files of an earlier start are still there.
    rm -f /tmp/monmap /tmp/ceph.mon.keyring
    # The test cluster of P1R.2 with the machine's memory: no small-cache settings, a large OSD file on the NVMe.
    CEPH_MEMORY_LIMITED=0 CEPH_OSD_SIZE="$CEPH_OSD_SIZE" "$SETUP_CEPH" "$OUT/ceph.log"
    # Same placement group count for the pool of the `rados` disk and the pool where RGW keeps object data, created
    # before the first S3 write would create it with the default of 8.
    ceph osd pool set clickhouse-data pg_num "$PG_NUM"
    ceph osd pool set clickhouse-data pgp_num "$PG_NUM"
    ceph osd pool create default.rgw.buckets.data "$PG_NUM" "$PG_NUM" replicated
    ceph osd pool set default.rgw.buckets.data size 1 --yes-i-really-mean-it
    ceph osd pool application enable default.rgw.buckets.data rgw
    until ceph pg stat | grep -qE "^[0-9]+ pgs: [0-9]+ active\+clean;"; do sleep 1; done
    { ceph versions; ceph -s; ceph osd pool ls detail; ceph config show-with-defaults osd.0 | grep -E 'osd_memory_target|bluestore_cache|bluestore_default_buffered_read|osd_op_num_shards_ssd|osd_op_num_threads_per_shard_ssd' || true; } > "$OUT/ceph.txt" 2>&1
    cat "$OUT/ceph.txt"
}

phase_ceph_stop() { "$SETUP_CEPH" --stop; }

phase_env() {
    {
        echo "date_utc: $(date -u +%FT%TZ)"
        echo "commit: $(git -C "$REPO" rev-parse HEAD 2>/dev/null || echo n/a)"
        echo "tree: $(git -C "$REPO" rev-parse 'HEAD^{tree}' 2>/dev/null || echo n/a)"
        echo "binary_sha256: $(sha256sum "$CH" | cut -d' ' -f1)"
        echo "binary_version: $("$CH" local --tmp -q 'SELECT version()')"
        echo "build_options:"; "$CH" local --tmp -q "SELECT name, value FROM system.build_options WHERE name IN ('BUILD_TYPE', 'CXX_COMPILER', 'GIT_HASH', 'SYSTEM', 'USE_RADOS')" | sed 's/^/  /'
        echo "ldd_libc: $(ldd "$CH" 2>&1 | grep -m1 libc.so || echo static)"
        echo "librados: $(ls -l /usr/lib/x86_64-linux-gnu/librados.so.2 2>&1)"
        echo "ceph: $(ceph --version)"
        echo "uname: $(uname -a)"
        echo "nproc: $(nproc)"
        echo "meminfo:"; grep -E 'MemTotal|MemAvailable|SwapTotal' /proc/meminfo | sed 's/^/  /'
        echo "lscpu:"; lscpu | grep -E 'Model name|^CPU\(s\)|Thread|Core|Socket|MHz|L2|L3|Hypervisor' | sed 's/^/  /'
        echo "disks:"; df -hT "$WORK" /var/lib/ceph | sed 's/^/  /'
        echo "block devices:"; lsblk -d -o NAME,ROTA,SIZE,MODEL | sed 's/^/  /'
        echo "parameters: HITS_PARTS=$HITS_PARTS RUNS=$RUNS REPS=$REPS MERGE_PARTS=$MERGE_PARTS PG_NUM=$PG_NUM CEPH_OSD_SIZE=$CEPH_OSD_SIZE MAX_SERVER_MEMORY=$MAX_SERVER_MEMORY CONFIGS=${CONFIGS[*]}"
    } > "$OUT/env.txt" 2>&1
    cat "$OUT/env.txt"
}

phase_data() {
    mkdir -p "$WORK/data/hits"
    local i
    for ((i = 0; i < HITS_PARTS; i++)); do
        [ -s "$WORK/data/hits/hits_$i.parquet" ] && continue
        curl -fsSL -o "$WORK/data/hits/hits_$i.parquet.tmp" "https://datasets.clickhouse.com/hits_compatible/athena_partitioned/hits_$i.parquet"
        mv "$WORK/data/hits/hits_$i.parquet.tmp" "$WORK/data/hits/hits_$i.parquet"
    done
    if [ ! -s "$WORK/data/hits.native" ]; then
        # Converted to the column types of the table, so that the measured INSERT does no Parquet decoding.
        (cd "$WORK/data" && "$CH_PARQUET" local --tmp \
            -q "CREATE TABLE h $(hits_schema | grep -v 'PRIMARY KEY' | sed -z 's/,\s*)\s*$/\n)/') ENGINE = File(Native, 'hits.native.tmp')" \
            -q "INSERT INTO h SELECT * FROM file('hits/hits_{0..$((HITS_PARTS - 1))}.parquet', Parquet)")
        mv "$WORK/data/hits.native.tmp" "$WORK/data/hits.native"
    fi
    ls -l "$WORK/data/hits.native"
}

wait_ready() {
    local deadline=$(( $(date +%s) + 600 ))
    until client -q "SELECT 1" >/dev/null 2>&1; do
        [ "$(date +%s)" -gt "$deadline" ] && { log "server did not start"; tail -50 "$WORK/ch/log/clickhouse-server.err.log" >&2; return 1; }
        sleep 0.1
    done
}

phase_start() {
    if client -q "SELECT 1" >/dev/null 2>&1; then
        log "a server already answers on port 9000; stop it first"
        return 1
    fi
    # The keys of the gateway user and its URL, written by start_ceph.sh.
    # shellcheck disable=SC1091
    . /etc/ceph/rgw.env
    # Objects of every run go to a new namespace and a new S3 prefix.
    RUN_ID="${RUN_ID:-run$(date +%s)}"
    rm -rf "$WORK/ch"
    mkdir -p "$WORK/ch/etc/config.d" "$WORK/ch/log"
    cp "$REPO/programs/server/config.xml" "$REPO/programs/server/users.xml" "$WORK/ch/etc/"
    sed -e "s|\${WORK}|$WORK|g" -e "s|\${MAX_SERVER_MEMORY}|$MAX_SERVER_MEMORY|g" -e "s|\${RUN_ID}|$RUN_ID|g" \
        -e "s|\${RGW_URL}|$CEPH_RGW_URL|g" -e "s|\${RGW_BUCKET}|$CEPH_RGW_BUCKET|g" \
        -e "s|\${RGW_ACCESS_KEY}|$CEPH_RGW_ACCESS_KEY|g" -e "s|\${RGW_SECRET_KEY}|$CEPH_RGW_SECRET_KEY|g" \
        "$SCRIPT_DIR/server/config.d/rados_bench.xml" > "$WORK/ch/etc/config.d/rados_bench.xml"
    cd "$WORK/ch"
    nohup "$CH" server --config-file "$WORK/ch/etc/config.xml" --pid-file "$WORK/ch/server.pid" > "$WORK/ch/log/stdout.log" 2>&1 &
    cd - >/dev/null
    wait_ready
    local db
    for db in "${CONFIGS[@]}" "${REMOVAL_CONFIGS[@]}"; do
        client -q "CREATE DATABASE IF NOT EXISTS $db"
    done
    log "server up, run id $RUN_ID"
}

phase_stop() {
    if [ -f "$WORK/ch/server.pid" ]; then
        local pid
        pid=$(cat "$WORK/ch/server.pid")
        kill -TERM "$pid" 2>/dev/null || true
        while kill -0 "$pid" 2>/dev/null; do sleep 0.1; done
        rm -f "$WORK/ch/server.pid"
    fi
}

phase_smoke() {
    local db
    for db in "${CONFIGS[@]}" "${REMOVAL_CONFIGS[@]}"; do
        client -q "DROP TABLE IF EXISTS $db.smoke SYNC"
        client -q "CREATE TABLE $db.smoke (x UInt64, s String) ENGINE = MergeTree ORDER BY x SETTINGS storage_policy = '$db'"
        client -q "INSERT INTO $db.smoke SELECT number, toString(number) FROM numbers(1000000)"
        client -q "SELECT '$db', count(), sum(x), (SELECT count() FROM system.remote_data_paths WHERE disk_name = '$db') FROM $db.smoke"
        client -q "DROP TABLE $db.smoke SYNC"
    done
    client -q "SELECT name, value FROM system.build_options WHERE name IN ('GIT_HASH', 'BUILD_TYPE')"
    client -q "SELECT event, value FROM system.events WHERE event LIKE 'Rados%Requests' OR event IN ('S3PutObject', 'S3DeleteObjects', 'S3GetObject')"
}

wait_no_merges() {
    until [ "$(client -q "SELECT count() FROM system.merges")" = 0 ]; do sleep 0.5; done
}

# Profile events of the storage path, as one TSV fragment for the query id.
STORAGE_EVENTS="ProfileEvents['RadosWriteRequests'], ProfileEvents['RadosReadRequests'], ProfileEvents['RadosRemoveRequests'],
    ProfileEvents['RadosMetadataRequests'], ProfileEvents['RadosWriteBytes'], ProfileEvents['RadosReadBytes'],
    ProfileEvents['RadosRequestMicroseconds'], ProfileEvents['RadosRequestErrors'],
    ProfileEvents['S3PutObject'] + ProfileEvents['S3UploadPart'] + ProfileEvents['S3CreateMultipartUpload'] + ProfileEvents['S3CompleteMultipartUpload'],
    ProfileEvents['S3GetObject'], ProfileEvents['S3DeleteObjects'], ProfileEvents['S3HeadObject'],
    ProfileEvents['WriteBufferFromS3Bytes'], ProfileEvents['ReadBufferFromS3Bytes'], ProfileEvents['S3WriteRequestsErrors'] + ProfileEvents['S3ReadRequestsErrors']"
STORAGE_HEADER="rados_write_req\trados_read_req\trados_remove_req\trados_meta_req\trados_write_bytes\trados_read_bytes\trados_req_us\trados_errors\ts3_write_req\ts3_get\ts3_delete_objects\ts3_head\ts3_write_bytes\ts3_read_bytes\ts3_errors"

phase_load() {
    local db rep qid start end
    echo -e "config\trep\trows\tseconds\trows_per_second\tbytes_on_disk\tcompressed_mib_per_second\tparts_after\t$STORAGE_HEADER" > "$OUT/load.tsv"
    for db in "${CONFIGS[@]}"; do
        for ((rep = 1; rep <= REPS; rep++)); do
            client -q "DROP TABLE IF EXISTS $db.hits SYNC"
            create_table "$db" hits
            qid="p1r15-load-$db-$rep-$(date +%s%N)"
            start=$(now)
            client --query_id "$qid" -q "INSERT INTO $db.hits SELECT * FROM file('hits.native', Native)"
            end=$(now)
            client -q "SYSTEM FLUSH LOGS"
            client -q "SELECT '$db', $rep, (SELECT sum(rows) FROM system.parts WHERE database = '$db' AND table = 'hits' AND active) AS r,
                              $end - $start, r / ($end - $start),
                              (SELECT sum(bytes_on_disk) FROM system.parts WHERE database = '$db' AND table = 'hits' AND active) AS b,
                              b / 1048576 / ($end - $start),
                              (SELECT count() FROM system.parts WHERE database = '$db' AND table = 'hits' AND active), $STORAGE_EVENTS
                       FROM system.query_log WHERE query_id = '$qid' AND type = 'QueryFinish'" >> "$OUT/load.tsv"
            tail -1 "$OUT/load.tsv" >&2
        done
        # The kept copy: one part, the same layout in both configurations.
        wait_no_merges
        client --receive_timeout 3600 -q "OPTIMIZE TABLE $db.hits FINAL"
        client -q "SELECT '$db', count(), sum(rows), sum(bytes_on_disk) FROM system.parts WHERE database = '$db' AND table = 'hits' AND active" >&2
    done
}

# Query sets: one query per line in $WORK/queries/<set>.sql.
make_query_sets() {
    mkdir -p "$WORK/queries"
    python3 - "$REPO" "$WORK/queries" <<'PY'
import os, re, sys
import xml.etree.ElementTree as et
repo, out = sys.argv[1:]
root = et.parse(os.path.join(repo, "tests/performance/clickbench.xml")).getroot()
with open(os.path.join(out, "clickbench.sql"), "w") as f:
    for q in root.findall("query"):
        text = re.sub(r"\bRefresh\b", "IsRefresh", q.text.replace("{table}", "hits"))
        f.write(" ".join(text.split()) + "\n")
# Storage read throughput: every column, and the largest String column alone.
with open(os.path.join(out, "scan.sql"), "w") as f:
    f.write("SELECT * FROM hits FORMAT Null\n")
    f.write("SELECT URL FROM hits FORMAT Null\n")
PY
}

run_query_set() {
    local set=$1 db n q run qid status
    local runs_file="$OUT/${set}_runs.tsv"
    echo -e "config\tquery\trun\tkind\tquery_id\tstatus" > "$runs_file"
    for db in "${CONFIGS[@]}"; do
        n=0
        while IFS= read -r q; do
            n=$((n + 1))
            for ((run = 0; run <= RUNS; run++)); do
                [ "$run" = 0 ] && drop_caches
                qid="p1r15-${set}-${db}-q${n}-r${run}-$(date +%s%N)"
                if client --database "$db" --query_id "$qid" --format Null -q "$q" 2>"$WORK/last_error.txt"; then
                    status=ok
                else
                    status="error: $(head -c 200 "$WORK/last_error.txt" | tr '\t\n' '  ')"
                    log "$set $db q$n: $status"
                fi
                echo -e "$db\t$n\t$run\t$([ "$run" = 0 ] && echo cold || echo warm)\t$qid\t$status" >> "$runs_file"
                [ "$status" = ok ] || break
            done
        done < "$WORK/queries/$set.sql"
    done
    client -q "SYSTEM FLUSH LOGS"
    client -q "SELECT query_id, query_duration_ms, read_rows, read_bytes, memory_usage, $STORAGE_EVENTS
               FROM system.query_log
               WHERE type = 'QueryFinish' AND query_id LIKE 'p1r15-${set}-%'
               FORMAT TSV" | sed "1i query_id\tquery_duration_ms\tread_rows\tread_bytes\tmemory_usage\t$STORAGE_HEADER" > "$OUT/${set}_query_log.tsv"
}

phase_queries() {
    make_query_sets
    run_query_set scan
    run_query_set clickbench
}

INSERT_WORKLOADS=(
    "sync_1000rows 1000 4 1000"
    "sync_10rows 10 4 1000"
    "async_10rows 10 16 10000 --async_insert=1 --wait_for_async_insert=1"
)

phase_insert() {
    local db w name rows conc count extra rep prefix start end before after
    mkdir -p "$WORK/insert"
    echo -e "config\tworkload\trep\tinserts\trows\tseconds\tinserts_per_second\trows_per_second\tp50_ms\tp95_ms\tp99_ms\tparts_after\tfailed\t$STORAGE_HEADER" > "$OUT/insert.tsv"
    for w in "${INSERT_WORKLOADS[@]}"; do
        read -r name rows conc count extra <<< "$w"
        count=$((count / INSERT_DIVISOR))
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
        client -q "CREATE TABLE IF NOT EXISTS $db.ins (ts DateTime, k UInt64, s String, x Float64) ENGINE = MergeTree ORDER BY (k, ts)
                   SETTINGS storage_policy = '$db', parts_to_throw_insert = 100000, parts_to_delay_insert = 100000"
        for w in "${INSERT_WORKLOADS[@]}"; do
            read -r name rows conc count extra <<< "$w"
            count=$((count / INSERT_DIVISOR))
            for ((rep = 1; rep <= REPS; rep++)); do
                client -q "TRUNCATE TABLE $db.ins SYNC"
                prefix="p1r15-insert-$db-$name-$rep-$(date +%s%N)-"
                # `INSERT ... VALUES` does not attribute its storage requests to the query: take the server-wide
                # counters around the workload (they include the background merges of `ins`).
                before=$(events_snapshot)
                start=$(now)
                # shellcheck disable=SC2086
                "$CH" benchmark --database "$db" -c "$conc" -i "$count" --delay 0 --query_id_prefix "$prefix" $extra \
                    < "$WORK/insert/$name.sql" > "$WORK/insert/$db-$name-$rep.out" 2>&1
                end=$(now)
                after=$(events_snapshot)
                client -q "SYSTEM FLUSH LOGS"
                client -q "SELECT '$db', '$name', $rep, countIf(type = 'QueryFinish'), sumIf(written_rows, type = 'QueryFinish'),
                                  $end - $start, countIf(type = 'QueryFinish') / ($end - $start), sumIf(written_rows, type = 'QueryFinish') / ($end - $start),
                                  quantileExactIf(0.5)(query_duration_ms, type = 'QueryFinish'), quantileExactIf(0.95)(query_duration_ms, type = 'QueryFinish'),
                                  quantileExactIf(0.99)(query_duration_ms, type = 'QueryFinish'),
                                  (SELECT count() FROM system.parts WHERE database = '$db' AND table = 'ins' AND active),
                                  countIf(type != 'QueryFinish')
                           FROM system.query_log WHERE query_id LIKE '$prefix%' AND type != 'QueryStart'" | tr -d '\n' >> "$OUT/insert.tsv"
                echo -e "\t$(events_delta "$before" "$after")" >> "$OUT/insert.tsv"
                tail -1 "$OUT/insert.tsv" >&2
            done
        done
        client -q "DROP TABLE $db.ins SYNC"
    done
}

phase_merge() {
    local db rep j start end
    echo -e "config\trep\tparts_before\trows\toptimize_seconds\tmerge_duration_ms\tmerge_read_bytes\tresult_bytes_on_disk\trows_per_second\tuncompressed_mib_per_second\tcompressed_mib_written_per_second\t$STORAGE_HEADER" > "$OUT/merge.tsv"
    for db in "${CONFIGS[@]}"; do
        for ((rep = 1; rep <= REPS; rep++)); do
            client -q "DROP TABLE IF EXISTS $db.merge_t SYNC"
            # No background merge may combine the inserted parts before the measured OPTIMIZE FINAL.
            create_table "$db" merge_t "max_bytes_to_merge_at_max_space_in_pool = 1"
            for ((j = 0; j < MERGE_PARTS; j++)); do
                client -q "INSERT INTO $db.merge_t SELECT * FROM $db.hits WHERE WatchID % 20 = $j SETTINGS max_insert_block_size = 100000000, min_insert_block_size_rows = 100000000, min_insert_block_size_bytes = 0, max_threads = 1"
            done
            drop_caches
            start=$(now)
            client --receive_timeout 3600 -q "OPTIMIZE TABLE $db.merge_t FINAL"
            end=$(now)
            client -q "SYSTEM FLUSH LOGS"
            client -q "SELECT '$db', $rep, length(merged_from), rows, $end - $start, duration_ms, read_bytes, size_in_bytes,
                              rows / (duration_ms / 1000), read_bytes / 1048576 / (duration_ms / 1000), size_in_bytes / 1048576 / (duration_ms / 1000),
                              $STORAGE_EVENTS
                       FROM system.part_log
                       WHERE event_type = 'MergeParts' AND database = '$db' AND table = 'merge_t' AND event_time >= toDateTime($start) - 1
                       ORDER BY event_time DESC LIMIT 1" >> "$OUT/merge.tsv"
            tail -1 "$OUT/merge.tsv" >&2
        done
        client -q "DROP TABLE IF EXISTS $db.merge_t SYNC"
    done
}

# The server-wide counters of STORAGE_EVENTS, tab-separated.
events_snapshot() {
    client -q "SELECT $(echo "$STORAGE_EVENTS" | sed -E "s/ProfileEvents\['([A-Za-z0-9]+)'\]/sumIf(value, event = '\1')/g") FROM system.events"
}

# Differences of two events_snapshot results, tab-separated.
events_delta() {
    paste <(echo "$1" | tr '\t' '\n') <(echo "$2" | tr '\t' '\n') | awk '{ printf "%s%d", (NR > 1 ? "\t" : ""), $2 - $1 }'
}

# Measures DROP TABLE ... SYNC of $db.$table: objects of the table on its disk (and RADOS objects: one per 4 MiB
# stripe, which is also how RGW stores them) counted before, wall time of the DROP, and the storage requests as the
# difference of the server-wide counters: the blob killer removes the blobs on its own threads, outside the query.
measure_drop() {
    local db=$1 table=$2 kind=$3 rep=$4 uuid parts objects bytes stripes qid start end before after
    uuid=$(client -q "SELECT uuid FROM system.tables WHERE database = '$db' AND name = '$table'")
    parts=$(client -q "SELECT count() FROM system.parts WHERE database = '$db' AND table = '$table'")
    read -r objects bytes stripes < <(client -q "SELECT count(), sum(size), sum(greatest(1, intDiv(size + 4194303, 4194304)))
        FROM system.remote_data_paths WHERE disk_name = '$db' AND local_path LIKE '%$uuid%'" | tr '\t' ' ')
    qid="p1r15-drop-$db-$kind-$rep-$(date +%s%N)"
    [ -n "$DROP_OSD_DELAY_MS" ] && OSD_DELAY_MS=$DROP_OSD_DELAY_MS phase_slow_osd
    before=$(events_snapshot)
    start=$(now)
    client --query_id "$qid" -q "DROP TABLE $db.$table SYNC"
    end=$(now)
    after=$(events_snapshot)
    [ -n "$DROP_OSD_DELAY_MS" ] && phase_fast_osd
    client -q "SYSTEM FLUSH LOGS"
    echo -e "$db\t$kind\t$rep\t$parts\t$objects\t$bytes\t$stripes\t$(awk -v a="$end" -v b="$start" 'BEGIN { printf "%.3f", a - b }')\t$(client -q "SELECT query_duration_ms FROM system.query_log WHERE query_id = '$qid' AND type = 'QueryFinish'")\t$(awk -v o="$objects" -v s="$stripes" -v a="$end" -v b="$start" 'BEGIN { printf "%.1f\t%.1f", o / (a - b), s / (a - b) }')\t$(events_delta "$before" "$after")" >> "$OUT/removal.tsv"
    tail -1 "$OUT/removal.tsv" >&2
}

phase_removal() {
    local db rep src_table
    echo -e "config\tkind\trep\tparts\tobjects\tbytes\trados_objects\tdrop_seconds\tquery_duration_ms\tobjects_per_second\trados_objects_per_second\t$STORAGE_HEADER" > "$OUT/removal.tsv"
    for db in "${REMOVAL_CONFIGS[@]}"; do
        src_table=$db.hits
        [ "$(client -q "EXISTS TABLE $db.hits")" = 1 ] || src_table=rados.hits
        for ((rep = 1; rep <= REPS; rep++)); do
            # A quarter of hits (2.5 M rows) written as one wide part (several hundred objects, the large ones in several stripes). Written
            # directly as one part, not merged into one: the blob killer would still be removing the merged-away
            # parts while the DROP is measured.
            client -q "DROP TABLE IF EXISTS $db.rm_hits SYNC"
            create_table "$db" rm_hits
            client --receive_timeout 3600 -q "INSERT INTO $db.rm_hits SELECT * FROM $src_table WHERE WatchID % 4 = 0 SETTINGS max_insert_block_size = 100000000, min_insert_block_size_rows = 100000000, min_insert_block_size_bytes = 0, max_threads = 1, max_insert_threads = 1"
            measure_drop "$db" rm_hits one_part_2_5m_rows "$rep"

            # 1000 small compact parts: per-part and per-object overheads.
            client -q "DROP TABLE IF EXISTS $db.rm_small SYNC"
            client -q "CREATE TABLE $db.rm_small (p UInt32, x UInt64) ENGINE = MergeTree PARTITION BY p ORDER BY x SETTINGS storage_policy = '$db'"
            client -q "INSERT INTO $db.rm_small SELECT number % 1000, number FROM numbers(100000)
                       SETTINGS max_partitions_per_insert_block = 0, throw_on_max_partitions_per_insert_block = 0, max_insert_threads = 1"
            measure_drop "$db" rm_small 1000_small_parts "$rep"

            # One wide part of 30 columns (87 objects, fewer than 100, so one blob-killer task of `rados` removes them
            # all, matching the 87-object table of P1R.12).
            client -q "DROP TABLE IF EXISTS $db.rm_narrow SYNC"
            client --receive_timeout 3600 -q "CREATE TABLE $db.rm_narrow ENGINE = MergeTree ORDER BY tuple()
                SETTINGS storage_policy = '$db', min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0
                AS SELECT $(client -q "SELECT arrayStringConcat(groupArray(name), ', ') FROM (SELECT name FROM system.columns WHERE database = '$(echo "$src_table" | cut -d. -f1)' AND table = 'hits' ORDER BY position LIMIT 30)")
                FROM $src_table WHERE WatchID % 16 = 0
                SETTINGS max_insert_block_size = 100000000, min_insert_block_size_rows = 100000000, min_insert_block_size_bytes = 0, max_threads = 1, max_insert_threads = 1"
            measure_drop "$db" rm_narrow one_part_30_columns "$rep"
        done
    done
}

# The OSD ports of the cluster, from `ceph osd dump`.
osd_ports() {
    ceph osd dump -f json | python3 -c '
import json, re, sys
ports = set()
for osd in json.load(sys.stdin)["osds"]:
    for kind in ("public_addrs", "cluster_addrs"):
        for a in osd.get(kind, {}).get("addrvec", []):
            ports.add(int(a["addr"].rsplit(":", 1)[1]))
print(" ".join(map(str, sorted(ports))))'
}

# A slow pool: every packet to an OSD port on the loopback is delayed by $OSD_DELAY_MS (netem), so that each RADOS
# request (of `rados` and of the gateway alike) takes at least that much longer, as on the erasure-coded pool of
# P1R.12. The monitor and the ClickHouse client are not delayed. fast_osd removes the delay.
phase_slow_osd() {
    local port
    phase_fast_osd
    tc qdisc add dev lo root handle 1: prio bands 4 priomap 1 2 2 2 1 2 0 0 1 1 1 1 1 1 1 1
    tc qdisc add dev lo parent 1:4 handle 40: netem delay "${OSD_DELAY_MS}ms" limit 100000
    for port in $(osd_ports); do
        tc filter add dev lo parent 1:0 protocol ip prio 1 u32 match ip dport "$port" 0xffff flowid 1:4
    done
    log "OSD ports $(osd_ports) delayed by ${OSD_DELAY_MS} ms"
}

phase_fast_osd() { tc qdisc del dev lo root 2>/dev/null || true; }

[ $# -gt 0 ] || { sed -n '2,40p' "$0"; exit 1; }
for phase in "$@"; do
    log "phase $phase"
    "phase_$phase"
done
