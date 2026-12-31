#!/usr/bin/env bash
# P1.27: Hot-path benchmarks for SharedCatalogMergeTree:
#   1. perf.py execution of tests/performance/scmt_*.xml
#   2. Insert commit latency under concurrency (1-node and 3-node, async_insert=0), also with a wide part of 101 columns (1-node)
#   3. GC throughput (removed parts, blobsets, objects)
#   4. Orphan-scan throughput (scan + recheck/delete, plus >= 100,000-object scan)
#      GC_OBJECT_STORAGE=rados puts its tables on a `rados` disk; GC_CONCURRENT=1 collects while one-part inserts continue
#   5. The time in which a node applies the catalog log entries that another node wrote (2-node)
set -euo pipefail

REPO=$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)
CH=${CH:-"$REPO/build/programs/clickhouse"}
WORK=${WORK:-"$REPO/tmp/p1_27_bench"}
OUT=${OUT:-"$REPO/design/scmt-hot-paths/results/2026-12-26-workstation"}
PYTHON=${PYTHON:-"$WORK/.venv/bin/python"}
if [[ ! -x "$PYTHON" ]]; then
    PYTHON=python3
fi
REPS=${REPS:-3}
PERF_RUNS=${PERF_RUNS:-7}
GC_THREADS=${GC_THREADS:-16}
GC_MAX_PARTS_PER_TABLE=${GC_MAX_PARTS_PER_TABLE:-10000}
GC_REMOVE_BATCH=${GC_REMOVE_BATCH:-100}
GC_INSERT_BATCH=${GC_INSERT_BATCH:-500}
GC_INSERT_CLIENTS=${GC_INSERT_CLIENTS:-1}
GC_MAX_LOAD=${GC_MAX_LOAD:-0}
GC_INTERVAL_MS=${GC_INTERVAL_MS:-0}
GC_SUSTAINED=${GC_SUSTAINED:-0}
GC_SUSTAINED_PARTS=${GC_SUSTAINED_PARTS:-22000}
GC_SIZES=${GC_SIZES-"500 1000 2000"}
GC_BLOBS_DIR=${GC_BLOBS_DIR:-$WORK/gc_blobs}
GC_PROFILE_PERIOD_NS=${GC_PROFILE_PERIOD_NS:-0}
# The object storage of `scmt_gc_disk`: `local_blob_storage`, or `rados` in the cluster of /etc/ceph (start_bench_ceph.sh). Every start of the
# servers begins with an empty Keeper, so it gets a new namespace `$GC_RADOS_PREFIX/$GC_RADOS_TENANT-<number>`: GC would be latched in an old one.
GC_OBJECT_STORAGE=${GC_OBJECT_STORAGE:-local_blob_storage}
GC_RADOS_PREFIX=${GC_RADOS_PREFIX:-scmt_bench}
GC_RADOS_TENANT=${GC_RADOS_TENANT:-run$(date +%s)}
# Collection while GC_CONCURRENT_CLIENTS clients insert one part per query for GC_CONCURRENT_SECONDS into each of GC_CONCURRENT_TABLES tables,
# with ordinary merges, then the drain of what is left. GC_CONCURRENT_PHASE names the output files.
GC_CONCURRENT=${GC_CONCURRENT:-0}
GC_CONCURRENT_SECONDS=${GC_CONCURRENT_SECONDS:-240}
GC_CONCURRENT_CLIENTS=${GC_CONCURRENT_CLIENTS:-32}
GC_CONCURRENT_TABLES=${GC_CONCURRENT_TABLES:-1}
# The clients of the insert phases.
INSERT_CONCURRENCY=${INSERT_CONCURRENCY:-"1 4 16 32"}
# The numbers of nodes, the engines, and the inserts per repetition with 16 and more clients, of the insert phase.
INSERT_NODES=${INSERT_NODES:-"1 3"}
INSERT_ENGINES=${INSERT_ENGINES:-"SharedCatalogMergeTree ReplicatedMergeTree"}
INSERT_ITERATIONS=${INSERT_ITERATIONS:-400}
# The inserts of the catch-up phase. Each writes a group of two log entries.
CATCHUP_INSERTS=${CATCHUP_INSERTS:-5000}

mkdir -p "$WORK" "$OUT"

if [[ ! -x "$CH" ]]; then
    echo "ClickHouse binary not found at $CH" >&2
    exit 1
fi

PIDS=()
CLUSTER_STARTS=0
cleanup()
{
    for pid in "${PIDS[@]:-}"; do
        kill -TERM "$pid" 2>/dev/null || true
    done
    for pid in "${PIDS[@]:-}"; do
        wait "$pid" 2>/dev/null || true
    done
    PIDS=()
}
trap cleanup EXIT

wait_for_port()
{
    local port=$1 pid=$2 deadline=$((SECONDS + 60))
    until "$CH" client --port "$port" --connect_timeout 1 -q "SELECT 1" >/dev/null 2>&1; do
        kill -0 "$pid" 2>/dev/null && (( SECONDS < deadline )) || return 1
        sleep 0.2
    done
}

load_avg_1m()
{
    cut -d' ' -f1 /proc/loadavg
}

wait_for_quiet_host()
{
    local deadline=$((SECONDS + 600))
    while pgrep -x "ninja|clang-23|clang\+\+-23|ld\.lld-23|ld\.lld" >/dev/null 2>&1; do
        if (( SECONDS >= deadline )); then
            echo "Timed out waiting for foreign build to finish" >&2
            return 1
        fi
        sleep 5
    done
}

wait_for_load_below()
{
    local limit=$1 deadline=$((SECONDS + 600))
    while "$PYTHON" -c 'import sys; sys.exit(0 if float(sys.argv[1]) >= float(sys.argv[2]) else 1)' "$(load_avg_1m)" "$limit"; do
        if (( SECONDS >= deadline )); then
            echo "Timed out waiting for load average below $limit" >&2
            return 1
        fi
        sleep 5
    done
}

record_env()
{
    {
        echo "date_utc=$(date -u +%FT%TZ)"
        echo "git_commit=${GIT_COMMIT:-$(git -C "$REPO" rev-parse HEAD)}"
        echo "hostname=$(hostname)"
        echo "uname=$(uname -a)"
        lscpu | grep -E "Model name|CPU\(s\):|Thread|Core|Socket"
        free -m
        "$CH" --version
        echo "binary_git_hash=$("$CH" local -q "SELECT value FROM system.build_options WHERE name = 'GIT_HASH'")"
        mkdir -p "$GC_BLOBS_DIR"
        echo "gc_blobs_dir=$GC_BLOBS_DIR"
        echo "gc_blobs_fstype=$(stat -f -c %T "$GC_BLOBS_DIR")"
        echo "gc_object_storage=$GC_OBJECT_STORAGE"
        echo "binary_sha256=$(sha256sum "$CH" | cut -d' ' -f1)"
        if [[ "$GC_OBJECT_STORAGE" == "rados" ]]; then
            echo "gc_rados_namespace=$GC_RADOS_PREFIX/$GC_RADOS_TENANT"
            echo "librados=$(readlink -f /usr/lib/x86_64-linux-gnu/librados.so.2)"
            ceph versions
            ceph -s
            ceph osd pool ls detail
            ceph osd metadata 0 | grep -E "bluestore_bdev_(type|rotational|size)|osd_objectstore|osd_data"
            ceph config show-with-defaults osd.0 | grep -E "^(osd_memory_target|bluestore_cache_size|bluestore_cache_autotune|osd_op_num_shards_ssd|osd_op_num_threads_per_shard_ssd) " | tr -s ' ' 
            df -hT /var/lib/ceph
        fi
    } > "$OUT/env.txt"
}

write_node_config()
{
    local idx=$1 tcp_port=$2 http_port=$3 interserver_port=$4 keeper_port=$5 dir="$WORK/node$1"
    local orphan_grace_ms=${6:-3600000}
    local orphan_scan_interval_ms=${7:-86400000}
    local gc_interval_ms=${8:-0}
    mkdir -p "$WORK/shared_insert_blobs" "$GC_BLOBS_DIR" "$WORK/orph_blobs"
    local gc_disk="<object_storage_type>local_blob_storage</object_storage_type>
                <metadata_type>local</metadata_type>
                <path>$GC_BLOBS_DIR/</path>"
    if [[ "$GC_OBJECT_STORAGE" == "rados" ]]; then
        gc_disk="<object_storage_type>rados</object_storage_type>
                <metadata_type>local</metadata_type>
                <ceph_conf>/etc/ceph/ceph.conf</ceph_conf>
                <client_name>client.clickhouse-query</client_name>
                <keyring>/etc/ceph/ceph.client.clickhouse-query.keyring</keyring>
                <gc_client_name>client.clickhouse-gc</gc_client_name>
                <gc_keyring>/etc/ceph/ceph.client.clickhouse-gc.keyring</gc_keyring>
                <data_pool>clickhouse-data</data_pool>
                <meta_pool>clickhouse-meta</meta_pool>
                <namespace_prefix>$GC_RADOS_PREFIX</namespace_prefix>
                <tenant>$GC_RADOS_TENANT-$CLUSTER_STARTS</tenant>"
    fi
    mkdir -p "$dir/etc/config.d" "$dir/data" "$dir/tmp" "$dir/log" "$dir/user_files" "$dir/format_schemas" "$dir/caches" "$dir/blobs" "$dir/custom_local_disks"
    sed "s|/var/lib/clickhouse/|$dir/data/|g" "$REPO/programs/server/config.xml" > "$dir/etc/config.xml"
    cp "$REPO/programs/server/users.xml" "$dir/etc/users.xml"
    sed -i "0,/        <\/default>/s||        <query_profiler_real_time_period_ns>${GC_PROFILE_PERIOD_NS}</query_profiler_real_time_period_ns>\n        </default>|" "$dir/etc/users.xml"

    cat > "$dir/etc/config.d/scmt_bench.xml" <<EOF
<clickhouse>
    <logger>
        <level>information</level>
        <log>$dir/log/clickhouse-server.log</log>
        <errorlog>$dir/log/clickhouse-server.err.log</errorlog>
        <console>0</console>
    </logger>
    <tcp_port>$tcp_port</tcp_port>
    <http_port>$http_port</http_port>
    <interserver_http_port>$interserver_port</interserver_http_port>
    <mysql_port remove="remove"/>
    <postgresql_port remove="remove"/>
    <tcp_with_proxy_port remove="remove"/>
    <path>$dir/data/</path>
    <tmp_path>$dir/tmp/</tmp_path>
    <user_files_path>$dir/user_files/</user_files_path>
    <format_schema_path>$dir/format_schemas/</format_schema_path>
    <custom_cached_disks_base_directory>$dir/caches/</custom_cached_disks_base_directory>
    <custom_local_disks_base_directory>$dir/custom_local_disks/</custom_local_disks_base_directory>
    <storage_configuration>
        <disks>
            <scmt_local_disk>
                <type>object_storage</type>
                <object_storage_type>local_blob_storage</object_storage_type>
                <metadata_type>local</metadata_type>
                <path>$dir/blobs/</path>
            </scmt_local_disk>
            <scmt_shared_disk>
                <type>object_storage</type>
                <object_storage_type>local_blob_storage</object_storage_type>
                <metadata_type>local</metadata_type>
                <path>$WORK/shared_insert_blobs/</path>
            </scmt_shared_disk>
            <scmt_gc_disk>
                <type>object_storage</type>
                $gc_disk
            </scmt_gc_disk>
            <scmt_orph_disk>
                <type>object_storage</type>
                <object_storage_type>local_blob_storage</object_storage_type>
                <metadata_type>local</metadata_type>
                <path>$WORK/orph_blobs/</path>
            </scmt_orph_disk>
        </disks>
    </storage_configuration>
    <filesystem_isolation>disabled</filesystem_isolation>
    <max_server_memory_usage>0</max_server_memory_usage>
    <global_profiler_real_time_period_ns>$GC_PROFILE_PERIOD_NS</global_profiler_real_time_period_ns>
    <global_profiler_cpu_time_period_ns>0</global_profiler_cpu_time_period_ns>
    <mark_cache_size>536870912</mark_cache_size>
    <merge_tree>
        <old_parts_lifetime>0</old_parts_lifetime>
    </merge_tree>
    <query_log replace="1">
        <database>system</database>
        <table>query_log</table>
        <flush_interval_milliseconds>500</flush_interval_milliseconds>
    </query_log>
    <zookeeper>
        <node>
            <host>127.0.0.1</host>
            <port>$keeper_port</port>
        </node>
    </zookeeper>
    <macros>
        <shard>1</shard>
        <replica>r$idx</replica>
    </macros>
    <shared_catalog>
        <reader_position_update_interval_ms>100</reader_position_update_interval_ms>
        <gc>
            <interval_ms>$gc_interval_ms</interval_ms>
            <drop_delay_sec>0</drop_delay_sec>
            <old_parts_lifetime_ms>0</old_parts_lifetime_ms>
            <collection_threads>$GC_THREADS</collection_threads>
            <max_parts_per_table>$GC_MAX_PARTS_PER_TABLE</max_parts_per_table>
            <remove_batch>$GC_REMOVE_BATCH</remove_batch>
            <orphan_scan_interval_ms>$orphan_scan_interval_ms</orphan_scan_interval_ms>
            <orphan_grace_ms>$orphan_grace_ms</orphan_grace_ms>
            <orphan_max_fraction>1.0</orphan_max_fraction>
            <orphan_max_count>1000000</orphan_max_count>
            <orphan_fraction_min_count>1000000</orphan_fraction_min_count>
        </gc>
    </shared_catalog>
EOF
    if [[ "$idx" == "1" ]]; then
        cat >> "$dir/etc/config.d/scmt_bench.xml" <<EOF
    <keeper_server>
        <tcp_port>$keeper_port</tcp_port>
        <server_id>1</server_id>
        <log_storage_path>$dir/coordination/log</log_storage_path>
        <snapshot_storage_path>$dir/coordination/snapshots</snapshot_storage_path>
        <coordination_settings>
            <operation_timeout_ms>10000</operation_timeout_ms>
            <session_timeout_ms>30000</session_timeout_ms>
        </coordination_settings>
        <raft_configuration>
            <server>
                <id>1</id>
                <hostname>127.0.0.1</hostname>
                <port>19234</port>
            </server>
        </raft_configuration>
    </keeper_server>
EOF
    fi
    cat >> "$dir/etc/config.d/scmt_bench.xml" <<EOF
</clickhouse>
EOF
}

start_cluster()
{
    local nodes=$1 orphan_grace=${2:-3600000} orphan_scan_interval=${3:-86400000} gc_interval_ms=${4:-0}
    cleanup
    CLUSTER_STARTS=$((CLUSTER_STARTS + 1))
    # Before the files are removed: they could belong to a server of an earlier run, which would also satisfy `wait_for_port` below.
    if "$CH" client --port 19001 --connect_timeout 1 -q "SELECT 1" >/dev/null 2>&1; then
        echo "Another server already answers on port 19001" >&2
        exit 1
    fi
    rm -rf "$WORK"/node* "$WORK/shared_insert_blobs" "$GC_BLOBS_DIR" "$WORK/orph_blobs"
    for i in $(seq 1 "$nodes"); do
        local tcp=$((19000 + i))
        local http=$((18123 + i))
        local inter=$((19009 + i))
        write_node_config "$i" "$tcp" "$http" "$inter" 19181 "$orphan_grace" "$orphan_scan_interval" "$gc_interval_ms"
        "$CH" server --config-file "$WORK/node$i/etc/config.xml" -- --listen_host=127.0.0.1 > "$WORK/node$i/log/stdout.log" 2>&1 &
        PIDS+=($!)
        wait_for_port "$tcp" "${PIDS[-1]}"
    done
}

run_perf_xmls()
{
    echo "=== Running tests/performance/scmt_*.xml ==="
    wait_for_quiet_host
    start_cluster 1
    for xml in "$REPO"/tests/performance/scmt_*.xml; do
        local name
        name=$(basename "$xml" .xml)
        echo "Running $name..."
        "$PYTHON" "$REPO/tests/performance/scripts/perf.py" "$xml" \
            --host 127.0.0.1 --port 19001 --binary "$CH" \
            --min-runs "$PERF_RUNS" --cap "$PERF_RUNS" --cap-fast "$PERF_RUNS" \
            > "$OUT/${name}.tsv" 2> "$OUT/${name}.log"
    done
    cleanup
}

# `$1`: `narrow` (two columns, a compact part) or `wide` (101 columns, a wide part); `$2`: the numbers of nodes.
run_insert_bench()
{
    local shape=$1 node_counts=$2
    echo "=== Running Insert Commit Latency Under Concurrency ($shape parts) ==="
    wait_for_quiet_host
    local out_tsv="$OUT/insert_concurrency.tsv" columns="k UInt64, v UInt64" part_settings=""
    if [[ "$shape" == "wide" ]]; then
        out_tsv="$OUT/insert_wide_concurrency.tsv"
        columns="k UInt64, v UInt64$(for i in $(seq 1 99); do echo -n ", c$i UInt64 DEFAULT k + $i"; done)"
        part_settings="min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_level_for_wide_part = 0"
    fi
    printf "nodes\tengine\tasync_insert\tconcurrency\trep\tloadavg_1m\tqps\trows_per_sec\tp50_ms\tp95_ms\tp99_ms\tmax_ms\tkeeper_tx_mean\tkeeper_multi_mean\tfile_sync_mean\tfile_sync_p50_ms\tfile_sync_p99_ms\tfailed\tjournal_writes_mean\tjournal_keys_mean\n" > "$out_tsv"

    for nodes in $node_counts; do
        start_cluster "$nodes"
        local ports_args="" remote_addresses=""
        for i in $(seq 1 "$nodes"); do
            ports_args+=" --host 127.0.0.1 --port $((19000 + i))"
            remote_addresses+="${remote_addresses:+,}127.0.0.1:$((19000 + i))"
        done
        for engine in $INSERT_ENGINES; do
            for async in 0; do
                for conc in $INSERT_CONCURRENCY; do
                    local iters=200
                    if [[ "$conc" -ge 16 ]]; then
                        iters=$INSERT_ITERATIONS
                    fi
                    # Without batching, one such insert waited for over 300 `fsync`.
                    [[ "$shape" == "wide" ]] && iters=$((iters / 4))
                    for rep in $(seq 1 "$REPS"); do
                        wait_for_quiet_host
                        for i in $(seq 1 "$nodes"); do
                            "$CH" client --port $((19000 + i)) -q "DROP TABLE IF EXISTS bench_ins SYNC" >/dev/null
                        done
                        if [[ "$engine" == "SharedCatalogMergeTree" ]]; then
                            "$CH" client --port 19001 -q "CREATE TABLE bench_ins ($columns) ENGINE = SharedCatalogMergeTree ORDER BY k SETTINGS disk = 'scmt_shared_disk', merges_executor = 'local'${part_settings:+, $part_settings}"
                            if (( nodes > 1 )); then
                                local uuid
                                uuid=$("$CH" client --port 19001 -q "SELECT uuid FROM system.tables WHERE database='default' AND name='bench_ins'")
                                for i in $(seq 2 "$nodes"); do
                                    "$CH" client --port $((19000 + i)) -q "CREATE TABLE bench_ins UUID '$uuid' ($columns) ENGINE = SharedCatalogMergeTree ORDER BY k SETTINGS disk = 'scmt_shared_disk', merges_executor = 'local'${part_settings:+, $part_settings}"
                                done
                            fi
                        else
                            for i in $(seq 1 "$nodes"); do
                                "$CH" client --port $((19000 + i)) -q "CREATE TABLE bench_ins ($columns) ENGINE = ReplicatedMergeTree('/clickhouse/tables/bench_ins_${nodes}_${async}_${conc}_${rep}', 'r${i}') ORDER BY k${part_settings:+ SETTINGS $part_settings}"
                            done
                        fi

                        "$PYTHON" -c "
for i in range($iters):
    print(f'INSERT INTO bench_ins (k, v) VALUES ({i}, {i * 7})')
" > "$WORK/queries.sql"

                        local load1m prefix t0 t1 dur_s
                        load1m=$(load_avg_1m)
                        prefix="p127-${nodes}-${engine}-${async}-${conc}-${rep}-$(date +%s%N)-"
                        t0=$(date +%s%N)
                        # shellcheck disable=SC2086
                        "$CH" benchmark $ports_args \
                            --concurrency "$conc" \
                            --iterations "$iters" \
                            --delay 0 \
                            --query_id_prefix "$prefix" \
                            --async_insert "$async" \
                            --wait_for_async_insert 1 \
                            < "$WORK/queries.sql" > "$WORK/bench_${nodes}_${engine}_${async}_${conc}_${rep}.out" 2>&1
                        t1=$(date +%s%N)
                        dur_s=$("$PYTHON" -c "print(max(1e-6, ($t1 - $t0) / 1e9))")

                        for i in $(seq 1 "$nodes"); do
                            "$CH" client --port $((19000 + i)) -q "SYSTEM FLUSH LOGS"
                        done

                        local remote_expr="system.query_log"
                        if (( nodes > 1 )); then
                            remote_expr="remote('$remote_addresses', system, query_log)"
                        fi
                        "$CH" client --port 19001 -q "
                            SELECT
                                $nodes,
                                '$engine',
                                $async,
                                $conc,
                                $rep,
                                $load1m,
                                round(countIf(type = 'QueryFinish') / $dur_s, 2),
                                round(sumIf(written_rows, type = 'QueryFinish') / $dur_s, 2),
                                round(quantileExactIf(0.5)(query_duration_ms, type = 'QueryFinish'), 3),
                                round(quantileExactIf(0.95)(query_duration_ms, type = 'QueryFinish'), 3),
                                round(quantileExactIf(0.99)(query_duration_ms, type = 'QueryFinish'), 3),
                                round(maxIf(query_duration_ms, type = 'QueryFinish'), 3),
                                round(avgIf(ProfileEvents['ZooKeeperTransactions'], type = 'QueryFinish'), 2),
                                round(avgIf(ProfileEvents['ZooKeeperMulti'], type = 'QueryFinish'), 2),
                                round(avgIf(ProfileEvents['FileSync'], type = 'QueryFinish'), 2),
                                round(quantileExactIf(0.5)(ProfileEvents['FileSyncElapsedMicroseconds'], type = 'QueryFinish') / 1000.0, 3),
                                round(quantileExactIf(0.99)(ProfileEvents['FileSyncElapsedMicroseconds'], type = 'QueryFinish') / 1000.0, 3),
                                countIf(type != 'QueryFinish'),
                                round(avgIf(ProfileEvents['SharedCatalogJournalWrites'], type = 'QueryFinish'), 2),
                                round(avgIf(ProfileEvents['SharedCatalogJournalKeys'], type = 'QueryFinish'), 2)
                            FROM $remote_expr
                            WHERE query_id LIKE '${prefix}%' AND type != 'QueryStart'
                        " >> "$out_tsv"
                    done
                done
            done
        done
        cleanup
    done
}

# Node 2 detaches the table, node 1 writes `CATCHUP_INSERTS` parts and truncates the table, so that node 2 has no parts to load. Then
# node 2 attaches it: `ATTACH` returns after the node applied the log. The log is the same for every repetition, because GC does not run.
# `attach_empty_ms` is the time of the same query for a table with an empty log.
run_catchup_bench()
{
    echo "=== Running Catalog Log Catch-Up Benchmark ==="
    wait_for_quiet_host
    local out_tsv="$OUT/catchup.tsv"
    printf "log_entries\trep\tloadavg_1m\tattach_ms\tattach_empty_ms\tentries_per_sec\tkeeper_tx\tapplied_position\n" > "$out_tsv"

    start_cluster 2
    local settings="disk = 'scmt_shared_disk', merges_executor = 'local', max_bytes_to_merge_at_max_space_in_pool = 1, parts_to_delay_insert = 1000000, parts_to_throw_insert = 1000000, max_parts_in_total = 1000000"
    local table uuid
    for table in bench_catchup bench_catchup_empty; do
        "$CH" client --port 19001 -q "CREATE TABLE $table (k UInt64, v UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k SETTINGS $settings"
        uuid=$("$CH" client --port 19001 -q "SELECT uuid FROM system.tables WHERE database = 'default' AND name = '$table'")
        "$CH" client --port 19002 -q "CREATE TABLE $table UUID '$uuid' (k UInt64, v UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k SETTINGS $settings"
        "$CH" client --port 19002 -q "DETACH TABLE $table SYNC"
    done

    "$PYTHON" -c "
for i in range($CATCHUP_INSERTS):
    print(f'INSERT INTO bench_catchup (k, v) VALUES ({i}, {i * 7})')
" > "$WORK/queries.sql"
    "$CH" benchmark --port 19001 --concurrency 32 --iterations "$CATCHUP_INSERTS" --delay 0 --async_insert 0 \
        < "$WORK/queries.sql" > "$WORK/bench_catchup.out" 2>&1
    "$CH" client --port 19001 -q "TRUNCATE TABLE bench_catchup"
    local position
    position=$("$CH" client --port 19001 -q "SELECT applied_position FROM system.scmt_catalog WHERE database = 'default' AND table = 'bench_catchup'")
    if (( position < 2 * CATCHUP_INSERTS )); then
        echo "Catch-up bench failed: the log ends at $position" >&2
        exit 1
    fi

    for rep in $(seq 1 "$REPS"); do
        wait_for_quiet_host
        local load1m applied id
        load1m=$(load_avg_1m)
        id="catchup-$rep-$(date +%s%N)"
        "$CH" client --port 19002 --query_id "$id-empty" -q "ATTACH TABLE bench_catchup_empty"
        "$CH" client --port 19002 --query_id "$id-full" -q "ATTACH TABLE bench_catchup"
        applied=$("$CH" client --port 19002 -q "SELECT applied_position FROM system.scmt_catalog WHERE database = 'default' AND table = 'bench_catchup'")
        if [[ "$applied" != "$position" ]]; then
            echo "Catch-up bench failed: applied $applied instead of $position when ATTACH returned" >&2
            exit 1
        fi
        "$CH" client --port 19002 -q "SYSTEM FLUSH LOGS"
        "$CH" client --port 19002 -q "
            WITH
                maxIf(query_duration_ms, query_id = '$id-full') AS full,
                maxIf(query_duration_ms, query_id = '$id-empty') AS empty
            SELECT $position + 1, $rep, $load1m, full, empty, round(1000 * ($position + 1) / full),
                maxIf(ProfileEvents['ZooKeeperTransactions'], query_id = '$id-full'), $applied
            FROM system.query_log WHERE type = 'QueryFinish' AND query_id LIKE '$id-%'" >> "$out_tsv"
        "$CH" client --port 19002 -q "DETACH TABLE bench_catchup SYNC"
        "$CH" client --port 19002 -q "DETACH TABLE bench_catchup_empty SYNC"
    done
    cleanup
}

drain_gc()
{
    for _ in $(seq 1 30); do
        "$CH" client --port 19001 -q "SYSTEM SCMT GC" >/dev/null
        local row rp rbs robj
        row=$("$CH" client --port 19001 -q "SELECT coalesce(parts_collected,0), coalesce(blobsets_deleted,0), coalesce(objects_deleted,0) FROM system.scmt_gc")
        read -r rp rbs robj <<< "$row"
        if (( ${rp:-0} == 0 && ${rbs:-0} == 0 && ${robj:-0} == 0 )); then
            return 0
        fi
    done
}

# The counters of the requests to the object storage and to Keeper, as `event<TAB>value`.
storage_events()
{
    "$CH" client --port 19001 -q "
        SELECT event, value FROM system.events
        WHERE event LIKE 'Rados%' OR event IN ('SharedCatalogJournalKeys', 'SharedCatalogJournalWrites', 'ZooKeeperTransactions', 'ZooKeeperMulti', 'ZooKeeperSync', 'ZooKeeperWaitMicroseconds')
        ORDER BY event"
    printf "WallMilliseconds\t%s\n" "$(date +%s%3N)"
    process_cpu_ms ServerCpuMilliseconds "${PIDS[0]}"
    if [[ "$GC_OBJECT_STORAGE" == "rados" ]]; then
        process_cpu_ms OsdCpuMilliseconds "$(pgrep -x ceph-osd)"
        # The disk of the OSD: completed writes and flushes, and the milliseconds in which it had I/O in flight.
        awk -v dev="$(basename "$(findmnt -n -o SOURCE -T /var/lib/ceph | sed 's/\[.*//')")" '
            $3 == dev { print "OsdDiskReads\t" $4 "\nOsdDiskWrites\t" $8 "\nOsdDiskWriteSectors\t" $10 "\nOsdDiskBusyMilliseconds\t" $13 "\nOsdDiskFlushes\t" $19 "\nOsdDiskFlushMilliseconds\t" $20 }' /proc/diskstats
        # Operations of the OSD, and the sums of their latencies in microseconds.
        ceph tell osd.0 perf dump 2>/dev/null | "$PYTHON" -c "
import json, sys
dump = json.load(sys.stdin)
for section, name in [('osd', 'op_r'), ('osd', 'op_w'), ('osd', 'op_rw')]:
    latency = dump[section][name + '_latency']
    print(f'Osd_{name}\t{dump[section][name]}\nOsd_{name}_latency_us\t{round(latency[\"sum\"] * 1e6)}')
for name in ['kv_sync_lat', 'kv_commit_lat', 'kv_flush_lat', 'txc_commit_lat']:
    latency = dump['bluestore'][name]
    print(f'Bluestore_{name}_count\t{latency[\"avgcount\"]}\nBluestore_{name}_us\t{round(latency[\"sum\"] * 1e6)}')
"
    fi
}

# `$1`: the name of the counter, `$2`: a process whose parent is a watchdog, or the watchdog. The CPU time of both.
process_cpu_ms()
{
    local pid total=0 ticks
    for pid in "$2" $(pgrep -P "$2"); do
        # The fields after the name of the process, which is in parentheses: 12 and 13 are `utime` and `stime`.
        ticks=$(sed 's/.*) //' "/proc/$pid/stat" | awk '{ print $12 + $13 }')
        total=$((total + ticks * 1000 / $(getconf CLK_TCK)))
    done
    printf "%s\t%s\n" "$1" "$total"
}

# `$1` and `$2`: files of `storage_events`. Prints the differences.
events_difference()
{
    awk -F'\t' 'NR == FNR { before[$1] = $2; next } { print $1 "\t" $2 - before[$1] }' "$1" "$2"
}

# The objects of the run left in the pools, by the first component of their name (`<blobset>/...` of the data pool as `blob`).
rados_leftovers()
{
    local pool
    for pool in clickhouse-data clickhouse-meta; do
        rados -p "$pool" -N "$GC_RADOS_PREFIX/$GC_RADOS_TENANT-$CLUSTER_STARTS" ls | awk -v pool="$pool" '
            { split($0, a, "/"); kind = a[1] ~ /^[0-9a-f]+-[0-9a-f]+-/ ? "blob" : a[1]; if (kind == "scmt" || kind == "gc") kind = a[1] "/" a[2]; ++count[kind] }
            END { for (kind in count) print pool "\t" kind "\t" count[kind] }' | sort
    done
}

# Every GC round of the server's log as one line: when it ended (Unix ms), and the fields of system.scmt_gc of the same names.
gc_rounds_from_log()
{
    "$PYTHON" "$REPO/design/scmt-hot-paths/scripts/gc_rounds.py" "$WORK/node1/log/clickhouse-server.log"
}

run_gc_concurrent()
{
    echo "=== Running GC While Inserts Continue ==="
    if (( GC_INTERVAL_MS == 0 )); then
        echo "Concurrent GC needs a nonzero interval" >&2
        exit 1
    fi
    start_cluster 1 3600000 86400000 "$GC_INTERVAL_MS"
    local t samples="$OUT/gc_concurrent_samples.tsv"
    for t in $(seq 1 "$GC_CONCURRENT_TABLES"); do
        "$CH" client --port 19001 -q "CREATE TABLE bench_gc_$t (k UInt64, v UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k SETTINGS disk = 'scmt_gc_disk', merges_executor = 'local'"
        # Distinct rows, or the inserts would be deduplicated.
        "$PYTHON" -c "
for i in range(3000 * $GC_CONCURRENT_SECONDS // $GC_CONCURRENT_TABLES):
    print(f'INSERT INTO bench_gc_$t (k, v) VALUES ({i}, {i * 7})')
" > "$WORK/concurrent_$t.sql"
    done
    if (( GC_MAX_LOAD > 0 )); then
        wait_for_load_below "$GC_MAX_LOAD"
    fi
    storage_events > "$WORK/events_before.tsv"

    local insert_pids=()
    for t in $(seq 1 "$GC_CONCURRENT_TABLES"); do
        "$CH" benchmark --port 19001 --async_insert 0 -c "$GC_CONCURRENT_CLIENTS" -t "$GC_CONCURRENT_SECONDS" --delay 0 \
            < "$WORK/concurrent_$t.sql" > "$OUT/gc_concurrent_insert_$t.log" 2>&1 &
        insert_pids+=("$!")
    done

    # `backlog` is the number of blobsets in Keeper that belong to no active part: removed parts that are not collected, and the few parts
    # that are being written.
    printf "observed_ms\tinserting\tinserts\tactive_parts\tblobsets\tbacklog\tmerges\tgeneration\tloadavg_1m\n" > "$samples"
    local inserting=1 deadline=$((SECONDS + GC_CONCURRENT_SECONDS + 900)) backlog=0
    while (( SECONDS < deadline )); do
        local row
        row=$("$CH" client --port 19001 -q "
            SELECT toUnixTimestamp64Milli(now64(3)), $inserting, (SELECT sum(value) FROM system.events WHERE event = 'InsertQuery') AS inserts,
                (SELECT count() FROM system.parts WHERE active AND table LIKE 'bench_gc_%') AS active,
                (SELECT numChildren FROM system.zookeeper WHERE path = '/clickhouse/scmt' AND name = 'blobsets') AS blobsets,
                toInt64(blobsets) - toInt64(active), (SELECT count() FROM system.merges),
                (SELECT coalesce(max(generation), 0) FROM system.scmt_gc)")
        printf "%s\t%s\n" "$row" "$(load_avg_1m)" >> "$samples"
        backlog=$(cut -f6 <<< "$row")
        if (( inserting )) && ! kill -0 "${insert_pids[@]}" 2>/dev/null; then
            for pid in "${insert_pids[@]}"; do
                wait "$pid"
            done
            inserting=0
        elif (( ! inserting && backlog <= 0 )); then
            break
        fi
        sleep 1
    done
    storage_events > "$WORK/events_after.tsv"
    events_difference "$WORK/events_before.tsv" "$WORK/events_after.tsv" > "$OUT/gc_concurrent_events.tsv"
    "$CH" client --port 19001 -q "SYSTEM FLUSH LOGS"
    # Per second: parts written by inserts, and parts that merges removed.
    "$CH" client --port 19001 -q "
        SELECT toUnixTimestamp(event_time) AS second, countIf(event_type = 'NewPart') AS inserted_parts,
            sumIf(length(merged_from), event_type = 'MergeParts' AND error = 0) AS removed_parts, countIf(event_type = 'MergeParts' AND error = 0) AS merges,
            countIf(error != 0) AS errors
        FROM system.part_log WHERE table LIKE 'bench_gc_%' GROUP BY second ORDER BY second FORMAT TSVWithNames" > "$OUT/gc_concurrent_parts.tsv"
    gc_rounds_from_log > "$OUT/gc_concurrent_rounds.tsv"
    if [[ "$GC_OBJECT_STORAGE" == "rados" ]]; then
        rados_leftovers > "$OUT/gc_concurrent_leftovers.tsv"
    fi
    "$PYTHON" "$REPO/design/scmt-hot-paths/scripts/gc_concurrent_summary.py" "$OUT" | tee "$OUT/gc_concurrent_summary.txt"
    if (( backlog > 0 )); then
        echo "The backlog was not drained: $backlog" >&2
        exit 1
    fi
    cleanup
}

# The stacks of the garbage collection in the wall-clock samples of the server: of all its threads, and of the thread that leads the rounds alone,
# by the innermost function of the collector.
write_gc_profile()
{
    "$CH" client --port 19001 -q "SYSTEM FLUSH LOGS"
    "$CH" client --port 19001 --allow_introspection_functions 1 -q "
    WITH (SELECT count() FROM system.trace_log WHERE trace_type = 'Real'
          AND arrayExists(x -> demangle(addressToSymbol(x)) LIKE '%SharedCatalog::GarbageCollector%', trace)) AS total_samples
    SELECT total_samples, count() AS samples,
        round(100.0 * samples / greatest(1, total_samples), 2) AS pct,
        arrayStringConcat(arrayMap(x -> demangle(addressToSymbol(x)), arraySlice(trace, 1, 16)), ' <- ') AS stack
    FROM system.trace_log
    WHERE trace_type = 'Real'
      AND arrayExists(x -> demangle(addressToSymbol(x)) LIKE '%SharedCatalog::GarbageCollector%', trace)
    GROUP BY total_samples, stack
    ORDER BY samples DESC
    LIMIT 30
    FORMAT PrettyCompact
    " > "$OUT/gc_profile_stacks.txt"
    "$CH" client --port 19001 --allow_introspection_functions 1 -q "
        WITH arrayMap(x -> demangle(addressToSymbol(x)), trace) AS symbols
        SELECT count() AS samples, multiIf(
                arrayExists(x -> x LIKE '%GarbageCollector::runRound%', symbols), 'leader',
                arrayExists(x -> x LIKE '%GarbageCollector%', symbols), 'worker', 'other') AS thread,
            extract(arrayFirst(x -> x LIKE '%SharedCatalog::%', symbols), 'SharedCatalog::[A-Za-z:_]+') AS innermost,
            extract(arrayFirst(x -> x LIKE '%SharedCatalog::GarbageCollector::%', symbols), 'GarbageCollector::[A-Za-z_]+') AS step,
            extract(arrayFirst(x -> x LIKE '%Rados%', symbols), 'Rados[A-Za-z:_]+') AS rados
        FROM system.trace_log
        WHERE trace_type = 'Real' AND thread != 'other' AND event_time >= toDateTime(${1:-0})
        GROUP BY thread, innermost, step, rados ORDER BY samples DESC LIMIT 60 FORMAT TSVWithNames" > "$OUT/gc_profile_steps.tsv"
    if [[ ! -s "$OUT/gc_profile_stacks.txt" ]]; then
        echo "The profile has no stack of the garbage collection: is the binary stripped?" >&2
        exit 1
    fi
}

run_gc_bench()
{
    echo "=== Running GC Throughput Benchmark ==="
    wait_for_quiet_host
    local out_tsv="$OUT/gc_throughput.tsv"
    printf "parts\trep\tloadavg_1m\tduration_ms\trounds\tparts_collected\tblobsets_deleted\tobjects_deleted\tlog_entries_deleted\tparts_per_sec\tobjects_per_sec\tcollection_threads\tmax_parts_per_table\tinsert_batch\tremove_batch\n" > "$out_tsv"

    start_cluster 1 3600000 86400000
    "$CH" client --port 19001 -q "CREATE TABLE bench_gc_anchor (k UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k SETTINGS disk = 'scmt_gc_disk', merges_executor = 'local'"
    "$CH" client --port 19001 -q "INSERT INTO bench_gc_anchor VALUES (1)"
    for parts in $GC_SIZES; do
        for rep in $(seq 1 "$REPS"); do
            wait_for_quiet_host
            "$CH" client --port 19001 -q "DROP TABLE IF EXISTS bench_gc SYNC"
            drain_gc
            "$CH" client --port 19001 -q "CREATE TABLE bench_gc (p UInt16, k UInt64) ENGINE = SharedCatalogMergeTree PARTITION BY p ORDER BY k SETTINGS disk = 'scmt_gc_disk', merges_executor = 'local', max_bytes_to_merge_at_max_space_in_pool = 1"

            local inserted=0
            while (( inserted < parts )); do
                local batch=$GC_INSERT_BATCH
                if (( inserted + batch > parts )); then
                    batch=$((parts - inserted))
                fi
                "$CH" client --port 19001 --max_partitions_per_insert_block 500 -q "INSERT INTO bench_gc SELECT $inserted + number, number FROM numbers($batch)"
                inserted=$((inserted + batch))
            done

            "$CH" client --port 19001 -q "TRUNCATE TABLE bench_gc"
            sleep 0.2

            local load1m total_parts=0 total_bs=0 total_objs=0 total_logs=0
            local started=0 rounds=0 t0=0 t1=0 dur_ms=0
            load1m=$(load_avg_1m)
            for _ in $(seq 1 50); do
                local r_start
                r_start=$(date +%s%N)
                "$CH" client --port 19001 -q "SYSTEM SCMT GC" >/dev/null
                local row rp rbs robj rlog
                row=$("$CH" client --port 19001 -q "SELECT coalesce(parts_collected,0), coalesce(blobsets_deleted,0), coalesce(objects_deleted,0), coalesce(log_entries_deleted,0) FROM system.scmt_gc")
                read -r rp rbs robj rlog <<< "$row"
                rp=${rp:-0}; rbs=${rbs:-0}; robj=${robj:-0}; rlog=${rlog:-0}
                if (( started == 0 && (rp > 0 || rbs > 0 || robj > 0) )); then
                    started=1
                    t0=$r_start
                fi
                if (( started == 1 )); then
                    rounds=$((rounds + 1))
                    total_parts=$((total_parts + rp))
                    total_bs=$((total_bs + rbs))
                    total_objs=$((total_objs + robj))
                    total_logs=$((total_logs + rlog))
                    t1=$(date +%s%N)
                    if (( total_parts >= parts && rp == 0 && rbs == 0 && robj == 0 )); then
                        break
                    fi
                fi
            done

            if (( total_parts != parts )); then
                echo "GC bench failed: expected $parts parts collected, got $total_parts" >&2
                exit 1
            fi
            dur_ms=$(( (t1 - t0) / 1000000 ))

            local pps ops
            pps=$("$PYTHON" -c "print(f'{($total_parts * 1000.0 / max(1, $dur_ms)):.1f}')")
            ops=$("$PYTHON" -c "print(f'{($total_objs * 1000.0 / max(1, $dur_ms)):.1f}')")
            printf "%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n" \
                "$parts" "$rep" "$load1m" "$dur_ms" "$rounds" "$total_parts" "$total_bs" "$total_objs" "$total_logs" "$pps" "$ops" \
                "$GC_THREADS" "$GC_MAX_PARTS_PER_TABLE" "$GC_INSERT_BATCH" "$GC_REMOVE_BATCH" >> "$out_tsv"
        done
    done

    if (( GC_PROFILE_PERIOD_NS != 0 && ${#GC_SIZES} != 0 )); then
        write_gc_profile
    fi

    if (( GC_SUSTAINED )); then
        if (( GC_INTERVAL_MS == 0 || GC_SUSTAINED_PARTS <= 2 * GC_MAX_PARTS_PER_TABLE )); then
            echo "Sustained GC needs a nonzero interval and more than two full per-table rounds" >&2
            exit 1
        fi
        start_cluster 1 3600000 86400000 "$GC_INTERVAL_MS"
        "$CH" client --port 19001 -q "DROP TABLE IF EXISTS bench_gc SYNC"
        drain_gc
        "$CH" client --port 19001 -q "CREATE TABLE bench_gc (p UInt16, k UInt64) ENGINE = SharedCatalogMergeTree PARTITION BY p ORDER BY k SETTINGS disk = 'scmt_gc_disk', merges_executor = 'local', max_bytes_to_merge_at_max_space_in_pool = 1"
        if (( GC_INSERT_CLIENTS == 1 )); then
            local inserted=0
            while (( inserted < GC_SUSTAINED_PARTS )); do
                local batch=$GC_INSERT_BATCH
                if (( inserted + batch > GC_SUSTAINED_PARTS )); then
                    batch=$((GC_SUSTAINED_PARTS - inserted))
                fi
                "$CH" client --port 19001 --max_partitions_per_insert_block 500 -q "INSERT INTO bench_gc SELECT $inserted + number, number FROM numbers($batch)"
                inserted=$((inserted + batch))
            done
        elif (( GC_INSERT_BATCH == 1 )); then
            # One part and one blobset per insert, as with the clients below, without starting a process for each.
            "$PYTHON" -c "
for i in range($GC_SUSTAINED_PARTS):
    print(f'INSERT INTO bench_gc (p, k) VALUES ({i}, 0)')
" > "$WORK/queries.sql"
            "$CH" benchmark --port 19001 --async_insert 0 -c "$GC_INSERT_CLIENTS" -i "$GC_SUSTAINED_PARTS" --delay 0 < "$WORK/queries.sql" > "$OUT/gc_sustained_insert.log" 2>&1
        else
            local insert_pids=()
            for client in $(seq 0 "$((GC_INSERT_CLIENTS - 1))"); do
                local first=$((client * GC_SUSTAINED_PARTS / GC_INSERT_CLIENTS))
                local last=$(((client + 1) * GC_SUSTAINED_PARTS / GC_INSERT_CLIENTS))
                (
                    inserted=$first
                    while (( inserted < last )); do
                        batch=$GC_INSERT_BATCH
                        if (( inserted + batch > last )); then
                            batch=$((last - inserted))
                        fi
                        "$CH" client --port 19001 --max_partitions_per_insert_block 500 -q "INSERT INTO bench_gc SELECT $inserted + number, number FROM numbers($batch)"
                        inserted=$((inserted + batch))
                    done
                ) &
                insert_pids+=("$!")
            done
            for pid in "${insert_pids[@]}"; do
                wait "$pid"
            done
        fi
        if (( GC_MAX_LOAD > 0 )); then
            wait_for_load_below "$GC_MAX_LOAD"
        fi
        local active expected_objects
        active=$("$CH" client --port 19001 -q "SELECT count() FROM system.parts WHERE active AND table = 'bench_gc'")
        if (( active != GC_SUSTAINED_PARTS )); then
            echo "Sustained GC: $active active parts instead of $GC_SUSTAINED_PARTS" >&2
            exit 1
        fi
        # Every key of the journals is deleted once.
        expected_objects=$("$CH" client --port 19001 -q "SELECT sum(value) FROM system.events WHERE event = 'SharedCatalogJournalKeys'")
        if [[ "$GC_OBJECT_STORAGE" == "rados" ]]; then
            rados_leftovers > "$OUT/gc_objects_before.tsv"
            if (( GC_MAX_LOAD > 0 )); then
                wait_for_load_below "$GC_MAX_LOAD"
            fi
        fi
        storage_events > "$WORK/events_before.tsv"
        local truncated_at=$(date +%s)
        "$CH" client --port 19001 -q "TRUNCATE TABLE bench_gc"

        local rounds_tsv="$OUT/gc_sustained_rounds.tsv"
        printf "observed_ms\tgeneration\tparts_collected\tblobsets_deleted\tobjects_deleted\terrors\tloadavg_1m\tselection_ms\tcollect_ms\tobject_deletion_ms\tnode_removal_ms\tsnapshot_truncation_ms\tpreparation_ms\thorizon_ms\tglobal_cleanup_ms\torphan_scan_ms\tround_ms\n" > "$rounds_tsv"
        local last_generation=-1 total_parts=0 total_bs=0 total_objs=0 total_errors=0 load1m=0
        local first_parts=0 continued_parts=0 continued_rounds=0 t0=0 previous=0 last=0 max_gap=0
        local continued_selection=0 continued_collect=0 continued_object=0 continued_nodes=0 continued_snapshot=0
        local continued_preparation=0 continued_horizon=0 continued_global=0 continued_orphan=0 continued_round=0
        local deadline=$((SECONDS + 1800))
        while (( SECONDS < deadline )); do
            local row generation rp rbs robj rerr rsel rcollect robject rnode rsnapshot rprep rhorizon rglobal rorphan rround
            row=$("$CH" client --port 19001 -q "SELECT coalesce(generation,0), coalesce(parts_collected,0), coalesce(blobsets_deleted,0), coalesce(objects_deleted,0), coalesce(errors,0), coalesce(selection_ms,0), coalesce(collect_ms,0), coalesce(object_deletion_ms,0), coalesce(node_removal_ms,0), coalesce(snapshot_truncation_ms,0), coalesce(preparation_ms,0), coalesce(horizon_ms,0), coalesce(global_cleanup_ms,0), coalesce(orphan_scan_ms,0), coalesce(round_ms,0) FROM system.scmt_gc")
            read -r generation rp rbs robj rerr rsel rcollect robject rnode rsnapshot rprep rhorizon rglobal rorphan rround <<< "$row"
            rp=${rp:-0}; rbs=${rbs:-0}; robj=${robj:-0}; rerr=${rerr:-0}
            rsel=${rsel:-0}; rcollect=${rcollect:-0}; robject=${robject:-0}; rnode=${rnode:-0}; rsnapshot=${rsnapshot:-0}
            rprep=${rprep:-0}; rhorizon=${rhorizon:-0}; rglobal=${rglobal:-0}; rorphan=${rorphan:-0}; rround=${rround:-0}
            if [[ "$generation" == "$last_generation" ]]; then
                if [[ "$("$CH" client --port 19001 -q "SELECT latched FROM system.scmt_gc")" == "1" ]]; then
                    echo "GC is latched: $("$CH" client --port 19001 -q "SELECT latch_data FROM system.scmt_gc")" >&2
                    exit 1
                fi
                sleep 0.1
                continue
            fi
            last_generation=$generation
            if (( rp > 0 )); then
                local now gap=0
                now=$(date +%s%3N)
                load1m=$(load_avg_1m)
                if (( previous > 0 )); then
                    gap=$((now - previous))
                    if (( gap > max_gap )); then
                        max_gap=$gap
                    fi
                    continued_parts=$((continued_parts + rp))
                    continued_rounds=$((continued_rounds + 1))
                    continued_selection=$((continued_selection + rsel))
                    continued_collect=$((continued_collect + rcollect))
                    continued_object=$((continued_object + robject))
                    continued_nodes=$((continued_nodes + rnode))
                    continued_snapshot=$((continued_snapshot + rsnapshot))
                    continued_preparation=$((continued_preparation + rprep))
                    continued_horizon=$((continued_horizon + rhorizon))
                    continued_global=$((continued_global + rglobal))
                    continued_orphan=$((continued_orphan + rorphan))
                    continued_round=$((continued_round + rround))
                else
                    first_parts=$rp
                    t0=$now
                fi
                previous=$now
                last=$now
                total_parts=$((total_parts + rp))
                total_bs=$((total_bs + rbs))
                total_objs=$((total_objs + robj))
                total_errors=$((total_errors + rerr))
                printf "%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n" \
                    "$now" "$generation" "$rp" "$rbs" "$robj" "$rerr" "$load1m" \
                    "$rsel" "$rcollect" "$robject" "$rnode" "$rsnapshot" "$rprep" "$rhorizon" "$rglobal" "$rorphan" "$rround" >> "$rounds_tsv"
                if (( total_parts >= GC_SUSTAINED_PARTS )); then
                    break
                fi
            fi
            sleep 0.1
        done
        if (( total_parts != GC_SUSTAINED_PARTS || total_bs != GC_SUSTAINED_PARTS || total_objs != expected_objects || total_errors != 0 || continued_rounds < 2 )); then
            echo "Sustained GC failed: parts=$total_parts blobsets=$total_bs objects=$total_objs of $expected_objects errors=$total_errors continuation_rounds=$continued_rounds" >&2
            exit 1
        fi
        storage_events > "$WORK/events_after.tsv"
        events_difference "$WORK/events_before.tsv" "$WORK/events_after.tsv" > "$OUT/gc_sustained_events.tsv"
        if [[ "$GC_OBJECT_STORAGE" == "rados" ]]; then
            rados_leftovers > "$OUT/gc_objects_after.tsv"
            if grep -qP "\t(blob|manifests|journals|commits)\t" "$OUT/gc_objects_after.tsv"; then
                echo "Sustained GC left objects of the collected parts:" >&2
                cat "$OUT/gc_objects_after.tsv" >&2
                exit 1
            fi
        fi
        gc_rounds_from_log > "$OUT/gc_sustained_log_rounds.tsv"
        if (( GC_PROFILE_PERIOD_NS != 0 )); then
            write_gc_profile "$truncated_at"
        fi
        local duration=$((last - t0))
        local pps=$("$PYTHON" -c "print(f'{($continued_parts * 1000.0 / max(1, $duration)):.1f}')")
        printf "parts\tduration_ms\tcontinuation_rounds\tparts_per_sec\tfirst_parts\tcollection_threads\tmax_parts_per_table\tinsert_batch\tinsert_clients\tremove_batch\tinterval_ms\tmax_gap_ms\tloadavg_1m\tselection_ms\tcollect_ms\tobject_deletion_ms\tnode_removal_ms\tsnapshot_truncation_ms\tpreparation_ms\thorizon_ms\tglobal_cleanup_ms\torphan_scan_ms\tround_ms\n" > "$OUT/gc_sustained.tsv"
        printf "%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n" \
            "$continued_parts" "$duration" "$continued_rounds" "$pps" "$first_parts" \
            "$GC_THREADS" "$GC_MAX_PARTS_PER_TABLE" "$GC_INSERT_BATCH" "$GC_INSERT_CLIENTS" "$GC_REMOVE_BATCH" "$GC_INTERVAL_MS" "$max_gap" "$load1m" \
            "$continued_selection" "$continued_collect" "$continued_object" "$continued_nodes" "$continued_snapshot" \
            "$continued_preparation" "$continued_horizon" "$continued_global" "$continued_orphan" "$continued_round" >> "$OUT/gc_sustained.tsv"
    fi
    if (( GC_CONCURRENT )); then
        run_gc_concurrent
    fi
    cleanup
}

run_orphan_bench()
{
    echo "=== Running Orphan-Scan Throughput Benchmark ==="
    wait_for_quiet_host
    local out_tsv="$OUT/orphan_scan_throughput.tsv"
    printf "orphan_objects\trep\tloadavg_1m\tscan_ms\tdelete_ms\tscanned_objects\tcandidates\tdeleted_objects\tscan_objs_per_sec\tdelete_objs_per_sec\n" > "$out_tsv"

    local orph_blobs="$WORK/orph_blobs"
    local saved_blobs="$WORK/orph_saved"
    for n_parts in 250 500; do
        for rep in $(seq 1 "$REPS"); do
            wait_for_quiet_host
            start_cluster 1 3600000 1
            rm -rf "${orph_blobs:?}"/* "$saved_blobs"
            mkdir -p "$orph_blobs" "$saved_blobs"
            "$CH" client --port 19001 -q "CREATE TABLE bench_orph_anchor (k UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k SETTINGS disk = 'scmt_orph_disk', merges_executor = 'local'"
            "$CH" client --port 19001 -q "INSERT INTO bench_orph_anchor VALUES (1)"
            "$CH" client --port 19001 -q "CREATE TABLE bench_orph (p UInt16, k UInt64) ENGINE = SharedCatalogMergeTree PARTITION BY p ORDER BY k SETTINGS disk = 'scmt_orph_disk', merges_executor = 'local', max_bytes_to_merge_at_max_space_in_pool = 1"
            "$CH" client --port 19001 --max_partitions_per_insert_block 500 -q "INSERT INTO bench_orph SELECT number % $n_parts, number FROM numbers($n_parts)"

            local orph_uuid anchor_uuid
            orph_uuid=$("$CH" client --port 19001 -q "SELECT uuid FROM system.tables WHERE database='default' AND name='bench_orph'")
            anchor_uuid=$("$CH" client --port 19001 -q "SELECT uuid FROM system.tables WHERE database='default' AND name='bench_orph_anchor'")

            # Save only bench_orph's blob/manifest files (exclude scmt/ and bench_orph_anchor)
            "$PYTHON" -c "
import os, shutil
src = '$orph_blobs'
dst = '$saved_blobs'
for root, dirs, files in os.walk(src):
    rel = os.path.relpath(root, src)
    if rel.startswith('scmt'):
        continue
    for f in files:
        s = os.path.join(root, f)
        d = os.path.join(dst, rel, f)
        os.makedirs(os.path.dirname(d), exist_ok=True)
        shutil.copy2(s, d)
"
            # Also save anchor's files separately? No, drop bench_orph first, purge it, and diff!
            "$CH" client --port 19001 -q "DROP TABLE bench_orph SYNC"
            sleep 0.2
            for _ in $(seq 1 30); do
                "$CH" client --port 19001 -q "SYSTEM SCMT GC" >/dev/null
                local zk_cnt
                zk_cnt=$("$CH" client --port 19001 -q "SELECT count() FROM system.zookeeper WHERE path = '/clickhouse/scmt/tables' AND name = '$orph_uuid'")
                if [[ "$zk_cnt" == "0" ]]; then
                    break
                fi
            done
            if [[ "$("$CH" client --port 19001 -q "SELECT count() FROM system.zookeeper WHERE path = '/clickhouse/scmt/tables' AND name = '$orph_uuid'")" != "0" ]]; then
                echo "bench_orph ($orph_uuid) was not purged from Keeper" >&2
                exit 1
            fi

            # Verify only anchor's files remain in orph_blobs (outside scmt/)
            local remaining_non_scmt
            remaining_non_scmt=$(find "$orph_blobs" -type f ! -path "$orph_blobs/scmt/*" | wc -l)
            if (( remaining_non_scmt > 10 )); then
                echo "Expected bench_orph objects to be deleted after purge, found $remaining_non_scmt non-scmt files" >&2
                exit 1
            fi

            # Prune the anchor's files from saved_blobs so n_orph_objs == exact count of bench_orph objects
            "$PYTHON" -c "
import os
live = set()
for root, dirs, files in os.walk('$orph_blobs'):
    rel = os.path.relpath(root, '$orph_blobs')
    if rel.startswith('scmt'):
        continue
    for f in files:
        live.add(os.path.join(rel, f))
for p in live:
    sp = os.path.join('$saved_blobs', p)
    if os.path.exists(sp):
        os.remove(sp)
"
            local n_orph_objs
            n_orph_objs=$(find "$saved_blobs" -type f | wc -l)

            # Copy purged objects back as true orphans (with tombstones already written)
            cp -a "$saved_blobs"/. "$orph_blobs"/

            local load1m t0 t1 scan_ms row scanned cand
            load1m=$(load_avg_1m)
            t0=$(date +%s%N)
            "$CH" client --port 19001 -q "SYSTEM SCMT GC" >/dev/null
            t1=$(date +%s%N)
            scan_ms=$(( (t1 - t0) / 1000000 ))
            row=$("$CH" client --port 19001 -q "SELECT coalesce(orphan_objects_scanned,0), coalesce(orphan_candidates,0) FROM system.scmt_gc")
            read -r scanned cand <<< "$row"
            cleanup

            if (( cand != n_orph_objs )); then
                echo "Orphan scan failed: expected $n_orph_objs candidates, got $cand" >&2
                exit 1
            fi

            # Phase 2: restart with orphan_grace_ms=0 to measure recheck + delete throughput
            sed -i 's|<orphan_grace_ms>3600000</orphan_grace_ms>|<orphan_grace_ms>0</orphan_grace_ms>|' "$WORK/node1/etc/config.d/scmt_bench.xml"
            "$CH" server --config-file "$WORK/node1/etc/config.xml" -- --listen_host=127.0.0.1 > "$WORK/node1/log/stdout2.log" 2>&1 &
            PIDS+=($!)
            wait_for_port 19001 "${PIDS[-1]}"

            local td0 td1 del_ms del
            td0=$(date +%s%N)
            "$CH" client --port 19001 -q "SYSTEM SCMT GC" >/dev/null
            td1=$(date +%s%N)
            del_ms=$(( (td1 - td0) / 1000000 ))
            del=$("$CH" client --port 19001 -q "SELECT coalesce(orphan_objects_deleted,0) FROM system.scmt_gc")
            cleanup

            if (( del != n_orph_objs )); then
                echo "Orphan delete failed: expected $n_orph_objs deleted, got $del" >&2
                exit 1
            fi

            local scan_ops del_ops
            scan_ops=$("$PYTHON" -c "print(f'{($scanned * 1000.0 / max(1, $scan_ms)):.1f}')")
            del_ops=$("$PYTHON" -c "print(f'{($del * 1000.0 / max(1, $del_ms)):.1f}')")
            printf "%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n" \
                "$n_orph_objs" "$rep" "$load1m" "$scan_ms" "$del_ms" "$scanned" "$cand" "$del" "$scan_ops" "$del_ops" >> "$out_tsv"
        done
    done

    # Large-storage scan (>= 100,000 objects)
    echo "=== Running Large-Storage Orphan Scan (>= 100,000 objects) ==="
    local large_tsv="$OUT/orphan_scan_large.tsv"
    printf "target_objects\trep\tloadavg_1m\tscan_ms\tscanned_objects\tunattributed_objects\tscan_objs_per_sec\n" > "$large_tsv"
    start_cluster 1 3600000 1
    "$CH" client --port 19001 -q "CREATE TABLE bench_orph_large_anchor (k UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k SETTINGS disk = 'scmt_orph_disk', merges_executor = 'local'"
    "$CH" client --port 19001 -q "INSERT INTO bench_orph_large_anchor VALUES (1)"
    "$PYTHON" -c "
import os, uuid
base = '$orph_blobs'
for d in range(100):
    ddir = os.path.join(base, str(uuid.uuid4()))
    os.makedirs(ddir, exist_ok=True)
    for f in range(1000):
        open(os.path.join(ddir, f'o{f:04d}'), 'wb').close()
"
    for rep in $(seq 1 "$REPS"); do
        wait_for_quiet_host
        local load1m t0 t1 scan_ms total_scanned=0 total_unattr=0 scan_ops
        load1m=$(load_avg_1m)
        t0=$(date +%s%N)
        for _ in $(seq 1 50); do
            "$CH" client --port 19001 -q "SYSTEM SCMT GC" >/dev/null
            local row fin sc un
            row=$("$CH" client --port 19001 -q "SELECT coalesce(orphan_scans_finished,0), coalesce(orphan_objects_scanned,0), coalesce(orphan_objects_unattributed,0) FROM system.scmt_gc")
            read -r fin sc un <<< "$row"
            total_scanned=$((total_scanned + ${sc:-0}))
            total_unattr=$((total_unattr + ${un:-0}))
            if (( ${fin:-0} >= 1 )); then
                break
            fi
        done
        t1=$(date +%s%N)
        scan_ms=$(( (t1 - t0) / 1000000 ))
        if (( total_scanned < 100000 )); then
            echo "Large orphan scan failed: expected >= 100000 scanned, got $total_scanned" >&2
            exit 1
        fi
        scan_ops=$("$PYTHON" -c "print(f'{($total_scanned * 1000.0 / max(1, $scan_ms)):.1f}')")
        printf "100000\t%s\t%s\t%s\t%s\t%s\t%s\n" "$rep" "$load1m" "$scan_ms" "$total_scanned" "$total_unattr" "$scan_ops" >> "$large_tsv"
    done
    cleanup
}

case "${1:-all}" in
    env) record_env ;;
    perf) run_perf_xmls ;;
    insert) run_insert_bench narrow "$INSERT_NODES" ;;
    insert_wide) run_insert_bench wide "1" ;;
    catchup) run_catchup_bench ;;
    gc) run_gc_bench ;;
    orphan) run_orphan_bench ;;
    all)
        record_env
        run_perf_xmls
        run_insert_bench narrow "$INSERT_NODES"
        run_insert_bench wide "1"
        run_catchup_bench
        run_gc_bench
        run_orphan_bench
        ;;
    *)
        echo "Usage: $0 {all|env|perf|insert|insert_wide|catchup|gc|orphan}" >&2
        exit 2
        ;;
esac
