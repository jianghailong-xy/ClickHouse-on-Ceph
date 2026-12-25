#!/usr/bin/env bash
# P1.27: Profile 200 single-client SharedCatalogMergeTree inserts (1 ms Real trace_log).
set -euo pipefail

REPO=$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)
CH=${CH:-"$REPO/build/programs/clickhouse"}
W=${W:-"$REPO/tmp/p1_27_insert_prof"}
OUT=${OUT:-"$REPO/design/scmt-hot-paths/results/2026-12-26-workstation"}

rm -rf "$W" && mkdir -p "$W/etc/config.d" "$W/data" "$W/tmp" "$W/log" "$W/user_files" "$W/format_schemas" "$W/caches" "$W/blobs" "$W/custom_local_disks" "$OUT"
sed "s|/var/lib/clickhouse/|$W/data/|g" "$REPO/programs/server/config.xml" > "$W/etc/config.xml"
cp "$REPO/programs/server/users.xml" "$W/etc/users.xml"

cat > "$W/etc/config.d/prof.xml" <<EOF
<clickhouse>
    <tcp_port>19201</tcp_port>
    <http_port>18323</http_port>
    <interserver_http_port>19210</interserver_http_port>
    <mysql_port remove="remove"/>
    <postgresql_port remove="remove"/>
    <tcp_with_proxy_port remove="remove"/>
    <path>$W/data/</path>
    <tmp_path>$W/tmp/</tmp_path>
    <user_files_path>$W/user_files/</user_files_path>
    <format_schema_path>$W/format_schemas/</format_schema_path>
    <custom_cached_disks_base_directory>$W/caches/</custom_cached_disks_base_directory>
    <custom_local_disks_base_directory>$W/custom_local_disks/</custom_local_disks_base_directory>
    <filesystem_isolation>disabled</filesystem_isolation>
    <max_server_memory_usage>0</max_server_memory_usage>
    <query_log replace="1"><database>system</database><table>query_log</table><flush_interval_milliseconds>200</flush_interval_milliseconds></query_log>
    <trace_log replace="1"><database>system</database><table>trace_log</table><flush_interval_milliseconds>200</flush_interval_milliseconds></trace_log>
    <keeper_server>
        <tcp_port>19381</tcp_port>
        <server_id>1</server_id>
        <log_storage_path>$W/coordination/log</log_storage_path>
        <snapshot_storage_path>$W/coordination/snapshots</snapshot_storage_path>
        <raft_configuration><server><id>1</id><hostname>127.0.0.1</hostname><port>19434</port></server></raft_configuration>
    </keeper_server>
    <zookeeper><node><host>127.0.0.1</host><port>19381</port></node></zookeeper>
    <macros><shard>1</shard><replica>r1</replica></macros>
    <storage_configuration>
        <disks>
            <scmt_local_disk>
                <type>object_storage</type>
                <object_storage_type>local_blob_storage</object_storage_type>
                <metadata_type>local</metadata_type>
                <path>$W/blobs/</path>
            </scmt_local_disk>
        </disks>
    </storage_configuration>
</clickhouse>
EOF

"$CH" server --config-file "$W/etc/config.xml" -- --listen_host=127.0.0.1 > "$W/log/stdout.log" 2>&1 &
PID=$!
trap 'kill -TERM "$PID" 2>/dev/null || true; wait "$PID" 2>/dev/null || true; rm -rf "$W"' EXIT

until "$CH" client --port 19201 -q "SELECT 1" >/dev/null 2>&1; do sleep 0.2; done
"$CH" client --port 19201 -q "CREATE TABLE prof_scmt (k UInt64, v UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k SETTINGS disk = 'scmt_local_disk', merges_executor = 'local'"

python3 -c "
for i in range(200):
    print(f'INSERT INTO prof_scmt VALUES ({i}, {i * 7})')
" > "$W/queries.sql"

"$CH" benchmark --port 19201 -c 1 -i 200 --delay 0 --query_id_prefix "prof127-" \
    --async_insert 0 --query_profiler_real_time_period_ns 1000000 --query_profiler_cpu_time_period_ns 0 \
    < "$W/queries.sql" > "$W/bench.out" 2>&1

"$CH" client --port 19201 -q "SYSTEM FLUSH LOGS"

"$CH" client --port 19201 -q "
SELECT
    count(),
    round(quantileExact(0.5)(query_duration_ms), 2) AS p50_ms,
    round(sum(query_duration_ms), 2) AS total_ms,
    round(sum(ProfileEvents['FileSync']), 0) AS total_fsyncs,
    round(sum(ProfileEvents['FileSyncElapsedMicroseconds']) / 1000.0, 2) AS total_fsync_ms,
    round(sum(ProfileEvents['ZooKeeperTransactions']), 0) AS zk_tx,
    round(sum(ProfileEvents['ZooKeeperMulti']), 0) AS zk_multi,
    round(sum(ProfileEvents['ZooKeeperMultiWrite']), 0) AS zk_multi_write,
    round(sum(ProfileEvents['ZooKeeperSync']), 0) AS zk_sync,
    round(sum(ProfileEvents['ZooKeeperGet']), 0) AS zk_get,
    round(sum(ProfileEvents['ZooKeeperExists']), 0) AS zk_exists,
    round(sum(ProfileEvents['ZooKeeperCreate']), 0) AS zk_create
FROM system.query_log
WHERE query_id LIKE 'prof127-%' AND type = 'QueryFinish'
FORMAT PrettyCompact
" | tee "$OUT/insert_profile_summary.txt"

"$CH" client --port 19201 --allow_introspection_functions 1 -q "
WITH
    (SELECT count() FROM system.trace_log WHERE query_id LIKE 'prof127-%' AND trace_type = 'Real') AS total_samples
SELECT
    total_samples,
    count() AS samples,
    round(100.0 * count() / greatest(1, total_samples), 2) AS pct,
    arrayStringConcat(arrayMap(x -> demangle(addressToSymbol(x)), arraySlice(trace, 1, 12)), ' <- ') AS stack
FROM system.trace_log
WHERE query_id LIKE 'prof127-%' AND trace_type = 'Real'
GROUP BY total_samples, stack
ORDER BY samples DESC
LIMIT 25
FORMAT PrettyCompact
" | tee "$OUT/insert_profile_stacks.txt"
