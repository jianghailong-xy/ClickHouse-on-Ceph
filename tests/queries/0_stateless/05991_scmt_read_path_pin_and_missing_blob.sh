#!/usr/bin/env bash
# Tags: no-ordinary-database, no-fasttest
# no-fasttest: needs Keeper.
#
# P1.13: the read path of `SharedCatalogMergeTree` with the per-bucket snapshot of design section 5.10, through two
# catalog nodes of one table: the server, and `clickhouse-local` with the same Keeper and object storage (as in
# `05989_scmt_catalog_tailing_two_nodes`), which publishes its reader positions every 200 ms.
#  - Read-your-writes across nodes: the position an insert on the second node reaches, passed to the server as
#    `scmt_min_catalog_version`, makes the server read the inserted rows, however far behind it is.
#  - A running query pins the catalog position (design section 5.9): while it runs, the second node's reader node
#    `T/readers/<id>` keeps `pinned` at the query's position while `applied` moves on, and `bucket_map_epoch` at the
#    epoch of the map the query uses; once the query ends, `pinned` follows `applied`.
#  - A blob missing on read fails the query with the retryable `SCMT_BLOB_MISSING` and never marks the part broken.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

disk_name="${CLICKHOUSE_TEST_UNIQUE_NAME}_scmt"
disk_path="${CLICKHOUSE_DISKS_FILES%/}/${CLICKHOUSE_TEST_UNIQUE_NAME}_scmt_blobs/"
disk_definition="disk = disk(name = '${disk_name}', type = 'object_storage', object_storage_type = 'local_blob_storage', metadata_type = 'local', path = '${disk_path}')"
table_definition="(k UInt64, src String) ENGINE = SharedCatalogMergeTree ORDER BY k SETTINGS ${disk_definition}"

node_dir="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_scmt_node2"
node2_id="${CLICKHOUSE_TEST_UNIQUE_NAME}-node2"
sessions_root="/clickhouse/scmt_test_sessions_${CLICKHOUSE_TEST_UNIQUE_NAME}"
keeper_client=()
rm -rf "$node_dir" "$disk_path"

node2_job=""
function cleanup()
{
    if [ -n "$node2_job" ]; then
        kill "$node2_job" 2>/dev/null ||:
        wait "$node2_job" 2>/dev/null ||:
    fi
    [ ${#keeper_client[@]} -gt 0 ] && "${keeper_client[@]}" -q "rmr '${sessions_root}'" >/dev/null 2>&1
    rm -rf "$node_dir" "$disk_path"
}
trap cleanup EXIT

# The reads of the missing-blob check must reach the object storage, not a cache of the server. The columns cache is
# pinned off as well: the randomized `use_columns_cache = 1` serves `src` from the read before the blob is removed.
server_settings="use_query_cache = 0, use_uncompressed_cache = 0, use_page_cache_for_disks_without_file_cache = 0, use_page_cache_for_object_storage = 0, use_columns_cache = 0"

$CLICKHOUSE_CLIENT -q "
    DROP TABLE IF EXISTS scmt_rp;
    CREATE TABLE scmt_rp ${table_definition};
    INSERT INTO scmt_rp SELECT number, 'server' FROM numbers(50);
"

uuid=$($CLICKHOUSE_CLIENT -q "SELECT uuid FROM system.tables WHERE database = currentDatabase() AND name = 'scmt_rp'")
readers_path="/clickhouse/scmt/tables/${uuid}/readers"
node2_definition=$($CLICKHOUSE_CLIENT -q "SHOW CREATE TABLE scmt_rp FORMAT TSVRaw" \
    | sed -e 's/^CREATE TABLE [^ (]*//' -e "s|disk = disk([^)]*)|${disk_definition}|")
keeper_host=$($CLICKHOUSE_CLIENT -q "SELECT host FROM system.zookeeper_connection WHERE name = 'default'")
keeper_port=$($CLICKHOUSE_CLIENT -q "SELECT port FROM system.zookeeper_connection WHERE name = 'default'")
# The test configuration enables Keeper authentication at random (`zookeeper_auth.xml`), and the catalog is then not
# readable without it: the Keeper clients of the test use the same identity whenever the server does. The probe runs
# without `CLICKHOUSE_KEEPER_IDENTITY`, which `clickhouse-test` exports from the server config and `keeper-client`
# uses: with it, the probe never fails, and the `clickhouse-local` nodes of the test would connect without identity.
keeper_identity=""
env -u CLICKHOUSE_KEEPER_IDENTITY ${CLICKHOUSE_BINARY} keeper-client --host "$keeper_host" --port "$keeper_port" -q "ls '/clickhouse/scmt'" 2>&1 | grep -q "Not authenticated" && keeper_identity="clickhouse:withauth"
keeper_client=(${CLICKHOUSE_BINARY} keeper-client --host "$keeper_host" --port "$keeper_port")
[ -n "$keeper_identity" ] && keeper_client+=(--identity "$keeper_identity")
identity_xml=""
[ -n "$keeper_identity" ] && identity_xml="<identity>${keeper_identity}</identity>"

mkdir -p "$node_dir"
# `sessions_path` is private to the test: every `clickhouse-local` has the same all-zero server UUID, so concurrent
# copies of the test would share one session node under the default `/clickhouse/sessions`, and the copies that create
# it at the same time fail with `Node exists`.
cat > "$node_dir/config.xml" <<EOF
<clickhouse>
    <zookeeper>
        <node>
            <host>${keeper_host}</host>
            <port>${keeper_port}</port>
        </node>
        ${identity_xml}
        <sessions_path>${sessions_root}</sessions_path>
    </zookeeper>
    <shared_catalog>
        <node_id>${node2_id}</node_id>
        <reader_position_update_interval_ms>200</reader_position_update_interval_ms>
    </shared_catalog>
    <custom_local_disks_base_directory>${CLICKHOUSE_DISKS_FILES}</custom_local_disks_base_directory>
</clickhouse>
EOF

# One start of the second node: attaches the table to the catalog by its UUID and runs the queries.
function node2()
{
    local data_dir="$node_dir/data_$RANDOM$RANDOM"
    ${CLICKHOUSE_BINARY} local --config-file "$node_dir/config.xml" --path "$data_dir" -q "
        CREATE DATABASE d ENGINE = Atomic;
        ATTACH TABLE d.scmt_rp UUID '${uuid}' ${node2_definition};
        SET async_insert = 0, insert_keeper_fault_injection_probability = 0;
        $1"
    rm -rf "$data_dir"
}

# The reader nodes of the table as `node pinned applied bucket_map_epoch incarnation` (protocol Appendix A: a format byte, the
# node as a length-prefixed string, then the incarnation and the three positions as LEB128 varints).
function readers()
{
    $CLICKHOUSE_CLIENT -q "SELECT hex(value) FROM system.zookeeper WHERE path = '${readers_path}'" | python3 -c '
import sys
for line in sys.stdin:
    data = bytes.fromhex(line.strip())
    pos = 1
    def varint():
        global pos
        result, shift = 0, 0
        while True:
            byte = data[pos]
            pos += 1
            result |= (byte & 0x7F) << shift
            shift += 7
            if byte < 0x80:
                return result
    length = varint()
    node = data[pos:pos + length].decode()
    pos += length
    incarnation, pinned, applied, epoch = varint(), varint(), varint(), varint()
    print(node, pinned, applied, epoch, incarnation)
'
}

# Waits until the reader node of the second node satisfies a condition on `pinned`, `applied`, `epoch`, and prints
# `pinned applied epoch`.
function wait_node2_reader()
{
    local condition=$1 line=""
    for _ in $(seq 1 600); do
        # The latest start of the second node: an earlier process may not have removed its reader node yet.
        line=$(readers | awk -v node="$node2_id" '$1 == node' | sort -n -k5 | tail -n1 | awk '{print $2, $3, $4}')
        if [ -n "$line" ]; then
            read -r pinned applied epoch <<< "$line"
            if eval "$condition"; then
                echo "$line"
                return
            fi
        fi
        sleep 0.1
    done
    echo "timeout waiting for '$condition', last: '$line'"
}

echo "-- read-your-writes across nodes: the server reads at the position of the second node's insert"
position=$(node2 "INSERT INTO d.scmt_rp SELECT 100 + number, 'node2' FROM numbers(5); SELECT scmtCatalogPosition('d', 'scmt_rp');")
# The trivial count from the working set first, then a read.
$CLICKHOUSE_CLIENT -q "SELECT count() FROM scmt_rp SETTINGS scmt_min_catalog_version = ${position}, optimize_trivial_count_query = 1"
$CLICKHOUSE_CLIENT -q "SELECT src, count(), sum(k) FROM scmt_rp GROUP BY src ORDER BY src SETTINGS scmt_min_catalog_version = ${position}"

echo "-- a running query on the second node keeps its reader's pinned position"
# The second node starts at the tip, which is the position of its own insert: the server commits nothing until the
# reader shows the pin. The query sleeps 0.3 s for each of its 55 rows, about 16 seconds.
# Keep the process (and its ephemeral reader node) alive after the query without holding a pin on `d.scmt_rp`,
# so `wait_node2_reader` can observe `pinned` catching up even under heavy parallel load; stop it right after.
node2_keepalive_dir="$node_dir/data_keepalive"
${CLICKHOUSE_BINARY} local --config-file "$node_dir/config.xml" --path "$node2_keepalive_dir" -q "
    CREATE DATABASE d ENGINE = Atomic;
    ATTACH TABLE d.scmt_rp UUID '${uuid}' ${node2_definition};
    SET async_insert = 0, insert_keeper_fault_injection_probability = 0;
    SELECT sleepEachRow(0.3) FROM d.scmt_rp SETTINGS max_threads = 1, function_sleep_max_microseconds_per_block = 60000000 FORMAT Null;
    SELECT sleepEachRow(0.2) FROM numbers(600) SETTINGS max_threads = 1, max_block_size = 1 FORMAT Null;" &
node2_job=$!
read -r pinned_at_start _ _ <<< "$(wait_node2_reader '[ "$pinned" -eq '"$position"' ]')"
echo "pinned at the query's position: $([ "$pinned_at_start" == "$position" ] && echo 1 || echo "0 ($pinned_at_start, expected $position)")"

$CLICKHOUSE_CLIENT -q "INSERT INTO scmt_rp SELECT 200 + number, 'server' FROM numbers(3)"
$CLICKHOUSE_CLIENT -q "INSERT INTO scmt_rp SELECT 300 + number, 'server' FROM numbers(3)"
new_position=$($CLICKHOUSE_CLIENT -q "SELECT scmtCatalogPosition(currentDatabase(), 'scmt_rp')")
read -r pinned applied epoch <<< "$(wait_node2_reader '[ "$applied" -ge '"$new_position"' ]')"
server_epoch=$($CLICKHOUSE_CLIENT -q "SELECT any(epoch) FROM system.bucket_map WHERE database = currentDatabase() AND table = 'scmt_rp'")
echo "while the query runs: pinned stays at the query's position: $([ "$pinned" == "$position" ] && echo 1 || echo "0 ($pinned)")," \
    "applied moved past it: $([ "$applied" -gt "$pinned" ] && echo 1 || echo 0)," \
    "bucket_map_epoch is the epoch of the map: $([ "$epoch" == "$server_epoch" ] && echo 1 || echo "0 ($epoch, $server_epoch)")"

read -r pinned applied _ <<< "$(wait_node2_reader '[ "$pinned" -ge '"$new_position"' ]')"
echo "after the query: pinned follows applied: $([ "$pinned" == "$applied" ] && echo 1 || echo "0 ($pinned, $applied)")"
kill "$node2_job" 2>/dev/null ||:
wait "$node2_job" 2>/dev/null ||:
node2_job=""
rm -rf "$node2_keepalive_dir"

echo "-- a missing blob: a retryable error, the part is not broken"
$CLICKHOUSE_CLIENT -q "SELECT src, count(), sum(k) FROM scmt_rp GROUP BY src ORDER BY src SETTINGS ${server_settings}"
active_before=$($CLICKHOUSE_CLIENT -q "SELECT groupArray(name) FROM (SELECT name FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_rp' AND active ORDER BY name)")
# The blobs are in one directory per blobset; the manifests and journals are under `scmt/`.
find "$disk_path" -mindepth 1 -maxdepth 1 -type d ! -name scmt -exec rm -rf {} +
$CLICKHOUSE_CLIENT -q "SELECT sum(cityHash64(src)) FROM scmt_rp SETTINGS ${server_settings}" 2>&1 | grep -o -m1 "SCMT_BLOB_MISSING"
active_after=$($CLICKHOUSE_CLIENT -q "SELECT groupArray(name) FROM (SELECT name FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_rp' AND active ORDER BY name)")
echo "same active parts: $([ "$active_before" == "$active_after" ] && echo 1 || echo "0 ($active_before, $active_after)")"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.detached_parts WHERE database = currentDatabase() AND table = 'scmt_rp'"

$CLICKHOUSE_CLIENT -q "DROP TABLE scmt_rp"
rm -rf "$node_dir" "$disk_path"
