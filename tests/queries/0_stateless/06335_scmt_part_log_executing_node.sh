#!/usr/bin/env bash
# Tags: no-ordinary-database, no-fasttest
# no-ordinary-database: `SharedCatalogMergeTree` requires a table UUID.
# no-fasttest: needs Keeper.
#
# P6.1: `system.part_log` is written by the node that performed the operation (design section 5.13), and only by it. The
# server is one node, `clickhouse-local` with the same Keeper and the same object storage is the other one. Every part
# that leaves the catalog has exactly one `RemovePart` event, on the node whose commit removed it: the other node had
# the part in memory too, forgets it, and logs nothing.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

disk_name="${CLICKHOUSE_TEST_UNIQUE_NAME}_scmt"
disk_path="${CLICKHOUSE_DISKS_FILES%/}/${CLICKHOUSE_TEST_UNIQUE_NAME}_scmt_blobs/"
disk_definition="disk = disk(name = '${disk_name}', type = 'object_storage', object_storage_type = 'local_blob_storage', metadata_type = 'local', path = '${disk_path}')"
node_dir="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_scmt_node2"
rm -rf "$node_dir" "$disk_path"
mkdir -p "$node_dir"

cleanup()
{
    $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS scmt_log SYNC" >/dev/null 2>&1 || true
    rm -rf "$node_dir" "$disk_path"
}
trap cleanup EXIT

SETTINGS="--async_insert=0 --max_insert_threads=1 --optimize_on_insert=0 --mutations_sync=2 --optimize_throw_if_noop=1 --insert_keeper_fault_injection_probability=0 --scmt_keeper_fault_injection_probability=0"

function q()
{
    $CLICKHOUSE_CLIENT $SETTINGS -q "$1"
}

# No merge but the ones of `OPTIMIZE`.
q "
    DROP TABLE IF EXISTS scmt_log SYNC;
    CREATE TABLE scmt_log (k UInt64, p UInt8) ENGINE = SharedCatalogMergeTree PARTITION BY p ORDER BY k
    SETTINGS ${disk_definition}, max_bytes_to_merge_at_max_space_in_pool = 0;
" || exit 1

uuid=$(q "SELECT uuid FROM system.tables WHERE database = currentDatabase() AND name = 'scmt_log'")
node2_definition=$(q "SHOW CREATE TABLE scmt_log FORMAT TSVRaw" \
    | sed -e 's/^CREATE TABLE [^ (]*//' -e "s|disk = disk([^)]*)|${disk_definition}|")
keeper_host=$(q "SELECT host FROM system.zookeeper_connection WHERE name = 'default'")
keeper_port=$(q "SELECT port FROM system.zookeeper_connection WHERE name = 'default'")
# The Keeper of the test configuration requires authentication at random (`zookeeper_auth.xml`).
identity_xml=""
env -u CLICKHOUSE_KEEPER_IDENTITY ${CLICKHOUSE_BINARY} keeper-client --host "$keeper_host" --port "$keeper_port" -q "ls '/clickhouse'" 2>&1 \
    | grep -q "Not authenticated" && identity_xml="<identity>clickhouse:withauth</identity>"

cat > "$node_dir/config.xml" <<EOF2
<clickhouse>
    <zookeeper>
        <node>
            <host>${keeper_host}</host>
            <port>${keeper_port}</port>
        </node>
        ${identity_xml}
    </zookeeper>
    <shared_catalog>
        <node_id>${CLICKHOUSE_TEST_UNIQUE_NAME}-node2</node_id>
        <scheduler_eligible>0</scheduler_eligible>
    </shared_catalog>
    <part_log>
        <database>system</database>
        <table>part_log</table>
    </part_log>
    <custom_local_disks_base_directory>${CLICKHOUSE_DISKS_FILES}</custom_local_disks_base_directory>
</clickhouse>
EOF2

# One start of the second node, with no local state and an empty `system.part_log`.
function node2()
{
    rm -rf "$node_dir/data"
    ${CLICKHOUSE_BINARY} local --config-file "$node_dir/config.xml" --path "$node_dir/data" -q "
        CREATE DATABASE d ENGINE = Atomic;
        ATTACH TABLE d.scmt_log UUID '${uuid}' ${node2_definition};
        SET async_insert = 0, optimize_on_insert = 0, insert_keeper_fault_injection_probability = 0, scmt_keeper_fault_injection_probability = 0;
        $1"
}

function wait_for()
{
    local query=$1 expected=$2 result=""
    for _ in $(seq 1 600); do
        result=$(q "$query")
        [ "$result" == "$expected" ] && break
        sleep 0.1
    done
    echo "$result"
}

log_columns="event_type, count(), uniqExact(part_name), sum(rows), min(size_in_bytes > 0), groupUniqArray(partition), countIf(error != 0)"
function server_log()
{
    q "SYSTEM FLUSH LOGS part_log"
    q "SELECT ${log_columns} FROM system.part_log WHERE table_uuid = '${uuid}' AND partition_id = '$1' AND event_type NOT IN ('MergePartsStart', 'MutatePartStart') GROUP BY event_type ORDER BY event_type"
}
node2_log="SYSTEM FLUSH LOGS part_log; SELECT ${log_columns} FROM system.part_log WHERE table_uuid = '${uuid}' GROUP BY event_type ORDER BY event_type;"

echo "-- 1. the server merges and mutates, while the other node has the sources in memory"
for k in 1 2 3; do
    q "INSERT INTO scmt_log SELECT number, 1 FROM numbers(10)"
done
mkfifo "$node_dir/continue"
node2 "
    SELECT 'node2 has active parts:', count() FROM system.parts WHERE table = 'scmt_log' AND active;
    SELECT 'started' INTO OUTFILE '$node_dir/started';
    SELECT * FROM file('$node_dir/continue', LineAsString, 'line String');
    SYSTEM SYNC REPLICA d.scmt_log;
    SELECT 'node2 reads', count(), sum(k) FROM d.scmt_log;
    SELECT 'node2 has parts in memory:', count() FROM system.parts WHERE table = 'scmt_log';
    SELECT 'log of node2:';
    ${node2_log}
" > "$node_dir/out" 2>&1 &
node2_pid=$!
for _ in $(seq 1 600); do
    [ -s "$node_dir/started" ] && break
    kill -0 "$node2_pid" 2>/dev/null || break
    sleep 0.1
done
q "OPTIMIZE TABLE scmt_log PARTITION 1 FINAL"
q "ALTER TABLE scmt_log DELETE WHERE k = 0"
echo "go on" > "$node_dir/continue"
wait "$node2_pid"
cat "$node_dir/out"
echo "log of the server:"
server_log 1

echo "-- 2. the other node drops a partition, and the server, which has the part in memory, applies it"
q "INSERT INTO scmt_log SELECT number, 2 FROM numbers(20)"
node2 "ALTER TABLE d.scmt_log DROP PARTITION 2; ${node2_log}"
echo "parts in the memory of the server: $(wait_for "SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_log' AND partition = '2'" 0)"
server_log 2

echo "-- 3. the other node inserts, and the server drops the part, the partition, and all"
node2 "INSERT INTO d.scmt_log SELECT number, 3 FROM numbers(30); INSERT INTO d.scmt_log SELECT number, 3 FROM numbers(5); INSERT INTO d.scmt_log SELECT number, 4 FROM numbers(40); ${node2_log}"
wait_for "SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_log' AND active AND partition IN ('3', '4')" 3
part=$(q "SELECT name FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_log' AND active AND partition = '3' AND rows = 5")
q "ALTER TABLE scmt_log DROP PART '${part}'"
server_log 3
q "ALTER TABLE scmt_log DROP PARTITION 3"
server_log 3
q "TRUNCATE TABLE scmt_log"
server_log 4
echo "-- the parts of partition 1 are removed once each"
q "SELECT count(), uniqExact(part_name) FROM system.part_log WHERE table_uuid = '${uuid}' AND partition_id = '1' AND event_type = 'RemovePart'"
q "SYSTEM CHECK SCMT CATALOG scmt_log"
