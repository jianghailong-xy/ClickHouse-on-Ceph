#!/usr/bin/env bash
# Tags: no-ordinary-database, no-fasttest, no-parallel
# no-fasttest: needs Keeper.
# no-parallel: arms a server-global failpoint, which the applier of a concurrent test's table would hit instead.
#
# P1.8 (with the end-to-end coverage of the catalog log applier of P1.4): two catalog nodes share the catalog of one
# `SharedCatalogMergeTree` table. The server is one node; `clickhouse-local`, with the same Keeper and the same object
# storage, is the other one, and attaches the table by its UUID. A commit on either node becomes visible on the other
# one through the catalog log, every start (`ATTACH TABLE`, a new `clickhouse-local` process) builds the same parts
# from the catalog, and the applier catches up after a Keeper fault in the middle of a group.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# Both nodes must address the same objects. The path of `local_disk_2` is relative to the working directory of the
# server, which the test cannot know, so the table uses a custom disk with an absolute path, the same on both nodes.
disk_name="${CLICKHOUSE_TEST_UNIQUE_NAME}_scmt"
disk_path="${CLICKHOUSE_DISKS_FILES%/}/${CLICKHOUSE_TEST_UNIQUE_NAME}_scmt_blobs/"
disk_definition="disk = disk(name = '${disk_name}', type = 'object_storage', object_storage_type = 'local_blob_storage', metadata_type = 'local', path = '${disk_path}')"
table_definition="(k UInt64, src String) ENGINE = SharedCatalogMergeTree ORDER BY k SETTINGS ${disk_definition}"

node_dir="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_scmt_node2"
rm -rf "$node_dir" "$disk_path"

$CLICKHOUSE_CLIENT -q "
    DROP TABLE IF EXISTS scmt_two;
    CREATE TABLE scmt_two ${table_definition};
    INSERT INTO scmt_two SELECT number, 'server' FROM numbers(10);
"

uuid=$($CLICKHOUSE_CLIENT -q "SELECT uuid FROM system.tables WHERE database = currentDatabase() AND name = 'scmt_two'")
# The second node must define the table as the catalog does (the server's definition can carry randomized settings and
# key directions), so it attaches the server's definition, with the disk, whose parameters `SHOW CREATE` hides.
node2_definition=$($CLICKHOUSE_CLIENT -q "SHOW CREATE TABLE scmt_two FORMAT TSVRaw" \
    | sed -e 's/^CREATE TABLE [^ (]*//' -e "s|disk = disk([^)]*)|${disk_definition}|")
keeper_host=$($CLICKHOUSE_CLIENT -q "SELECT host FROM system.zookeeper_connection WHERE name = 'default'")
keeper_port=$($CLICKHOUSE_CLIENT -q "SELECT port FROM system.zookeeper_connection WHERE name = 'default'")
# The test configuration enables Keeper authentication at random (`zookeeper_auth.xml`), and the catalog is then not
# readable without it: the Keeper clients of the test use the same identity whenever the server does. The probe runs
# without `CLICKHOUSE_KEEPER_IDENTITY`, which `clickhouse-test` exports from the server config and `keeper-client`
# uses: with it, the probe never fails, and the `clickhouse-local` nodes of the test would connect without identity.
keeper_identity=""
env -u CLICKHOUSE_KEEPER_IDENTITY ${CLICKHOUSE_BINARY} keeper-client --host "$keeper_host" --port "$keeper_port" -q "ls '/clickhouse/scmt'" 2>&1 | grep -q "Not authenticated" && keeper_identity="clickhouse:withauth"
identity_xml=""
[ -n "$keeper_identity" ] && identity_xml="<identity>${keeper_identity}</identity>"

mkdir -p "$node_dir"
cat > "$node_dir/config.xml" <<EOF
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
    </shared_catalog>
    <custom_local_disks_base_directory>${CLICKHOUSE_DISKS_FILES}</custom_local_disks_base_directory>
</clickhouse>
EOF

# One start of the second node, with no local state: attaches the table to the existing catalog by its UUID with the
# given definition, which builds its parts from the catalog, then runs the queries.
function node2_with_definition()
{
    rm -rf "$node_dir/data"
    ${CLICKHOUSE_BINARY} local --config-file "$node_dir/config.xml" --path "$node_dir/data" -q "
        CREATE DATABASE d ENGINE = Atomic;
        ATTACH TABLE d.scmt_two UUID '${uuid}' $1;
        SET async_insert = 0, insert_keeper_fault_injection_probability = 0;
        $2"
}

function node2()
{
    node2_with_definition "$node2_definition" "$1"
}

# Waits until the server shows the expected result: the server applies the other node's commits in the background.
function wait_server()
{
    local query=$1 expected=$2 result=""
    for _ in $(seq 1 600); do
        result=$($CLICKHOUSE_CLIENT -q "$query")
        [ "$result" == "$expected" ] && break
        sleep 0.1
    done
    echo "$result"
}

parts_query="SELECT groupArray((name, uuid, rows)) FROM (SELECT name, uuid, rows FROM system.parts WHERE database = %s AND table = 'scmt_two' AND active ORDER BY name)"
# shellcheck disable=SC2059
server_parts_query=$(printf "$parts_query" "currentDatabase()")
# shellcheck disable=SC2059
node2_parts_query=$(printf "$parts_query" "'d'")

echo "-- the second node loads the parts of the server from the catalog"
node2 "SELECT src, count(), sum(k) FROM d.scmt_two GROUP BY src ORDER BY src;"

echo "-- a commit of the second node becomes visible on the server"
node2 "INSERT INTO d.scmt_two SELECT 100 + number, 'node2' FROM numbers(5);"
wait_server "SELECT count() FROM scmt_two" "15"
$CLICKHOUSE_CLIENT -q "SELECT src, count(), sum(k) FROM scmt_two GROUP BY src ORDER BY src"

echo "-- both nodes have the same parts, with the same names and UUIDs"
server_parts=$($CLICKHOUSE_CLIENT -q "$server_parts_query")
node2_parts=$(node2 "$node2_parts_query")
[ "$server_parts" == "$node2_parts" ] && echo "same parts" || echo "different parts: server $server_parts, node2 $node2_parts"

echo "-- a Keeper fault in the middle of a group: the server applies the whole group after a retry"
$CLICKHOUSE_CLIENT -q "SYSTEM ENABLE FAILPOINT scmt_catalog_tailer_fail_mid_group"
node2 "INSERT INTO d.scmt_two SELECT 200 + number, 'node2' FROM numbers(7);"
wait_server "SELECT count() FROM scmt_two" "22"
# The failpoint fires once and then disables itself: 0 shows that the applier did hit the fault.
$CLICKHOUSE_CLIENT -q "SELECT enabled FROM system.fail_points WHERE name = 'scmt_catalog_tailer_fail_mid_group'"
$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT scmt_catalog_tailer_fail_mid_group"
$CLICKHOUSE_CLIENT -q "SELECT src, count(), sum(k) FROM scmt_two GROUP BY src ORDER BY src"

echo "-- a commit of the server becomes visible on a new start of the second node"
$CLICKHOUSE_CLIENT -q "INSERT INTO scmt_two SELECT 300 + number, 'server' FROM numbers(3)"
node2 "SELECT src, count(), sum(k) FROM d.scmt_two GROUP BY src ORDER BY src;"

echo "-- a node whose definition of the table differs from the catalog's neither reads nor commits"
other_definition="(k UInt64, src String) ENGINE = SharedCatalogMergeTree ORDER BY (src, k) SETTINGS ${disk_definition}"
node2_with_definition "$other_definition" "SELECT count() FROM d.scmt_two;" 2>&1 | grep -o -m1 "METADATA_MISMATCH"
node2_with_definition "$other_definition" "INSERT INTO d.scmt_two VALUES (400, 'other');" 2>&1 | grep -o -m1 "METADATA_MISMATCH"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM scmt_two"

echo "-- DETACH / ATTACH of the server rebuilds the same parts"
server_parts=$($CLICKHOUSE_CLIENT -q "$server_parts_query")
$CLICKHOUSE_CLIENT -q "DETACH TABLE scmt_two"
$CLICKHOUSE_CLIENT -q "ATTACH TABLE scmt_two"
server_parts_after=$($CLICKHOUSE_CLIENT -q "$server_parts_query")
node2_parts=$(node2 "$node2_parts_query")
[ "$server_parts" == "$server_parts_after" ] && echo "same parts after ATTACH" || echo "different parts after ATTACH: $server_parts, $server_parts_after"
[ "$server_parts_after" == "$node2_parts" ] && echo "same parts on both nodes" || echo "different parts: server $server_parts_after, node2 $node2_parts"
$CLICKHOUSE_CLIENT -q "SELECT src, count(), sum(k) FROM scmt_two GROUP BY src ORDER BY src"

$CLICKHOUSE_CLIENT -q "DROP TABLE scmt_two"
rm -rf "$node_dir" "$disk_path"
