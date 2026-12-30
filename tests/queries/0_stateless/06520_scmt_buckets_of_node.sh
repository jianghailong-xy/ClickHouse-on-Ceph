#!/usr/bin/env bash
# Tags: no-ordinary-database, no-fasttest
# no-fasttest: needs Keeper.
#
# P4.2: the bucket map gives each of two nodes half of the buckets of a table. One part has rows of all buckets, so both nodes have all parts: each of them
# returns exact results for the whole table, can read the buckets of the other one, and the buckets of both nodes together are the table.
# The server is one node; `clickhouse-local`, with the same Keeper and the same object storage, is the other one.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# Both nodes must address the same objects, so the table has a disk with an absolute path.
disk_name="${CLICKHOUSE_TEST_UNIQUE_NAME}_scmt"
disk_path="${CLICKHOUSE_DISKS_FILES%/}/${CLICKHOUSE_TEST_UNIQUE_NAME}_scmt_blobs/"
disk_definition="disk = disk(name = '${disk_name}', type = 'object_storage', object_storage_type = 'local_blob_storage', metadata_type = 'local', path = '${disk_path}')"
node_dir="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_scmt_node2"
rm -rf "$node_dir" "$disk_path"
SETTINGS="--async_insert=0 --max_insert_threads=1 --optimize_throw_if_noop=1 --insert_keeper_fault_injection_probability=0 --scmt_keeper_fault_injection_probability=0"

function q()
{
    $CLICKHOUSE_CLIENT $SETTINGS -q "$1"
}

keeper_host=$(q "SELECT host FROM system.zookeeper_connection WHERE name = 'default'")
keeper_port=$(q "SELECT port FROM system.zookeeper_connection WHERE name = 'default'")
# The test configuration enables Keeper authentication at random (`zookeeper_auth.xml`): the second node uses the same identity.
keeper_identity=""
env -u CLICKHOUSE_KEEPER_IDENTITY ${CLICKHOUSE_BINARY} keeper-client --host "$keeper_host" --port "$keeper_port" -q "ls '/clickhouse'" 2>&1 | grep -q "Not authenticated" \
    && keeper_identity="<identity>clickhouse:withauth</identity>"
mkdir -p "$node_dir"
# The default of the sharding key for the tables of this node must have no effect: a table has the key that its statement names.
cat > "$node_dir/config.xml" <<EOF2
<clickhouse>
    <zookeeper><node><host>${keeper_host}</host><port>${keeper_port}</port></node>${keeper_identity}</zookeeper>
    <shared_catalog><node_id>${CLICKHOUSE_TEST_UNIQUE_NAME}-node2</node_id></shared_catalog>
    <merge_tree><sharding_key>id</sharding_key></merge_tree>
    <custom_local_disks_base_directory>${CLICKHOUSE_DISKS_FILES}</custom_local_disks_base_directory>
</clickhouse>
EOF2

function uuid_of()
{
    q "SELECT uuid FROM system.tables WHERE database = currentDatabase() AND name = '$1'"
}

# The definition of a table of the server for the second node, with the disk, whose parameters `SHOW CREATE` hides.
function definition_of()
{
    q "SHOW CREATE TABLE $1 FORMAT TSVRaw" | sed -e 's/^CREATE TABLE [^ (]*//' -e "s|disk = disk([^)]*)|${disk_definition}|"
}

# One start of the second node, without local state: attaches a table to its catalog with a definition, then runs the queries.
function node2() # table, definition, queries
{
    rm -rf "$node_dir/data"
    # shellcheck disable=SC2086
    ${CLICKHOUSE_BINARY} local --config-file "$node_dir/config.xml" --path "$node_dir/data" $SETTINGS -q "
        CREATE DATABASE d ENGINE = Atomic;
        USE d;
        ATTACH TABLE d.$1 UUID '$(uuid_of "$1")' $2;
        $3" 2>&1
}

# Replaces the map of a table in the catalog (the bytes of protocol Appendix A: format version 1, kind `M`, epoch, nil change ID, the shards with
# their replicas, the buckets with the index of their shard), and loads it.
function set_map() # table, epoch, SQL expressions of the shards and of the buckets
{
    q "
        INSERT INTO system.zookeeper (name, path, value)
            SELECT 'bucket_map', concat('/clickhouse/scmt/tables/$(uuid_of "$1")'), concat(char(1), 'M', char($2), repeat(char(0), 16), $3, $4);
        DETACH TABLE $1 SYNC;
        ATTACH TABLE $1;
    "
}

q "
    CREATE TABLE scmt_nodes (user UInt64, id UInt64, d Date) ENGINE = SharedCatalogMergeTree PARTITION BY toYYYYMM(d) ORDER BY (sipHash64(user), id)
        SETTINGS sharding_key = 'user', bucket_count = 4, max_bytes_to_merge_at_max_space_in_pool = 1, ${disk_definition};
    INSERT INTO scmt_nodes SELECT number % 700, number, toDate('2026-11-15') + INTERVAL number % 2 MONTH FROM numbers(10000);
    INSERT INTO scmt_nodes SELECT number % 700, number, toDate('2026-11-15') + INTERVAL number % 2 MONTH FROM numbers(10000, 10000);
"
# The name of the reader node of a server is its node ID, `-` and 16 digits.
name1=$(q "SELECT substring(name, 1, length(name) - 17) FROM system.zookeeper WHERE path = '/clickhouse/scmt/tables/$(uuid_of scmt_nodes)/readers'")
name2="${CLICKHOUSE_TEST_UNIQUE_NAME}-node2"
set_map scmt_nodes 2 "concat(char(2), char(6), 'shard1', char(1), char(${#name1}), '$name1', char(6), 'shard2', char(1), char(${#name2}), '$name2')" "concat(char(4), char(0), char(1), char(0), char(1))"
definition=$(definition_of scmt_nodes)

queries="
    SELECT count(), sum(rows), uniqExact(partition_id) FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_nodes' AND active;
    SELECT total_rows FROM system.tables WHERE database = currentDatabase() AND name = 'scmt_nodes';
    SELECT count() FROM scmt_nodes SETTINGS optimize_trivial_count_query = 1;
    SELECT count(), uniqExact(id), sum(id), min(d), max(d) FROM scmt_nodes SETTINGS optimize_trivial_count_query = 0;
    SELECT 'buckets of the server', count(), sum(id) FROM scmt_nodes SETTINGS scmt_read_buckets = {'scmt_nodes': '0,2'};
    SELECT 'buckets of the second node', count(), sum(id) FROM scmt_nodes SETTINGS scmt_read_buckets = {'scmt_nodes': '1,3'};
"
echo "-- the server has buckets 0 and 2"
q "SELECT epoch, bucket, shard, shard_replicas = ['$name1'], shard_replicas = ['$name2'] FROM system.bucket_map WHERE database = currentDatabase() AND table = 'scmt_nodes' ORDER BY bucket"
q "$queries"
echo "-- the second node has buckets 1 and 3"
node2 scmt_nodes "$definition" "$queries"

echo "-- what one node writes and merges, the other one reads"
node2 scmt_nodes "$definition" "INSERT INTO scmt_nodes SELECT number % 700, number, '2026-11-15' FROM numbers(20000, 1000)"
for _ in $(seq 600); do
    [ "$(q "SELECT count() FROM scmt_nodes")" = "21000" ] && break
    sleep 0.1
done
q "OPTIMIZE TABLE scmt_nodes PARTITION 202611 FINAL"
q "$queries"
q "ALTER TABLE scmt_nodes DROP PARTITION 202612"
node2 scmt_nodes "$definition" "$queries"

echo "-- a node whose statement has another sharding key, or none, neither reads nor commits"
for key in "sharding_key = 'id', " "sharding_key = '(user, id)', " ""; do
    other=${definition//"sharding_key = 'user', "/"$key"}
    [ "$other" = "$definition" ] && echo "the definition has no sharding key: $definition"
    node2 scmt_nodes "$other" "SELECT count() FROM scmt_nodes" | grep -o -m1 "METADATA_MISMATCH"
done
node2 scmt_nodes "$other" "INSERT INTO scmt_nodes VALUES (1, 1, '2026-11-15')" | grep -o -m1 "METADATA_MISMATCH"
q "SELECT count() FROM scmt_nodes"

echo "-- a table without the key is not divided on a node whose configuration has a default for it"
q "CREATE TABLE scmt_undivided (user UInt64, id UInt64) ENGINE = SharedCatalogMergeTree ORDER BY id SETTINGS ${disk_definition}"
q "INSERT INTO scmt_undivided SELECT number, number FROM numbers(10)"
undivided=$(definition_of scmt_undivided)
node2 scmt_undivided "$undivided" "SELECT count(), sum(id) FROM scmt_undivided; SELECT DISTINCT sharding_key, bucket_count FROM system.bucket_map WHERE table = 'scmt_undivided'"
node2 scmt_undivided "$undivided" "SELECT count() FROM scmt_undivided SETTINGS scmt_read_buckets = {'scmt_undivided': '0-255'}" | grep -o -m1 "it has no sharding key"

echo "-- the map is the authority for what the statement does not name: a table of a server with another default of bucket_count"
set_map scmt_undivided 2 "concat(char(1), char(3), 'all', char(0))" "concat(char(16), repeat(char(0), 16))"
q "SELECT DISTINCT bucket_count FROM system.bucket_map WHERE database = currentDatabase() AND table = 'scmt_undivided'"
q "SELECT count(), sum(id) FROM scmt_undivided"
for statement in "MODIFY SETTING bucket_count = 256" "RESET SETTING bucket_count" "MODIFY SETTING shared_bucket_map = 'other'"; do
    echo "$statement: $(q "ALTER TABLE scmt_undivided $statement" 2>&1 | grep -o -m1 "READONLY_SETTING" | head -1)"
done
q "ALTER TABLE scmt_undivided MODIFY SETTING bucket_count = 16"
q "DETACH TABLE scmt_undivided SYNC; ATTACH TABLE scmt_undivided; SELECT count(), sum(id) FROM scmt_undivided"

q "DROP TABLE scmt_nodes SYNC; DROP TABLE scmt_undivided SYNC"
rm -rf "$node_dir" "$disk_path"
