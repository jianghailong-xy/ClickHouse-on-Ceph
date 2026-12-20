#!/usr/bin/env bash
# Tags: no-ordinary-database, no-fasttest, no-parallel
# no-ordinary-database: `SharedCatalogMergeTree` requires a table UUID.
# no-fasttest: needs Keeper.
# no-parallel: arms server-global failpoints that pause the next commit, whichever table it is on.
#
# P2.7: `ALTER` of a `SharedCatalogMergeTree` table that two nodes serve (design section 9.2, protocol section 7.10). The
# second node is a `clickhouse-local`.
#  - Concurrent `ALTER`s are serialized: the one that loses is checked and planned again on the new metadata.
#  - An insert, a merge or a mutation that started with the old layout is not committed after a layout-changing `ALTER`; a
#    metadata-only `ALTER` disturbs none of them.
#  - Every node takes the metadata from the catalog, also one that attaches the table with an old definition.
#  - `alter_sync = 2` waits until every reader of the table uses the new metadata.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# Both nodes must address the same objects, so the table uses a custom disk with an absolute path (see 05989).
disk_name="${CLICKHOUSE_TEST_UNIQUE_NAME}_alt"
disk_path="${CLICKHOUSE_DISKS_FILES%/}/${CLICKHOUSE_TEST_UNIQUE_NAME}_alt_blobs/"
disk_definition="disk = disk(name = '${disk_name}', type = 'object_storage', object_storage_type = 'local_blob_storage', metadata_type = 'local', path = '${disk_path}')"
node_dir="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_alt_node2"
rm -rf "$node_dir" "$disk_path"
mkdir -p "$node_dir"

failpoints="scmt_alter_after_basis scmt_insert_after_intent scmt_merge_after_claim scmt_mutation_after_basis"
cleanup()
{
    for failpoint in $failpoints; do
        $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT ${failpoint}" >/dev/null 2>&1 || true
    done
    # Let the second node end if the test stopped in the middle.
    for fifo in "$node_dir"/resume "$node_dir"/finish; do
        [ -p "$fifo" ] && timeout 1 bash -c "echo x > '$fifo'" 2>/dev/null
    done
    wait
    $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS scmt_alt SYNC" >/dev/null 2>&1 || true
    rm -rf "$node_dir" "$disk_path"
}
trap cleanup EXIT

SETTINGS="--async_insert=0 --max_insert_threads=1 --optimize_on_insert=0 --insert_keeper_fault_injection_probability=0 --scmt_keeper_fault_injection_probability=0 --mutations_sync=1 --alter_sync=1 --optimize_throw_if_noop=0"

function q()
{
    $CLICKHOUSE_CLIENT $SETTINGS -q "$1"
}

q "DROP TABLE IF EXISTS scmt_alt SYNC"
q "CREATE TABLE scmt_alt (k UInt64, a UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k SETTINGS ${disk_definition}, merges_executor = 'local'" || exit 1
uuid=$(q "SELECT uuid FROM system.tables WHERE database = currentDatabase() AND name = 'scmt_alt'")
root="/clickhouse/scmt/tables/${uuid}"

# The definition of the table before any `ALTER`: the second node attaches the table with it every time.
node2_definition=$(q "SHOW CREATE TABLE scmt_alt FORMAT TSVRaw" \
    | sed -e 's/^CREATE TABLE [^ (]*//' -e "s|disk = disk([^)]*)|${disk_definition}|")
keeper_host=$(q "SELECT host FROM system.zookeeper_connection WHERE name = 'default'")
keeper_port=$(q "SELECT port FROM system.zookeeper_connection WHERE name = 'default'")
# The identity of the Keeper client, if the server uses one (see 05989).
keeper_identity=""
env -u CLICKHOUSE_KEEPER_IDENTITY ${CLICKHOUSE_BINARY} keeper-client --host "$keeper_host" --port "$keeper_port" -q "ls '/clickhouse'" 2>&1 | grep -q "Not authenticated" && keeper_identity="clickhouse:withauth"
identity_xml=""
[ -n "$keeper_identity" ] && identity_xml="<identity>${keeper_identity}</identity>"
cat > "$node_dir/config.xml" <<XML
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
XML

function node2()
{
    rm -rf "$node_dir/data"
    ${CLICKHOUSE_BINARY} local --config-file "$node_dir/config.xml" --path "$node_dir/data" -q "
        CREATE DATABASE d ENGINE = Atomic;
        ATTACH TABLE d.scmt_alt UUID '${uuid}' ${node2_definition};
        SET async_insert = 0, insert_keeper_fault_injection_probability = 0, scmt_keeper_fault_injection_probability = 0, mutations_sync = 0, alter_sync = 0;
        $1"
}

# The versions of `T/metadata`, `T/layout_version` and `T/mutation_fence`.
function versions()
{
    q "SELECT anyIf(version, name = 'metadata'), anyIf(version, name = 'layout_version'), anyIf(version, name = 'mutation_fence') FROM system.zookeeper WHERE path = '${root}'"
}

function columns()
{
    q "SELECT groupArray(name || ' ' || type) FROM (SELECT name, type FROM system.columns WHERE database = currentDatabase() AND table = 'scmt_alt' ORDER BY position)"
}

# Pauses the server's query `$2` at the failpoint `$1` while the second node runs `$3`. Prints the error of the query, if any.
function while_paused()
{
    q "SYSTEM ENABLE FAILPOINT $1"
    $CLICKHOUSE_CLIENT $SETTINGS -q "$2" > "$node_dir/paused.out" 2>&1 &
    local pid=$!
    q "SYSTEM WAIT FAILPOINT $1 PAUSE"
    node2 "$3"
    q "SYSTEM NOTIFY FAILPOINT $1"
    wait "$pid" && echo "the query succeeded" || { grep -o -m1 -E "ABORTED|DUPLICATE_COLUMN|NO_SUCH_COLUMN_IN_TABLE|UNKNOWN_IDENTIFIER|NOT_FOUND_COLUMN_IN_BLOCK|NO_SUCH_COLUMN_IN_TABLE|THERE_IS_NO_COLUMN|CANNOT_ASSIGN_ALTER|LOGICAL_ERROR" "$node_dir/paused.out" | head -1; }
}

q "INSERT INTO scmt_alt SELECT number, 1 FROM numbers(10)"

echo "-- an ALTER of the other node: the server has the new columns, and the node keeps none of its own"
node2 "ALTER TABLE d.scmt_alt ADD COLUMN b UInt64 DEFAULT k * 2; INSERT INTO d.scmt_alt VALUES (100, 1, 5);"
columns
q "SELECT count(), sum(b) FROM scmt_alt"
node2 "SELECT count(), sum(b) FROM d.scmt_alt;"

echo "-- concurrent ALTERs: both are applied"
while_paused scmt_alter_after_basis "ALTER TABLE scmt_alt ADD COLUMN c UInt8 DEFAULT 3" "ALTER TABLE d.scmt_alt ADD COLUMN d UInt8 DEFAULT 4;"
columns
versions
echo "-- concurrent ALTERs that add the same column: the second one is refused"
while_paused scmt_alter_after_basis "ALTER TABLE scmt_alt ADD COLUMN e UInt8" "ALTER TABLE d.scmt_alt ADD COLUMN e String;"
columns
versions

echo "-- an insert that wrote its part before an ALTER that changes the layout is refused"
while_paused scmt_insert_after_intent "INSERT INTO scmt_alt (k, a) VALUES (200, 1)" "ALTER TABLE d.scmt_alt MODIFY COLUMN a String;"
q "SELECT count() FROM scmt_alt"
q "INSERT INTO scmt_alt (k, a) VALUES (200, '1')"
echo "-- and not before a metadata-only ALTER"
while_paused scmt_insert_after_intent "INSERT INTO scmt_alt (k, a) VALUES (201, '1')" "ALTER TABLE d.scmt_alt COMMENT COLUMN a 'a comment';"
q "SELECT count(), countIf(a = '1') FROM scmt_alt"

echo "-- a merge of the old layout is not committed after an ALTER that changes the layout"
while_paused scmt_merge_after_claim "OPTIMIZE TABLE scmt_alt FINAL" "ALTER TABLE d.scmt_alt DROP COLUMN e;"
q "OPTIMIZE TABLE scmt_alt FINAL"
q "SELECT count(), countIf(a = '1'), sum(b), sum(c), sum(d) FROM scmt_alt"
q "SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_alt' AND active"
q "SELECT groupArray(column) FROM (SELECT DISTINCT column FROM system.parts_columns WHERE database = currentDatabase() AND table = 'scmt_alt' AND active ORDER BY column)"

echo "-- a mutation is checked again on the metadata of a concurrent ALTER"
while_paused scmt_mutation_after_basis "ALTER TABLE scmt_alt UPDATE d = 5 WHERE 1" "ALTER TABLE d.scmt_alt DROP COLUMN d;"
while_paused scmt_mutation_after_basis "ALTER TABLE scmt_alt UPDATE c = 5 WHERE 1" "ALTER TABLE d.scmt_alt ADD COLUMN f UInt8;"
q "SELECT count(), sum(c) FROM scmt_alt"
q "SELECT count() FROM system.columns WHERE database = currentDatabase() AND table = 'scmt_alt' AND name = 'd'"

echo "-- a mutation committed before a conversion: as with MergeTree, it runs with the metadata of the conversion"
q "DROP TABLE IF EXISTS mt_alt SYNC"
q "CREATE TABLE mt_alt (k UInt64, c UInt8) ENGINE = MergeTree ORDER BY k"
q "INSERT INTO mt_alt SELECT k, 200 FROM scmt_alt"
q "ALTER TABLE scmt_alt UPDATE c = 200 WHERE 1"
for table in scmt_alt mt_alt; do
    q "SYSTEM STOP MERGES ${table}"
    q "ALTER TABLE ${table} UPDATE c = c + 100 WHERE 1 SETTINGS mutations_sync = 0"
    q "ALTER TABLE ${table} MODIFY COLUMN c UInt16 SETTINGS alter_sync = 0, mutations_sync = 0"
    q "SYSTEM START MERGES ${table}"
    q "ALTER TABLE ${table} UPDATE c = c + 1 WHERE 1"
    echo "${table}: $(q "SELECT groupUniqArray(c) FROM ${table}")"
done
q "DROP TABLE mt_alt SYNC"

echo "-- the server was away during an ALTER: it starts with its old definition"
q "DETACH TABLE scmt_alt SYNC"
node2 "ALTER TABLE d.scmt_alt RENAME COLUMN f TO g, MODIFY COMMENT 'altered';"
q "ATTACH TABLE scmt_alt"
for _ in $(seq 600); do
    [ "$(q "SELECT count() FROM system.columns WHERE database = currentDatabase() AND table = 'scmt_alt' AND name = 'g'")" == "1" ] && break
    sleep 0.1
done
columns
q "SELECT comment FROM system.tables WHERE database = currentDatabase() AND name = 'scmt_alt'"
q "SELECT count(), sum(g) FROM scmt_alt"

echo "-- alter_sync = 2 waits for the other node, which does not apply the log"
mkfifo "$node_dir/resume" "$node_dir/finish"
node2 "SELECT count() FROM d.scmt_alt;
    SYSTEM ENABLE FAILPOINT scmt_catalog_tailer_pause_background_apply;
    SELECT 'paused';
    SELECT * FROM file('$node_dir/resume', 'LineAsString', 'line String');
    SYSTEM DISABLE FAILPOINT scmt_catalog_tailer_pause_background_apply;
    SELECT * FROM file('$node_dir/finish', 'LineAsString', 'line String');
    SELECT name FROM system.columns WHERE database = 'd' AND table = 'scmt_alt' AND name = 'h';" > "$node_dir/node2.out" 2>&1 &
node2_pid=$!
until grep -q paused "$node_dir/node2.out" || ! kill -0 "$node2_pid" 2>/dev/null; do sleep 0.1; done
q "ALTER TABLE scmt_alt MODIFY COMMENT 'not waited for' SETTINGS alter_sync = 1"
q "ALTER TABLE scmt_alt MODIFY COMMENT 'waited for' SETTINGS alter_sync = 2, replication_wait_for_inactive_replica_timeout = 1" 2>&1 \
    | grep -o -m1 "1 nodes are behind: ${CLICKHOUSE_TEST_UNIQUE_NAME}-node2" | sed "s/${CLICKHOUSE_TEST_UNIQUE_NAME}-//"
q "SELECT comment FROM system.tables WHERE database = currentDatabase() AND name = 'scmt_alt'"
query_id="${CLICKHOUSE_TEST_UNIQUE_NAME}_${RANDOM}_wait"
$CLICKHOUSE_CLIENT $SETTINGS --query_id "$query_id" -q "ALTER TABLE scmt_alt ADD COLUMN h UInt8 SETTINGS alter_sync = 2, replication_wait_for_inactive_replica_timeout = 300" &
alter_pid=$!
until [ "$(q "SELECT count() FROM system.columns WHERE database = currentDatabase() AND table = 'scmt_alt' AND name = 'h'")" == "1" ]; do sleep 0.1; done
echo "in effect on the server, still waiting: $(q "SELECT count() FROM system.processes WHERE query_id = '${query_id}'")"
echo x > "$node_dir/resume"
wait "$alter_pid" && echo "the ALTER returned"
echo x > "$node_dir/finish"
wait "$node2_pid"
cat "$node_dir/node2.out"

echo "-- concurrent ALTERs, inserts and merges on both nodes"
function alter_in_loop()
{
    for i in $(seq 1 5); do
        q "ALTER TABLE scmt_alt ADD COLUMN x_$1_${i} UInt8 DEFAULT ${i}"
        q "ALTER TABLE scmt_alt MODIFY COLUMN x_$1_${i} UInt16"
    done
}
function insert_in_loop()
{
    for i in $(seq 1 10); do
        # An insert that lost to an `ALTER` is retried, as the exception says.
        until q "INSERT INTO scmt_alt (k) VALUES ($((1000 * $1 + i)))" 2> "$node_dir/insert_$1.err"; do
            grep -q ABORTED "$node_dir/insert_$1.err" || { cat "$node_dir/insert_$1.err"; break; }
        done
    done
}
alter_in_loop 1 & alter_in_loop 2 & insert_in_loop 1 & insert_in_loop 2 &
node2 "ALTER TABLE d.scmt_alt ADD COLUMN y_1 UInt8 DEFAULT 1; INSERT INTO d.scmt_alt (k) VALUES (3000); ALTER TABLE d.scmt_alt ADD COLUMN y_2 UInt8 DEFAULT 2;"
wait
q "OPTIMIZE TABLE scmt_alt FINAL"
q "SELECT count(), sum(x_1_5), sum(x_2_5), sum(y_1), sum(y_2) FROM scmt_alt"
q "SELECT countIf(name LIKE 'x_%' AND type = 'UInt16'), countIf(name LIKE 'y_%') FROM system.columns WHERE database = currentDatabase() AND table = 'scmt_alt'"
q "SELECT count(), min(is_done) FROM system.mutations WHERE database = currentDatabase() AND table = 'scmt_alt' AND command LIKE '%MODIFY COLUMN \`x_%'"
[ "$(q "SELECT groupArray((name, type)) FROM (SELECT name, type FROM system.columns WHERE database = currentDatabase() AND table = 'scmt_alt' ORDER BY position)")" \
    == "$(node2 "SELECT count() FROM d.scmt_alt FORMAT Null; SELECT groupArray((name, type)) FROM (SELECT name, type FROM system.columns WHERE database = 'd' AND table = 'scmt_alt' ORDER BY position);")" ] \
    && echo "the same columns on both nodes"
q "SYSTEM CHECK SCMT CATALOG scmt_alt"
