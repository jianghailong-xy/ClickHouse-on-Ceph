#!/usr/bin/env bash
# Tags: no-ordinary-database, no-fasttest, no-parallel
# no-ordinary-database: `SharedCatalogMergeTree` requires a table UUID.
# no-fasttest: needs Keeper.
# no-parallel: arms server-global failpoints, runs GC rounds, and makes the catalog node of the server look dead.
#
# P5.4: `MOVE PARTITION TO TABLE` and garbage collection (design sections 5.7 and 5.9; protocol sections 9.6 and 9.9).
#  1. The target shares the objects of the moved parts and keeps them when the source is gone. A move that had to choose its parts again
#     leaves nothing behind.
#  2. The owner looks dead at each pauseable failpoint: GC abandons and cleans up its operation. If the move did not commit yet, it fails
#     with `SCMT_OPERATION_ABANDONED` and the rows are in the source, otherwise they are in the target.
#  3. A killed statement leaves nothing, and the rows are in the source.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

function disk_definition()
{
    echo "disk = disk(name = '${CLICKHOUSE_TEST_UNIQUE_NAME}_$1', type = 'object_storage', object_storage_type = 'local_blob_storage', metadata_type = 'local', path = '$(disk_path "$1")')"
}
function disk_path()
{
    echo "${CLICKHOUSE_DISKS_FILES%/}/${CLICKHOUSE_TEST_UNIQUE_NAME}_$1_blobs/"
}
rm -rf "$(disk_path one)"

pauses="scmt_op_after_pin scmt_op_after_ref_batch_k scmt_op_before_final_commit scmt_op_after_final_commit scmt_op_between_release_steps"
output="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"

cleanup()
{
    for failpoint in $pauses scmt_node_heartbeat_skip; do
        $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT ${failpoint}" >/dev/null 2>&1 || true
    done
    wait
    for table in src dst {src,dst}_{1,2,3,4,5}; do
        $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS ${table} SYNC" >/dev/null 2>&1 || true
    done
    rm -rf "$(disk_path one)" "$output"*
}
trap cleanup EXIT

SETTINGS="--async_insert=0 --max_insert_threads=1 --optimize_on_insert=0 --insert_keeper_fault_injection_probability=0 --scmt_keeper_fault_injection_probability=0 --insert_deduplicate=0 --alter_partition_verbose_result=0"

function q()
{
    $CLICKHOUSE_CLIENT $SETTINGS -q "$1"
}

# A statement that failed before the failpoint never pauses at it.
function wait_pause()
{
    timeout 60 $CLICKHOUSE_CLIENT -q "SYSTEM WAIT FAILPOINT $1 PAUSE" && return
    echo "$1 is not reached"
    exit 1
}

function gc()
{
    # A server that restarted moments ago is not the GC leader until the session of its previous process expires.
    for _ in $(seq 1 1200); do
        $CLICKHOUSE_CLIENT --send_logs_level=fatal -q "SYSTEM SCMT GC" >/dev/null 2>&1 && return
        sleep 0.1
    done
    echo "No GC round"
}

# Runs GC rounds until the result is `$2`. The first round on a server also deletes what the tests before this one left, which can take
# minutes on a busy disk, so the time limit counts only after 10 rounds.
function wait_for()
{
    local result="" deadline=$((SECONDS + 60)) rounds=0
    while true; do
        result=$(eval "$1")
        [ "$result" == "$2" ] && break
        [ $rounds -ge 10 ] && [ $SECONDS -ge $deadline ] && break
        gc
        rounds=$((rounds + 1))
        sleep 0.1
    done
    echo "$result"
}

function root_of()
{
    echo "/clickhouse/scmt/tables/$(q "SELECT uuid FROM system.tables WHERE database = currentDatabase() AND name = '$1'")"
}

function operations()
{
    q "SELECT count() FROM system.zookeeper WHERE path = '$1/ops'"
}

# The objects of parts, in directories named by a UUID, on the disk `$1`.
function objects()
{
    find "$(disk_path "$1")" -type f -path "*-*-*-*-*/*" ! -path "$(disk_path "$1")scmt/*" 2>/dev/null | wc -l
}

function contents()
{
    q "SELECT count(), sum(k), sum(length(s)) FROM $1" | tr '\t' ' '
}

table_settings="merges_executor = 'local', max_bytes_to_merge_at_max_space_in_pool = 1, old_parts_lifetime = 0, max_parts_per_commit = 1"
q "CREATE TABLE src (k UInt64, p UInt8, s String) ENGINE = SharedCatalogMergeTree PARTITION BY p ORDER BY k SETTINGS $(disk_definition one), ${table_settings}"
q "CREATE TABLE dst AS src"

# Fills the table `$1`.
function fill()
{
    q "INSERT INTO $1 SELECT number, 0, toString(number) FROM numbers(10); INSERT INTO $1 SELECT 10 + number, 0, toString(number) FROM numbers(10)"
}

echo "-- 1. the source is gone"
fill src
q "SYSTEM ENABLE FAILPOINT scmt_op_before_final_commit"
q "ALTER TABLE src MOVE PARTITION 0 TO TABLE dst" &
wait_pause scmt_op_before_final_commit
q "OPTIMIZE TABLE src PARTITION 0 FINAL"
q "SYSTEM DISABLE FAILPOINT scmt_op_before_final_commit"
wait
echo "src: $(contents src), dst: $(contents dst), operations: $(wait_for "operations '$(root_of src)'" 0)"
root="$(root_of src)"
q "DROP TABLE src SYNC"
echo "catalogs of the source: $(wait_for "q \"SELECT count() FROM system.zookeeper WHERE path = '/clickhouse/scmt/tables' AND name = '${root##*/}'\"" 0)"
q "DETACH TABLE dst SYNC"
q "ATTACH TABLE dst"
echo "dst: $(contents dst), check $(q "CHECK TABLE dst SETTINGS check_query_single_value_result = 1")"
q "SYSTEM CHECK SCMT CATALOG dst"
q "TRUNCATE TABLE dst"
echo "objects left: $(wait_for "objects one" 0)"

echo "-- 2. the owner looks dead"
i=0
for failpoint in $pauses; do
    i=$((i + 1))
    q "CREATE TABLE src_$i AS dst"
    q "CREATE TABLE dst_$i AS dst"
    fill "src_$i"
    q "SYSTEM ENABLE FAILPOINT ${failpoint}"
    q "ALTER TABLE src_$i MOVE PARTITION 0 TO TABLE dst_$i" >"${output}_$i" 2>&1 &
    wait_pause "${failpoint}"
    echo "${failpoint}: operations $(operations "$(root_of "src_$i")")"
done
q "SYSTEM ENABLE FAILPOINT scmt_node_heartbeat_skip"
# Until the last heartbeat is older than `blobset_owner_timeout_ms` (10 s) by the clock of Keeper.
for i in 1 2 3 4 5; do
    echo "operations of src_$i after GC: $(wait_for "operations '$(root_of "src_$i")'" 0)"
done
for failpoint in $pauses; do
    q "SYSTEM DISABLE FAILPOINT ${failpoint}"
done
wait
i=0
for failpoint in $pauses; do
    i=$((i + 1))
    echo "${failpoint}: $(grep -o -m1 "SCMT_OPERATION_ABANDONED" "${output}_$i" || echo "no error"), src: $(contents "src_$i"), dst: $(contents "dst_$i")"
done

node="$(q "SELECT name FROM system.zookeeper WHERE path = '/clickhouse/scmt/nodes' ORDER BY mtime DESC LIMIT 1")"
heartbeat="SELECT mtime FROM system.zookeeper WHERE path = '/clickhouse/scmt/nodes' AND name = '${node}'"
last=$(q "$heartbeat")
q "SYSTEM DISABLE FAILPOINT scmt_node_heartbeat_skip"
for _ in $(seq 1 300); do [ "$(q "$heartbeat")" != "$last" ] && break; sleep 0.1; done

for table in {src,dst}_{1,2,3,4,5}; do
    q "SYSTEM CHECK SCMT CATALOG ${table}"
done
echo "-- and the statement can be sent again"
q "ALTER TABLE src_1 MOVE PARTITION 0 TO TABLE dst_1"
echo "src: $(contents src_1), dst: $(contents dst_1)"

echo "-- 3. the statement is killed"
query_id="${CLICKHOUSE_TEST_UNIQUE_NAME}_killed"
q "SYSTEM ENABLE FAILPOINT scmt_op_after_ref_batch_k"
$CLICKHOUSE_CLIENT $SETTINGS --query_id "$query_id" -q "ALTER TABLE dst_1 MOVE PARTITION 0 TO TABLE src_1" 2>&1 | grep -o -m1 "QUERY_WAS_CANCELLED" &
wait_pause scmt_op_after_ref_batch_k
q "KILL QUERY WHERE query_id = '${query_id}' ASYNC FORMAT Null"
q "SYSTEM DISABLE FAILPOINT scmt_op_after_ref_batch_k"
wait
echo "operations: $(wait_for "operations '$(root_of dst_1)'" 0), src: $(contents dst_1), dst: $(contents src_1)"

for table in {src,dst}_{1,2,3,4,5}; do
    q "DROP TABLE ${table} SYNC"
done
echo "objects left: $(wait_for "objects one" 0)"
