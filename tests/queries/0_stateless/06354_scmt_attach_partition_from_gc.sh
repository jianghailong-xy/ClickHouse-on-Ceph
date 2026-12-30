#!/usr/bin/env bash
# Tags: no-ordinary-database, no-fasttest, no-parallel
# no-ordinary-database: `SharedCatalogMergeTree` requires a table UUID.
# no-fasttest: needs Keeper.
# no-parallel: arms server-global failpoints, runs GC rounds, and makes the catalog node of the server look dead.
#
# P5.4: `ATTACH PARTITION FROM` and garbage collection (design sections 5.7 and 5.9; protocol sections 9.2 to 9.6).
#  1. The operation holds `gc_horizon` of the source at its pin until it is released, and the source parts that are removed
#     meanwhile are not collected.
#  2. A table that shares the objects of the source keeps them when the source is gone, and one that copied them needs nothing of it.
#  3. The owner looks dead at each pauseable failpoint: GC abandons and cleans up its operation. A statement that did not commit yet
#     fails with `SCMT_OPERATION_ABANDONED`, one that did is not harmed.
#  4. A killed statement leaves nothing.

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
rm -rf "$(disk_path one)" "$(disk_path two)"

pauses="scmt_op_after_pin scmt_op_after_ref_batch_k scmt_op_before_final_commit scmt_op_after_final_commit scmt_op_between_release_steps"
output="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"

cleanup()
{
    for failpoint in $pauses scmt_node_heartbeat_skip scmt_attach_from_another_cluster; do
        $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT ${failpoint}" >/dev/null 2>&1 || true
    done
    wait
    for table in src dst copied dst_{1,2,3,4,5,6}; do
        $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS ${table} SYNC" >/dev/null 2>&1 || true
    done
    rm -rf "$(disk_path one)" "$(disk_path two)" "$output"*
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

# The position in `gc_horizon`: a format byte, then a varint (the positions of this test take at most two bytes).
function gc_horizon()
{
    q "SELECT if(b1 < 128, b1, b1 - 128 + b2 * 128) FROM (
            SELECT reinterpretAsUInt8(substring(value, 2, 1)) AS b1, reinterpretAsUInt8(substring(value, 3, 1)) AS b2
            FROM system.zookeeper WHERE path = '${src_root}' AND name = 'gc_horizon')"
}

function log_tip()
{
    q "SELECT max(toUInt64(substring(name, 7))) FROM system.zookeeper WHERE path = '${src_root}/log'"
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
q "CREATE TABLE copied (k UInt64, p UInt8, s String) ENGINE = SharedCatalogMergeTree PARTITION BY p ORDER BY k SETTINGS $(disk_definition two), ${table_settings}"
src_root=$(root_of src)

function fill_source()
{
    q "INSERT INTO src SELECT number, 0, toString(number) FROM numbers(10); INSERT INTO src SELECT 10 + number, 0, toString(number) FROM numbers(10)"
}

echo "-- 1. the pin holds gc_horizon"
fill_source
wait_for "[ \"\$(gc_horizon)\" == \"$(log_tip)\" ] && echo 'gc_horizon is at the tip'" "gc_horizon is at the tip"
pinned=$(gc_horizon)
# One statement stops at every failpoint.
for failpoint in $pauses; do
    q "SYSTEM ENABLE FAILPOINT ${failpoint}"
done
q "ALTER TABLE dst ATTACH PARTITION 0 FROM src" &
for failpoint in $pauses; do
    wait_pause "${failpoint}"
    if [ "$failpoint" == scmt_op_after_pin ]; then
        q "INSERT INTO src VALUES (0, 1, '')"
    else
        # From the first batch of references on, the parts are taken: merges and drops do not matter any more.
        q "OPTIMIZE TABLE src PARTITION 0 FINAL"
        q "ALTER TABLE src DROP PARTITION 0"
    fi
    # The readers publish their positions every second, so that without the pin the horizon follows the log.
    before=$(objects one)
    for _ in 1 2 3; do sleep 0.5; gc; done
    echo "${failpoint}: operations $(operations "$src_root"), gc_horizon moved by $(($(gc_horizon) - pinned)), objects removed $((before - $(objects one)))"
    q "SYSTEM DISABLE FAILPOINT ${failpoint}"
done
wait
echo "operations $(operations "$src_root"), $(wait_for "[ \"\$(gc_horizon)\" == \"$(log_tip)\" ] && echo 'gc_horizon is at the tip'" "gc_horizon is at the tip")"
echo "attached: $(contents dst)"
q "TRUNCATE TABLE src"

echo "-- 2. the source is gone"
fill_source
q "TRUNCATE TABLE dst"
before=$(objects two)
q "ALTER TABLE copied ATTACH PARTITION 0 FROM src"
q "ALTER TABLE dst ATTACH PARTITION 0 FROM src"
echo "objects of the copy: $([ "$(objects two)" -gt "$before" ] && echo 1 || echo 0)"
# The sources of the attached parts are merged, and the merged part is dropped with the table.
q "OPTIMIZE TABLE src FINAL"
q "DROP TABLE src SYNC"
echo "catalogs of the source: $(wait_for "q \"SELECT count() FROM system.zookeeper WHERE path = '/clickhouse/scmt/tables' AND name = '${src_root##*/}'\"" 0)"
for table in dst copied; do
    q "DETACH TABLE ${table} SYNC"
    q "ATTACH TABLE ${table}"
    echo "${table}: $(contents ${table}), check $(q "CHECK TABLE ${table} SETTINGS check_query_single_value_result = 1")"
    q "SYSTEM CHECK SCMT CATALOG ${table}"
done
q "TRUNCATE TABLE dst"
q "TRUNCATE TABLE copied"
echo "objects left: $(wait_for "objects one" 0) $(wait_for "objects two" 0)"

echo "-- 3. the owner looks dead"
q "CREATE TABLE src AS dst"
src_root=$(root_of src)
fill_source
i=0
for failpoint in $pauses; do
    i=$((i + 1))
    q "CREATE TABLE dst_$i AS dst"
    q "SYSTEM ENABLE FAILPOINT ${failpoint}"
    q "ALTER TABLE dst_$i ATTACH PARTITION 0 FROM src" >"${output}_$i" 2>&1 &
    wait_pause "${failpoint}"
done
echo "operations: $(operations "$src_root")"
q "SYSTEM ENABLE FAILPOINT scmt_node_heartbeat_skip"
# Until the last heartbeat is older than `blobset_owner_timeout_ms` (10 s) by the clock of Keeper.
echo "operations after GC: $(wait_for "operations '$src_root'" 0)"
i=0
for failpoint in $pauses; do
    i=$((i + 1))
    q "SYSTEM DISABLE FAILPOINT ${failpoint}"
done
wait
i=0
for failpoint in $pauses; do
    i=$((i + 1))
    echo "${failpoint}: $(grep -o -m1 "SCMT_OPERATION_ABANDONED" "${output}_$i" || echo "no error"), $(contents dst_$i)"
done

# Now with the `copy` operation in the target table. GC abandons it, or the one in the source table.
q "CREATE TABLE dst_6 AS dst"
q "SYSTEM ENABLE FAILPOINT scmt_attach_from_another_cluster"
q "SYSTEM ENABLE FAILPOINT scmt_op_before_final_commit"
q "ALTER TABLE dst_6 ATTACH PARTITION 0 FROM src" >"${output}_6" 2>&1 &
wait_pause scmt_op_before_final_commit
echo "copy operations: $(operations "$(root_of dst_6)")"
echo "copy operations after GC: $(wait_for "operations '$(root_of dst_6)'" 0)"
q "SYSTEM DISABLE FAILPOINT scmt_op_before_final_commit"
wait
q "SYSTEM DISABLE FAILPOINT scmt_attach_from_another_cluster"
echo "copy: $(grep -o -m1 "SCMT_OPERATION_ABANDONED" "${output}_6" || echo "no error"), $(contents dst_6)"

node="$(q "SELECT name FROM system.zookeeper WHERE path = '/clickhouse/scmt/nodes' ORDER BY mtime DESC LIMIT 1")"
heartbeat="SELECT mtime FROM system.zookeeper WHERE path = '/clickhouse/scmt/nodes' AND name = '${node}'"
last=$(q "$heartbeat")
q "SYSTEM DISABLE FAILPOINT scmt_node_heartbeat_skip"
for _ in $(seq 1 300); do [ "$(q "$heartbeat")" != "$last" ] && break; sleep 0.1; done

for table in src dst_{1,2,3,4,5,6}; do
    q "SYSTEM CHECK SCMT CATALOG ${table}"
done
echo "the source: $(contents src)"

echo "-- 4. the statement is killed"
query_id="${CLICKHOUSE_TEST_UNIQUE_NAME}_killed"
q "SYSTEM ENABLE FAILPOINT scmt_op_after_ref_batch_k"
$CLICKHOUSE_CLIENT $SETTINGS --query_id "$query_id" -q "ALTER TABLE dst_6 ATTACH PARTITION 0 FROM src" 2>&1 | grep -o -m1 "QUERY_WAS_CANCELLED" &
wait_pause scmt_op_after_ref_batch_k
q "KILL QUERY WHERE query_id = '${query_id}' ASYNC FORMAT Null"
q "SYSTEM DISABLE FAILPOINT scmt_op_after_ref_batch_k"
wait
echo "operations: $(wait_for "operations '$src_root'" 0), $(contents dst_6)"

for table in src dst_{1,2,3,4,5,6}; do
    q "DROP TABLE ${table} SYNC"
done
echo "objects left: $(wait_for "objects one" 0)"
