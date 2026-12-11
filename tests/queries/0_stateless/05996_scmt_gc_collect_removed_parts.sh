#!/usr/bin/env bash
# Tags: no-ordinary-database, no-fasttest, no-parallel
# no-fasttest: needs Keeper.
# no-parallel: a GC round acts on the catalogs of all tables of the server (other tests check records that only GC
# removes), and the test tells the blobsets of its table from the others by listing the whole catalog.
#
# P1.15: GC steps 1 and 2 (design sections 5.6, 5.7, 5.9; protocol sections 8.6, 8.7, 10.5, 11.6). `SYSTEM SCMT GC`
# runs one round on this server, which wins the GC leader election. A round advances `gc_horizon` to the lowest
# position a reader pins, collects the records and references of the parts removed at or below it, and deletes the
# blobsets left without references: their objects, manifests and journal, then the blobset node. A running query
# holds the horizon back, so nothing it may read is collected. Fences stay. The deduplication hashes of a range drop
# whose issuer failed to clear them are cleared by GC.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# A server that restarted moments ago is not the GC leader until the Keeper session of its previous process expires and
# that process's candidate goes away.
for _ in $(seq 1 1200); do
    $CLICKHOUSE_CLIENT --send_logs_level=fatal -q "SYSTEM SCMT GC" > /dev/null 2>&1 && break
    sleep 0.1
done

# The objects are on a custom disk with an absolute path, so that the test can see which files GC deletes.
disk_name="${CLICKHOUSE_TEST_UNIQUE_NAME}_gc"
disk_path="${CLICKHOUSE_DISKS_FILES%/}/${CLICKHOUSE_TEST_UNIQUE_NAME}_gc_blobs/"
disk_definition="disk = disk(name = '${disk_name}', type = 'object_storage', object_storage_type = 'local_blob_storage', metadata_type = 'local', path = '${disk_path}')"
long_query_id="${CLICKHOUSE_TEST_UNIQUE_NAME}_long"
rm -rf "$disk_path"

settings="--insert_keeper_fault_injection_probability=0 --scmt_keeper_fault_injection_probability=0 --async_insert=0 --max_insert_threads=1"
# An `INSERT SELECT` is deduplicated only when its `SELECT` is stable, hence `ORDER BY ALL`.
settings="$settings --insert_deduplicate=1 --deduplicate_insert=backward_compatible_choice --deduplicate_insert_select=enable_when_possible"

function list_blobsets()
{
    $CLICKHOUSE_CLIENT -q "SELECT name FROM system.zookeeper WHERE path = '/clickhouse/scmt/blobsets' ORDER BY name"
}

blobsets_before=$(list_blobsets)

$CLICKHOUSE_CLIENT -q "
    DROP TABLE IF EXISTS scmt_gc SYNC;
    CREATE TABLE scmt_gc (k UInt64, p UInt8) ENGINE = SharedCatalogMergeTree PARTITION BY p ORDER BY k SETTINGS ${disk_definition};
"
# One insert, one part, one blobset: partition 0, partition 1 twice, partition 2, partition 3. `blobsets` lists them
# in the order of the inserts.
blobsets=()
known_blobsets=$blobsets_before
for range in "0 0" "10 1" "20 1" "30 2" "40 3"; do
    read -r start p <<< "$range"
    $CLICKHOUSE_CLIENT $settings -q "INSERT INTO scmt_gc SELECT ${start} + number, ${p} FROM numbers(10) ORDER BY ALL"
    current_blobsets=$(list_blobsets)
    blobsets+=("$(comm -13 <(echo "$known_blobsets") <(echo "$current_blobsets"))")
    known_blobsets=$current_blobsets
done

uuid=$($CLICKHOUSE_CLIENT -q "SELECT uuid FROM system.tables WHERE database = currentDatabase() AND name = 'scmt_gc'")
table_root="/clickhouse/scmt/tables/${uuid}"
echo "blobsets of the table: $(printf '%s\n' "${blobsets[@]}" | grep -c .)"

function zk_count()
{
    $CLICKHOUSE_CLIENT -q "SELECT count() FROM system.zookeeper WHERE path = '$1'"
}

# The state of each blobset of the table (`-` once its node is gone) and whether it still has objects on the disk.
function blobset_states()
{
    local states="" b state files
    for b in "${blobsets[@]}"; do
        state=$($CLICKHOUSE_CLIENT -q "SELECT substring(value, 2, 1) FROM system.zookeeper WHERE path = '/clickhouse/scmt/blobsets' AND name = '${b}'")
        files=$(find "$disk_path" -type f -path "*${b}*" | wc -l)
        states="${states}${state:--}$([ "$files" -gt 0 ] && echo '+' || echo '0') "
    done
    echo "$states"
}

# The position in `gc_horizon`: a format byte, then a varint (the positions of this test take at most two bytes).
function gc_horizon_position()
{
    $CLICKHOUSE_CLIENT -q "
        SELECT if(b1 < 128, b1, b1 - 128 + b2 * 128) FROM (
            SELECT reinterpretAsUInt8(substring(value, 2, 1)) AS b1, reinterpretAsUInt8(substring(value, 3, 1)) AS b2
            FROM system.zookeeper WHERE path = '${table_root}' AND name = 'gc_horizon')"
}

# The sequence number of the last log entry: the end of the last group, the highest position of the table.
function log_tip()
{
    $CLICKHOUSE_CLIENT -q "SELECT max(toUInt64(substring(name, 7))) FROM system.zookeeper WHERE path = '${table_root}/log'"
}

# Runs GC rounds until the query gives the expected result: readers publish their positions every second.
function gc_until()
{
    local query=$1 expected=$2 result=""
    for _ in $(seq 1 300); do
        $CLICKHOUSE_CLIENT --send_logs_level=fatal -q "SYSTEM SCMT GC"
        result=$($CLICKHOUSE_CLIENT -q "$query")
        [ "$result" == "$expected" ] && break
        sleep 0.2
    done
    echo "$result"
}

part_records="SELECT count() FROM system.zookeeper WHERE path = '${table_root}/parts'"

echo "-- every blobset is committed and has objects; a GC round with nothing removed collects nothing"
$CLICKHOUSE_CLIENT --send_logs_level=fatal -q "SYSTEM SCMT GC"
blobset_states
$CLICKHOUSE_CLIENT -q "$part_records"

echo "-- a running query pins the catalog: GC keeps what was removed after its pin"
$CLICKHOUSE_CLIENT --query_id "$long_query_id" -q "SELECT sleepEachRow(1) FROM scmt_gc SETTINGS max_threads = 1, max_block_size = 1, function_sleep_max_microseconds_per_block = 100000000 FORMAT Null" > /dev/null 2>&1 &
long_query_job=$!
for _ in $(seq 1 600); do
    # A query pins the catalog before it reads its first row.
    [ "$($CLICKHOUSE_CLIENT -q "SELECT count() FROM system.processes WHERE query_id = '${long_query_id}' AND read_rows > 0")" == "1" ] && break
    sleep 0.1
done
tip_before_drops=$(log_tip)
dropped_part=$($CLICKHOUSE_CLIENT -q "SELECT name FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_gc' AND active AND partition = '3'")
$CLICKHOUSE_CLIENT $settings -q "ALTER TABLE scmt_gc DROP PARTITION 1"
$CLICKHOUSE_CLIENT $settings -q "ALTER TABLE scmt_gc DROP PART '${dropped_part}'"
$CLICKHOUSE_CLIENT --send_logs_level=fatal -q "SYSTEM SCMT GC"
$CLICKHOUSE_CLIENT --send_logs_level=fatal -q "SYSTEM SCMT GC"
# `DROP PART` removed its record (`M-PART-DROP`); a range drop leaves the records of the parts it covers to GC.
# Every blobset keeps its reference and its objects.
$CLICKHOUSE_CLIENT -q "$part_records"
blobset_states
# GC may advance the horizon up to the pin of the query, which is not above the log tip before the drops.
horizon=$(gc_horizon_position)
[ "$horizon" -le "$tip_before_drops" ] && echo "gc_horizon held below the drops" || echo "gc_horizon ${horizon} passed the log tip ${tip_before_drops} before the drops"

echo "-- the query ends: GC collects the records, then deletes the blobsets with their objects"
$CLICKHOUSE_CLIENT -q "KILL QUERY WHERE query_id = '${long_query_id}' SYNC FORMAT Null"
wait "$long_query_job"
gc_until "$part_records" "2"
blobset_states
$CLICKHOUSE_CLIENT -q "SELECT p, count(), sum(k) FROM scmt_gc GROUP BY p ORDER BY p"
# Manifests and journals of the deleted blobsets are gone, those of the live ones are kept.
for i in 1 2 4; do find "$disk_path" -type f -path "*${blobsets[$i]}*"; done | wc -l
for i in 0 3; do find "$disk_path" -type f -path "*manifests/${blobsets[$i]}*"; done | wc -l

echo "-- fences stay: the partition fence and table_fence keep their versions"
$CLICKHOUSE_CLIENT -q "SELECT name, version FROM system.zookeeper WHERE path = '${table_root}/fences' ORDER BY name"
$CLICKHOUSE_CLIENT -q "SELECT version FROM system.zookeeper WHERE path = '${table_root}' AND name = 'table_fence'"

echo "-- the clear of the deduplication hashes after a range drop fails: GC clears them"
$CLICKHOUSE_CLIENT -q "SELECT count() > 0 FROM system.zookeeper WHERE path = '${table_root}/dedup/2'"
$CLICKHOUSE_CLIENT -q "SYSTEM ENABLE FAILPOINT scmt_m_dedup_clear_before"
$CLICKHOUSE_CLIENT $settings --insert_keeper_max_retries=0 -q "ALTER TABLE scmt_gc DROP PARTITION 2" 2>&1 | grep -o -m1 "deduplication hashes were not cleared"
$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT scmt_m_dedup_clear_before"
$CLICKHOUSE_CLIENT -q "SELECT count() > 0 FROM system.zookeeper WHERE path = '${table_root}/dedup/2'"
gc_until "SELECT count() FROM system.zookeeper WHERE path = '${table_root}/dedup/2'" "0"
$CLICKHOUSE_CLIENT -q "$part_records"
# The same insert is not deduplicated any more.
$CLICKHOUSE_CLIENT $settings -q "INSERT INTO scmt_gc SELECT 30 + number, 2 FROM numbers(10) ORDER BY ALL"
$CLICKHOUSE_CLIENT -q "SELECT p, count(), sum(k) FROM scmt_gc GROUP BY p ORDER BY p"

echo "-- TRUNCATE: GC collects every part and deletes every blobset of the table"
mapfile -t blobsets < <(comm -13 <(echo "$blobsets_before") <(list_blobsets))
echo "blobsets left: ${#blobsets[@]} $(blobset_states)"
$CLICKHOUSE_CLIENT $settings -q "TRUNCATE TABLE scmt_gc"
gc_until "$part_records" "0"
gc_until "SELECT count() FROM system.zookeeper WHERE path = '/clickhouse/scmt/blobsets' AND name IN ('$(IFS=,; echo "${blobsets[*]}" | sed "s/,/','/g")')" "0"
blobset_states
$CLICKHOUSE_CLIENT -q "SELECT count() FROM scmt_gc"

$CLICKHOUSE_CLIENT -q "DROP TABLE scmt_gc SYNC"
rm -rf "$disk_path"
