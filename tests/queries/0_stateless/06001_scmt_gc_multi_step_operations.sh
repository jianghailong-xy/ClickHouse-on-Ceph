#!/usr/bin/env bash
# Tags: no-ordinary-database, no-fasttest, no-parallel
# no-fasttest: needs Keeper.
# no-parallel: a GC round acts on the catalogs of all tables of the server, and the test tells the blobsets of its table
# from the others by listing the whole catalog.
#
# P1.20: GC and multi-step operations (design section 5.7; protocol sections 9.1, 9.6, 8.7 `M-GC-RELEASED`, 10.5, 11.4
# step 3). The operations' owner side has no SQL user before `P5.4`, so the test writes what `M-OP-PIN` and `M-OP-REF`
# leave in Keeper (an `ops/<o>` record pinned at the current `gc_horizon`, a batch record and an `op-<o>` reference) in
# one `multi` through `system.zookeeper`, in the byte encoding of protocol Appendix A. `SYSTEM SCMT GC` runs one GC round
# on this server, which wins the GC leader election, and nothing else runs GC rounds in the test configuration.
#  - An operation of a live owner holds `gc_horizon` at its pin, so a part removed after the pin is not collected.
#  - Once its owner abandons it, GC removes its references and its record; the horizon advances and the part and its
#    blobset are collected.
#  - An operation of a dead owner is abandoned by GC and cleaned up; a blobset a part still references stays.
#  - The purge of a dropped table abandons its operations, even of a live owner, and deletes what only they referenced.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# A server that restarted moments ago is not the GC leader until the Keeper session of its previous process expires and
# that process's candidate goes away.
for _ in $(seq 1 1200); do
    $CLICKHOUSE_CLIENT --send_logs_level=fatal -q "SYSTEM SCMT GC" > /dev/null 2>&1 && break
    sleep 0.1
done

disk_name="${CLICKHOUSE_TEST_UNIQUE_NAME}_ops"
disk_path="${CLICKHOUSE_DISKS_FILES%/}/${CLICKHOUSE_TEST_UNIQUE_NAME}_ops_blobs/"
disk_definition="disk = disk(name = '${disk_name}', type = 'object_storage', object_storage_type = 'local_blob_storage', metadata_type = 'local', path = '${disk_path}')"
rm -rf "$disk_path"

settings="--insert_keeper_fault_injection_probability=0 --scmt_keeper_fault_injection_probability=0 --async_insert=0 --max_insert_threads=1"
drop_settings="--database_atomic_wait_for_drop_and_detach_synchronously=0"

function list_blobsets()
{
    $CLICKHOUSE_CLIENT -q "SELECT name FROM system.zookeeper WHERE path = '/clickhouse/scmt/blobsets' ORDER BY name"
}

blobsets_before=$(list_blobsets)
$CLICKHOUSE_CLIENT -q "
    DROP TABLE IF EXISTS scmt_ops SYNC;
    CREATE TABLE scmt_ops (k UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k SETTINGS ${disk_definition};
"
# One insert, one part, one blobset.
blobsets=()
known_blobsets=$blobsets_before
for start in 0 10; do
    $CLICKHOUSE_CLIENT $settings -q "INSERT INTO scmt_ops SELECT ${start} + number FROM numbers(10)"
    current_blobsets=$(list_blobsets)
    blobsets+=("$(comm -13 <(echo "$known_blobsets") <(echo "$current_blobsets"))")
    known_blobsets=$current_blobsets
done
uuid=$($CLICKHOUSE_CLIENT -q "SELECT uuid FROM system.tables WHERE database = currentDatabase() AND name = 'scmt_ops'")
table_root="/clickhouse/scmt/tables/${uuid}"
echo "blobsets of the table: $(printf '%s\n' "${blobsets[@]}" | grep -c .)"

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

function gc_until()
{
    local query=$1 expected=$2 result=""
    for _ in $(seq 1 300); do
        $CLICKHOUSE_CLIENT --send_logs_level=fatal -q "SYSTEM SCMT GC"
        result=$(eval "$query")
        [ "$result" == "$expected" ] && break
        sleep 0.2
    done
    echo "$result"
}

function zk_count()
{
    $CLICKHOUSE_CLIENT -q "SELECT count() FROM system.zookeeper WHERE path = '$1' ${2:+AND name = '$2'}"
}

# `gc_horizon` and the log tip, as numbers.
function gc_horizon_position()
{
    $CLICKHOUSE_CLIENT -q "
        SELECT if(b1 < 128, b1, b1 - 128 + b2 * 128) FROM (
            SELECT reinterpretAsUInt8(substring(value, 2, 1)) AS b1, reinterpretAsUInt8(substring(value, 3, 1)) AS b2
            FROM system.zookeeper WHERE path = '${table_root}' AND name = 'gc_horizon')"
}
function log_tip()
{
    $CLICKHOUSE_CLIENT -q "SELECT max(toUInt64(substring(name, 7))) FROM system.zookeeper WHERE path = '${table_root}/log'"
}

# The byte encodings of protocol Appendix A, as hex: unsigned LEB128 varints, strings with a varint length, UUIDs as
# their high and low 8 bytes, each little-endian.
function hex_varint()
{
    local n=$1 out=""
    while [ "$n" -ge 128 ]; do
        out+=$(printf '%02x' $(( (n & 127) | 128 )))
        n=$(( n >> 7 ))
    done
    echo "${out}$(printf '%02x' "$n")"
}
function hex_string()
{
    echo "$(hex_varint ${#1})$(printf '%s' "$1" | od -An -tx1 | tr -d ' \n')"
}
function reverse_bytes()
{
    echo "$1" | sed 's/../& /g' | tr ' ' '\n' | grep . | tac | tr -d '\n'
}
function hex_uuid()
{
    local h=${1//-/}
    echo "$(reverse_bytes "${h:0:16}")$(reverse_bytes "${h:16:16}")"
}

# `T/ops/<o>` of an `attach` operation: kind `A`, state (`R` running, `A` abandoned), owner, pinned position (as the
# varint hex taken from `gc_horizon`), no target table, no partitions, no backup, batch 0, and the reason if abandoned.
function op_record()
{
    local state=$1 node=$2 incarnation=$3 process=$4 pinned_hex=$5 reason=$6
    local record="0141$(printf '%02x' "'$state")$(hex_string "$node")$(hex_varint "$incarnation")$(hex_string "$process")${pinned_hex}"
    record+="00000000000000000000000000000000000000"
    [ "$state" == "A" ] && record+=$(hex_string "$reason")
    echo "$record"
}

# What `M-OP-PIN` and one `M-OP-REF` leave in Keeper, in one `multi`: the record pinned at the current `gc_horizon`, its
# `batches` container, batch 0 listing blobset `$5`, and the reference `op-<o>` of that blobset. Prints the pinned
# position.
function create_operation()
{
    local op_id=$1 node=$2 incarnation=$3 process=$4 blobset=$5
    local pinned_hex
    pinned_hex=$($CLICKHOUSE_CLIENT -q "SELECT substring(hex(value), 3) FROM system.zookeeper WHERE path = '${table_root}' AND name = 'gc_horizon'")
    op_records[$op_id]="$node $incarnation $process $pinned_hex"
    $CLICKHOUSE_CLIENT -q "
        INSERT INTO system.zookeeper (name, value, path) VALUES
            ('${op_id}', unhex('$(op_record R "$node" "$incarnation" "$process" "$pinned_hex")'), '${table_root}/ops'),
            ('batches', '', '${table_root}/ops/${op_id}'),
            ('0', unhex('0101$(hex_uuid "$blobset")'), '${table_root}/ops/${op_id}/batches'),
            ('op-${op_id}', '', '/clickhouse/scmt/blobsets/${blobset}/refs')"
}

# `M-OP-ABANDON-OWN`: the owner sets its record `abandoned`.
function abandon_operation()
{
    local op_id=$1
    read -r node incarnation process pinned_hex <<< "${op_records[$op_id]}"
    $CLICKHOUSE_CLIENT -q "
        INSERT INTO system.zookeeper (name, value, path) VALUES
            ('${op_id}', unhex('$(op_record A "$node" "$incarnation" "$process" "$pinned_hex" "cancelled")'), '${table_root}/ops')"
}
declare -A op_records

# The owner of a live operation is this server: its node record `R/nodes/<fqdn>-<tcp port>` (protocol section 8.4) names its
# incarnation and process.
read -r live_node live_incarnation live_process < <($CLICKHOUSE_CLIENT -q "
    SELECT name, extract(value, 'incarnation: ([0-9]+)'), extract(value, 'process: ([^\\n]+)')
    FROM system.zookeeper WHERE path = '/clickhouse/scmt/nodes' AND name = fqdn() || '-' || toString(tcpPort())
    FORMAT TSV")
[ -n "$live_node" ] && [ -n "$live_incarnation" ] && [ -n "$live_process" ] && echo "live owner found"

# Let `gc_horizon` reach the log tip first, so that the pin is not trivially 0.
tip=$(log_tip)
gc_until "gc_horizon_position" "$tip" > /dev/null

echo "-- an operation of a live owner holds gc_horizon at its pin, so a part removed after the pin is not collected"
op_live=$($CLICKHOUSE_CLIENT -q "SELECT generateUUIDv4()")
create_operation "$op_live" "$live_node" "$live_incarnation" "$live_process" "${blobsets[0]}"
pin=$(gc_horizon_position)
part_0=$($CLICKHOUSE_CLIENT -q "SELECT name FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_ops' AND active ORDER BY min_block_number LIMIT 1")
$CLICKHOUSE_CLIENT $settings -q "ALTER TABLE scmt_ops DROP PART '${part_0}'"
# Readers publish their positions every second; the rounds would advance past the drop without the operation.
for _ in 1 2 3; do
    sleep 1
    $CLICKHOUSE_CLIENT --send_logs_level=fatal -q "SYSTEM SCMT GC"
done
[ "$(gc_horizon_position)" == "$pin" ] && echo "gc_horizon held at the pin" || echo "gc_horizon moved from ${pin} to $(gc_horizon_position)"
zk_count "${table_root}/ops"
# The removed part's reference and the operation's reference.
zk_count "/clickhouse/scmt/blobsets/${blobsets[0]}/refs"
blobset_states

echo "-- the owner abandons it: GC removes its references and record; the part is collected and its blobset deleted"
abandon_operation "$op_live"
gc_until "zk_count ${table_root}/ops" "0"
gc_until "zk_count /clickhouse/scmt/blobsets ${blobsets[0]}" "0"
[ "$(gc_horizon_position)" -gt "$pin" ] && echo "gc_horizon advanced past the pin"
blobset_states
$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.zookeeper WHERE path = '/clickhouse/scmt/gc/released' AND startsWith(name, '${op_live}')"
$CLICKHOUSE_CLIENT -q "SELECT count(), sum(k) FROM scmt_ops"

echo "-- an operation of a dead owner is abandoned and cleaned up by GC; the blobset its part references stays"
op_dead=$($CLICKHOUSE_CLIENT -q "SELECT generateUUIDv4()")
create_operation "$op_dead" "${CLICKHOUSE_TEST_UNIQUE_NAME}-dead-node" 1 "dead-process" "${blobsets[1]}"
zk_count "/clickhouse/scmt/blobsets/${blobsets[1]}/refs" "op-${op_dead}"
$CLICKHOUSE_CLIENT --send_logs_level=fatal -q "SYSTEM SCMT GC"
zk_count "${table_root}/ops"
zk_count "/clickhouse/scmt/blobsets/${blobsets[1]}/refs" "op-${op_dead}"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.zookeeper WHERE path = '/clickhouse/scmt/gc/released' AND startsWith(name, '${op_dead}')"
blobset_states
$CLICKHOUSE_CLIENT -q "SELECT count(), sum(k) FROM scmt_ops"

echo "-- the purge of the dropped table abandons its operations, even of a live owner, and deletes what they referenced"
op_purged=$($CLICKHOUSE_CLIENT -q "SELECT generateUUIDv4()")
create_operation "$op_purged" "$live_node" "$live_incarnation" "$live_process" "${blobsets[1]}"
$CLICKHOUSE_CLIENT $drop_settings -q "DROP TABLE scmt_ops"
gc_until "zk_count /clickhouse/scmt/tables ${uuid}" "0"
zk_count "/clickhouse/scmt/blobsets" "${blobsets[1]}"
blobset_states
$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.zookeeper WHERE path = '/clickhouse/scmt/gc/released' AND startsWith(name, '${op_purged}')"

rm -rf "$disk_path"
