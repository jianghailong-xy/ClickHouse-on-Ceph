#!/usr/bin/env bash
# Tags: no-ordinary-database, no-replicated-database, no-fasttest, no-parallel
# no-ordinary-database, no-replicated-database: `UNDROP TABLE` needs an `Atomic` database.
# no-fasttest: needs Keeper.
# no-parallel: a GC round acts on the catalogs of all tables of the server, and the test lists the whole catalog.
#
# P1.15: `DROP TABLE` and `UNDROP TABLE` of `SharedCatalogMergeTree`, and the purge of a dropped catalog by GC (design
# section 5.12; protocol section 11.4). `DROP TABLE` marks `T/dropped` `dropped` (`M-TABLE-DROP`); GC leaves the
# catalog alone for `drop_delay` (3 seconds in the test configuration), during which `UNDROP TABLE` sets it `live`
# again (`M-TABLE-UNDROP`). After it, GC moves `T/dropped` to `purging` (`M-TABLE-PURGE`), the point of no return, and
# removes the parts, the blobsets with their objects, the log and the rest of the subtree. `UNDROP` then fails. A purge
# that stops in the middle is resumed by the next round.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# A server that restarted moments ago is not the GC leader until the Keeper session of its previous process expires and
# that process's candidate goes away.
for _ in $(seq 1 1200); do
    $CLICKHOUSE_CLIENT --send_logs_level=fatal -q "SYSTEM SCMT GC" > /dev/null 2>&1 && break
    sleep 0.1
done

disk_name="${CLICKHOUSE_TEST_UNIQUE_NAME}_purge"
disk_path="${CLICKHOUSE_DISKS_FILES%/}/${CLICKHOUSE_TEST_UNIQUE_NAME}_purge_blobs/"
disk_definition="disk = disk(name = '${disk_name}', type = 'object_storage', object_storage_type = 'local_blob_storage', metadata_type = 'local', path = '${disk_path}')"
rm -rf "$disk_path"

settings="--insert_keeper_fault_injection_probability=0 --scmt_keeper_fault_injection_probability=0 --async_insert=0 --max_insert_threads=1"
# The local drop stays in the queue of dropped tables, so that `UNDROP` finds it.
drop_settings="--database_atomic_wait_for_drop_and_detach_synchronously=0"

function list_blobsets()
{
    $CLICKHOUSE_CLIENT -q "SELECT name FROM system.zookeeper WHERE path = '/clickhouse/scmt/blobsets' ORDER BY name"
}

function catalog_exists()
{
    $CLICKHOUSE_CLIENT -q "SELECT count() FROM system.zookeeper WHERE path = '/clickhouse/scmt/tables' AND name = '$1'"
}

# `live` 00, `dropped` 01, `purging` 02; nothing when there is no `T/dropped`.
function drop_state()
{
    $CLICKHOUSE_CLIENT -q "SELECT hex(substring(value, 2, 1)) FROM system.zookeeper WHERE path = '/clickhouse/scmt/tables/$1' AND name = 'dropped'"
}

# The catalogs of other tables that are dropped or being purged, which a GC round purges as well.
function other_dropped_catalogs()
{
    $CLICKHOUSE_CLIENT -q "
        SELECT count() FROM system.zookeeper
        WHERE path IN (SELECT '/clickhouse/scmt/tables/' || name FROM system.zookeeper WHERE path = '/clickhouse/scmt/tables' AND name != '$1')
            AND name = 'dropped' AND hex(substring(value, 2, 1)) != '00'"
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

blobsets_before=$(list_blobsets)
$CLICKHOUSE_CLIENT -q "
    DROP TABLE IF EXISTS scmt_purge SYNC;
    CREATE TABLE scmt_purge (k UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k SETTINGS ${disk_definition};
"
$CLICKHOUSE_CLIENT $settings -q "INSERT INTO scmt_purge SELECT number FROM numbers(10)"
$CLICKHOUSE_CLIENT $settings -q "INSERT INTO scmt_purge SELECT 10 + number FROM numbers(10)"
uuid=$($CLICKHOUSE_CLIENT -q "SELECT uuid FROM system.tables WHERE database = currentDatabase() AND name = 'scmt_purge'")
mapfile -t blobsets < <(comm -13 <(echo "$blobsets_before") <(list_blobsets))
echo "blobsets: ${#blobsets[@]}, files: $([ "$(find "$disk_path" -type f | wc -l)" -gt 0 ] && echo yes || echo no)"
echo "state: [$(drop_state "$uuid")]"

echo "-- DROP TABLE marks the catalog dropped; GC keeps it for drop_delay"
$CLICKHOUSE_CLIENT $drop_settings -q "DROP TABLE scmt_purge"
drop_state "$uuid"
$CLICKHOUSE_CLIENT --send_logs_level=fatal -q "SYSTEM SCMT GC"
drop_state "$uuid"
catalog_exists "$uuid"

echo "-- UNDROP TABLE sets it live again, and the table serves"
$CLICKHOUSE_CLIENT -q "UNDROP TABLE scmt_purge"
drop_state "$uuid"
$CLICKHOUSE_CLIENT -q "SELECT count(), sum(k) FROM scmt_purge"
# A live catalog is never purged, however old its `T/dropped` is.
sleep 4
$CLICKHOUSE_CLIENT --send_logs_level=fatal -q "SYSTEM SCMT GC"
$CLICKHOUSE_CLIENT -q "SELECT count(), sum(k) FROM scmt_purge"

echo "-- dropped again: after drop_delay GC purges the catalog, the blobsets and their objects"
$CLICKHOUSE_CLIENT $drop_settings -q "DROP TABLE scmt_purge"
drop_state "$uuid"
gc_until "catalog_exists $uuid" "0"
in_list="'$(IFS=,; echo "${blobsets[*]}" | sed "s/,/','/g")'"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.zookeeper WHERE path = '/clickhouse/scmt/blobsets' AND name IN (${in_list})"
find "$disk_path" -type f | grep -c -E "$(IFS='|'; echo "${blobsets[*]}")"

echo "-- UNDROP fails after the purge"
$CLICKHOUSE_CLIENT -q "UNDROP TABLE scmt_purge" 2>&1 | grep -o -m1 "UNKNOWN_TABLE"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.dropped_tables WHERE database = currentDatabase() AND table = 'scmt_purge'"

echo "-- a purge that fails after the point of no return is resumed by the next round; UNDROP fails meanwhile"
$CLICKHOUSE_CLIENT -q "
    DROP TABLE IF EXISTS scmt_purge_2 SYNC;
    CREATE TABLE scmt_purge_2 (k UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k SETTINGS ${disk_definition};
"
$CLICKHOUSE_CLIENT $settings -q "INSERT INTO scmt_purge_2 SELECT number FROM numbers(10)"
uuid_2=$($CLICKHOUSE_CLIENT -q "SELECT uuid FROM system.tables WHERE database = currentDatabase() AND name = 'scmt_purge_2'")
# The one-shot failpoint fires in the first purge of a round: the tables other tests dropped are purged first.
gc_until "other_dropped_catalogs $uuid_2" "0" > /dev/null
$CLICKHOUSE_CLIENT $drop_settings -q "DROP TABLE scmt_purge_2"
$CLICKHOUSE_CLIENT -q "SYSTEM ENABLE FAILPOINT scmt_table_purge_between_steps"
gc_until "drop_state $uuid_2" "02"
# The failpoint fired once and disabled itself.
$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.fail_points WHERE name = 'scmt_table_purge_between_steps' AND enabled"
catalog_exists "$uuid_2"
$CLICKHOUSE_CLIENT -q "UNDROP TABLE scmt_purge_2" 2>&1 | grep -o -m1 "UNKNOWN_TABLE"
gc_until "catalog_exists $uuid_2" "0"

$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT scmt_table_purge_between_steps"
rm -rf "$disk_path"
