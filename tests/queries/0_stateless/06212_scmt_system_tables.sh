#!/usr/bin/env bash
# Tags: no-ordinary-database, no-fasttest, no-parallel
# no-fasttest: needs Keeper and the `local_disk_2` object storage disk of the full test configuration.
# no-parallel: a GC round acts on the catalogs of all tables of the server, and the test latches GC, which would
# stop the GC of other tests.
#
# P1.22: the minimal system tables of design section 5.13. `system.scmt_catalog` shows the catalog log applier of
# every activated `SharedCatalogMergeTree` table: the applied position, the snapshot pointer, the lag behind the
# log tip and the skipped groups. `system.scmt_blobsets` shows the blobset records of the catalog with their state
# and reference counts. `system.scmt_gc` shows the latch state, the leadership of this node and the counters of its
# last GC round. While the latch `R/gc/latch` exists, `system.scmt_gc` reports it and the round stops at it.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# A server that restarted moments ago is not the GC leader until the Keeper session of its previous process expires
# and that process's candidate goes away.
for _ in $(seq 1 1200); do
    $CLICKHOUSE_CLIENT --send_logs_level=fatal -q "SYSTEM SCMT GC" > /dev/null 2>&1 && break
    sleep 0.1
done

settings="--insert_keeper_fault_injection_probability=0 --scmt_keeper_fault_injection_probability=0 --async_insert=0 --max_insert_threads=1"

keeper_host=$($CLICKHOUSE_CLIENT -q "SELECT host FROM system.zookeeper_connection WHERE name = 'default'")
keeper_port=$($CLICKHOUSE_CLIENT -q "SELECT port FROM system.zookeeper_connection WHERE name = 'default'")
# The test configuration enables Keeper authentication at random (`zookeeper_auth.xml`); the Keeper client of the
# test uses the same identity whenever the server does (see 05999_scmt_gc_leader_fence_and_failpoints.sh).
keeper_identity=""
env -u CLICKHOUSE_KEEPER_IDENTITY ${CLICKHOUSE_BINARY} keeper-client --host "$keeper_host" --port "$keeper_port" -q "ls '/clickhouse/scmt'" 2>&1 | grep -q "Not authenticated" && keeper_identity="clickhouse:withauth"
keeper_client=(${CLICKHOUSE_BINARY} keeper-client --host "$keeper_host" --port "$keeper_port")
[ -n "$keeper_identity" ] && keeper_client+=(--identity "$keeper_identity")
latch="/clickhouse/scmt/gc/latch"

function cleanup()
{
    "${keeper_client[@]}" -q "rm '${latch}'" > /dev/null 2>&1 ||:
}
trap cleanup EXIT

$CLICKHOUSE_CLIENT -q "
    DROP TABLE IF EXISTS scmt_sys SYNC;
    CREATE TABLE scmt_sys (k UInt64, p UInt8) ENGINE = SharedCatalogMergeTree PARTITION BY p ORDER BY k SETTINGS disk = 'local_disk_2';
    -- Stop background merges so the insert blobset and the part counts stay as inserted.
    SYSTEM STOP MERGES scmt_sys;
"
uuid=$($CLICKHOUSE_CLIENT -q "SELECT uuid FROM system.tables WHERE database = currentDatabase() AND name = 'scmt_sys'")

# Runs one query per 0.1 s until it prints the expected value; prints the last value either way.
function wait_query()
{
    local value=""
    for _ in $(seq 1 100); do
        value=$($CLICKHOUSE_CLIENT -q "$1")
        [ "$value" = "$2" ] && break
        sleep 0.1
    done
    echo "$value"
}

$CLICKHOUSE_CLIENT $settings -q "INSERT INTO scmt_sys SELECT number, 1 FROM numbers(10)"

echo "-- scmt_catalog"
# The applier catches up with the insert commit asynchronously.
wait_query "SELECT lag FROM system.scmt_catalog WHERE database = currentDatabase() AND table = 'scmt_sys'" "0"
$CLICKHOUSE_CLIENT -q "
    SELECT catalog_path = concat('/clickhouse/scmt/tables/', toString(uuid)), status,
        applied_position >= 1, next_expected_sequence = applied_position + 1,
        snapshot_position, snapshot_root, truncated_below,
        skipped_groups, skipped_group_headers, skipped_group_reasons,
        fatal_error_code, fatal_error_message = ''
    FROM system.scmt_catalog WHERE database = currentDatabase() AND table = 'scmt_sys'"

echo "-- scmt_blobsets"
$CLICKHOUSE_CLIENT -q "
    SELECT state, kind, storage, objects_namespace, refs >= 1, owner_node != '', reason = ''
    FROM system.scmt_blobsets WHERE table = '$uuid' AND kind = 'insert' ORDER BY blobset"

echo "-- scmt_gc"
$CLICKHOUSE_CLIENT --send_logs_level=fatal -q "SYSTEM SCMT GC"
$CLICKHOUSE_CLIENT -q "
    SELECT latched, eligible, is_leader, last_round IS NOT NULL, last_round_leader, last_round_latched,
        generation >= 1, tables >= 1
    FROM system.scmt_gc"

# The latch stops the round before any work; the system table shows both, and a latched round does nothing.
"${keeper_client[@]}" -q "create '${latch}' 'latch'" > /dev/null
$CLICKHOUSE_CLIENT -q "SELECT latched FROM system.scmt_gc"
$CLICKHOUSE_CLIENT --send_logs_level=fatal -q "SYSTEM SCMT GC"
$CLICKHOUSE_CLIENT -q "SELECT latched, last_round_latched, parts_collected, blobsets_deleted, objects_deleted, errors FROM system.scmt_gc"
"${keeper_client[@]}" -q "rm '${latch}'" > /dev/null
$CLICKHOUSE_CLIENT -q "SELECT latched FROM system.scmt_gc"

$CLICKHOUSE_CLIENT -q "DROP TABLE scmt_sys SYNC"
