#!/usr/bin/env bash
# Tags: no-ordinary-database, no-fasttest, no-parallel
# no-fasttest: needs Keeper.
# no-parallel: the pauseable failpoint `scmt_node_start_before_snapshot_read` stops the reader registration of every
# `SharedCatalogMergeTree` table of the server, which would stop the tables of other tests from starting.
#
# P1.13 (with the `sh` coverage of the plan row of P1.12): the server's reader registration through SQL (design
# section 5.9). The table is served after its registration in `T/readers`. When the reader node vanishes (as after a
# Keeper session loss), the node serves no new query (the retryable `SCMT_TABLE_NOT_SERVED`) until it registered
# again, which the paused failpoint holds back; a query that was running is cancelled once `session_loss_query_grace`
# expires; and the node registers again under a new reader ID.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

failpoint=scmt_node_start_before_snapshot_read
long_query_id="${CLICKHOUSE_TEST_UNIQUE_NAME}_long"
long_query_log="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_long.log"

function cleanup()
{
    # Both fail harmlessly when the test already released and disabled the failpoint.
    $CLICKHOUSE_CLIENT -q "SYSTEM NOTIFY FAILPOINT ${failpoint}" 2>/dev/null ||:
    $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT ${failpoint}" 2>/dev/null ||:
}
trap cleanup EXIT

$CLICKHOUSE_CLIENT -q "
    DROP TABLE IF EXISTS scmt_loss;
    CREATE TABLE scmt_loss (k UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k
    SETTINGS disk = 'local_disk_2', session_loss_query_grace = 1;
    INSERT INTO scmt_loss SELECT number FROM numbers(40) SETTINGS insert_keeper_fault_injection_probability = 0;
"

uuid=$($CLICKHOUSE_CLIENT -q "SELECT uuid FROM system.tables WHERE database = currentDatabase() AND name = 'scmt_loss'")
readers_path="/clickhouse/scmt/tables/${uuid}/readers"
keeper_host=$($CLICKHOUSE_CLIENT -q "SELECT host FROM system.zookeeper_connection WHERE name = 'default'")
keeper_port=$($CLICKHOUSE_CLIENT -q "SELECT port FROM system.zookeeper_connection WHERE name = 'default'")
# The test configuration enables Keeper authentication at random (`zookeeper_auth.xml`), and the catalog is then not
# readable without it: the Keeper clients of the test use the same identity whenever the server does. The probe runs
# without `CLICKHOUSE_KEEPER_IDENTITY`, which `clickhouse-test` exports from the server config and `keeper-client`
# uses: with it, the probe never fails, and the `clickhouse-local` nodes of the test would connect without identity.
keeper_identity=""
env -u CLICKHOUSE_KEEPER_IDENTITY ${CLICKHOUSE_BINARY} keeper-client --host "$keeper_host" --port "$keeper_port" -q "ls '/clickhouse/scmt'" 2>&1 | grep -q "Not authenticated" && keeper_identity="clickhouse:withauth"
keeper_client=(${CLICKHOUSE_BINARY} keeper-client --host "$keeper_host" --port "$keeper_port")
[ -n "$keeper_identity" ] && keeper_client+=(--identity "$keeper_identity")

function reader_ids()
{
    $CLICKHOUSE_CLIENT -q "SELECT groupArray(name) FROM (SELECT name FROM system.zookeeper WHERE path = '${readers_path}' ORDER BY name)"
}

# Runs the query until its result (or error code) contains the expected text; prints what it got last.
function wait_query()
{
    local query=$1 expected=$2 result=""
    for _ in $(seq 1 600); do
        result=$($CLICKHOUSE_CLIENT -q "$query" 2>&1 | grep -o -m1 -E "SCMT_TABLE_NOT_SERVED|^[0-9]+$")
        [ "$result" == "$expected" ] && break
        sleep 0.1
    done
    echo "$result"
}

echo "-- the table is served once the node is registered in T/readers"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM scmt_loss"
old_ids=$(reader_ids)
$CLICKHOUSE_CLIENT -q "SELECT length(${old_ids})"

# A query that runs for about 12 seconds (0.3 s for each of 40 rows), holding its pin.
$CLICKHOUSE_CLIENT --query_id "$long_query_id" -q "SELECT sleepEachRow(0.3) FROM scmt_loss SETTINGS max_threads = 1, function_sleep_max_microseconds_per_block = 60000000 FORMAT Null" > "$long_query_log" 2>&1 &
long_query_job=$!
wait_query "SELECT count() FROM system.processes WHERE query_id = '${long_query_id}'" "1" > /dev/null

echo "-- the reader node vanishes: the node registers again, paused by the failpoint, and serves no new query"
$CLICKHOUSE_CLIENT -q "SYSTEM ENABLE FAILPOINT ${failpoint}"
old_id=$(echo "$old_ids" | tr -d "[]'")
# If the removal fails, the test stops at once: waiting for the failpoint would hold it paused, server-wide, until the
# test times out.
"${keeper_client[@]}" -q "rm '${readers_path}/${old_id}'" || exit 1
$CLICKHOUSE_CLIENT -q "SYSTEM WAIT FAILPOINT ${failpoint} PAUSE"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM scmt_loss" 2>&1 | grep -o -m1 "SCMT_TABLE_NOT_SERVED"
# No reader node while the registration is paused.
$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.zookeeper WHERE path = '${readers_path}'"

echo "-- the node registers again under a new reader ID and serves"
$CLICKHOUSE_CLIENT -q "SYSTEM NOTIFY FAILPOINT ${failpoint}"
$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT ${failpoint}"
wait_query "SELECT count() FROM scmt_loss" "40"
new_ids=$(reader_ids)
$CLICKHOUSE_CLIENT -q "SELECT length(${new_ids}), hasAny(${new_ids}, ${old_ids})"

echo "-- the query that ran during the loss is cancelled after session_loss_query_grace"
wait $long_query_job
grep -o -m1 "SCMT_TABLE_NOT_SERVED" "$long_query_log"

$CLICKHOUSE_CLIENT -q "DROP TABLE scmt_loss"
rm -f "$long_query_log"
