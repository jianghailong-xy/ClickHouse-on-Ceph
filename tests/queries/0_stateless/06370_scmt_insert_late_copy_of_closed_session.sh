#!/usr/bin/env bash
# Tags: no-ordinary-database, no-fasttest, no-parallel
# no-ordinary-database: `SharedCatalogMergeTree` requires a table UUID.
# no-fasttest: needs Keeper.
# no-parallel: arms a server-global failpoint of Keeper, and closes the Keeper session of the server.
#
# P1.24: a late copy of the commit of an insert (adversary K12; protocol section 3.6; fault-injection test plan, section 3.1,
# `scmt_m_insert_late`). Keeper holds back the `multi` of the commit, and the server loses the session that sent it. The insert
# commits in a new session. Then Keeper processes the first `multi`, in the old session: it must not apply.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

failpoint=scmt_m_insert_late
insert_log="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_insert.log"

function cleanup()
{
    $CLICKHOUSE_CLIENT -q "SYSTEM NOTIFY FAILPOINT ${failpoint}" 2>/dev/null ||:
    $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT ${failpoint}" 2>/dev/null ||:
    rm -f "$insert_log"
}
trap cleanup EXIT

function wait_for()
{
    local result=""
    for _ in $(seq 1 600); do
        result=$($CLICKHOUSE_CLIENT -q "$1" 2>&1)
        [ "$result" == "$2" ] && return 0
        sleep 0.1
    done
    echo "Timeout: \`$1\` returned \`$result\`, expected \`$2\`"
}

$CLICKHOUSE_CLIENT -q "
    DROP TABLE IF EXISTS scmt_late_insert;
    CREATE TABLE scmt_late_insert (k UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k SETTINGS disk = 'local_disk_2'"
uuid=$($CLICKHOUSE_CLIENT -q "SELECT uuid FROM system.tables WHERE database = currentDatabase() AND name = 'scmt_late_insert'")
root="/clickhouse/scmt/tables/${uuid}"
# The headers of the groups in the log and the records of the parts, as `<log entries> <parts>`.
counts="SELECT anyIf(numChildren, name = 'log'), anyIf(numChildren, name = 'parts') FROM system.zookeeper WHERE path = '${root}'"

read -r log_before parts_before <<< "$($CLICKHOUSE_CLIENT -q "$counts")"
session=$($CLICKHOUSE_CLIENT -q "SELECT client_id FROM system.zookeeper_connection WHERE name = 'default'")
# The reader node of the table belongs to the session, so it shows when Keeper has closed the session.
sessions="SELECT countIf(ephemeralOwner = ${session}), countIf(ephemeralOwner != ${session}) FROM system.zookeeper WHERE path = '${root}/readers'"
$CLICKHOUSE_CLIENT -q "$sessions"

echo "-- the commit is held back in Keeper, the session is lost, and the insert commits in a new session"
$CLICKHOUSE_CLIENT -q "SYSTEM ENABLE FAILPOINT ${failpoint}"
$CLICKHOUSE_CLIENT -q "INSERT INTO scmt_late_insert SELECT number FROM numbers(100) SETTINGS async_insert = 0, max_insert_threads = 1, insert_keeper_fault_injection_probability = 0" > "$insert_log" 2>&1 &
insert_job=$!
$CLICKHOUSE_CLIENT -q "SYSTEM WAIT FAILPOINT ${failpoint} PAUSE"
$CLICKHOUSE_CLIENT -q "SYSTEM RECONNECT ZOOKEEPER"
wait $insert_job && echo "acknowledged"
cat "$insert_log"
read -r log_after parts_after <<< "$($CLICKHOUSE_CLIENT -q "$counts")"
echo "log entries +$((log_after - log_before)), parts +$((parts_after - parts_before))"
echo "the old session is still open: $($CLICKHOUSE_CLIENT -q "SELECT countIf(ephemeralOwner = ${session}) FROM system.zookeeper WHERE path = '${root}/readers'")"

echo "-- Keeper processes the late copy, and then closes the old session"
$CLICKHOUSE_CLIENT -q "SYSTEM NOTIFY FAILPOINT ${failpoint}"
wait_for "$sessions" $'0\t1'
read -r log_late parts_late <<< "$($CLICKHOUSE_CLIENT -q "$counts")"
echo "log entries +$((log_late - log_after)), parts +$((parts_late - parts_after))"
wait_for "SELECT count(), uniqExact(k) FROM scmt_late_insert" $'100\t100'
$CLICKHOUSE_CLIENT -q "SELECT count(), uniqExact(k) FROM scmt_late_insert"
$CLICKHOUSE_CLIENT -q "SYSTEM CHECK SCMT CATALOG scmt_late_insert"

$CLICKHOUSE_CLIENT -q "DROP TABLE scmt_late_insert"
