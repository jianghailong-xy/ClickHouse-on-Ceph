#!/usr/bin/env bash
# Tags: no-ordinary-database, no-fasttest, no-parallel
# no-ordinary-database: `SharedCatalogMergeTree` requires a table UUID.
# no-fasttest: needs Keeper.
# no-parallel: a GC round acts on the catalogs of all tables of the server, and the test arms a server-global failpoint.
#
# `P1.17` follow-up: `SYSTEM CHECK SCMT CATALOG` on a truncated log (design section 5.13). The checker starts from the
# published snapshot and applies the log after it: a healthy catalog gives no rows. Negative controls: the test breaks the
# snapshot pointer `T/snapshot` through Keeper, and the checker reports it.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

function cleanup()
{
    $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT scmt_gc_snapshot_every_commit" 2>/dev/null ||:
    $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS scmt_check_snapshot SYNC" >/dev/null 2>&1 ||:
}
trap cleanup EXIT

settings="--insert_keeper_fault_injection_probability=0 --scmt_keeper_fault_injection_probability=0 --async_insert=0 --max_insert_threads=1 --optimize_on_insert=0"

$CLICKHOUSE_CLIENT -q "
    DROP TABLE IF EXISTS scmt_check_snapshot SYNC;
    CREATE TABLE scmt_check_snapshot (k UInt64, p UInt8) ENGINE = SharedCatalogMergeTree PARTITION BY p ORDER BY k
    SETTINGS disk = 'local_disk_2';
"
uuid=$($CLICKHOUSE_CLIENT -q "SELECT uuid FROM system.tables WHERE database = currentDatabase() AND name = 'scmt_check_snapshot'")
table_root="/clickhouse/scmt/tables/${uuid}"

# Background merges change the positions at any time.
function check()
{
    echo "-- $1"
    $CLICKHOUSE_CLIENT -q "SYSTEM CHECK SCMT CATALOG scmt_check_snapshot" \
        | sed -e "s|${uuid}|<table>|g" -e "s|/[0-9]*-[0-9]*/root.bin|/<attempt>/root.bin|" -e "s|position [0-9]*|position <n>|g" -e "s|truncated_below [0-9]*|truncated_below <n>|g"
}

# Rounds until the published snapshot is at the end of the log and nothing before it is left. The server is not the GC leader
# until the candidate of its previous process goes away, and the log is held until the reader publishes its position.
function truncate_log()
{
    local state=""
    for _ in $(seq 1 600); do
        $CLICKHOUSE_CLIENT --send_logs_level=fatal -q "SYSTEM SCMT GC" > /dev/null 2>&1
        state=$($CLICKHOUSE_CLIENT -q "
            SELECT truncated_below > 0, snapshot_position = applied_position, truncated_below = applied_position,
                (SELECT count() FROM system.zookeeper WHERE path = '${table_root}/log')
            FROM system.scmt_catalog WHERE database = currentDatabase() AND table = 'scmt_check_snapshot'")
        [ "$state" == "1	1	1	1" ] && break
        sleep 0.1
    done
    echo "truncated: ${state}"
}

function insert()
{
    $CLICKHOUSE_CLIENT $settings -q "INSERT INTO scmt_check_snapshot SELECT $1 * 100 + number, $1 % 3 FROM numbers(10)"
}

$CLICKHOUSE_CLIENT -q "SYSTEM ENABLE FAILPOINT scmt_gc_snapshot_every_commit"
for i in 0 1 2 3 4 5; do insert $i; done
truncate_log
check "after inserts and a snapshot"

$CLICKHOUSE_CLIENT $settings -q "ALTER TABLE scmt_check_snapshot DROP PARTITION 1"
$CLICKHOUSE_CLIENT $settings -q "OPTIMIZE TABLE scmt_check_snapshot PARTITION 2 FINAL"
insert 6
insert 7
check "the snapshot, and a range drop, a merge and inserts in the log after it"

truncate_log
check "after the next snapshot"
insert 8
$CLICKHOUSE_CLIENT -q "SELECT 'rows', count(), sum(k) FROM scmt_check_snapshot"

keeper_host=$($CLICKHOUSE_CLIENT -q "SELECT host FROM system.zookeeper_connection WHERE name = 'default'")
keeper_port=$($CLICKHOUSE_CLIENT -q "SELECT port FROM system.zookeeper_connection WHERE name = 'default'")
# The test configuration enables Keeper authentication at random (`zookeeper_auth.xml`). The probe runs without
# `CLICKHOUSE_KEEPER_IDENTITY`, which `clickhouse-test` exports from the server config and `keeper-client` uses.
keeper_identity=""
env -u CLICKHOUSE_KEEPER_IDENTITY ${CLICKHOUSE_BINARY} keeper-client --host "$keeper_host" --port "$keeper_port" -q "ls '/clickhouse'" 2>&1 | grep -q "Not authenticated" && keeper_identity="clickhouse:withauth"
keeper_client=(${CLICKHOUSE_BINARY} keeper-client --host "$keeper_host" --port "$keeper_port")
[ -n "$keeper_identity" ] && keeper_client+=(--identity "$keeper_identity")

# The record is the format version (1 byte), the position, the root, the checksum, and `truncated_below`. The positions of the test
# are below 127, so each is one byte: the second and the last one. No GC round runs until the pointer is back.
pointer=$($CLICKHOUSE_CLIENT -q "SELECT hex(value) FROM system.zookeeper WHERE path = '${table_root}' AND name = 'snapshot'")
function set_pointer()
{
    "${keeper_client[@]}" -q "set '${table_root}/snapshot' '$(echo -n "$1" | sed -e 's|..|\\x&|g')'"
}

set_pointer "${pointer:0:2}$(printf '%02X' $((16#${pointer:2:2} + 1)))${pointer:4}"
check "the position of the pointer is not that of the snapshot"
set_pointer "${pointer:0:-2}$(printf '%02X' $((16#${pointer: -2} + 1)))"
check "the log is truncated above the snapshot"
set_pointer "$pointer"
check "the pointer is back"

truncate_log
check "after one more snapshot"
