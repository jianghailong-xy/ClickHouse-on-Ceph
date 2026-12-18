#!/usr/bin/env bash
# Tags: no-ordinary-database, no-replicated-database, no-fasttest, no-parallel, no-scmt
# no-ordinary-database, no-replicated-database: `UNDROP TABLE` needs an `Atomic` database.
# no-fasttest: needs Keeper.
# no-parallel: a GC round acts on the catalogs of all tables of the server.
# no-scmt: creates an explicit plain `MergeTree` control table to contrast against `SharedCatalogMergeTree`.
#
# P1.19 follow-up: `SYSTEM CHECK SCMT CATALOG`, the catalog invariant checker of the fault-injection test plan (section
# 2, item 3; design section 5.13). It applies the table's whole catalog log and checks the invariants of protocol
# section 6 against the Keeper tree, one row per violation. A healthy catalog gives no rows: after inserts, part and
# range drops, `TRUNCATE`, GC rounds, and `DROP TABLE` / `UNDROP TABLE`. Negative controls: the test breaks the
# catalog through Keeper, the checker reports the broken invariant, and after the test repairs it no row again.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# A server that restarted moments ago is not the GC leader until the Keeper session of its previous process expires and
# that process's candidate goes away.
for _ in $(seq 1 1200); do
    $CLICKHOUSE_CLIENT --send_logs_level=fatal -q "SYSTEM SCMT GC" > /dev/null 2>&1 && break
    sleep 0.1
done

settings="--insert_keeper_fault_injection_probability=0 --scmt_keeper_fault_injection_probability=0 --async_insert=0 --max_insert_threads=1"
# The local drop stays in the queue of dropped tables, so that `UNDROP` finds it.
drop_settings="--database_atomic_wait_for_drop_and_detach_synchronously=0"

$CLICKHOUSE_CLIENT -q "
    DROP TABLE IF EXISTS scmt_check SYNC;
    CREATE TABLE scmt_check (k UInt64, p UInt8) ENGINE = SharedCatalogMergeTree PARTITION BY p ORDER BY k
    SETTINGS disk = 'local_disk_2';
"
uuid=$($CLICKHOUSE_CLIENT -q "SELECT uuid FROM system.tables WHERE database = currentDatabase() AND name = 'scmt_check'")
table_root="/clickhouse/scmt/tables/${uuid}"

# The rows of the checker with the UUIDs of the test replaced by names, so that the reference is stable.
function check()
{
    echo "-- $1"
    $CLICKHOUSE_CLIENT -q "SYSTEM CHECK SCMT CATALOG scmt_check" | sed -e "s|${uuid}|<table>|g" \
        -e "s|${part:-none}|<part>|g" -e "s|${blobset:-none}|<blobset>|g" -e "s|${dropped_part:-none}|<dropped_part>|g" \
        -e "s|${dropped_blobset:-none}|<dropped_blobset>|g" -e "s|position [0-9]* above the GC horizon [0-9]*|position <r> above the GC horizon <H>|"
}

# The blobset that references part `$1` (`R/blobsets/{b}/refs/{u}`).
function blobset_of()
{
    $CLICKHOUSE_CLIENT -q "
        SELECT splitByChar('/', path)[5] FROM system.zookeeper
        WHERE path IN (SELECT '/clickhouse/scmt/blobsets/' || name || '/refs' FROM system.zookeeper WHERE path = '/clickhouse/scmt/blobsets')
            AND name = '$1'"
}

check "empty table"

for i in 0 1 2 3 4 5; do
    $CLICKHOUSE_CLIENT $settings -q "INSERT INTO scmt_check SELECT ${i} * 100 + number, ${i} % 3 FROM numbers(10)"
done
check "after inserts"

part_name=$($CLICKHOUSE_CLIENT -q "SELECT name FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_check' AND active AND partition_id = '2' ORDER BY name LIMIT 1")
$CLICKHOUSE_CLIENT -q "
    ALTER TABLE scmt_check DROP PART '${part_name}';
    ALTER TABLE scmt_check DROP PARTITION 1;
"
check "after DROP PART and DROP PARTITION"

$CLICKHOUSE_CLIENT --send_logs_level=fatal -q "SYSTEM SCMT GC"
$CLICKHOUSE_CLIENT --send_logs_level=fatal -q "SYSTEM SCMT GC"
check "after GC rounds"

$CLICKHOUSE_CLIENT -q "TRUNCATE TABLE scmt_check"
$CLICKHOUSE_CLIENT $settings -q "INSERT INTO scmt_check SELECT 1000 + number, number % 3 FROM numbers(30)"
$CLICKHOUSE_CLIENT --send_logs_level=fatal -q "SYSTEM SCMT GC"
check "after TRUNCATE, an insert and a GC round"

$CLICKHOUSE_CLIENT $drop_settings -q "DROP TABLE scmt_check"
$CLICKHOUSE_CLIENT -q "UNDROP TABLE scmt_check"
check "after DROP TABLE and UNDROP TABLE"
$CLICKHOUSE_CLIENT -q "SELECT 'rows', count(), sum(k) FROM scmt_check"

# Negative controls: each breaks the catalog through Keeper, checks, and repairs it.
keeper_host=$($CLICKHOUSE_CLIENT -q "SELECT host FROM system.zookeeper_connection WHERE name = 'default'")
keeper_port=$($CLICKHOUSE_CLIENT -q "SELECT port FROM system.zookeeper_connection WHERE name = 'default'")
# The test configuration enables Keeper authentication at random (`zookeeper_auth.xml`). The probe runs without
# `CLICKHOUSE_KEEPER_IDENTITY`, which `clickhouse-test` exports from the server config and `keeper-client` uses.
keeper_identity=""
env -u CLICKHOUSE_KEEPER_IDENTITY ${CLICKHOUSE_BINARY} keeper-client --host "$keeper_host" --port "$keeper_port" -q "ls '/clickhouse/scmt'" 2>&1 | grep -q "Not authenticated" && keeper_identity="clickhouse:withauth"
keeper_client=(${CLICKHOUSE_BINARY} keeper-client --host "$keeper_host" --port "$keeper_port")
[ -n "$keeper_identity" ] && keeper_client+=(--identity "$keeper_identity")

# An active part: `T/parts` can still hold the records of parts that `TRUNCATE` removed, until a GC round finds the
# horizon above their removal.
part=$($CLICKHOUSE_CLIENT -q "SELECT uuid FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_check' AND active ORDER BY name LIMIT 1")
blobset=$(blobset_of "$part")

# R2: the reference of an active part is gone.
"${keeper_client[@]}" -q "rm '/clickhouse/scmt/blobsets/${blobset}/refs/${part}'"
check "an active part without its reference"
"${keeper_client[@]}" -q "touch '/clickhouse/scmt/blobsets/${blobset}/refs/${part}'"
check "the reference is back"

# I-FENCE: a range fence that no group of the log bumped.
"${keeper_client[@]}" -q "touch '${table_root}/fences/no_such_partition'"
check "a fence no group bumped"
"${keeper_client[@]}" -q "rm '${table_root}/fences/no_such_partition'"
check "the fence is gone"

# I-H2: a part dropped above the GC horizon (no GC round since) loses its reference, as if GC had collected it early.
dropped_part=$part
dropped_blobset=$blobset
part_name=$($CLICKHOUSE_CLIENT -q "SELECT name FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_check' AND active AND uuid = '${dropped_part}'")
$CLICKHOUSE_CLIENT -q "ALTER TABLE scmt_check DROP PART '${part_name}'"
part=""
blobset=""
check "after DROP PART"
"${keeper_client[@]}" -q "rm '/clickhouse/scmt/blobsets/${dropped_blobset}/refs/${dropped_part}'"
check "a part removed above the GC horizon without its reference"
"${keeper_client[@]}" -q "touch '/clickhouse/scmt/blobsets/${dropped_blobset}/refs/${dropped_part}'"
check "the reference is back"

echo "-- the statement formats as it parses"
$CLICKHOUSE_FORMAT --query "system check scmt catalog db.t"
$CLICKHOUSE_FORMAT --query "SYSTEM CHECK SCMT CATALOG t"

echo "-- not a SharedCatalogMergeTree table"
$CLICKHOUSE_CLIENT -q "
    DROP TABLE IF EXISTS scmt_check_mt;
    CREATE TABLE scmt_check_mt (k UInt64) ENGINE = MergeTree ORDER BY k;
"
$CLICKHOUSE_CLIENT -q "SYSTEM CHECK SCMT CATALOG scmt_check_mt" 2>&1 | grep -o -m1 "BAD_ARGUMENTS"

$CLICKHOUSE_CLIENT -q "
    DROP TABLE scmt_check_mt;
    DROP TABLE scmt_check SYNC;
"
