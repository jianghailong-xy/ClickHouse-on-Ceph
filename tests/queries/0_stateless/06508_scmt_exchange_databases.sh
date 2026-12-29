#!/usr/bin/env bash
# Tags: no-fasttest, no-parallel, no-replicated-database
# no-fasttest: needs Keeper.
# no-parallel: the failpoints are global.
# no-replicated-database: creates `Atomic` databases by itself.
#
# `EXCHANGE DATABASES` keeps the owners of the catalogs of `SharedCatalogMergeTree` tables (design section 5.12): an owner is a
# database by its UUID, which the exchange does not change. A table that is activated in the background while the databases
# have exchanged their names, but the tables do not know it yet, must not get the other database as an owner as well: the `DROP`
# of the table would leave its catalog, and its data, forever.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

a="${CLICKHOUSE_DATABASE}_a"
b="${CLICKHOUSE_DATABASE}_b"
disk_name="${CLICKHOUSE_TEST_UNIQUE_NAME}_disk"
disk_path="${CLICKHOUSE_DISKS_FILES%/}/${CLICKHOUSE_TEST_UNIQUE_NAME}_blobs/"
disk_definition="disk = disk(name = '${disk_name}', type = 'object_storage', object_storage_type = 'local_blob_storage', metadata_type = 'local', path = '${disk_path}')"
rm -rf "$disk_path"

function cleanup()
{
    $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT scmt_activation_fail_before_attachment" 2>/dev/null ||:
    $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT exchange_databases_pause_before_renaming_tables" 2>/dev/null ||:
}
trap cleanup EXIT

settings="--insert_keeper_fault_injection_probability=0 --scmt_keeper_fault_injection_probability=0 --async_insert=0"

function run() # query, more arguments
{
    $CLICKHOUSE_CLIENT $settings "${@:2}" -q "$1"
}

# How many owners a catalog has, and its drop state.
function catalog_state() # what, UUID
{
    run "
        SELECT
            '$1',
            (SELECT count() FROM system.zookeeper WHERE path = '/clickhouse/scmt/tables/$2/attachments') || ' owners',
            (SELECT if(countIf(hex(substring(value, 2, 1)) != '00') = 0, 'live', 'dropped')
             FROM system.zookeeper WHERE path = '/clickhouse/scmt/tables/$2' AND name = 'dropped')"
}

a_uuid=$(run "SELECT generateUUIDv4()")
b_uuid=$(run "SELECT generateUUIDv4()")
run "CREATE DATABASE ${a} ENGINE = Atomic"
run "CREATE DATABASE ${b} ENGINE = Atomic"
run "CREATE TABLE ${a}.t UUID '${a_uuid}' (k UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k SETTINGS $disk_definition"
run "CREATE TABLE ${b}.t UUID '${b_uuid}' (k UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k SETTINGS $disk_definition"
run "INSERT INTO ${a}.t SELECT number FROM numbers(3)"
run "INSERT INTO ${b}.t SELECT number FROM numbers(5)"
catalog_state "a" "$a_uuid"
catalog_state "b" "$b_uuid"

echo "-- a table is activated in the background in the middle of the exchange"
run "DETACH DATABASE ${a}"
# The activation fails and is repeated in the background until the failpoint is disabled.
run "SYSTEM ENABLE FAILPOINT scmt_activation_fail_before_attachment"
$CLICKHOUSE_CLIENT $settings --send_logs_level=fatal -q "ATTACH DATABASE ${a}"
run "SYSTEM ENABLE FAILPOINT exchange_databases_pause_before_renaming_tables"
run "EXCHANGE DATABASES ${a} AND ${b}" &
exchange_job=$!
run "SYSTEM WAIT FAILPOINT exchange_databases_pause_before_renaming_tables PAUSE"
run "SYSTEM DISABLE FAILPOINT scmt_activation_fail_before_attachment"
# The activated table registers its reader after its owner.
for _ in $(seq 1 600)
do
    [ "$(run "SELECT count() > 0 FROM system.zookeeper WHERE path = '/clickhouse/scmt/tables/${a_uuid}/readers'")" == "1" ] && break
    sleep 0.1
done
run "SYSTEM NOTIFY FAILPOINT exchange_databases_pause_before_renaming_tables"
wait $exchange_job
run "SELECT 'a', count() FROM ${a}.t"
run "SELECT 'b', count() FROM ${b}.t"
catalog_state "a" "$a_uuid"
catalog_state "b" "$b_uuid"

echo "-- the exchanged databases are attached again, and dropped one after the other"
run "DETACH DATABASE ${b}"
run "ATTACH DATABASE ${b}"
run "INSERT INTO ${b}.t SELECT number + 100 FROM numbers(4)"
run "SELECT 'b', count() FROM ${b}.t"
run "DROP DATABASE ${b} SYNC"
catalog_state "a" "$a_uuid"
catalog_state "b" "$b_uuid"
run "SELECT 'a', count() FROM ${a}.t"
run "DROP TABLE ${a}.t SYNC"
catalog_state "b" "$b_uuid"
run "DROP DATABASE ${a} SYNC"

rm -rf "$disk_path"
