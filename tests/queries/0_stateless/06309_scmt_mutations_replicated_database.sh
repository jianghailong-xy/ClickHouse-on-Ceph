#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: needs Keeper.
#
# P2.6: mutations of a `SharedCatalogMergeTree` table in a `Replicated` database (design section 5.12). The mutation is one
# group in the shared catalog, committed by the replica that runs the query. In the DDL log of the database, every replica
# would commit it again, and `UPDATE a = a + 1` would be applied once per replica. So `ALTER ... UPDATE / DELETE`,
# `DELETE FROM` and `KILL MUTATION` leave no entry in the DDL log. `test_scmt_replicated_database` runs them on two servers.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

db="${CLICKHOUSE_DATABASE}_scmt_mut"
zk_path="/test/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}/scmt_mut"
disk_name="${CLICKHOUSE_TEST_UNIQUE_NAME}_scmt"
disk_path="${CLICKHOUSE_DISKS_FILES%/}/${CLICKHOUSE_TEST_UNIQUE_NAME}_scmt_blobs/"
disk_definition="disk = disk(name = '${disk_name}', type = 'object_storage', object_storage_type = 'local_blob_storage', metadata_type = 'local', path = '${disk_path}')"
rm -rf "$disk_path"

# No status output of the DDL, single-part inserts, no random Keeper faults, synchronous mutations.
SETTINGS="--distributed_ddl_output_mode=none --insert_keeper_fault_injection_probability=0 --scmt_keeper_fault_injection_probability=0 --async_insert=0 --max_insert_threads=1 --mutations_sync=1 --lightweight_deletes_sync=1 --lightweight_delete_mode=alter_update"

function q()
{
    $CLICKHOUSE_CLIENT $SETTINGS -q "$1"
}

function ddl_entries()
{
    q "SELECT count() FROM system.zookeeper WHERE path = '${zk_path}/log'"
}

# Runs the statement and prints how many entries it added to the DDL log, and the rows.
function run()
{
    local before
    before=$(ddl_entries)
    q "$1" > /dev/null
    echo "DDL entries: $(( $(ddl_entries) - before )), rows: $(q "SELECT count(), sum(a) FROM ${db}.t" | tr '\t' ' ')"
}

q "CREATE DATABASE ${db} ENGINE = Replicated('${zk_path}', 's1', 'r1')"
q "CREATE TABLE ${db}.t (k UInt64, a UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k SETTINGS ${disk_definition}"
q "INSERT INTO ${db}.t SELECT number, 0 FROM numbers(10)"

echo "-- ALTER ... UPDATE / DELETE and DELETE FROM"
run "ALTER TABLE ${db}.t UPDATE a = a + 1 WHERE 1"
run "ALTER TABLE ${db}.t UPDATE a = a + 1 WHERE k < 5, DELETE WHERE k = 9"
run "DELETE FROM ${db}.t WHERE k = 0"
# The same from inside the database: `USE` and an unqualified name.
before=$(ddl_entries)
q "USE ${db}; ALTER TABLE t UPDATE a = a + 1 WHERE 1"
echo "DDL entries: $(( $(ddl_entries) - before )), rows: $(q "SELECT count(), sum(a) FROM ${db}.t" | tr '\t' ' ')"

echo "-- KILL MUTATION"
q "SYSTEM STOP MERGES ${db}.t"
run "ALTER TABLE ${db}.t UPDATE a = a + 1000 WHERE 1 SETTINGS mutations_sync = 0"
run "KILL MUTATION WHERE database = '${db}' AND table = 't' AND NOT is_done"
q "SYSTEM START MERGES ${db}.t"
run "ALTER TABLE ${db}.t UPDATE a = a + 1 WHERE 1"
q "SELECT count(), sum(is_killed), min(is_done) FROM system.mutations WHERE database = '${db}' AND table = 't'"

echo "-- an ALTER that also changes the metadata is refused as a whole"
q "ALTER TABLE ${db}.t UPDATE a = a + 1 WHERE 1, ADD COLUMN b UInt64" 2>&1 | grep -o -m1 "QUERY_IS_PROHIBITED"
q "SELECT count(), sum(a) FROM ${db}.t"
q "SYSTEM CHECK SCMT CATALOG ${db}.t"

q "DROP TABLE ${db}.t SYNC"
q "DROP DATABASE ${db} SYNC"
rm -rf "$disk_path"
