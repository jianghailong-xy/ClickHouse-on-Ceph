#!/usr/bin/env bash
# Tags: no-fasttest, no-parallel, no-replicated-database
# no-fasttest: needs Keeper.
# no-parallel: the failpoint is global, and any query that creates a `SharedCatalogMergeTree` table takes it.
# no-replicated-database: creates `Replicated` databases by itself.
#
# P1.19: a query of a `Replicated` database that another replica has cancelled does not register the database as an owner of
# the catalog any more: a later query could have dropped the table, and nothing would remove the owner (design section 5.12,
# protocol section 11.4). Both replicas of the database are on this server.

# The warnings about explicit UUIDs in a `Replicated` database are expected.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

db="${CLICKHOUSE_DATABASE}_db"
zk_path="/test/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}/db"
disk_name="${CLICKHOUSE_TEST_UNIQUE_NAME}_cancelled"
disk_path="${CLICKHOUSE_DISKS_FILES%/}/${CLICKHOUSE_TEST_UNIQUE_NAME}_cancelled_blobs/"
disk_definition="disk = disk(name = '${disk_name}', type = 'object_storage', object_storage_type = 'local_blob_storage', metadata_type = 'local', path = '${disk_path}')"
rm -rf "$disk_path"
failpoint=scmt_register_attachment_after_basis
trap '$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT $failpoint" 2>/dev/null ||:' EXIT

ddl="--scmt_keeper_fault_injection_probability=0 --distributed_ddl_output_mode=none --database_replicated_allow_explicit_uuid=1"

function catalog_state() # what
{
    $CLICKHOUSE_CLIENT -q "
        SELECT
            '$1',
            (SELECT arraySort(groupArray(extract(name, '^[a-z]+'))) FROM system.zookeeper WHERE path = '/clickhouse/scmt/tables/$uuid/attachments'),
            (SELECT if(countIf(hex(substring(value, 2, 1)) != '00') = 0, 'live', 'dropped')
             FROM system.zookeeper WHERE path = '/clickhouse/scmt/tables/$uuid' AND name = 'dropped')"
}

for replica in r1 r2
do
    $CLICKHOUSE_CLIENT $ddl -q "CREATE DATABASE ${db}_$replica ENGINE = Replicated('$zk_path', 's1', '$replica') SETTINGS wait_entry_commited_timeout_sec = 1"
done
uuid=$($CLICKHOUSE_CLIENT -q "SELECT generateUUIDv4()")

$CLICKHOUSE_CLIENT -q "SYSTEM ENABLE FAILPOINT $failpoint"
$CLICKHOUSE_CLIENT $ddl -q "CREATE TABLE ${db}_r1.t UUID '$uuid' (k UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k SETTINGS $disk_definition" 2>&1 \
    | grep -o -m1 "another replica has cancelled the query" &
timeout 60 $CLICKHOUSE_CLIENT -q "SYSTEM WAIT FAILPOINT $failpoint PAUSE"

# The other replica waits a second for the query to commit, and then cancels it: it removes the node `try` of its entry.
for _ in {1..300}
do
    tries=$($CLICKHOUSE_CLIENT -q "
        SELECT count() FROM system.zookeeper
        WHERE path IN (SELECT '$zk_path/log/' || name FROM system.zookeeper WHERE path = '$zk_path/log') AND name = 'try'")
    [ "$tries" = 0 ] && break
    sleep 0.1
done
$CLICKHOUSE_CLIENT -q "SYSTEM NOTIFY FAILPOINT $failpoint"
wait
catalog_state "cancelled"
$CLICKHOUSE_CLIENT -q "SELECT value FROM system.zookeeper WHERE path = '$zk_path/catalogs_without_stub'"

for replica in r1 r2
do
    $CLICKHOUSE_CLIENT $ddl -q "DROP DATABASE ${db}_$replica SYNC"
    catalog_state "$replica dropped"
done
rm -rf "$disk_path"
