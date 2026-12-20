#!/usr/bin/env bash
# Tags: no-ordinary-database, no-fasttest
# no-ordinary-database: `SharedCatalogMergeTree` requires a table UUID.
# no-fasttest: needs Keeper.
#
# P2.5: `merges_executor` setting (`'service'` vs `'local'`) and `OPTIMIZE` routing.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

disk_name="${CLICKHOUSE_TEST_UNIQUE_NAME}_disk"
disk_path="${CLICKHOUSE_DISKS_FILES%/}/${CLICKHOUSE_TEST_UNIQUE_NAME}_blobs/"
disk_definition="disk = disk(name = '${disk_name}', type = 'object_storage', object_storage_type = 'local_blob_storage', metadata_type = 'local', path = '${disk_path}')"
rm -rf "$disk_path"

cleanup()
{
    $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS scmt_svc SYNC" >/dev/null 2>&1 || true
    $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS scmt_loc SYNC" >/dev/null 2>&1 || true
    $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS scmt_bad SYNC" >/dev/null 2>&1 || true
    rm -rf "$disk_path"
}
trap cleanup EXIT

SETTINGS="--async_insert=0 --insert_deduplicate=1 --max_insert_threads=1 --optimize_on_insert=0"

function q()
{
    $CLICKHOUSE_CLIENT $SETTINGS -q "$1"
}

echo "-- 1. merges_executor = 'service': query node executes no merges and OPTIMIZE requires a worker leader"
q "
    DROP TABLE IF EXISTS scmt_svc SYNC;
    CREATE TABLE scmt_svc (k UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k
    SETTINGS ${disk_definition}, merges_executor = 'service';
"
for k in 1 2 3 4 5 6; do
    q "INSERT INTO scmt_svc VALUES (${k})"
done

svc_root="/clickhouse/scmt/tables/$(q "SELECT uuid FROM system.tables WHERE database = currentDatabase() AND name = 'scmt_svc'")"
q "SELECT 'service scheduler candidates', count() FROM system.zookeeper WHERE path = '${svc_root}/leaders/scheduler'"
q "SELECT 'service queue assignments', count() FROM system.zookeeper WHERE path = '${svc_root}/merges/queue'"
q "SELECT 'service active parts', count() FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_svc' AND active"
q "SYSTEM FLUSH LOGS part_log"
q "SELECT 'service query-node merges', count() FROM system.part_log WHERE database = currentDatabase() AND table = 'scmt_svc' AND event_type = 'MergeParts'"
q "OPTIMIZE TABLE scmt_svc FINAL" 2>&1 | grep -o -m1 "NOT_A_LEADER"
q "DROP TABLE scmt_svc SYNC"

echo "-- 2. merges_executor = 'local': scheduler and worker run in-process and OPTIMIZE merges"
q "
    DROP TABLE IF EXISTS scmt_loc SYNC;
    CREATE TABLE scmt_loc (k UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k
    SETTINGS ${disk_definition}, merges_executor = 'local';
"
for k in 1 2 3 4 5 6; do
    q "INSERT INTO scmt_loc VALUES (${k})"
done

q "OPTIMIZE TABLE scmt_loc FINAL"
loc_root="/clickhouse/scmt/tables/$(q "SELECT uuid FROM system.tables WHERE database = currentDatabase() AND name = 'scmt_loc'")"
q "SELECT 'local active parts', count() FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_loc' AND active"
q "SELECT 'local queue after optimize', count() FROM system.zookeeper WHERE path = '${loc_root}/merges/queue'"
q "SELECT 'local data', count(), sum(k) FROM scmt_loc"
q "SYSTEM FLUSH LOGS part_log"
q "SELECT 'local merges > 0', count() > 0 FROM system.part_log WHERE database = currentDatabase() AND table = 'scmt_loc' AND event_type = 'MergeParts'"
q "SYSTEM CHECK SCMT CATALOG scmt_loc"
q "DROP TABLE scmt_loc SYNC"

echo "-- 3. invalid merges_executor is rejected"
q "CREATE TABLE scmt_bad (k UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k SETTINGS ${disk_definition}, merges_executor = 'invalid'" 2>&1 | grep -o -m1 "BAD_ARGUMENTS"
