#!/usr/bin/env bash
# Tags: no-ordinary-database, no-fasttest, no-parallel
# no-ordinary-database: `SharedCatalogMergeTree` requires a table UUID.
# no-fasttest: needs Keeper.
# no-parallel: arms a server-global failpoint that pauses the next claimed merge, whichever table it is on.
#
# P2.8: merges and patch parts of `SharedCatalogMergeTree` (design section 9.3, protocol section 7.2). A merge of patch parts
# must not span the data version of a part: the part would have only some of the updates of the merged patch part. A queued
# merge that applies a patch part is going to create such a part, and no check of the commits would notice it.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

disk_name="${CLICKHOUSE_TEST_UNIQUE_NAME}_lwm"
disk_path="${CLICKHOUSE_DISKS_FILES%/}/${CLICKHOUSE_TEST_UNIQUE_NAME}_lwm_blobs/"
disk_definition="disk = disk(name = '${disk_name}', type = 'object_storage', object_storage_type = 'local_blob_storage', metadata_type = 'local', path = '${disk_path}')"
rm -rf "$disk_path"

failpoint="scmt_merge_after_claim"
cleanup()
{
    $CLICKHOUSE_CLIENT -q "SYSTEM NOTIFY FAILPOINT ${failpoint}" >/dev/null 2>&1 || true
    $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT ${failpoint}" >/dev/null 2>&1 || true
    wait
    $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS scmt_lwm SYNC" >/dev/null 2>&1 || true
    rm -rf "$disk_path"
}
trap cleanup EXIT

SETTINGS="--async_insert=0 --max_insert_threads=1 --optimize_on_insert=0 --insert_keeper_fault_injection_probability=0 --scmt_keeper_fault_injection_probability=0 --enable_lightweight_update=1 --alter_update_mode=heavy --apply_patch_parts=1 --apply_mutations_on_fly=1 --optimize_throw_if_noop=0 --optimize_skip_merged_partitions=0"

function q()
{
    $CLICKHOUSE_CLIENT $SETTINGS -q "$1"
}

# No background merge is selected (the limit is below the size of any two parts), only those of `OPTIMIZE`.
function create_table()
{
    q "DROP TABLE IF EXISTS scmt_lwm SYNC"
    q "CREATE TABLE scmt_lwm (k UInt64, a UInt64, b UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k
       SETTINGS ${disk_definition}, merges_executor = 'local', enable_block_number_column = 1, enable_block_offset_column = 1,
           max_bytes_to_merge_at_max_space_in_pool = 1, remove_unused_patch_parts = $1"
    q "INSERT INTO scmt_lwm SELECT number, 1, 1 FROM numbers(10)"
    q "INSERT INTO scmt_lwm SELECT number, 1, 1 FROM numbers(10, 10)"
}

function rows()
{
    q "SELECT count(), sum(a), sum(b) FROM scmt_lwm"
}

# The numbers of regular and patch parts, and the number of different data versions of the patch parts.
function parts()
{
    q "SELECT countIf(NOT startsWith(name, 'patch')), countIf(startsWith(name, 'patch')), uniqExactIf(data_version, startsWith(name, 'patch'))
       FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_lwm' AND active"
}

function patch_partition()
{
    q "SELECT any(partition_id) FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_lwm' AND active AND startsWith(name, 'patch')"
}

echo "-- a merge of patch parts"
create_table 0
q "UPDATE scmt_lwm SET a = a * 10 WHERE k < 15"
q "UPDATE scmt_lwm SET a = a + 1 WHERE k >= 5"
q "UPDATE scmt_lwm SET a = a * 2 WHERE k % 2 = 0"
parts
rows
q "OPTIMIZE TABLE scmt_lwm PARTITION ID '$(patch_partition)' FINAL"
parts
rows

echo "-- a patch partition is dropped with its partition, not by itself"
q "ALTER TABLE scmt_lwm DROP PARTITION ID '$(patch_partition)'" 2>&1 | grep -o -m1 "BAD_ARGUMENTS"
rows

echo "-- a merge applies the patch parts; without remove_unused_patch_parts they stay"
q "OPTIMIZE TABLE scmt_lwm FINAL"
parts
q "SELECT count(), sum(a), sum(b) FROM scmt_lwm SETTINGS apply_patch_parts = 0"
q "SYSTEM CHECK SCMT CATALOG scmt_lwm"

echo "-- while a merge applies a patch part, an update is committed and the patch parts are not merged across the version of the result"
create_table 0
q "UPDATE scmt_lwm SET a = a * 10 WHERE 1"
q "SYSTEM ENABLE FAILPOINT ${failpoint}"
q "OPTIMIZE TABLE scmt_lwm FINAL" &
q "SYSTEM WAIT FAILPOINT ${failpoint} PAUSE"
q "SELECT type, partition_id, length(source_parts), length(applied_patches) FROM system.merge_assignments WHERE database = currentDatabase() AND table = 'scmt_lwm'"
q "UPDATE scmt_lwm SET a = a + 1 WHERE 1"
q "OPTIMIZE TABLE scmt_lwm PARTITION ID '$(patch_partition)'"
parts
q "SYSTEM NOTIFY FAILPOINT ${failpoint}"
wait
parts
rows
q "SELECT count(), sum(a), sum(b) FROM scmt_lwm SETTINGS apply_patch_parts = 0"
# The result has the version of the first patch part: it has that update and not the second one, so the two are still not merged.
q "OPTIMIZE TABLE scmt_lwm PARTITION ID '$(patch_partition)' FINAL"
parts
rows
q "SYSTEM CHECK SCMT CATALOG scmt_lwm"

echo "-- patch parts that every part has are removed, the others are not"
create_table 1
q "UPDATE scmt_lwm SET a = a * 10 WHERE 1"
q "UPDATE scmt_lwm SET b = b + 1 WHERE 1"
q "SYSTEM ENABLE FAILPOINT ${failpoint}"
q "OPTIMIZE TABLE scmt_lwm FINAL" &
q "SYSTEM WAIT FAILPOINT ${failpoint} PAUSE"
q "UPDATE scmt_lwm SET a = a + 1 WHERE k = 0"
q "SYSTEM NOTIFY FAILPOINT ${failpoint}"
wait
for _ in $(seq 1 300); do
    [ "$(parts)" == "$(echo -e '1\t1\t1')" ] && break
    sleep 0.2
done
parts
rows
q "SYSTEM CHECK SCMT CATALOG scmt_lwm"
