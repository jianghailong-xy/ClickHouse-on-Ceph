#!/usr/bin/env bash
# Tags: no-ordinary-database, no-fasttest, no-parallel
# no-ordinary-database: `SharedCatalogMergeTree` requires a table UUID.
# no-fasttest: needs Keeper.
# no-parallel: a GC round acts on the catalogs of all tables of the server.
#
# P5.3: garbage collection never removes the objects of a detached part, nor those of a part that was attached again: the new part
# references the same blobsets, and its manifest is one of their objects. Those of a dropped detached part are removed.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

disk_name="${CLICKHOUSE_TEST_UNIQUE_NAME}_detach"
disk_path="${CLICKHOUSE_DISKS_FILES%/}/${CLICKHOUSE_TEST_UNIQUE_NAME}_detach_blobs/"
disk_definition="disk = disk(name = '${disk_name}', type = 'object_storage', object_storage_type = 'local_blob_storage', metadata_type = 'local', path = '${disk_path}')"
rm -rf "$disk_path"

function cleanup()
{
    for failpoint in scmt_detach_after_basis; do
        $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT ${failpoint}" >/dev/null 2>&1 || true
    done
    wait
    $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS scmt_detach SYNC" >/dev/null 2>&1 || true
    rm -rf "$disk_path"
}
trap cleanup EXIT

SETTINGS="--async_insert=0 --max_insert_threads=1 --optimize_on_insert=0 --insert_deduplicate=1 --deduplicate_insert=backward_compatible_choice --insert_keeper_fault_injection_probability=0 --scmt_keeper_fault_injection_probability=0 --enable_lightweight_update=1 --mutations_sync=1 --alter_sync=1 --allow_drop_detached=1"

function q()
{
    $CLICKHOUSE_CLIENT $SETTINGS -q "$1"
}

function detached()
{
    q "SELECT count() FROM system.detached_parts WHERE database = currentDatabase() AND table = 'scmt_detach'"
}

# The objects of the parts, in directories named by a UUID, and their manifests.
function blobs()
{
    find "$disk_path" -type f -path "${disk_path}*-*-*-*-*/*" ! -path "${disk_path}scmt/*" | wc -l
}

function gc()
{
    local before after
    # Until a round removes nothing: a blobset is removed by the round after that of its last reference.
    for _ in $(seq 1 60); do
        before=$(find "$disk_path" -type f | wc -l)
        for _ in 1 2 3; do $CLICKHOUSE_CLIENT --send_logs_level=fatal -q "SYSTEM SCMT GC" || return; done
        after=$(find "$disk_path" -type f | wc -l)
        [ "$before" == "$after" ] && [ "${1:-}" != "wait_for_empty" ] && return
        [ "$(blobs)" == "0" ] && return
        sleep 0.2
    done
    echo "GC did not remove the objects of the parts"
}

# A server that restarted moments ago is not the GC leader until the session of its previous process expires.
for _ in $(seq 1 1200); do
    $CLICKHOUSE_CLIENT --send_logs_level=fatal -q "SYSTEM SCMT GC" > /dev/null 2>&1 && break
    sleep 0.1
done

q "CREATE TABLE scmt_detach (k UInt64, s String) ENGINE = SharedCatalogMergeTree ORDER BY k
   SETTINGS ${disk_definition}, merges_executor = 'local', max_bytes_to_merge_at_max_space_in_pool = 1, old_parts_lifetime = 0"
q "INSERT INTO scmt_detach SELECT number, toString(number) FROM numbers(100)"
q "INSERT INTO scmt_detach SELECT 100 + number, toString(number) FROM numbers(100)"
before=$(blobs)

echo "-- detached parts"
q "ALTER TABLE scmt_detach DETACH PARTITION tuple()"
gc
[ "$(blobs)" == "$before" ] && echo "all objects are left"

echo "-- attached parts"
q "ALTER TABLE scmt_detach ATTACH PARTITION tuple()"
gc
[ "$(blobs)" == "$before" ] && echo "all objects are left"
# The references of the detached parts are gone, those of the attached ones are left.
q "SYSTEM CHECK SCMT CATALOG scmt_detach"
q "DETACH TABLE scmt_detach SYNC"
q "ATTACH TABLE scmt_detach"
q "SELECT count(), sum(k), sum(length(s)) FROM scmt_detach"
q "CHECK TABLE scmt_detach SETTINGS check_query_single_value_result = 1"

echo "-- dropped detached parts"
q "ALTER TABLE scmt_detach DETACH PARTITION tuple()"
q "ALTER TABLE scmt_detach DROP DETACHED PARTITION tuple()"
gc wait_for_empty
echo "objects of parts: $(blobs)"
q "SYSTEM CHECK SCMT CATALOG scmt_detach"
