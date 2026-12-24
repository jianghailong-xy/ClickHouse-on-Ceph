#!/usr/bin/env bash
# Tags: no-ordinary-database, no-fasttest, no-parallel
# no-ordinary-database: `SharedCatalogMergeTree` requires a table UUID.
# no-fasttest: needs Keeper.
# no-parallel: triggers server-wide `SYSTEM SCMT GC` and tracks blobsets in `/clickhouse/scmt/blobsets`.
#
# P1.23: when `SharedCatalogMergeTree` uses a `cache` disk wrapping object storage, GC must remove
# blobs, manifests, and journals from the underlying backing object storage rather than stopping
# at cache eviction.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

blob_disk_name="${CLICKHOUSE_TEST_UNIQUE_NAME}_blob"
cache_disk_name="${CLICKHOUSE_TEST_UNIQUE_NAME}_cache"
blob_path="${CLICKHOUSE_DISKS_FILES%/}/${CLICKHOUSE_TEST_UNIQUE_NAME}_blobs/"
cache_path="${CLICKHOUSE_TEST_UNIQUE_NAME}_cache/"
table_name="scmt_cached_rm"
rm -rf "$blob_path"

cleanup()
{
    $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS ${table_name} SYNC" >/dev/null 2>&1 || true
    rm -rf "$blob_path"
}
trap cleanup EXIT

for _ in $(seq 1 1200); do
    $CLICKHOUSE_CLIENT --send_logs_level=fatal -q "SYSTEM SCMT GC" > /dev/null 2>&1 && break
    sleep 0.1
done

function list_blobsets()
{
    $CLICKHOUSE_CLIENT -q "SELECT name FROM system.zookeeper WHERE path = '/clickhouse/scmt/blobsets' ORDER BY name"
}

blobsets_before=$(list_blobsets)

disk_definition="disk = disk(name = '${cache_disk_name}', type = 'cache', path = '${cache_path}', max_size = '16Mi', max_file_segment_size = '4Mi', cache_on_write_operations = 1, disk = disk(name = '${blob_disk_name}', type = 'object_storage', object_storage_type = 'local_blob_storage', metadata_type = 'local', path = '${blob_path}'))"
settings="--insert_keeper_fault_injection_probability=0 --scmt_keeper_fault_injection_probability=0 --async_insert=0 --max_insert_threads=1"

$CLICKHOUSE_CLIENT -q "
    DROP TABLE IF EXISTS ${table_name} SYNC;
    CREATE TABLE ${table_name} (k UInt64, v String) ENGINE = SharedCatalogMergeTree ORDER BY k SETTINGS ${disk_definition};
"
$CLICKHOUSE_CLIENT $settings -q "INSERT INTO ${table_name} SELECT number, toString(number) FROM numbers(100)"
$CLICKHOUSE_CLIENT -q "SELECT count(), sum(k) FROM ${table_name}"

blobset_id=$(comm -13 <(echo "$blobsets_before") <(list_blobsets) | head -n 1)
[ -n "$blobset_id" ] && echo "blobset_created=1" || echo "blobset_created=0"

files_before=$(find "$blob_path" -type f | wc -l)
[ "$files_before" -gt 0 ] && echo "files_before_gt_0=1" || echo "files_before_gt_0=0"

$CLICKHOUSE_CLIENT -q "DROP TABLE ${table_name} SYNC"

blobset_gone=0
for _ in $(seq 1 300); do
    $CLICKHOUSE_CLIENT --send_logs_level=fatal -q "SYSTEM SCMT GC" > /dev/null 2>&1 || true
    remaining_zk=$($CLICKHOUSE_CLIENT -q "SELECT count() FROM system.zookeeper WHERE path = '/clickhouse/scmt/blobsets' AND name = '${blobset_id}'")
    if [ "$remaining_zk" = "0" ]; then
        blobset_gone=1
        break
    fi
    sleep 0.2
done
echo "blobset_gone=${blobset_gone}"

# GC keeps its state and the records of what it deleted in the meta store.
files_after=$(find "$blob_path" -type f ! -path "*/scmt/meta/gc_state/*" ! -path "*/scmt/meta/tombstones/*" ! -path "*/scmt/meta/orphans/*" | wc -l)
echo "files_after=${files_after}"
