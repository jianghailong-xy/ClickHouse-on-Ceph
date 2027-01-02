#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: needs Keeper.
#
# P3.5: an orphan scan that used up the objects of one background round goes on in the next round at once, and not after the interval of GC
# (design section 5.6, step 4): a pool with many millions of objects takes hundreds of rounds.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./06367_scmt_local_catalog.lib
. "$CUR_DIR"/06367_scmt_local_catalog.lib

reader=""
function cleanup()
{
    [ -n "$reader" ] && kill -9 "$reader" 2>/dev/null && wait "$reader" 2>/dev/null
    drop_catalog
}
trap cleanup EXIT

# The record of a scan is removed after the grace.
gc_config "<orphan_grace_ms>3600000</orphan_grace_ms><orphan_scan_objects_per_round>1</orphan_scan_objects_per_round>"
node "CREATE DATABASE d ENGINE = Atomic; CREATE TABLE d.t (k UInt64, p UInt8) ENGINE = SharedCatalogMergeTree PARTITION BY p ORDER BY k SETTINGS ${disk_definition};
    INSERT INTO d.t SELECT number, number FROM numbers(10)"

# A scan leaves a record of its end in the storage.
function finished_scans()
{
    find "$disk_path" -type f -path '*/meta/orphans/*' -name '*done*' -not -name '.tmp_*' | wc -l
}
echo "before: $(finished_scans)"

# More than 50 objects, each in a round of its own: with the interval between them the scan would take more than 8 minutes. The first rounds
# may wait for it, because the node becomes the GC leader in the meantime.
sed -i -e "s|<interval_ms>0</interval_ms>|<interval_ms>10000</interval_ms>|" "$node_dir/config.xml"
echo "many objects: $(( $(find "$disk_path" -type f -not -name '.tmp_*' | wc -l) > 50 ))"
${CLICKHOUSE_BINARY} local --config-file "$node_dir/config.xml" --path "$node_dir/data" --log-level=fatal --function_sleep_max_microseconds_per_block=0 \
    -q "$load_table SELECT sleepEachRow(1) FROM numbers(300) SETTINGS max_block_size = 1 FORMAT Null" > /dev/null 2>&1 &
reader=$!
for _ in $(seq 1 1200); do
    [ "$(finished_scans)" -gt 0 ] && break
    kill -0 "$reader" 2>/dev/null || { echo "the node stopped"; break; }
    sleep 0.1
done
echo "finished: $(( $(finished_scans) > 0 ))"
