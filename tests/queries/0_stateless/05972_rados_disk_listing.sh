#!/usr/bin/env bash
# Tags: rados, no-fasttest
# rados: needs the Ceph cluster of the optional `rados` configuration (`tests/config/install.sh --rados`,
# `clickhouse-test --rados`, ci/jobs/scripts/functional_tests/setup_ceph.sh) and a glibc build with ENABLE_RADOS.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The test is about the disk, which also other engines use: the tables are `MergeTree` ones also where the test runner
# replaces the engine in the statements. The disks here have no `meta_pool`, which `SharedCatalogMergeTree` needs.
TABLE_ENGINE="MergeTree"
CLICKHOUSE_CLIENT="$CLICKHOUSE_CLIENT --scmt_forbid_non_replaced_merge_tree=0"

# The rest of the `IObjectStorage` surface of the `rados` disk (design/clickhouse-on-ceph.md sections 4.6 and 4.9,
# plan item P1R.7): listing of the logical objects and of the raw RADOS objects, by PG slices, with a prefix, and over
# all namespaces; `getObjectMetadata`; `copyObject`; the profile events `Rados*`; the remote read and write throttlers.
# The listing is reached through `clickhouse disks list-objects`, on a disk with its own tenant, so its namespace holds
# only the objects of this test, and with 1000-byte stripes, so that small files have several stripes.

CEPH_CONF_DIR="${CEPH_EXPORT_DIR:-/etc/ceph}"
TENANT="${CLICKHOUSE_DATABASE}_listing"
WORK="${CLICKHOUSE_TMP}/${CLICKHOUSE_DATABASE}_rados_listing"
rm -rf "$WORK"
mkdir -p "$WORK/root"
config="$WORK/config.xml"
cat > "$config" <<XML
<clickhouse>
    <path>$WORK/root/</path>
    <logger>
        <console>0</console>
        <log>$WORK/disks.log</log>
        <level>information</level>
    </logger>
    <storage_configuration>
        <disks>
            <rados_listing>
                <type>object_storage</type>
                <object_storage_type>rados</object_storage_type>
                <metadata_type>local</metadata_type>
                <ceph_conf>$CEPH_CONF_DIR/ceph.conf</ceph_conf>
                <client_name>client.clickhouse-query</client_name>
                <keyring>$CEPH_CONF_DIR/ceph.client.clickhouse-query.keyring</keyring>
                <data_pool>clickhouse-data</data_pool>
                <namespace_prefix>stateless</namespace_prefix>
                <tenant>$TENANT</tenant>
                <stripe_size>1000</stripe_size>
                <op_timeout_ms>30000</op_timeout_ms>
            </rados_listing>
        </disks>
    </storage_configuration>
</clickhouse>
XML

function disks()
{
    $CLICKHOUSE_BINARY disks -C "$config" --disk rados_listing --query "$1"
}

# Files of 10, 999 and 3500 bytes: logical objects of 1, 1 and 4 stripes. An empty file has no object.
head -c 0 /dev/urandom > "$WORK/f_empty"
head -c 10 /dev/urandom > "$WORK/f_small"
head -c 999 /dev/urandom > "$WORK/f_one_stripe"
head -c 3500 /dev/urandom > "$WORK/f_big"
for f in f_empty f_small f_one_stripe f_big; do
    disks "write $f" < "$WORK/$f"
done

disks "list-objects" | sort > "$WORK/logical"
disks "list-objects --raw" | sort > "$WORK/raw"

echo "logical objects"
wc -l < "$WORK/logical"
echo "keys of the key generator: $(grep -cvE '^[a-z]{3}/[a-z]{29}$' "$WORK/logical")"
echo "sizes from getObjectMetadata: $(disks "list-objects --metadata" | cut -f2 | sort -n | tr '\n' ' ')"

echo "raw objects"
wc -l < "$WORK/raw"
echo "stripes: $(grep -cE '\.[0-9]+$' "$WORK/raw"), layout record: $(grep -cx '\.ch\.layout' "$WORK/raw")"
echo "heads of the raw listing are the logical objects: $(grep -vE '(^\.|\.[0-9]+$)' "$WORK/raw" | cmp -s - "$WORK/logical" && echo 1 || echo 0)"

# The slices of one count partition the listing: their union is the full listing, without duplicates.
for slices in 1 4 16; do
    for kind in "" "--raw"; do
        for ((i = 0; i < slices; ++i)); do
            disks "list-objects $kind --slice $i --slices $slices"
        done | sort > "$WORK/sliced"
        full="$WORK/logical"; [ -n "$kind" ] && full="$WORK/raw"
        echo "$slices slices ${kind:-logical}: $(cmp -s "$WORK/sliced" "$full" && echo 1 || echo 0)"
    done
done

echo "batches of one object: $(disks "list-objects --batch-size 1" | sort | cmp -s - "$WORK/logical" && echo 1 || echo 0)"

key=$(head -n 1 "$WORK/logical")
prefix=${key:0:5}
echo "prefix: $(disks "list-objects $prefix" | grep -cv "^$prefix"), has the key: $(disks "list-objects $prefix" | grep -cx "$key")"
echo "prefix without objects: $(disks "list-objects zzzz/none" | wc -l)"

echo "all namespaces, this one: $(disks "list-objects --raw --all-namespaces" | awk -F'\t' -v ns="stateless/$TENANT" '$1 == ns { print $2 }' | sort | cmp -s - "$WORK/raw" && echo 1 || echo 0)"

echo "slice out of range"
disks "list-objects --slice 4 --slices 4" 2>&1 | grep -o 'Invalid PG slice 4 of 4' | head -n 1
echo "metadata of raw objects"
disks "list-objects --metadata --raw" 2>&1 | grep -o 'cannot be used with --raw' | head -n 1

# `copyObject` of a file of the same disk: a streaming copy into a new key.
disks "copy f_big f_big.copy"
echo "copy"
# `read` prints the file and a line feed.
echo "same bytes: $(cmp -s <(disks "read f_big.copy") <(disks "read f_big") && echo 1 || echo 0), size: $(disks "list-objects --metadata" | cut -f2 | grep -cx 3500)"
echo "logical objects: $(disks "list-objects" | wc -l), raw objects: $(disks "list-objects --raw" | wc -l)"

for f in f_empty f_small f_one_stripe f_big f_big.copy; do
    disks "remove $f"
done
# `remove` only records the blobs in `.metadata/blobs_to_remove.log`; the next processes that open the disk remove them in
# the background.
for _ in {1..60}; do
    [ -z "$(disks "list-objects --raw" | grep -v '^\.')" ] && break
done
echo "after removal: logical $(disks "list-objects" | wc -l), raw $(disks "list-objects --raw" | tr '\n' ' ')"

# Profile events and throttlers of the server's `rados_small_stripes` disk. The select must read the column from RADOS:
# full part storage, a hash of every string (`length` may read only the sizes), and no columns cache.
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE t (s String) ENGINE = $TABLE_ENGINE ORDER BY tuple()
    SETTINGS storage_policy = 'rados_small_stripes', min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0"
# About 100 kB that does not compress. With a bandwidth setting the query has its own throttler, which counts every byte
# passed to it; the bandwidth is high, so that it does not sleep: how long it sleeps is the throttler's own business.
insert_id="${CLICKHOUSE_DATABASE}_insert_$RANDOM"
# Not an asynchronous insert, whose data is written later outside the query; the settings of the insert, not of its SELECT.
$CLICKHOUSE_CLIENT --query_id "$insert_id" --async_insert 0 --max_remote_write_network_bandwidth 1000000000 -q "
    INSERT INTO t SELECT randomString(100) FROM numbers(1000)"
select_id="${CLICKHOUSE_DATABASE}_select_$RANDOM"
echo "rows"
$CLICKHOUSE_CLIENT --query_id "$select_id" -q "
    SELECT count(), sum(cityHash64(s)) != 0 FROM t
    SETTINGS max_remote_read_network_bandwidth = 1000000000, max_threads = 1, use_uncompressed_cache = 0, use_columns_cache = 0,
        use_page_cache_for_disks_without_file_cache = 0, use_page_cache_for_object_storage = 0"
removes_before=$($CLICKHOUSE_CLIENT -q "SELECT sum(value) FROM system.events WHERE event = 'RadosRemoveRequests'")
$CLICKHOUSE_CLIENT -q "DROP TABLE t SYNC"
$CLICKHOUSE_CLIENT -q "SYSTEM FLUSH LOGS query_log"
# With `disk_transaction_wait_for_blob_removal` off (tests/config), the drop returns before the blobs are removed: wait
# until the server has sent its removal requests, at most 60 seconds.
removes_after=$removes_before
for _ in {1..600}; do
    removes_after=$($CLICKHOUSE_CLIENT -q "SELECT sum(value) FROM system.events WHERE event = 'RadosRemoveRequests'")
    [ "$removes_after" -gt "$removes_before" ] && break
    sleep 0.1
done

echo "insert"
$CLICKHOUSE_CLIENT -q "
    SELECT ProfileEvents['RadosWriteRequests'] > 90, ProfileEvents['RadosWriteBytes'] >= 100000,
        ProfileEvents['RadosRequestMicroseconds'] > 0, ProfileEvents['RadosRequestErrors'],
        ProfileEvents['QueryRemoteWriteThrottlerBytes'] = ProfileEvents['RadosWriteBytes']
    FROM system.query_log
    WHERE event_date >= yesterday() AND current_database = currentDatabase() AND query_id = '$insert_id' AND type = 'QueryFinish'"
echo "select"
$CLICKHOUSE_CLIENT -q "
    SELECT ProfileEvents['RadosReadRequests'] > 90, ProfileEvents['RadosReadBytes'] >= 100000,
        ProfileEvents['RadosRequestErrors'],
        ProfileEvents['QueryRemoteReadThrottlerBytes'] = ProfileEvents['RadosReadBytes']
    FROM system.query_log
    WHERE event_date >= yesterday() AND current_database = currentDatabase() AND query_id = '$select_id' AND type = 'QueryFinish'"
echo "removal requests of the server, metadata requests of a disk"
# The metadata requests of a disk that opens the namespace the commands above created: it reads the stripe size recorded
# there (`checkLayout`). Not of the server, whose metadata requests depend on what ran before: on a namespace that
# nothing has written to yet its disks create the layout object instead (a write), as on a fresh cluster in CI.
$CLICKHOUSE_CLIENT -q "
    SELECT
        $removes_after > $removes_before,
        $($CLICKHOUSE_LOCAL --config-file "$config" -q "
            SELECT count() FROM system.disks WHERE name = 'rados_listing' FORMAT Null;
            SELECT value > 0 FROM system.events WHERE event = 'RadosMetadataRequests'" 2>&1 | grep -v '^Logging ')"

rm -rf "$WORK"
