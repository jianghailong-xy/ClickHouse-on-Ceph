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

# The asynchronous read and write buffers of the `rados` disk (design/clickhouse-on-ceph.md sections 4.2 and 4.4, plan
# item P1R.6): a write starts one full write per stripe, with at most `max_inflight_ops` in flight, and the head last; a
# read starts one read per stripe it touches, with the same bound, and copies them in order; nothing is abandoned when
# nothing fails. The disk `rados_small_stripes` of tests/config/config.d/rados.xml has 1000-byte stripes and
# `max_inflight_ops` = 4, so the objects here fill the window many times over.
# The userspace page cache reads its blocks into its own cells, an external buffer of the read buffer; the server of the
# tests has no page cache, so that part runs in clickhouse-local with its own configuration and the same Ceph cluster.
# `readBigAt` is not reached from SQL here: the SST probe of UNIQUE KEY, which calls it on files of the table's disk,
# needs RocksDB, and the reader of temporary data, which also calls it, reads only from local disks.

CEPH_CONF_DIR="${CEPH_EXPORT_DIR:-/etc/ceph}"
ROWS=30000

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE t (n UInt64, s String) ENGINE = $TABLE_ENGINE ORDER BY n
    SETTINGS storage_policy = 'rados_small_stripes', min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0"
# The objects of the parts the insert wrote are counted below: merges would replace them.
$CLICKHOUSE_CLIENT -q "SYSTEM STOP MERGES t"
insert_id="${CLICKHOUSE_DATABASE}_insert_$RANDOM"
# Synchronous inserts: an asynchronous one writes in the query of its flush, not in this one.
$CLICKHOUSE_CLIENT --query_id "$insert_id" --async_insert 0 --max_remote_write_network_bandwidth 1000000000 -q "
    INSERT INTO t SELECT number, toString(cityHash64(number)) FROM numbers($ROWS)"

echo "round trip"
select_id="${CLICKHOUSE_DATABASE}_select_$RANDOM"
$CLICKHOUSE_CLIENT --query_id "$select_id" -q "
    SELECT (SELECT (count(), sum(n), sum(cityHash64(s))) FROM t)
        = (SELECT (count(), sum(number), sum(cityHash64(toString(cityHash64(number))))) FROM numbers($ROWS))
    SETTINGS max_remote_read_network_bandwidth = 1000000000, use_uncompressed_cache = 0, use_columns_cache = 0,
        use_page_cache_for_disks_without_file_cache = 0"
# Point reads seek into the middle of objects of many stripes.
$CLICKHOUSE_CLIENT -q "SELECT n, s = toString(cityHash64(n)) FROM t WHERE n IN (0, 12345, 29999) ORDER BY n"

# The objects of the parts, without `format_version.txt` of the table, which `CREATE TABLE` wrote.
objects="
    SELECT local_path, remote_path, size FROM system.remote_data_paths
    WHERE disk_name = 'rados_small_stripes'
        AND local_path LIKE concat('%', (SELECT toString(uuid) FROM system.tables WHERE database = currentDatabase() AND name = 't'), '/%/%')"
# The data files of the columns the SELECT reads: random MergeTree settings add others (`_block_number`, ...).
read_objects="SELECT * FROM ($objects) WHERE match(local_path, '/[ns][.]bin\$')"
echo "objects fill the window: $($CLICKHOUSE_CLIENT -q "SELECT max(size) > 10 * 1000 FROM ($objects)")"

$CLICKHOUSE_CLIENT -q "SYSTEM FLUSH LOGS query_log"
echo "insert: one write per stripe, head included; every byte once; nothing abandoned"
$CLICKHOUSE_CLIENT -q "
    WITH (SELECT (sum(greatest(1, intDiv(size + 999, 1000))), sum(size)) FROM ($objects)) AS expected
    SELECT ProfileEvents['RadosWriteRequests'] = expected.1, ProfileEvents['RadosWriteBytes'] = expected.2,
        ProfileEvents['RadosRequestErrors'], ProfileEvents['RadosAbandonedOperations'],
        ProfileEvents['QueryRemoteWriteThrottlerBytes'] = ProfileEvents['RadosWriteBytes']
    FROM system.query_log
    WHERE event_date >= yesterday() AND current_database = currentDatabase() AND query_id = '$insert_id' AND type = 'QueryFinish'"
echo "select: every byte of the data files it reads, at least one read per stripe; nothing abandoned"
$CLICKHOUSE_CLIENT -q "
    WITH (SELECT (sum(intDiv(size + 999, 1000)), sum(size)) FROM ($read_objects)) AS whole
    SELECT ProfileEvents['RadosReadRequests'] >= whole.1, ProfileEvents['RadosReadBytes'] >= whole.2,
        ProfileEvents['RadosRequestErrors'], ProfileEvents['RadosAbandonedOperations'],
        ProfileEvents['QueryRemoteReadThrottlerBytes'] = ProfileEvents['RadosReadBytes']
    FROM system.query_log
    WHERE event_date >= yesterday() AND current_database = currentDatabase() AND query_id = '$select_id' AND type = 'QueryFinish'"

$CLICKHOUSE_CLIENT -q "DROP TABLE t SYNC"

echo "reads into the external buffers of the page cache"
CONFIG="${CLICKHOUSE_TMP}/${CLICKHOUSE_DATABASE}_rados_page_cache.xml"
cat > "$CONFIG" <<XML
<clickhouse>
    <page_cache_max_size>134217728</page_cache_max_size>
    <storage_configuration>
        <disks>
            <rados_local>
                <type>object_storage</type>
                <object_storage_type>rados</object_storage_type>
                <metadata_type>local</metadata_type>
                <ceph_conf>$CEPH_CONF_DIR/ceph.conf</ceph_conf>
                <client_name>client.clickhouse-query</client_name>
                <keyring>$CEPH_CONF_DIR/ceph.client.clickhouse-query.keyring</keyring>
                <data_pool>clickhouse-data</data_pool>
                <namespace_prefix>stateless</namespace_prefix>
                <tenant>small_stripes</tenant>
                <stripe_size>1000</stripe_size>
                <max_inflight_ops>3</max_inflight_ops>
            </rados_local>
        </disks>
        <policies>
            <rados_local>
                <volumes>
                    <main>
                        <disk>rados_local</disk>
                    </main>
                </volumes>
            </rados_local>
        </policies>
    </storage_configuration>
</clickhouse>
XML
LOCAL_PATH="${CLICKHOUSE_TMP}/${CLICKHOUSE_DATABASE}_rados_local"
mkdir -p "$LOCAL_PATH"
$CLICKHOUSE_LOCAL --config-file "$CONFIG" --path "$LOCAL_PATH" --multiquery "
    CREATE TABLE t (n UInt64, s String) ENGINE = $TABLE_ENGINE ORDER BY n
    SETTINGS storage_policy = 'rados_local', min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0;
    INSERT INTO t SELECT number, toString(cityHash64(number)) FROM numbers($ROWS);
    CREATE TABLE before ENGINE = Memory AS SELECT event, value FROM system.events;
    SELECT (SELECT (count(), sum(n), sum(cityHash64(s))) FROM t)
        = (SELECT (count(), sum(number), sum(cityHash64(toString(cityHash64(number))))) FROM numbers($ROWS))
    SETTINGS use_page_cache_for_disks_without_file_cache = 1, use_uncompressed_cache = 0, use_columns_cache = 0,
        page_cache_block_size = 65536;
    SELECT
        sumIf(e.value - b.value, e.event = 'PageCacheMisses') > 0,
        sumIf(e.value - b.value, e.event = 'RadosReadRequests') > 100,
        sumIf(e.value - b.value, e.event = 'RadosRequestErrors'),
        sumIf(e.value - b.value, e.event = 'RadosAbandonedOperations')
    FROM system.events AS e LEFT JOIN before AS b USING (event);
    DROP TABLE t SYNC;"
rm -rf "$CONFIG" "$LOCAL_PATH"
