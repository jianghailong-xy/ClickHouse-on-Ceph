#!/usr/bin/env bash
# Tags: rados, no-fasttest, no-parallel
# rados: needs the Ceph cluster of the optional `rados` configuration (`tests/config/install.sh --rados`,
# `clickhouse-test --rados`, ci/jobs/scripts/functional_tests/setup_ceph.sh) and a glibc build with ENABLE_RADOS.
# no-parallel: pauses the shared `clickhouse-data` pool.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./rados_private_server.lib
. "$CUR_DIR"/rados_private_server.lib

# The test is about the disk, which also other engines use: the tables are `MergeTree` ones also where the test runner
# replaces the engine in the statements. The disks here have no `meta_pool`, which `SharedCatalogMergeTree` needs.
TABLE_ENGINE="MergeTree"
CLICKHOUSE_CLIENT="$CLICKHOUSE_CLIENT --scmt_forbid_non_replaced_merge_tree=0"

# Asynchronous batch removal on a `rados` disk (design/clickhouse-on-ceph.md section 4.4, P1R.15 follow-up):
# - One `BlobKillerThread` task (default `blobs_in_task` = 100) removes all blobs of a table with fewer than 100 blobs
#   concurrently through one `RadosAioWindow` (`max_inflight_ops`), rather than one blob and one stripe at a time.
# - For every multi-stripe blob, all non-head stripes N-1..1 are started first and its head (stripe 0) is started only
#   once every one of its stripes has completed, even when the window still has free slots.

CEPH_CONF_DIR="${CEPH_EXPORT_DIR:-/etc/ceph}"
DATA_POOL=clickhouse-data

function ceph_cli()
{
    if command -v ceph-mon > /dev/null; then
        ceph -c "$CEPH_CONF_DIR/ceph.conf" -k "$CEPH_CONF_DIR/ceph.client.admin.keyring" "$@"
    else
        docker exec "${CEPH_CONTAINER_NAME:-clickhouse-stateless-ceph}" \
            ceph -c /export/ceph.conf -k /export/ceph.client.admin.keyring "$@"
    fi
}

function rados_cli()
{
    if command -v ceph-mon > /dev/null; then
        rados -c "$CEPH_CONF_DIR/ceph.conf" -k "$CEPH_CONF_DIR/ceph.client.admin.keyring" "$@"
    else
        docker exec "${CEPH_CONTAINER_NAME:-clickhouse-stateless-ceph}" \
            rados -c /export/ceph.conf -k /export/ceph.client.admin.keyring "$@"
    fi
}

# Returns when every placement group of the data pool is `peered`, as the OSD reports: it has too few replicas to become active, and from
# then on the OSD holds the operations of every client, whatever OSD map the client has. It is not enough that no group is `active`: the
# groups are `peering` after each of the two changes, and after the first one they become active again.
function pause_cluster()
{
    local groups
    ceph_cli osd pool set "$DATA_POOL" size 2 > /dev/null 2>&1
    ceph_cli osd pool set "$DATA_POOL" min_size 2 > /dev/null 2>&1
    for _ in $(seq 300); do
        groups=$(ceph_cli pg ls-by-pool "$DATA_POOL" 2> /dev/null | grep '^[0-9]')
        [ -n "$groups" ] && ! grep -qv 'peered' <<< "$groups" && return 0
        sleep 0.2
    done
    echo "the placement groups of $DATA_POOL are not paused"
}

function resume_cluster()
{
    ceph_cli osd pool set "$DATA_POOL" min_size 1 > /dev/null 2>&1
    ceph_cli osd pool set "$DATA_POOL" size 1 --yes-i-really-mean-it > /dev/null 2>&1
}

function resume_cluster_and_wait()
{
    resume_cluster
    for _ in $(seq 300); do
        [ "$(ceph_cli pg ls-by-pool "$DATA_POOL" peered 2> /dev/null | grep -c '^[0-9]')" = 0 ] && return 0
        sleep 0.2
    done
    echo "the placement groups of $DATA_POOL are still inactive"
}

setsid bash -c "while kill -0 $$ 2> /dev/null; do sleep 1; done; CEPH_CONF_DIR='$CEPH_CONF_DIR'; DATA_POOL='$DATA_POOL';
    $(declare -f ceph_cli resume_cluster); resume_cluster" > /dev/null 2>&1 < /dev/null &
watchdog=$!
function cleanup()
{
    resume_cluster
    # Otherwise the watchdog would resume the cluster again up to a second later, when the next test may have paused it.
    kill -- -"$watchdog"
    stop_private_server
}
trap cleanup EXIT
start_private_server

function wait_metric()
{
    for _ in $(seq 600); do
        [ "$($CLICKHOUSE_CLIENT -q "SELECT value $2 FROM system.metrics WHERE metric = '$1'")" = 1 ] && return 0
        sleep 0.1
    done
    echo "timed out waiting for $1 $2: $($CLICKHOUSE_CLIENT -q "SELECT value FROM system.metrics WHERE metric = '$1'")"
    return 1
}

echo "1. single-stripe blobs (< 100) fill the max_inflight_ops = 4 window concurrently"
# Without statistics: their files can be larger than a stripe.
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE t_single (c1 UInt64, c2 UInt64, c3 UInt64, c4 UInt64) ENGINE = $TABLE_ENGINE ORDER BY c1
    SETTINGS storage_policy = 'rados_small_stripes', min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0,
        auto_statistics_types = ''"
$CLICKHOUSE_CLIENT -q "SYSTEM STOP MERGES t_single"
$CLICKHOUSE_CLIENT --async_insert 0 -q "INSERT INTO t_single SELECT number, number + 1, number + 2, number + 3 FROM numbers(10)"

uuid_single=$($CLICKHOUSE_CLIENT -q "SELECT uuid FROM system.tables WHERE database = currentDatabase() AND name = 't_single'")
$CLICKHOUSE_CLIENT -q "
    SELECT count() > 4 AND count() < 100, max(size) <= 1000
    FROM (
        SELECT remote_path, max(size) AS size
        FROM system.remote_data_paths
        WHERE disk_name = 'rados_small_stripes' AND local_path LIKE '%$uuid_single%' AND remote_path != ''
        GROUP BY remote_path
    )"

# A drop does not wait for the removal of its blobs. No removal of an earlier test may be left.
$CLICKHOUSE_CLIENT -q "SYSTEM WAIT BLOBS CLEANUP 'rados_small_stripes'"
$CLICKHOUSE_CLIENT -q "SYSTEM WAIT BLOBS CLEANUP 'rados'"
pause_cluster
$CLICKHOUSE_CLIENT -q "DROP TABLE t_single SYNC" &
drop_pid=$!
wait_metric RadosAioOperations "= 4" && echo "in-flight removals while paused: 4"
resume_cluster_and_wait
wait "$drop_pid"
$CLICKHOUSE_CLIENT -q "SYSTEM WAIT BLOBS CLEANUP 'rados_small_stripes'"
wait_metric RadosAioOperations "= 0" && echo "completed cleanly: 1"

echo "2. multi-stripe blobs (< 100) issue all non-head stripes concurrently and hold heads until stripes finish"
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE t_multi (a String, b String) ENGINE = $TABLE_ENGINE ORDER BY tuple()
    SETTINGS storage_policy = 'rados', min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0,
        min_compress_block_size = 1048576"
$CLICKHOUSE_CLIENT -q "SYSTEM STOP MERGES t_multi"
# Uncompressible pseudo-random strings so `a.bin` (~9 MiB, 3 stripes) and `b.bin` (~15 MiB, 4 stripes) span several
# 4 MiB stripes while the whole table has ~15 blobs (< 100, one blob-killer task) and < 64 (`max_inflight_ops`) stripes.
$CLICKHOUSE_CLIENT --async_insert 0 -q "
    INSERT INTO t_multi
    SELECT randomString(1500), randomString(2500) FROM numbers(6200)"

uuid_multi=$($CLICKHOUSE_CLIENT -q "SELECT uuid FROM system.tables WHERE database = currentDatabase() AND name = 't_multi'")
# `DROP TABLE ... SYNC` first removes all part files (`/%/%`) and then `format_version.txt` of the table directory. The
# round of the blob killer that the pause holds takes the part files, and the other blobs if they are queued by then.
read -r blobs multi_blobs part_stripes expected_inflight < <(
    $CLICKHOUSE_CLIENT -q "
        SELECT
            count(),
            countIf(size > 4194304),
            sum(greatest(1, intDiv(size + 4194303, 4194304))) AS s,
            s - countIf(size > 4194304)
        FROM (
            SELECT remote_path, max(size) AS size
            FROM system.remote_data_paths
            WHERE disk_name = 'rados' AND local_path LIKE '%$uuid_multi/%/%' AND remote_path != ''
            GROUP BY remote_path
        )" | tr '\t' ' '
)
all_table_stripes=$($CLICKHOUSE_CLIENT -q "
    SELECT sum(greatest(1, intDiv(size + 4194303, 4194304)))
    FROM (
        SELECT remote_path, max(size) AS size
        FROM system.remote_data_paths
        WHERE disk_name = 'rados' AND local_path LIKE '%$uuid_multi%' AND remote_path != ''
        GROUP BY remote_path
    )")
echo "fewer than 100 blobs: $(( blobs > 4 && blobs < 100 )), multi-stripe blobs: $multi_blobs, fits in window: $(( part_stripes < 64 ))"
keys_multi=$($CLICKHOUSE_CLIENT -q "
    SELECT DISTINCT remote_path FROM system.remote_data_paths
    WHERE disk_name = 'rados' AND local_path LIKE '%$uuid_multi%' AND remote_path != ''")

before_rm=$($CLICKHOUSE_CLIENT -q "SELECT value FROM system.events WHERE event = 'RadosRemoveRequests'")
pause_cluster
$CLICKHOUSE_CLIENT -q "DROP TABLE t_multi SYNC" &
drop_pid=$!
wait_metric RadosAioOperations ">= $expected_inflight"
# Even with free slots left in the 64-op window, none of the multi-stripe heads may be started while their stripes are in flight.
all_inflight=$(( all_table_stripes - multi_blobs ))
$CLICKHOUSE_CLIENT -q "SELECT value IN ($expected_inflight, $all_inflight) FROM system.metrics WHERE metric = 'RadosAioOperations'"
paused_rm=$($CLICKHOUSE_CLIENT -q "SELECT value FROM system.events WHERE event = 'RadosRemoveRequests'")
# One blob outside of the parts and two heads: a started head cannot be taken for the former.
echo "blobs outside of the parts: $(( all_inflight - expected_inflight ))"
echo "heads held back while stripes in flight: $(( paused_rm - before_rm == expected_inflight || paused_rm - before_rm == all_inflight ))"
resume_cluster_and_wait
wait "$drop_pid"
$CLICKHOUSE_CLIENT -q "SYSTEM WAIT BLOBS CLEANUP 'rados'"
after_rm=$($CLICKHOUSE_CLIENT -q "SELECT value FROM system.events WHERE event = 'RadosRemoveRequests'")
wait_metric RadosAioOperations "= 0"
echo "all stripes and heads removed: $(( after_rm - before_rm == all_table_stripes ))"

existing=$(rados_cli -p "$DATA_POOL" -N "stateless/$rados_tenant" ls)
left=0
for k in $keys_multi; do
    if echo "$existing" | grep -qxE "${k}(\.[0-9]+)?"; then
        left=$((left + 1))
    fi
done
echo "remaining RADOS objects of t_multi: $left"
