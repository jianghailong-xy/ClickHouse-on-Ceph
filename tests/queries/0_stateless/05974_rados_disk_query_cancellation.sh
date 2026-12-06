#!/usr/bin/env bash
# Tags: rados, no-fasttest, no-parallel
# rados: needs the Ceph cluster of the optional `rados` configuration (`tests/config/install.sh --rados`,
# `clickhouse-test --rados`, ci/jobs/scripts/functional_tests/setup_ceph.sh) and a glibc build with ENABLE_RADOS.
# no-parallel: it pauses every OSD operation of that cluster (`ceph osd pause`), which all `rados` tests use, and it
# reads server-wide metrics.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Query cancellation with RADOS operations in flight (design/clickhouse-on-ceph.md section 4.2, "Buffer lifetime and
# cancellation", plan item P1R.6). While the cluster is paused, the operations of a query wait in librados. A killed
# query ends at once with QUERY_WAS_CANCELLED, not after `op_timeout_ms` (30 s here): its buffers give the operations in
# flight to the reaper of the disk, which releases each one only when librados has completed it. With `rados_aio_cancel`
# they complete at once with -ECANCELED; without it (the failpoint `rados_aio_skip_cancel`, as with a library that
# lacks the function) the reaper holds them until the cluster resumes. Under ASan, a buffer released before its
# operation completed would be written to by librados after it was freed.

CEPH_CONF_DIR="${CEPH_EXPORT_DIR:-/etc/ceph}"
ROWS=200000

# The `ceph` command of that cluster, chosen as in 05968_rados_disk_core.sh.
function ceph_cli()
{
    if command -v ceph-mon > /dev/null; then
        ceph -c "$CEPH_CONF_DIR/ceph.conf" -k "$CEPH_CONF_DIR/ceph.client.admin.keyring" "$@"
    else
        docker exec "${CEPH_CONTAINER_NAME:-clickhouse-stateless-ceph}" \
            ceph -c /export/ceph.conf -k /export/ceph.client.admin.keyring "$@"
    fi
}

# Never leave the cluster paused or the failpoint on.
function cleanup()
{
    ceph_cli osd unpause > /dev/null 2>&1
    $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT rados_aio_skip_cancel" > /dev/null 2>&1
}
trap cleanup EXIT

# Waits up to 60 s until the server metric `$1` satisfies the condition `$2`, such as "> 0".
function wait_metric()
{
    for _ in $(seq 600); do
        [ "$($CLICKHOUSE_CLIENT -q "SELECT value $2 FROM system.metrics WHERE metric = '$1'")" = 1 ] && return 0
        sleep 0.1
    done
    echo "timed out waiting for $1 $2: $($CLICKHOUSE_CLIENT -q "SELECT value FROM system.metrics WHERE metric = '$1'")"
    return 1
}

# Starts the query `$2` with the ID `$1` in the background while the cluster is paused, and waits until its operations
# are stuck in librados.
function start_while_paused()
{
    local query_id=$1 query=$2
    ceph_cli osd pause > /dev/null 2>&1
    $CLICKHOUSE_CLIENT --query_id "$query_id" --async_insert 0 --max_threads 1 --use_uncompressed_cache 0 \
        --use_page_cache_for_disks_without_file_cache 0 -q "$query" > "$CLICKHOUSE_TMP/$query_id.out" 2>&1 &
    client=$!
    wait_metric RadosAioOperations "> 0"
}

# Waits for the client of `start_while_paused` and prints whether its query ended cancelled.
function wait_cancelled()
{
    wait "$client"
    echo "cancelled: $(grep -q 'QUERY_WAS_CANCELLED' "$CLICKHOUSE_TMP/$1.out" && echo 1 || cat "$CLICKHOUSE_TMP/$1.out")"
    rm -f "$CLICKHOUSE_TMP/$1.out"
}

# Kills the query of `start_while_paused` and waits until it ended, with the cluster still paused.
function kill_while_paused()
{
    $CLICKHOUSE_CLIENT -q "KILL QUERY WHERE query_id = '$1' SYNC FORMAT Null"
    wait_cancelled "$1"
}

function query_log()
{
    $CLICKHOUSE_CLIENT -q "SYSTEM FLUSH LOGS query_log"
    $CLICKHOUSE_CLIENT -q "
        SELECT exception_code, ProfileEvents['RadosAbandonedOperations'] > 0 FROM system.query_log
        WHERE event_date >= yesterday() AND current_database = currentDatabase() AND query_id = '$1' AND type = 'ExceptionWhileProcessing'"
}

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE t (n UInt64, s String) ENGINE = MergeTree ORDER BY n
    SETTINGS storage_policy = 'rados_small_stripes', min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0"
$CLICKHOUSE_CLIENT --async_insert 0 -q "INSERT INTO t SELECT number, toString(cityHash64(number)) FROM numbers($ROWS)"
checksum="SELECT count(), sum(n), sum(cityHash64(s)) FROM t"
expected=$($CLICKHOUSE_CLIENT -q "$checksum")

echo "a SELECT killed while its reads wait in librados"
select_id="${CLICKHOUSE_DATABASE}_select_$RANDOM"
start_while_paused "$select_id" "SELECT sum(cityHash64(s)) FROM t"
kill_while_paused "$select_id"
# `rados_aio_cancel` completes them although the cluster is still paused.
wait_metric RadosAioOperations "= 0" && echo "cancelled operations released while paused: 1"
ceph_cli osd unpause > /dev/null 2>&1
query_log "$select_id"

echo "an INSERT killed while its stripe writes wait in librados, without rados_aio_cancel"
$CLICKHOUSE_CLIENT -q "SYSTEM ENABLE FAILPOINT rados_aio_skip_cancel"
insert_id="${CLICKHOUSE_DATABASE}_insert_$RANDOM"
start_while_paused "$insert_id" "INSERT INTO t SELECT number + $ROWS, toString(number) FROM numbers($ROWS)"
# Not SYNC: after its buffers gave up, the cleanup of the cancelled insert removes the objects it wrote, and removals
# are synchronous requests, which wait for the cluster (at most `op_timeout_ms` each).
$CLICKHOUSE_CLIENT -q "KILL QUERY WHERE query_id = '$insert_id' ASYNC FORMAT Null"
wait_metric RadosAbandonedAioOperations "> 0" && echo "the reaper holds them while paused: 1"
ceph_cli osd unpause > /dev/null 2>&1
wait_cancelled "$insert_id"
wait_metric RadosAbandonedAioOperations "= 0" && wait_metric RadosAioOperations "= 0" && echo "released when they completed: 1"
$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT rados_aio_skip_cancel"
query_log "$insert_id"

echo "a SELECT killed while its reads wait in librados, without rados_aio_cancel"
$CLICKHOUSE_CLIENT -q "SYSTEM ENABLE FAILPOINT rados_aio_skip_cancel"
select_id="${CLICKHOUSE_DATABASE}_select_skip_$RANDOM"
start_while_paused "$select_id" "SELECT sum(cityHash64(s)) FROM t"
kill_while_paused "$select_id"
echo "the reaper holds them while paused: $($CLICKHOUSE_CLIENT -q "SELECT value > 0 FROM system.metrics WHERE metric = 'RadosAbandonedAioOperations'")"
ceph_cli osd unpause > /dev/null 2>&1
wait_metric RadosAbandonedAioOperations "= 0" && wait_metric RadosAioOperations "= 0" && echo "released when they completed: 1"
$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT rados_aio_skip_cancel"
query_log "$select_id"

echo "the table is intact"
[ "$($CLICKHOUSE_CLIENT -q "$checksum")" = "$expected" ] && echo 1
$CLICKHOUSE_CLIENT -q "DROP TABLE t SYNC"
