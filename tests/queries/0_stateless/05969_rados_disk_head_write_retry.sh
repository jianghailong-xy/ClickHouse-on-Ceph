#!/usr/bin/env bash
# Tags: rados, no-fasttest
# rados: needs the Ceph cluster of the optional `rados` configuration (`tests/config/install.sh --rados`,
# `clickhouse-test --rados`, ci/jobs/scripts/functional_tests/setup_ceph.sh) and a glibc build with ENABLE_RADOS.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./rados_private_server.lib
. "$CUR_DIR"/rados_private_server.lib

# The failpoints act on the next head write of any `rados` disk of the server, and the system logs of the main server can be on one.
# The disks of this server have no `meta_pool`, which `SharedCatalogMergeTree` needs: the variable keeps `MergeTree` where the test
# runner replaces the engine.
TABLE_ENGINE="MergeTree"
CLICKHOUSE_CLIENT="$CLICKHOUSE_CLIENT --scmt_forbid_non_replaced_merge_tree=0"
trap stop_private_server EXIT
start_private_server

# The retry rule of the head write (design/clickhouse-on-ceph.md section 4.4): a timed out write may have been applied.
# If the retry of the exclusive head creation finds the head (`-EEXIST`), the writer reads `ch.id`: its own ID means
# the earlier attempt succeeded; another ID is a key collision and an exception.

$CLICKHOUSE_CLIENT -q "CREATE TABLE t (n UInt64) ENGINE = $TABLE_ENGINE ORDER BY n SETTINGS storage_policy = 'rados'"

echo "the reply of an applied head write is lost"
$CLICKHOUSE_CLIENT -q "SYSTEM ENABLE FAILPOINT rados_head_write_lost_reply"
query_id="${CLICKHOUSE_DATABASE}_lost_reply_$RANDOM"
# Synchronous inserts: an asynchronous one writes in the query of its flush, not in this one.
$CLICKHOUSE_CLIENT --query_id "$query_id" --async_insert 0 -q "INSERT INTO t SELECT number FROM numbers(1000)"
$CLICKHOUSE_CLIENT -q "SELECT count(), sum(n) FROM t"
# The server writes its log in another thread.
for _ in {1..300}; do
    lines=$(grep -c "{$query_id}.*The head of .* was written by an earlier attempt" "$private_server_dir/server.log")
    [ "$lines" = 0 ] || break
    sleep 0.1
done
echo "$lines"

echo "another writer created the key"
$CLICKHOUSE_CLIENT -q "SYSTEM ENABLE FAILPOINT rados_head_write_retry_with_other_id"
# The server logs of the exception would repeat its message.
$CLICKHOUSE_CLIENT --async_insert 0 --send_logs_level=fatal -q "INSERT INTO t SELECT number FROM numbers(1000, 1000)" 2>&1 \
    | grep -o 'already exists with another ch.id ([0-9a-f]*, this write has [0-9a-f]*): a key collision' \
    | sed -E 's/[0-9a-f]{32}/<id>/g'
$CLICKHOUSE_CLIENT -q "SELECT count(), sum(n) FROM t"

$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT rados_head_write_lost_reply"
$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT rados_head_write_retry_with_other_id"
$CLICKHOUSE_CLIENT -q "DROP TABLE t SYNC"
