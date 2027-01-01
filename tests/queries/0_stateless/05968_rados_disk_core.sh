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

# The core of the `rados` disk (design/clickhouse-on-ceph.md section 4.4, plan item P1R.5): a logical object is striped
# into `<key>` (stripe 0 and the xattrs `ch.*`) and `<key>.<n>`; reads cross the stripes; a removal computes the stripes
# from the logical size, also without a head; the stripe size of a namespace is fixed; `plain` metadata is refused.
# The disk `rados_small_stripes` of tests/config/config.d/rados.xml has 1000-byte stripes in `stateless/small_stripes`.

CEPH_CONF_DIR="${CEPH_EXPORT_DIR:-/etc/ceph}"
POOL="clickhouse-data"
NAMESPACE="stateless/small_stripes"

# The `rados` command of that cluster, chosen as ci/jobs/scripts/functional_tests/setup_ceph.sh chooses where to run it:
# with the Ceph daemons installed on this machine, its own; otherwise the one in the Docker container, which mounts the
# exported client files at /export. A `rados` elsewhere on the PATH may belong to another cluster.
function rados_cli()
{
    if command -v ceph-mon > /dev/null; then
        rados -c "$CEPH_CONF_DIR/ceph.conf" -k "$CEPH_CONF_DIR/ceph.client.admin.keyring" "$@"
    else
        docker exec "${CEPH_CONTAINER_NAME:-clickhouse-stateless-ceph}" \
            rados -c /export/ceph.conf -k /export/ceph.client.admin.keyring "$@"
    fi
}

function xattr()
{
    rados_cli -p "$POOL" -N "$NAMESPACE" getxattr "$1" "$2"
}

function exists()
{
    rados_cli -p "$POOL" -N "$NAMESPACE" stat "$1" > /dev/null 2>&1 && echo 1 || echo 0
}

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE t (n UInt64, s String) ENGINE = $TABLE_ENGINE ORDER BY n
    SETTINGS storage_policy = 'rados_small_stripes', min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0"
$CLICKHOUSE_CLIENT -q "INSERT INTO t SELECT number, repeat(toString(number), 3) FROM numbers(20000)"

echo "round trip"
$CLICKHOUSE_CLIENT -q "
    SELECT (SELECT (count(), sum(n), sum(cityHash64(s))) FROM t)
        = (SELECT (count(), sum(number), sum(cityHash64(repeat(toString(number), 3)))) FROM numbers(20000))"
# Point reads seek into the middle of the stripes.
$CLICKHOUSE_CLIENT -q "SELECT n, s FROM t WHERE n IN (0, 7777, 19999) ORDER BY n"

# The largest object, and the smallest one with fewer bytes than a stripe.
largest=$($CLICKHOUSE_CLIENT -q "
    SELECT remote_path, size FROM system.remote_data_paths
    WHERE disk_name = 'rados_small_stripes' AND local_path LIKE concat('%', (SELECT toString(uuid) FROM system.tables WHERE database = currentDatabase() AND name = 't'), '%')
    ORDER BY size DESC, remote_path LIMIT 1" --format TSV)
smallest=$($CLICKHOUSE_CLIENT -q "
    SELECT remote_path, size FROM system.remote_data_paths
    WHERE disk_name = 'rados_small_stripes' AND local_path LIKE concat('%', (SELECT toString(uuid) FROM system.tables WHERE database = currentDatabase() AND name = 't'), '%')
        AND size > 0 AND size < 1000
    ORDER BY size, remote_path LIMIT 1" --format TSV)
read -r large_key large_size <<< "$largest"
read -r small_key small_size <<< "$smallest"
large_count=$(( (large_size + 999) / 1000 ))

echo "layout of an object of several stripes"
echo "more than 3 stripes: $(( large_count > 3 ))"
echo "ch.size: $( [ "$(xattr "$large_key" ch.size)" = "$large_size" ] && echo OK )"
echo "ch.stripe: $(xattr "$large_key" ch.stripe)"
echo "ch.count: $( [ "$(xattr "$large_key" ch.count)" = "$large_count" ] && echo OK )"
echo "ch.id: $(xattr "$large_key" ch.id | grep -cE '^[0-9a-f]{32}$')"
echo "head holds stripe 0: $(rados_cli -p "$POOL" -N "$NAMESPACE" stat "$large_key" | grep -c 'size 1000$')"
last_size=$(( large_size - (large_count - 1) * 1000 ))
echo "last stripe: $(rados_cli -p "$POOL" -N "$NAMESPACE" stat "$large_key.$((large_count - 1))" | grep -c "size $last_size\$")"
echo "no stripe after the last: $(( 1 - $(exists "$large_key.$large_count") ))"

echo "layout of an object of one stripe"
echo "ch.count: $(xattr "$small_key" ch.count)"
echo "head: $(exists "$small_key"), stripe 1: $(exists "$small_key.1")"

# A removal must not need the head: remove it behind the disk's back, then drop the table.
rados_cli -p "$POOL" -N "$NAMESPACE" rm "$large_key"
$CLICKHOUSE_CLIENT -q "DROP TABLE t SYNC"
# The drop does not wait for the removal of the blobs.
$CLICKHOUSE_CLIENT -q "SYSTEM WAIT BLOBS CLEANUP 'rados_small_stripes'"
echo "after DROP TABLE"
echo "stripes 1 and N-1 of the object without head: $(exists "$large_key.1") $(exists "$large_key.$((large_count - 1))")"
echo "head of the small object: $(exists "$small_key")"

function rados_disk()
{
    echo "disk(name = '$1', type = 'object_storage', object_storage_type = 'rados', metadata_type = '$2',
        ceph_conf = '$CEPH_CONF_DIR/ceph.conf', client_name = 'client.clickhouse-query',
        keyring = '$CEPH_CONF_DIR/ceph.client.clickhouse-query.keyring', data_pool = '$POOL',
        namespace_prefix = 'stateless', tenant = '$3', stripe_size = $4)"
}

echo "another stripe size in the same namespace"
# The server logs of the exception would repeat its message.
$CLICKHOUSE_CLIENT --send_logs_level=fatal -q "
    CREATE TABLE t2 (n UInt64) ENGINE = $TABLE_ENGINE ORDER BY n
    SETTINGS disk = $(rados_disk "${CLICKHOUSE_DATABASE}_other_stripe" local small_stripes 2000)" 2>&1 \
    | grep -o 'The objects in rados://[^ ]* are striped with stripe_size = 1000, but the disk has stripe_size = 2000' | sed 's|rados://[^ ]*|<namespace>|'

echo "plain metadata"
$CLICKHOUSE_CLIENT --send_logs_level=fatal -q "
    CREATE TABLE t3 (n UInt64) ENGINE = $TABLE_ENGINE ORDER BY n
    SETTINGS disk = $(rados_disk "${CLICKHOUSE_DATABASE}_plain" plain small_stripes 1000)" 2>&1 \
    | grep -o 'The metadata type `plain` is not supported with the `rados` object storage'
