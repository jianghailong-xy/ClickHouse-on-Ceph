#!/usr/bin/env bash
# Tags: rados, no-fasttest
# rados: needs the Ceph cluster of the optional `rados` configuration, see `06510_scmt_rados_table.sh`.
#
# P3.2: everything that deletes objects of the catalog on a `rados` disk uses the cephx user of GC, and nothing else does (design section
# 4.10). Ceph cannot refuse a deletion to a user who may write, so the test takes the right to write away from the user of GC.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./06367_scmt_local_catalog.lib
. "$CUR_DIR"/06367_scmt_local_catalog.lib
# shellcheck source=./scmt_rados_node.lib
. "$CUR_DIR"/scmt_rados_node.lib

restricted_user="client.${CLICKHOUSE_TEST_UNIQUE_NAME}_gc"
function cleanup()
{
    ceph_cli auth del "$restricted_user" > /dev/null 2>&1
    drop_rados_catalog
}
trap cleanup EXIT

gc_user_keyring=$gc_keyring
removals="SELECT 'removals', sum(value) FROM system.events WHERE event = 'RadosRemoveRequests'"

function blobs()
{
    rados_cli data ls | grep -cE '^[0-9a-f]{8}-[0-9a-f-]{27}/'
}

echo "-- a node that is told to lead GC needs the keyring"
gc_keyring="$node_dir/missing.keyring"
rados_config ""
node "CREATE DATABASE d ENGINE = Atomic;
    CREATE TABLE d.t (k UInt64, p UInt8) ENGINE = SharedCatalogMergeTree PARTITION BY p ORDER BY k SETTINGS ${disk_definition}" 2>&1 \
    | grep -oE 'INVALID_CONFIG_PARAMETER|does not have the cephx user of the garbage collection for the rados disk `scmt_rados`' | LC_ALL=C sort -u

echo "-- a node without it inserts, merges, mutates and drops, and deletes nothing"
sed -i 's|<gc_leader_eligible>true|<gc_leader_eligible>false|' "$node_dir/config.xml"
rm -rf "$node_dir/data"
node "CREATE DATABASE d ENGINE = Atomic;
    CREATE TABLE d.t (k UInt64, p UInt8) ENGINE = SharedCatalogMergeTree PARTITION BY p ORDER BY k SETTINGS ${disk_definition};
    INSERT INTO d.t SELECT number, number % 2 FROM numbers(1000);
    INSERT INTO d.t SELECT number, number % 2 FROM numbers(1000, 1000);
    OPTIMIZE TABLE d.t PARTITION 0 FINAL;
    ALTER TABLE d.t DELETE WHERE k < 10 SETTINGS mutations_sync = 2;
    ALTER TABLE d.t DROP PARTITION 1;
    SELECT p, count() FROM d.t GROUP BY p;
    SELECT eligible FROM system.scmt_gc;
    ${removals}"
node "$load_table SYSTEM SCMT GC" 2>&1 | grep -o 'SUPPORT_IS_DISABLED' | head -1
all_blobs=$(blobs)

echo "-- GC deletes with its own user: with one that cannot write to the data pool, the blobs stay"
gc_keyring="$node_dir/restricted.keyring"
ceph_cli auth get-or-create "$restricted_user" mon 'allow r' osd "allow r pool=clickhouse-data, allow rwx pool=clickhouse-meta" > "$gc_keyring"
rados_config ""
sed -i "s|<gc_client_name>.*</gc_client_name>|<gc_client_name>${restricted_user}</gc_client_name>|" "$node_dir/config.xml"
node "$load_table SYSTEM SCMT GC; SELECT latched, errors > 0 FROM system.scmt_gc"
echo "all blobs stay: $(( $(blobs) == all_blobs ))"

echo "-- and with the right one they are deleted"
gc_keyring=$gc_user_keyring
rados_config ""
node "$load_table SYSTEM SCMT GC; SYSTEM SCMT GC; SELECT latched, errors FROM system.scmt_gc;
    SELECT 'removals', sum(value) > 0 FROM system.events WHERE event = 'RadosRemoveRequests'; SELECT p, count() FROM d.t GROUP BY p"
echo "fewer blobs: $(( $(blobs) < all_blobs ))"
