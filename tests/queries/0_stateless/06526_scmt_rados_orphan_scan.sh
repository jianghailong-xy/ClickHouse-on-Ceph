#!/usr/bin/env bash
# Tags: rados, no-fasttest
# rados: needs the Ceph cluster of the optional `rados` configuration, see `06510_scmt_rados_table.sh`.
#
# P3.2: the orphan scan of GC on RADOS (design section 5.6, step 4). It walks the RADOS objects of the data pool, so it also finds the stripes
# of a blob whose head was never written, as a writer leaves them that GC declared dead. The stripes are deleted only if GC deleted
# their blobset before. Several tenants in one scan are in `gtest_catalog_orphan_scan.cpp` and in the integration tests.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./06367_scmt_local_catalog.lib
. "$CUR_DIR"/06367_scmt_local_catalog.lib
# shellcheck source=./scmt_rados_node.lib
. "$CUR_DIR"/scmt_rados_node.lib
trap drop_rados_catalog EXIT

stats="SELECT latched, orphan_scans_finished AS scans, orphan_candidates AS candidates, orphan_objects_deleted AS deleted,
    orphan_objects_unattributed AS unattributed, errors FROM system.scmt_gc FORMAT TSKV"

function gc()
{
    node "$load_table SYSTEM SCMT GC; $stats"
}

function objects_of_blobset()
{
    echo "$1: $(rados_cli data ls | grep -c "^$2/") RADOS objects of blobs, $(rados_cli meta ls | grep -E '^(manifests|journals|commits)/' | grep -c "$2") of the meta pool"
}

rados_config "<orphan_grace_ms>3600000</orphan_grace_ms>"
node "CREATE DATABASE d ENGINE = Atomic;
    CREATE TABLE d.t (k UInt64, p UInt8) ENGINE = SharedCatalogMergeTree PARTITION BY p ORDER BY k SETTINGS ${disk_definition}"
insert_part "INSERT INTO d.t SELECT number, 0 FROM numbers(10)"
deleted=$new_blobset
insert_part "INSERT INTO d.t SELECT number, 1 FROM numbers(10000)"
used=$new_blobset

echo "-- everything is in use"
gc
node "ALTER TABLE d.t DROP PARTITION 0"
gc
objects_of_blobset "dropped partition" "$deleted"

echo "-- a zombie writes a complete blob, two stripes of another one without its head, and a manifest"
unknown=00000000-1111-4222-8333-444444444444
for name in "$deleted/whole" "$deleted/whole.1" "$deleted/headless.1" "$deleted/headless.12" "$unknown/headless.3"; do
    echo zombie | rados_cli data put "$name" -
done
echo zombie | rados_cli meta put "manifests/$deleted/late" -
gc
objects_of_blobset "deleted blobset" "$deleted"

echo "-- after the grace"
rados_config "<orphan_grace_ms>0</orphan_grace_ms>"
gc
objects_of_blobset "deleted blobset" "$deleted"
objects_of_blobset "unknown blobset" "$unknown"
echo "stripes of the blobset in use: $(( $(rados_cli data ls | grep -c "^$used/.*\.[0-9]*$") > 0 ))"
node "SELECT p, count(), sum(k) FROM d.t GROUP BY p; CHECK TABLE d.t SETTINGS check_query_single_value_result = 1"
