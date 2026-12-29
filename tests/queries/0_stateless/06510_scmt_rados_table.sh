#!/usr/bin/env bash
# Tags: rados, no-fasttest
# rados: needs the Ceph cluster of the optional `rados` configuration (`tests/config/install.sh --rados`,
# `clickhouse-test --rados`, ci/jobs/scripts/functional_tests/setup_ceph.sh) and a glibc build with ENABLE_RADOS.
#
# P3.1: a `SharedCatalogMergeTree` table of a node whose only disk is a `rados` disk. The blobs are in the data pool and everything else in
# the meta pool, both in the namespace of the tenant, which every blob reference names. No request goes to S3 or Azure.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./06367_scmt_local_catalog.lib
. "$CUR_DIR"/06367_scmt_local_catalog.lib
# shellcheck source=./scmt_rados_node.lib
. "$CUR_DIR"/scmt_rados_node.lib
trap drop_rados_catalog EXIT

rados_config ""

# The requests of this process: every call of `node` is one.
requests="SELECT 'requests: other object storages', sumIf(value, match(event, 'S3|Azure')), 'rados writes and reads',
    sumIf(value, event = 'RadosWriteRequests') > 0, sumIf(value, event = 'RadosReadRequests') > 0 FROM system.events"
content="SELECT p, count(), sum(k), sum(cityHash64(s)) = sum(cityHash64(toString(k + v))), sum(v) FROM d.t GROUP BY p ORDER BY p"

# Every blob that a manifest refers to is in the data pool, in the namespace of the tenant; prints the namespaces.
function check_references()
{
    rados_cli data ls | sort > "$node_dir/blobs"
    # shellcheck disable=SC2046
    manifest_files $(manifests) | awk -F'\t' '$1 == "f" { print $4 "\t" $3 } $1 == "p" { print $5 "\t" $4 }' | sort -u > "$node_dir/references"
    echo "namespaces: $(cut -f1 "$node_dir/references" | sort -u | sed "s/${tenant}/TENANT/")"
    echo "references: $(( $(wc -l < "$node_dir/references") > 0 )), without a blob: $(cut -f2 "$node_dir/references" | sort -u | comm -23 - "$node_dir/blobs" | wc -l)"
}

echo "-- insert and read"
node "
    CREATE DATABASE d ENGINE = Atomic;
    CREATE TABLE d.t (k UInt64, p UInt8, v UInt64, s String, PROJECTION proj (SELECT k, s ORDER BY s))
    ENGINE = SharedCatalogMergeTree PARTITION BY p ORDER BY k
    SETTINGS ${disk_definition}, min_rows_for_wide_part = 0, min_bytes_for_wide_part = 0, old_parts_lifetime = 0,
        lightweight_mutation_projection_mode = 'rebuild';
    SELECT object_storage_type FROM system.disks WHERE type = 'ObjectStorage';
    INSERT INTO d.t SELECT number, number % 2, 0, toString(number) FROM numbers(10000);
    INSERT INTO d.t SELECT number, number % 2, 0, toString(number) FROM numbers(10000, 10000);
    ${content};
    ${requests}"
check_references
echo "blobs of several stripes: $(( $(grep -c '\.[0-9]*$' "$node_dir/blobs") > 0 ))"
echo "other objects of the data pool: $(grep -vE '^[0-9a-f]{8}-[0-9a-f-]{27}/' "$node_dir/blobs")"
echo "the meta pool: $(rados_cli meta ls | sed 's|/.*||' | grep -xE 'manifests|journals|commits' | sort -u | tr '\n' ' ')"

echo "-- another process merges and mutates it, and refers to its blobs from another table"
node "
    ALTER TABLE d.t UPDATE v = 1, s = toString(k + 1) WHERE k < 100 SETTINGS mutations_sync = 2;
    DELETE FROM d.t WHERE k >= 19000 SETTINGS lightweight_deletes_sync = 2, lightweight_delete_mode = 'alter_update';
    OPTIMIZE TABLE d.t PARTITION 0 FINAL;
    CREATE TABLE d.copy AS d.t;
    ALTER TABLE d.copy ATTACH PARTITION 1 FROM d.t;
    ${content};
    SELECT p, count(), sum(k) FROM d.copy GROUP BY p;
    CHECK TABLE d.t SETTINGS check_query_single_value_result = 1;
    CHECK TABLE d.copy SETTINGS check_query_single_value_result = 1;
    ${requests}"
check_references

echo "-- garbage collection removes the replaced parts, and then the tables"
all_manifests=$(manifests | wc -l)
node "$load_table SYSTEM SCMT GC; SYSTEM SCMT GC; ${content}; SELECT latched, errors FROM system.scmt_gc"
check_references
# A manifest stays as long as its blobset, which other parts may refer to.
echo "manifests removed: $(( $(manifests | wc -l) < all_manifests ))"
node "$load_table SYSTEM CHECK SCMT CATALOG d.t; SYSTEM CHECK SCMT CATALOG d.copy"
node "$load_table DROP TABLE d.copy SYNC; SYSTEM SCMT GC; SYSTEM SCMT GC; ${content}"
node "$load_table CREATE TABLE d.last (k UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k SETTINGS ${disk_definition};
    DROP TABLE d.t SYNC; SYSTEM SCMT GC; SYSTEM SCMT GC; SELECT latched, errors FROM system.scmt_gc"
echo "left in the data pool: $(rados_cli data ls)"
echo "left in the meta pool: $(rados_cli meta ls | grep -cE '^(manifests|journals|commits)/')"
