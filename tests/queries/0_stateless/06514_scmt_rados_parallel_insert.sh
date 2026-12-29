#!/usr/bin/env bash
# Tags: rados, no-fasttest
# rados: needs the Ceph cluster of the optional `rados` configuration (`tests/config/install.sh --rados`,
# `clickhouse-test --rados`, ci/jobs/scripts/functional_tests/setup_ceph.sh) and a glibc build with ENABLE_RADOS.
#
# P5.7: the parts of one `INSERT` into many partitions are uploaded to a `rados` disk at the same time. The insert fails right after the
# manifest of its first part: by then the files of all parts are uploaded, and without delayed streams only those of the first two parts,
# because the sink finishes a part when the next one is written.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./06367_scmt_local_catalog.lib
. "$CUR_DIR"/06367_scmt_local_catalog.lib
# shellcheck source=./scmt_rados_node.lib
. "$CUR_DIR"/scmt_rados_node.lib
trap drop_rados_catalog EXIT

rados_config ""

# The blobs in the data pool: the heads of the objects, without the other stripes.
function count_blobs()
{
    rados_cli data ls | grep '/' | grep -cvE '\.[0-9]+$'
}

node "CREATE DATABASE d ENGINE = Atomic; CREATE TABLE d.t (k UInt64, p UInt8, s String) ENGINE = SharedCatalogMergeTree PARTITION BY p ORDER BY k
    SETTINGS ${disk_definition}, min_rows_for_wide_part = 0, min_bytes_for_wide_part = 0"
node "INSERT INTO d.t SELECT number, 100, toString(number) FROM numbers(1000)"
blobs_of_part=$(count_blobs)

# `$1`: settings of the insert.
function failing_insert()
{
    local before
    before=$(count_blobs)
    node "$load_table SYSTEM ENABLE FAILPOINT scmt_insert_after_manifest_write;
        INSERT INTO d.t SELECT number, number % 8, toString(number) FROM numbers(8000) SETTINGS $1" 2>&1 | grep -o 'Injected failure after manifest write' | head -1
    echo "parts uploaded: $(( ($(count_blobs) - before) / blobs_of_part ))"
}

echo "-- the default"
failing_insert "max_insert_threads = 1"
echo "-- one part after another"
failing_insert "max_insert_threads = 1, max_insert_delayed_streams_for_parallel_write = 0"

echo "-- without the failure"
node "INSERT INTO d.t SELECT number, number % 8, toString(number) FROM numbers(80000);
    SELECT count(), sum(k), countIf(s != toString(k)), uniqExact(p) FROM d.t"
