#!/usr/bin/env bash
# Tags: rados, no-fasttest
# rados: needs the Ceph cluster of the optional `rados` configuration (`tests/config/install.sh --rados`,
# `clickhouse-test --rados`, ci/jobs/scripts/functional_tests/setup_ceph.sh) and a glibc build with ENABLE_RADOS.
#
# P3.1: `manifest_inline_value_max_bytes` decides for each manifest that a `SharedCatalogMergeTree` table writes on a `rados` disk
# whether a small file is a value of its omap or in its payload. All of them are read whatever the setting is now.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./06367_scmt_local_catalog.lib
. "$CUR_DIR"/06367_scmt_local_catalog.lib
# shellcheck source=./scmt_rados_node.lib
. "$CUR_DIR"/scmt_rados_node.lib
trap drop_rados_catalog EXIT

rados_config ""

# Runs statements, and prints for the manifest of every new part where it has `columns.txt` and `count.txt`: `I` is the omap, `P` the payload.
function write_part()
{
    local before manifest file
    before=$(manifests)
    node "$2"
    for manifest in $(comm -13 <(echo "$before") <(manifests)); do
        echo "$1:" "$(for file in columns.txt count.txt; do
            rados_cli meta getomapval "$manifest" "s/$file" /dev/stdout 2> /dev/null | head -c 1
        done)" "payload: $(( $(rados_cli meta stat "$manifest" | grep -oE '[0-9]+$') > 0 ))"
    done
}

node "CREATE DATABASE d ENGINE = Atomic; CREATE TABLE d.t (k UInt64, p UInt8, v UInt64 DEFAULT 0) ENGINE = SharedCatalogMergeTree PARTITION BY p ORDER BY k
    SETTINGS ${disk_definition}, max_bytes_to_merge_at_max_space_in_pool = 1"
write_part "default" "INSERT INTO d.t (k, p) SELECT number, 1 FROM numbers(10)"
node "ALTER TABLE d.t MODIFY SETTING manifest_inline_value_max_bytes = 0"
write_part "0" "INSERT INTO d.t (k, p) SELECT number, 2 FROM numbers(10)"
# `count.txt` has 2 bytes, and `columns.txt` more.
node "ALTER TABLE d.t MODIFY SETTING manifest_inline_value_max_bytes = 10"
write_part "10, an insert" "INSERT INTO d.t (k, p) SELECT number, 3 FROM numbers(10)"
write_part "10, a mutation and a merge" "ALTER TABLE d.t UPDATE v = 1 IN PARTITION 1 WHERE 1 SETTINGS mutations_sync = 2; OPTIMIZE TABLE d.t PARTITION 2 FINAL"
node "ALTER TABLE d.t RESET SETTING manifest_inline_value_max_bytes"
write_part "default again" "ALTER TABLE d.t ATTACH PARTITION 3 FROM d.t"

echo "-- the limit"
node "ALTER TABLE d.t MODIFY SETTING manifest_inline_value_max_bytes = 4194305" 2>&1 | grep -o -m1 'BAD_ARGUMENTS'
node "CREATE TABLE d.bad (k UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k SETTINGS ${disk_definition}, manifest_inline_value_max_bytes = 4194305" 2>&1 \
    | grep -o -m1 'BAD_ARGUMENTS'
node "ALTER TABLE d.t MODIFY SETTING manifest_inline_value_max_bytes = 4194304"

node "SELECT p, count(), sum(k), sum(v) FROM d.t GROUP BY p ORDER BY p; CHECK TABLE d.t SETTINGS check_query_single_value_result = 1"
