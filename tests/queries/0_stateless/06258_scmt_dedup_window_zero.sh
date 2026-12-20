#!/usr/bin/env bash
# Tags: no-ordinary-database, no-fasttest
# no-ordinary-database: `SharedCatalogMergeTree` requires a table UUID.
# no-fasttest: needs Keeper.
#
# `replicated_deduplication_window = 0` disables insert deduplication in `SharedCatalogMergeTreeSink`
# just as in `ReplicatedMergeTreeSink`, while the default positive window keeps deduplication enabled.
# Each table has a query-defined disk, so the test does not depend on the `--scmt` storage policy
# of `tests/config/install.sh`.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

disk_definition()
{
    local suffix=$1
    echo "disk = disk(name = '${CLICKHOUSE_TEST_UNIQUE_NAME}_${suffix}', type = 'object_storage', object_storage_type = 'local_blob_storage', metadata_type = 'local', path = '${CLICKHOUSE_DISKS_FILES%/}/${CLICKHOUSE_TEST_UNIQUE_NAME}_${suffix}_blobs/')"
}

w0_path="${CLICKHOUSE_DISKS_FILES%/}/${CLICKHOUSE_TEST_UNIQUE_NAME}_w0_blobs/"
def_path="${CLICKHOUSE_DISKS_FILES%/}/${CLICKHOUSE_TEST_UNIQUE_NAME}_def_blobs/"
rm -rf "$w0_path" "$def_path"

cleanup()
{
    $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS scmt_dedup_w0 SYNC" >/dev/null 2>&1 || true
    $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS scmt_dedup_def SYNC" >/dev/null 2>&1 || true
    rm -rf "$w0_path" "$def_path"
}
trap cleanup EXIT

$CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS scmt_dedup_w0 SYNC"
$CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS scmt_dedup_def SYNC"

$CLICKHOUSE_CLIENT --multiquery "
SET async_insert = 0, insert_deduplicate = 1, deduplicate_insert = 'backward_compatible_choice', deduplicate_insert_select = 'enable_when_possible', insert_keeper_fault_injection_probability = 0;

CREATE TABLE scmt_dedup_w0 (k UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k SETTINGS replicated_deduplication_window = 0, $(disk_definition w0);
INSERT INTO scmt_dedup_w0 SELECT number FROM numbers(5) ORDER BY ALL;
INSERT INTO scmt_dedup_w0 SELECT number FROM numbers(5) ORDER BY ALL;
SELECT 'w0', count(), sum(k) FROM scmt_dedup_w0;

CREATE TABLE scmt_dedup_def (k UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k SETTINGS $(disk_definition def);
INSERT INTO scmt_dedup_def SELECT number FROM numbers(5) ORDER BY ALL;
INSERT INTO scmt_dedup_def SELECT number FROM numbers(5) ORDER BY ALL;
SELECT 'default', count(), sum(k) FROM scmt_dedup_def;

DROP TABLE scmt_dedup_w0 SYNC;
DROP TABLE scmt_dedup_def SYNC;
"
