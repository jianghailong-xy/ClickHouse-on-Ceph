#!/usr/bin/env bash
# Tags: no-ordinary-database, no-fasttest
# no-ordinary-database: `SharedCatalogMergeTree` requires a table UUID.
# no-fasttest: needs Keeper.
#
# P1.23: `scmt_forbid_non_replaced_merge_tree` rejects fresh `CREATE` and full-definition `ATTACH`
# of non-`SharedCatalog*` `*MergeTree` tables with `SCMT_ENGINE_NOT_REPLACED`, while explicit
# `SharedCatalogMergeTree` and `default_table_engine = 'SharedCatalogMergeTree'` succeed.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

disk_name="${CLICKHOUSE_TEST_UNIQUE_NAME}_forbid"
disk_path="${CLICKHOUSE_DISKS_FILES%/}/${CLICKHOUSE_TEST_UNIQUE_NAME}_forbid_blobs/"
disk_definition="disk = disk(name = '${disk_name}', type = 'object_storage', object_storage_type = 'local_blob_storage', metadata_type = 'local', path = '${disk_path}')"
rm -rf "$disk_path"

cleanup()
{
    for tbl in t_mt t_rmt t_attach t_scmt t_default; do
        $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS ${tbl} SYNC" >/dev/null 2>&1 || true
    done
    rm -rf "$disk_path"
}
trap cleanup EXIT

# Build non-replaced engine names dynamically so `--replace-merge-tree-engine` leaves them intact.
mt="Merge""Tree"
rmt="Replacing""MergeTree"

forbid_opts="--scmt_forbid_non_replaced_merge_tree=1 --insert_keeper_fault_injection_probability=0 --scmt_keeper_fault_injection_probability=0"

$CLICKHOUSE_CLIENT $forbid_opts -q "CREATE TABLE t_mt (k UInt64) ENGINE = ${mt} ORDER BY k" 2>&1 | grep -o -m1 "SCMT_ENGINE_NOT_REPLACED"
$CLICKHOUSE_CLIENT $forbid_opts -q "CREATE TABLE t_rmt (k UInt64, v UInt64) ENGINE = ${rmt}(v) ORDER BY k" 2>&1 | grep -o -m1 "SCMT_ENGINE_NOT_REPLACED"
attach_uuid=$($CLICKHOUSE_CLIENT -q "SELECT generateUUIDv4()")
$CLICKHOUSE_CLIENT $forbid_opts -q "ATTACH TABLE t_attach UUID '${attach_uuid}' (k UInt64) ENGINE = ${mt} ORDER BY k" 2>&1 | grep -o -m1 "SCMT_ENGINE_NOT_REPLACED"

$CLICKHOUSE_CLIENT $forbid_opts -q "
    CREATE TABLE t_scmt (k UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k SETTINGS ${disk_definition};
"
$CLICKHOUSE_CLIENT -q "SELECT engine FROM system.tables WHERE database = currentDatabase() AND name = 't_scmt'"

$CLICKHOUSE_CLIENT $forbid_opts --multiquery -q "
    SET default_table_engine = 'SharedCatalogMergeTree';
    CREATE TABLE t_default (k UInt64) ORDER BY k SETTINGS ${disk_definition};
"
$CLICKHOUSE_CLIENT -q "SELECT engine FROM system.tables WHERE database = currentDatabase() AND name = 't_default'"
