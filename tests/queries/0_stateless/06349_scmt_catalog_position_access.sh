#!/usr/bin/env bash
# Tags: no-ordinary-database, no-fasttest
# no-ordinary-database: `SharedCatalogMergeTree` requires a table UUID.
# no-fasttest: needs Keeper.
#
# `scmtCatalogPosition` says how far a table changed, the same as reading it: it needs `SELECT` on the table.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="user_${CLICKHOUSE_TEST_UNIQUE_NAME}"
disk_path="${CLICKHOUSE_DISKS_FILES%/}/${CLICKHOUSE_TEST_UNIQUE_NAME}_blobs/"
disk_definition="disk = disk(name = '${CLICKHOUSE_TEST_UNIQUE_NAME}', type = 'object_storage', object_storage_type = 'local_blob_storage', metadata_type = 'local', path = '${disk_path}')"

$CLICKHOUSE_CLIENT -q "CREATE TABLE t (k UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k SETTINGS ${disk_definition}"
$CLICKHOUSE_CLIENT -q "CREATE USER ${user}"

query="SELECT scmtCatalogPosition('${CLICKHOUSE_DATABASE}', 't') >= 0"
echo "-- without the grant"
$CLICKHOUSE_CLIENT --user "$user" -q "$query" 2>&1 | grep -o -m1 'ACCESS_DENIED'
echo "-- with the grant"
$CLICKHOUSE_CLIENT -q "GRANT SELECT ON ${CLICKHOUSE_DATABASE}.t TO ${user}"
$CLICKHOUSE_CLIENT --user "$user" -q "$query"

$CLICKHOUSE_CLIENT -q "DROP USER ${user}"
$CLICKHOUSE_CLIENT -q "DROP TABLE t SYNC"
rm -rf "$disk_path"
