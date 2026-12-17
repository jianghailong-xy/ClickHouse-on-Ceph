#!/usr/bin/env bash
# Tags: no-fasttest, no-ordinary-database
# no-fasttest: needs Keeper.
# no-ordinary-database: `SharedCatalogMergeTree` requires a table UUID.
#
# `BACKUP` of the data of a `SharedCatalogMergeTree` table is not implemented yet (work item `P5.5`). It used to answer
# `BACKUP_CREATED` with only the table definition in the backup, and `RESTORE` gave an empty table. Now a `BACKUP` of the
# table, or of a database (also a `Replicated` one) that has such a table, fails with `NOT_IMPLEMENTED`; a `structure_only`
# backup is still allowed.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

db_repl="${CLICKHOUSE_DATABASE}_scmt_repl"
zk_path="/test/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}/scmt_backup"
ddl="--distributed_ddl_output_mode=none --database_replicated_allow_explicit_uuid=1 --database_replicated_allow_only_replicated_engine=1"
insert="--insert_keeper_fault_injection_probability=0 --scmt_keeper_fault_injection_probability=0 --async_insert=0 --max_insert_threads=1"
backup_name="${CLICKHOUSE_TEST_UNIQUE_NAME}_backup"

function backup_error() # the query
{
    $CLICKHOUSE_CLIENT -q "$1" 2>&1 | grep -o -m1 -E 'NOT_IMPLEMENTED|BACKUP_CREATED' || echo "no error"
}

$CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS t_scmt_backup SYNC"
$CLICKHOUSE_CLIENT -q "CREATE TABLE t_scmt_backup (k UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k SETTINGS disk = 'local_disk_2'"
$CLICKHOUSE_CLIENT $insert -q "INSERT INTO t_scmt_backup SELECT number FROM numbers(10)"

echo "-- BACKUP TABLE with data"
backup_error "BACKUP TABLE t_scmt_backup TO Disk('backups', '${backup_name}_table')"
echo "-- BACKUP DATABASE with data"
backup_error "BACKUP DATABASE ${CLICKHOUSE_DATABASE} TO Disk('backups', '${backup_name}_db')"

echo "-- structure_only is allowed"
$CLICKHOUSE_CLIENT -q "BACKUP TABLE t_scmt_backup TO Disk('backups', '${backup_name}_structure') SETTINGS structure_only = 1 FORMAT Null" && echo ok

echo "-- BACKUP DATABASE of a Replicated database"
$CLICKHOUSE_CLIENT $ddl -q "DROP DATABASE IF EXISTS ${db_repl} SYNC"
$CLICKHOUSE_CLIENT $ddl -q "CREATE DATABASE ${db_repl} ENGINE = Replicated('${zk_path}', 's1', 'r1')"
$CLICKHOUSE_CLIENT $ddl -q "CREATE TABLE ${db_repl}.t (k UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k SETTINGS disk = 'local_disk_2'"
$CLICKHOUSE_CLIENT $insert -q "INSERT INTO ${db_repl}.t SELECT number FROM numbers(10)"
backup_error "BACKUP DATABASE ${db_repl} TO Disk('backups', '${backup_name}_repl')"
backup_error "BACKUP TABLE ${db_repl}.t TO Disk('backups', '${backup_name}_repl_table')"

$CLICKHOUSE_CLIENT $ddl -q "DROP DATABASE ${db_repl} SYNC"
$CLICKHOUSE_CLIENT -q "DROP TABLE t_scmt_backup SYNC"
