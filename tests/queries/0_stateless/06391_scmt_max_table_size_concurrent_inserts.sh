#!/usr/bin/env bash
# Tags: no-ordinary-database, no-fasttest, no-parallel
# no-ordinary-database: `SharedCatalogMergeTree` requires a table UUID.
# no-fasttest: needs Keeper and object storage.
# no-parallel: arms server-global failpoints (`scmt_insert_commit_before_multi`, `scmt_insert_commit_before_resolve`).
#
# P5.7: the sinks of one `INSERT` commit at the same time, and so do several queries. The parts of a commit that is under way count
# for `max_table_size_rows`, as the `PreActive` parts of `MergeTree`, although the working set of the node does not have them yet.
# Also: `RESTORE` checks the limits.

CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=error
CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

function cleanup()
{
    $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT scmt_insert_commit_before_multi" >/dev/null 2>&1 || true
    $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT scmt_insert_commit_before_resolve" >/dev/null 2>&1 || true
    wait
}
trap cleanup EXIT

# One commit per `INSERT`, and no random Keeper fault that consumes a `ONCE` failpoint.
SETTINGS="--async_insert=0 --max_insert_threads=1 --optimize_on_insert=0 --insert_keeper_fault_injection_probability=0 --scmt_keeper_fault_injection_probability=0 --insert_keeper_max_retries=5"

function insert() # partition
{
    $CLICKHOUSE_CLIENT $SETTINGS -q "INSERT INTO scmt_size_concurrent SELECT $1, number FROM numbers(5)" 2>&1 \
        | grep -o -m1 'TABLE_SIZE_LIMIT_EXCEEDED' || echo "inserted $1"
}

$CLICKHOUSE_CLIENT $SETTINGS -q "
    DROP TABLE IF EXISTS scmt_size_concurrent SYNC;
    CREATE TABLE scmt_size_concurrent (p UInt8, x UInt64) ENGINE = SharedCatalogMergeTree PARTITION BY p ORDER BY x
    SETTINGS disk = 'local_disk_2', max_table_size_rows = 3, max_bytes_to_merge_at_max_space_in_pool = 1;
"

# The first `INSERT` passed the check, and stops before its commit is sent again.
$CLICKHOUSE_CLIENT -q "SYSTEM ENABLE FAILPOINT scmt_insert_commit_before_resolve"
$CLICKHOUSE_CLIENT -q "SYSTEM ENABLE FAILPOINT scmt_insert_commit_before_multi"
insert 0 &
insert_pid=$!
$CLICKHOUSE_CLIENT -q "SYSTEM WAIT FAILPOINT scmt_insert_commit_before_resolve PAUSE"
$CLICKHOUSE_CLIENT -q "SELECT 'rows while the first insert commits', count() FROM scmt_size_concurrent"
insert 1
$CLICKHOUSE_CLIENT -q "SYSTEM NOTIFY FAILPOINT scmt_insert_commit_before_resolve"
wait $insert_pid
$CLICKHOUSE_CLIENT -q "SELECT 'rows', count() FROM scmt_size_concurrent"

# The parts count once when they are in the table: 5 rows are not over the new limit.
$CLICKHOUSE_CLIENT $SETTINGS -q "ALTER TABLE scmt_size_concurrent MODIFY SETTING max_table_size_rows = 7"
insert 1
$CLICKHOUSE_CLIENT -q "SELECT 'rows', count() FROM scmt_size_concurrent"

# `RESTORE` of two parts of 5 rows.
backup="Disk('backups_local_blob_storage', '${CLICKHOUSE_TEST_UNIQUE_NAME}')"
$CLICKHOUSE_CLIENT $SETTINGS -q "BACKUP TABLE scmt_size_concurrent TO $backup FORMAT Null"
$CLICKHOUSE_CLIENT $SETTINGS -q "TRUNCATE TABLE scmt_size_concurrent; ALTER TABLE scmt_size_concurrent MODIFY SETTING max_table_size_rows = 3"
$CLICKHOUSE_CLIENT $SETTINGS -q "RESTORE TABLE scmt_size_concurrent FROM $backup SETTINGS allow_different_table_def = 1 FORMAT Null" 2>&1 \
    | grep -o -m1 'TABLE_SIZE_LIMIT_EXCEEDED'
$CLICKHOUSE_CLIENT -q "SELECT 'rows after the refused restore', count() FROM scmt_size_concurrent"
$CLICKHOUSE_CLIENT $SETTINGS -q "ALTER TABLE scmt_size_concurrent MODIFY SETTING max_table_size_rows = 7"
$CLICKHOUSE_CLIENT $SETTINGS -q "RESTORE TABLE scmt_size_concurrent FROM $backup SETTINGS allow_different_table_def = 1 FORMAT Null"
$CLICKHOUSE_CLIENT -q "SELECT 'rows after the restore', count() FROM scmt_size_concurrent"

$CLICKHOUSE_CLIENT -q "DROP TABLE scmt_size_concurrent SYNC"
