#!/usr/bin/env bash
# Tags: no-ordinary-database, no-fasttest
# no-ordinary-database: `SharedCatalogMergeTree` requires a table UUID.
# no-fasttest: needs Keeper and the `local_disk_2` object storage disk of the full test configuration.
#
# P1.23: `SharedCatalogMergeTree` refuses explicit transactions for both `SELECT` and `INSERT`
# (including `INSERT` when `throw_on_unsupported_query_inside_transaction = 0`), so skipping
# `VersionMetadata::canBeRemoved` in `MergeTreeData::grabOldParts` cannot drop parts visible to a transaction.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

set -e

$CLICKHOUSE_CLIENT -q "
    DROP TABLE IF EXISTS scmt_tx SYNC;
    CREATE TABLE scmt_tx (k UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k SETTINGS disk = 'local_disk_2';
    INSERT INTO scmt_tx SETTINGS async_insert = 0, insert_keeper_fault_injection_probability = 0 VALUES (1), (2);
    SELECT count() FROM scmt_tx;
"

expect_not_implemented()
{
    local query=$1
    shift
    if $CLICKHOUSE_CLIENT "$@" -q "$query" >/dev/null 2> "${CLICKHOUSE_TMP}/06302.err"; then
        echo "expected NOT_IMPLEMENTED for: $query" >&2
        exit 1
    fi
    if ! grep -q NOT_IMPLEMENTED "${CLICKHOUSE_TMP}/06302.err"; then
        cat "${CLICKHOUSE_TMP}/06302.err" >&2
        exit 1
    fi
}

expect_not_implemented "BEGIN TRANSACTION; SELECT count() FROM scmt_tx; ROLLBACK;"
expect_not_implemented "BEGIN TRANSACTION; INSERT INTO scmt_tx VALUES (3); ROLLBACK;"
expect_not_implemented "BEGIN TRANSACTION; INSERT INTO scmt_tx VALUES (4); ROLLBACK;" --throw_on_unsupported_query_inside_transaction=0

$CLICKHOUSE_CLIENT -q "
    TRUNCATE TABLE scmt_tx;
    SELECT count() FROM scmt_tx;
"

# After `TRUNCATE`, an outdated part can stay in memory while a query snapshot or `system.parts`
# holds it, or while another thread is already inside `grabOldParts`. Re-read `system.parts` and,
# only while a part is still there, wait 0.1s. Fifty of those waits is 5s, so a part that is never
# removed still fails the check below.
inactive=1
for _ in $(seq 1 50); do
    inactive=$($CLICKHOUSE_CLIENT -q "SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_tx' AND active = 0")
    if [ "$inactive" = 0 ]; then
        break
    fi
    sleep 0.1
done
echo "$inactive"

rm -f "${CLICKHOUSE_TMP}/06302.err"
$CLICKHOUSE_CLIENT -q "DROP TABLE scmt_tx SYNC"
