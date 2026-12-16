#!/usr/bin/env bash
# Tags: no-ordinary-database, no-fasttest
# no-fasttest: needs Keeper and the `local_disk_2` object storage disk of the full test configuration.
#
# P1.9: inserts into `SharedCatalogMergeTree` under Keeper fault injection. A fault before, inside or after the commit
# `multi` is resolved through the blobset guard and the catalog log (protocol section 3.6), or the insert fails and
# is retried by the client with the same deduplication token. Every block must end up committed exactly once.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

$CLICKHOUSE_CLIENT -q "
    DROP TABLE IF EXISTS scmt_faults;
    CREATE TABLE scmt_faults (k UInt64, token String) ENGINE = SharedCatalogMergeTree ORDER BY k
    SETTINGS disk = 'local_disk_2';
    -- Keep background merges from combining the 30 inserted blocks before the one-part-per-block assertion.
    SYSTEM STOP MERGES scmt_faults;
"

blocks=30
failed=0
for i in $(seq 1 $blocks); do
    ok=0
    for attempt in $(seq 1 20); do
        if $CLICKHOUSE_CLIENT \
            --async_insert=0 --insert_deduplicate=1 \
            --insert_keeper_fault_injection_probability=0.2 \
            --insert_keeper_fault_injection_seed=$((i * 100 + attempt)) \
            --insert_keeper_max_retries=5 \
            --insert_keeper_retry_initial_backoff_ms=1 \
            --insert_keeper_retry_max_backoff_ms=10 \
            --insert_deduplication_token="block-$i" \
            -q "INSERT INTO scmt_faults SELECT $i * 1000 + number, 'block-$i' FROM numbers(10)" 2>/dev/null
        then
            ok=1
            break
        fi
    done
    if [ $ok -eq 0 ]; then
        failed=$((failed + 1))
    fi
done
echo "blocks that failed every attempt: $failed"

$CLICKHOUSE_CLIENT -q "
    SELECT 'rows', count(), uniqExact(k), uniqExact(token) FROM scmt_faults;
    SELECT 'rows per block', min(c), max(c) FROM (SELECT token, count() AS c FROM scmt_faults GROUP BY token);
    -- Every committed part has a part record, and no part record is left without an applied part.
    SELECT 'part records match parts',
        (SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_faults' AND active)
        = (SELECT count() FROM system.zookeeper WHERE path = (SELECT '/clickhouse/scmt/tables/' || toString(uuid) || '/parts' FROM system.tables WHERE database = currentDatabase() AND name = 'scmt_faults'));
    SELECT 'one part per block', count() FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_faults' AND active;
    DROP TABLE scmt_faults;
"
