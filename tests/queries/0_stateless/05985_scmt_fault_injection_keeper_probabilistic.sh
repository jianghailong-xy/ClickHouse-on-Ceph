#!/usr/bin/env bash
# Tags: no-ordinary-database, no-fasttest
# no-fasttest: needs Keeper and `local_disk_2` object storage disk.
#
# P1.21 / P0.8 section 4.1: `ZooKeeperWithFaultInjection` on all catalog paths with both
# `insert_keeper_fault_injection_probability` and `scmt_keeper_fault_injection_probability`, fixed seeds,
# multi-partition commits (`max_parts_per_commit = 2`), deduplication retries, tailing, and section 2 oracle.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

cleanup()
{
    $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS scmt_prob_faults" >/dev/null 2>&1 || true
}
trap cleanup EXIT

# Exercise `scmt_keeper_fault_injection_probability` on `M-TABLE-CREATE` and `CatalogLogTailer`.
created=0
for attempt in $(seq 1 15); do
    if $CLICKHOUSE_CLIENT \
        --scmt_keeper_fault_injection_probability=0.15 \
        --scmt_keeper_fault_injection_seed=$((500 + attempt)) \
        --insert_keeper_max_retries=10 \
        -q "
            DROP TABLE IF EXISTS scmt_prob_faults;
            CREATE TABLE scmt_prob_faults (k UInt64, p UInt8, token String)
            ENGINE = SharedCatalogMergeTree PARTITION BY p ORDER BY k
            SETTINGS disk = 'local_disk_2', max_parts_per_commit = 2;
        " 2>/dev/null
    then
        created=1
        break
    fi
done
echo "table_created: $created"
# Stop background merges so a merge commit cannot land between the system.parts and system.zookeeper subqueries in parts_match_keeper.
$CLICKHOUSE_CLIENT -q "SYSTEM STOP MERGES scmt_prob_faults"

# Insert 20 multi-partition blocks (4 partitions each -> 2 commits per block due to `max_parts_per_commit = 2`)
# under `insert_keeper_fault_injection_probability = 0.2` (hitting `M-INTENT`, `M-INSERT`, `M-ABANDON-OWN`,
# `readGuard`, `dropDuplicates`).
blocks=20
failed=0
for i in $(seq 1 $blocks); do
    ok=0
    for attempt in $(seq 1 25); do
        if $CLICKHOUSE_CLIENT \
            --async_insert=0 --insert_deduplicate=1 \
            --max_insert_threads=1 --optimize_on_insert=0 \
            --insert_keeper_fault_injection_probability=0.2 \
            --insert_keeper_fault_injection_seed=$((i * 1000 + attempt)) \
            --insert_keeper_max_retries=8 \
            --insert_deduplication_token="prob-block-$i" \
            -q "INSERT INTO scmt_prob_faults SELECT $i * 100 + number, number % 4, 'prob-block-$i' FROM numbers(12) ORDER BY ALL" 2>/dev/null
        then
            ok=1
            break
        fi
    done
    if [ $ok -eq 0 ]; then
        failed=$((failed + 1))
    fi
done
echo "failed_blocks: $failed"

# Section 2 resolution oracle: exact rows, exact checksum, exact per-block count, Keeper tree invariants.
$CLICKHOUSE_CLIENT -q "
    SELECT 'rows', count(), uniqExact(k), uniqExact(token), uniqExact(p) FROM scmt_prob_faults;
    SELECT 'rows_per_block', min(c), max(c) FROM (SELECT token, count() AS c FROM scmt_prob_faults GROUP BY token);
    SELECT 'checksum_matches',
        (SELECT sum(cityHash64(k, p, token)) FROM scmt_prob_faults)
        = (
            SELECT sum(cityHash64(b * 100 + n, toUInt8(n % 4), 'prob-block-' || toString(b)))
            FROM (SELECT number + 1 AS b FROM numbers(20))
            CROSS JOIN (SELECT number AS n FROM numbers(12))
        );
    SELECT 'parts_match_keeper',
        (SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_prob_faults' AND active)
        = (SELECT count() FROM system.zookeeper WHERE path = (SELECT '/clickhouse/scmt/tables/' || toString(uuid) || '/parts' FROM system.tables WHERE database = currentDatabase() AND name = 'scmt_prob_faults'));
    SELECT 'r1_violations', count() FROM system.zookeeper
    WHERE path = '/clickhouse/scmt/blobsets'
      AND (
          (substring(value, 2, 1) IN ('W', 'C') AND numChildren != 1)
          OR (substring(value, 2, 1) IN ('A', 'D') AND numChildren != 0)
      );
    SELECT 'ibs1_violations', count() FROM system.zookeeper
    WHERE path = '/clickhouse/scmt/blobsets'
      AND (
          (substring(value, 2, 1) = 'W' AND version != 0)
          OR (substring(value, 2, 1) IN ('C', 'A') AND version != 1)
          OR (substring(value, 2, 1) = 'D' AND version != 2)
      );
"

# Section 2, item 3 of the fault-injection test plan: the invariants of protocol section 6 hold on the whole catalog of
# the table after the faults. `SYSTEM CHECK SCMT CATALOG` returns one row per violation (design section 5.13).
for table in scmt_prob_faults; do
    violations=$($CLICKHOUSE_CLIENT -q "SYSTEM CHECK SCMT CATALOG $table")
    echo "catalog_check $table: $(echo -n "$violations" | grep -c .) violations"
    if [ -n "$violations" ]; then echo "$violations"; fi
done
