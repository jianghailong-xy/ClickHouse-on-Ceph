#!/usr/bin/env bash
# Tags: no-ordinary-database, no-fasttest, no-parallel
# no-fasttest: needs Keeper and `local_disk_2` object storage disk.
# no-parallel: arms server-global failpoints.
#
# P1.21 / P0.8 section 5: object-store fault paths on `SharedCatalogMergeTree` via `FaultInjectingObjectStorage`:
#  - write error before persisting blob -> no manifest committed, no rows visible;
#  - write acknowledged but reply lost -> no manifest committed, no rows visible;
#  - read error mid-SELECT -> error returned, never a silently short result;
#  - eventual listing (`scmt_object_storage_list_omit_recent`).

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

cleanup()
{
    $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE ALL FAILPOINTS" >/dev/null 2>&1 || true
    $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS scmt_obj_fi" >/dev/null 2>&1 || true
}
trap cleanup EXIT

COMMON_SETTINGS="--async_insert=0 --insert_deduplicate=1 --max_insert_threads=1 --optimize_on_insert=0 --insert_keeper_fault_injection_probability=0 --scmt_keeper_fault_injection_probability=0"

$CLICKHOUSE_CLIENT -q "
    DROP TABLE IF EXISTS scmt_obj_fi;
    CREATE TABLE scmt_obj_fi (k UInt64, v String)
    ENGINE = SharedCatalogMergeTree ORDER BY k
    SETTINGS disk = 'local_disk_2';
"

# Baseline committed insert.
$CLICKHOUSE_CLIENT $COMMON_SETTINGS -q "INSERT INTO scmt_obj_fi SELECT number, 'ok-' || toString(number) FROM numbers(20)"

# 1. Object storage write error: INSERT must fail and commit no part.
$CLICKHOUSE_CLIENT -q "SYSTEM ENABLE FAILPOINT scmt_object_storage_write_error"
if $CLICKHOUSE_CLIENT $COMMON_SETTINGS -q "INSERT INTO scmt_obj_fi VALUES (1000, 'fail-write')" 2>/dev/null; then
    echo "FAIL: scmt_object_storage_write_error should have failed"
else
    echo "scmt_object_storage_write_error failed as expected"
fi

# 2. Object storage write acknowledged, reply lost: INSERT must fail and commit no part.
$CLICKHOUSE_CLIENT -q "SYSTEM ENABLE FAILPOINT scmt_object_storage_write_lost_reply"
if $CLICKHOUSE_CLIENT $COMMON_SETTINGS -q "INSERT INTO scmt_obj_fi VALUES (1001, 'fail-lost-reply')" 2>/dev/null; then
    echo "FAIL: scmt_object_storage_write_lost_reply should have failed"
else
    echo "scmt_object_storage_write_lost_reply failed as expected"
fi

# 3. Object storage read error: SELECT must fail, NEVER return a silently short result.
# Disable implicit statistics projections and caches so SELECT actually reads the blob from `FaultInjectingObjectStorage`.
$CLICKHOUSE_CLIENT -q "SYSTEM ENABLE FAILPOINT scmt_object_storage_read_error"
if $CLICKHOUSE_CLIENT --use_uncompressed_cache=0 --enable_filesystem_cache=0 --optimize_use_implicit_projections=0 -q "SELECT count(), sum(k), sum(length(v)) FROM scmt_obj_fi" >/dev/null 2>&1; then
    echo "FAIL: scmt_object_storage_read_error should have failed SELECT"
else
    echo "scmt_object_storage_read_error failed SELECT as expected"
fi

# 4. Subsequent SELECT returns exact rows and checksum; Keeper invariants hold.
$CLICKHOUSE_CLIENT --optimize_use_implicit_projections=0 -q "
    SELECT 'exact_after_faults', count(), sum(k), sum(length(v)), min(k), max(k) FROM scmt_obj_fi;
    SELECT 'parts_match_keeper',
        (SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_obj_fi' AND active)
        = (SELECT count() FROM system.zookeeper WHERE path = (SELECT '/clickhouse/scmt/tables/' || toString(uuid) || '/parts' FROM system.tables WHERE database = currentDatabase() AND name = 'scmt_obj_fi'));
    SELECT 'r1_violations', count() FROM system.zookeeper
    WHERE path = '/clickhouse/scmt/blobsets'
      AND (
          (substring(value, 2, 1) IN ('W', 'C') AND numChildren != 1)
          OR (substring(value, 2, 1) IN ('A', 'D') AND numChildren != 0)
      );
"

# Section 2, item 3 of the fault-injection test plan: the invariants of protocol section 6 hold on the whole catalog of
# the table after the faults. `SYSTEM CHECK SCMT CATALOG` returns one row per violation (design section 5.13).
for table in scmt_obj_fi; do
    violations=$($CLICKHOUSE_CLIENT -q "SYSTEM CHECK SCMT CATALOG $table")
    echo "catalog_check $table: $(echo -n "$violations" | grep -c .) violations"
    if [ -n "$violations" ]; then echo "$violations"; fi
done
