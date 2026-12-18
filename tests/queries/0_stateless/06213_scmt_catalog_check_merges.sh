#!/usr/bin/env bash
# Tags: no-ordinary-database, no-fasttest, no-parallel
# no-ordinary-database: `SharedCatalogMergeTree` requires a table UUID.
# no-fasttest: needs Keeper.
# no-parallel: arms a server-global failpoint and runs `SYSTEM SCMT GC`, which acts on the catalogs of all tables.
#
# `P1.18` follow-up: `SYSTEM CHECK SCMT CATALOG` after merges (`REPLACE_PARTS` commits). The `P1.19` follow-up
# covered inserts, part and range drops, `TRUNCATE`, GC rounds and `DROP`/`UNDROP` (`06008`); this test covers
# merges. A healthy catalog gives no rows: after inserts, `OPTIMIZE TABLE ... FINAL`, GC rounds, and after a
# merge whose source parts a range drop removed meanwhile (the `scmt_m_merge_leader_lost` race of `06211`).
# Negative control for a merge group: the test removes the `refs/<u>` of a merged result part through Keeper,
# the checker reports the `R2` row, and after the test repairs it no row again.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# A server that restarted moments ago is not the GC leader until the Keeper session of its previous process expires and
# that process's candidate goes away.
for _ in $(seq 1 1200); do
    $CLICKHOUSE_CLIENT --send_logs_level=fatal -q "SYSTEM SCMT GC" > /dev/null 2>&1 && break
    sleep 0.1
done

# Zero random Keeper fault injection (this test injects one explicit failpoint), one part per insert
# (`max_insert_threads = 1`, `optimize_on_insert = 0`), and strict `OPTIMIZE` no-op checks under randomized settings.
settings="--insert_keeper_fault_injection_probability=0 --scmt_keeper_fault_injection_probability=0 --async_insert=0 --max_insert_threads=1 --optimize_on_insert=0 --optimize_throw_if_noop=1 --optimize_skip_merged_partitions=0"

$CLICKHOUSE_CLIENT -q "
    DROP TABLE IF EXISTS scmt_check_merge SYNC;
    CREATE TABLE scmt_check_merge (k UInt64, p UInt8) ENGINE = SharedCatalogMergeTree PARTITION BY p ORDER BY k
    SETTINGS disk = 'local_disk_2', max_bytes_to_merge_at_max_space_in_pool = 0, min_age_to_force_merge_seconds = 0;
"
uuid=$($CLICKHOUSE_CLIENT -q "SELECT uuid FROM system.tables WHERE database = currentDatabase() AND name = 'scmt_check_merge'")

# The rows of the checker with the UUIDs of the test replaced by names, so that the reference is stable.
function check()
{
    echo "-- $1"
    $CLICKHOUSE_CLIENT -q "SYSTEM CHECK SCMT CATALOG scmt_check_merge" | sed -e "s|${uuid}|<table>|g" \
        -e "s|${part:-none}|<part>|g" -e "s|${blobset:-none}|<blobset>|g"
}

# The blobset that references part `$1` (`R/blobsets/{b}/refs/{u}`).
function blobset_of()
{
    $CLICKHOUSE_CLIENT -q "
        SELECT splitByChar('/', path)[5] FROM system.zookeeper
        WHERE path IN (SELECT '/clickhouse/scmt/blobsets/' || name || '/refs' FROM system.zookeeper WHERE path = '/clickhouse/scmt/blobsets')
            AND name = '$1'"
}

check "empty table"

for i in 0 1 2 3 4 5; do
    $CLICKHOUSE_CLIENT $settings -q "INSERT INTO scmt_check_merge SELECT ${i} * 100 + number, ${i} % 3 FROM numbers(10)"
done
check "after inserts"

$CLICKHOUSE_CLIENT $settings -q "OPTIMIZE TABLE scmt_check_merge FINAL"
$CLICKHOUSE_CLIENT -q "SELECT count(), min(level) > 0 FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_check_merge' AND active"
check "after OPTIMIZE FINAL"

$CLICKHOUSE_CLIENT --send_logs_level=fatal -q "SYSTEM SCMT GC"
$CLICKHOUSE_CLIENT --send_logs_level=fatal -q "SYSTEM SCMT GC"
check "after GC rounds"

# A merge whose source parts a range drop removes meanwhile: the failpoint pauses the merge commit right before it
# sends `M-MERGE`, the range drop wins, and the merge aborts. The catalog stays consistent and GC collects the
# abandoned merge blobset.
$CLICKHOUSE_CLIENT $settings -q "INSERT INTO scmt_check_merge VALUES (1000, 10)"
$CLICKHOUSE_CLIENT $settings -q "INSERT INTO scmt_check_merge VALUES (1001, 10)"
out_dir="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_out"
rm -rf "$out_dir"
mkdir -p "$out_dir"
$CLICKHOUSE_CLIENT -q "SYSTEM ENABLE FAILPOINT scmt_m_merge_leader_lost"
( $CLICKHOUSE_CLIENT $settings -q "OPTIMIZE TABLE scmt_check_merge PARTITION 10 FINAL" > "$out_dir/optimize.out" 2>&1; echo "rc=$?" >> "$out_dir/optimize.out" ) &
optimize_pid=$!
$CLICKHOUSE_CLIENT -q "SYSTEM WAIT FAILPOINT scmt_m_merge_leader_lost PAUSE"
$CLICKHOUSE_CLIENT -q "ALTER TABLE scmt_check_merge DROP PARTITION 10"
$CLICKHOUSE_CLIENT -q "SYSTEM NOTIFY FAILPOINT scmt_m_merge_leader_lost"
wait "$optimize_pid" || true
# The range drop won: the merge aborted and the partition is empty.
grep -o -m1 -E "ABORTED" "$out_dir/optimize.out" || echo "FAIL: the merge did not abort after the range drop"
rm -rf "$out_dir"
$CLICKHOUSE_CLIENT -q "SELECT enabled FROM system.fail_points WHERE name = 'scmt_m_merge_leader_lost'"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM scmt_check_merge WHERE p = 10"
$CLICKHOUSE_CLIENT --send_logs_level=fatal -q "SYSTEM SCMT GC"
check "after a range drop removed the source parts of a merge"

# Negative control for a merge group: the reference of a merged result part is gone.
keeper_host=$($CLICKHOUSE_CLIENT -q "SELECT host FROM system.zookeeper_connection WHERE name = 'default'")
keeper_port=$($CLICKHOUSE_CLIENT -q "SELECT port FROM system.zookeeper_connection WHERE name = 'default'")
# The test configuration enables Keeper authentication at random (`zookeeper_auth.xml`). The probe runs without
# `CLICKHOUSE_KEEPER_IDENTITY`, which `clickhouse-test` exports from the server config and `keeper-client` uses.
keeper_identity=""
env -u CLICKHOUSE_KEEPER_IDENTITY ${CLICKHOUSE_BINARY} keeper-client --host "$keeper_host" --port "$keeper_port" -q "ls '/clickhouse/scmt'" 2>&1 | grep -q "Not authenticated" && keeper_identity="clickhouse:withauth"
keeper_client=(${CLICKHOUSE_BINARY} keeper-client --host "$keeper_host" --port "$keeper_port")
[ -n "$keeper_identity" ] && keeper_client+=(--identity "$keeper_identity")

part=$($CLICKHOUSE_CLIENT -q "SELECT uuid FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_check_merge' AND active AND level > 0 ORDER BY name LIMIT 1")
blobset=$(blobset_of "$part")

# R2: the reference of a merged result part is gone.
"${keeper_client[@]}" -q "rm '/clickhouse/scmt/blobsets/${blobset}/refs/${part}'"
check "a merged part without its reference"
"${keeper_client[@]}" -q "touch '/clickhouse/scmt/blobsets/${blobset}/refs/${part}'"
check "the reference is back"

$CLICKHOUSE_CLIENT --send_logs_level=fatal -q "SYSTEM SCMT GC"
check "after the final GC round"
$CLICKHOUSE_CLIENT -q "SELECT 'rows', count(), sum(k) FROM scmt_check_merge"

$CLICKHOUSE_CLIENT -q "DROP TABLE scmt_check_merge SYNC"
