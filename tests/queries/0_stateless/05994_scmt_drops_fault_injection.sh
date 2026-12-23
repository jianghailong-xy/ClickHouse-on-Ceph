#!/usr/bin/env bash
# Tags: no-ordinary-database, no-fasttest, no-parallel
# no-fasttest: needs Keeper.
# no-parallel: arms server-global failpoints.
#
# P1.14: fault injection on the range drops and part-level drops of `SharedCatalogMergeTree` (design section 5.5;
# protocol sections 3.6, 7.3, 7.7; fault-injection test plan, section 3.2):
#  - `scmt_m_drop_range_{before,after}`, `scmt_m_part_drop_{before,after}`: the commit is resolved by its guard and by the
#    `commit_id` in the log, and applies exactly once (one group, the fence moved by exactly one);
#  - `scmt_m_drop_range_late`: the lost copy of a range drop arrives after the drop was resolved and after a new insert
#    into the partition; it fails on the fence, and no row of the insert is dropped by its stale basis;
#  - a lagging committer (`scmt_drop_after_basis`): a second catalog node (`clickhouse-local`) commits a range drop or
#    drops the part between the basis of the server's drop and its `multi`; the server fails its fence check
#    (`CHECK_NOT_EXISTS` of an absent fence, a versioned `check` of a present one, `table_fence`) or its record removal,
#    retries on a new basis, and never drops a part it was not asked for;
#  - random Keeper faults during drops: every drop applies at most once, and the rows match the catalog.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# Both nodes must address the same objects, so the table uses a custom disk with an absolute path (see 05989).
disk_name="${CLICKHOUSE_TEST_UNIQUE_NAME}_scmt"
disk_path="${CLICKHOUSE_DISKS_FILES%/}/${CLICKHOUSE_TEST_UNIQUE_NAME}_scmt_blobs/"
disk_definition="disk = disk(name = '${disk_name}', type = 'object_storage', object_storage_type = 'local_blob_storage', metadata_type = 'local', path = '${disk_path}')"
node_dir="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_scmt_node2"
out_dir="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_out"
rm -rf "$node_dir" "$disk_path" "$out_dir"
mkdir -p "$node_dir" "$out_dir"

cleanup()
{
    $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE ALL FAILPOINTS" >/dev/null 2>&1 || true
    $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS scmt_drop_fi" >/dev/null 2>&1 || true
    rm -rf "$node_dir" "$disk_path" "$out_dir"
}
trap cleanup EXIT

SETTINGS="--async_insert=0 --insert_deduplicate=1 --max_insert_threads=1 --optimize_on_insert=0 --insert_keeper_fault_injection_probability=0 --scmt_keeper_fault_injection_probability=0"

function q()
{
    $CLICKHOUSE_CLIENT $SETTINGS -q "$1"
}

$CLICKHOUSE_CLIENT -q "
    DROP TABLE IF EXISTS scmt_drop_fi;
    CREATE TABLE scmt_drop_fi (k UInt64, p UInt8) ENGINE = SharedCatalogMergeTree PARTITION BY p ORDER BY k SETTINGS ${disk_definition};
"
uuid=$(q "SELECT uuid FROM system.tables WHERE database = currentDatabase() AND name = 'scmt_drop_fi'")
root="/clickhouse/scmt/tables/${uuid}"

function fence_version()
{
    q "SELECT any(version) FROM system.zookeeper WHERE path = '${root}/fences' AND name = '$1'"
}
function table_fence_version()
{
    q "SELECT version FROM system.zookeeper WHERE path = '${root}' AND name = 'table_fence'"
}
function log_entries()
{
    q "SELECT count() FROM system.zookeeper WHERE path = '${root}/log'"
}
function rows_in()
{
    q "SELECT count() FROM scmt_drop_fi WHERE p = $1"
}
function part_in()
{
    q "SELECT name FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_drop_fi' AND active AND partition = '$1' ORDER BY name LIMIT 1"
}
function assert_consumed()
{
    local enabled
    enabled=$(q "SELECT enabled FROM system.fail_points WHERE name = '$1'")
    [ "$enabled" == "0" ] || echo "FAIL: failpoint $1 was not triggered (enabled=$enabled)"
}

# The second node: the server's definition of the table (which can carry randomized settings), with the disk.
node2_definition=$(q "SHOW CREATE TABLE scmt_drop_fi FORMAT TSVRaw" \
    | sed -e 's/^CREATE TABLE [^ (]*//' -e "s|disk = disk([^)]*)|${disk_definition}|")
keeper_host=$(q "SELECT host FROM system.zookeeper_connection WHERE name = 'default'")
keeper_port=$(q "SELECT port FROM system.zookeeper_connection WHERE name = 'default'")
# The test configuration enables Keeper authentication at random (`zookeeper_auth.xml`), and the catalog is then not
# readable without it: the Keeper clients of the test use the same identity whenever the server does. The probe runs
# without `CLICKHOUSE_KEEPER_IDENTITY`, which `clickhouse-test` exports from the server config and `keeper-client`
# uses: with it, the probe never fails, and the `clickhouse-local` nodes of the test would connect without identity.
keeper_identity=""
env -u CLICKHOUSE_KEEPER_IDENTITY ${CLICKHOUSE_BINARY} keeper-client --host "$keeper_host" --port "$keeper_port" -q "ls '/clickhouse'" 2>&1 | grep -q "Not authenticated" && keeper_identity="clickhouse:withauth"
identity_xml=""
[ -n "$keeper_identity" ] && identity_xml="<identity>${keeper_identity}</identity>"
cat > "$node_dir/config.xml" <<EOF
<clickhouse>
    <zookeeper>
        <node>
            <host>${keeper_host}</host>
            <port>${keeper_port}</port>
        </node>
        ${identity_xml}
    </zookeeper>
    <shared_catalog>
        <node_id>${CLICKHOUSE_TEST_UNIQUE_NAME}-node2</node_id>
    </shared_catalog>
    <custom_local_disks_base_directory>${CLICKHOUSE_DISKS_FILES}</custom_local_disks_base_directory>
</clickhouse>
EOF

function node2()
{
    rm -rf "$node_dir/data"
    ${CLICKHOUSE_BINARY} local --config-file "$node_dir/config.xml" --path "$node_dir/data" -q "
        CREATE DATABASE d ENGINE = Atomic;
        ATTACH TABLE d.scmt_drop_fi UUID '${uuid}' ${node2_definition};
        SET async_insert = 0, insert_keeper_fault_injection_probability = 0, scmt_keeper_fault_injection_probability = 0;
        $1"
}

# Runs a query of the server in the background; `wait_background` prints its result code or the error name.
function start_background()
{
    rm -f "$out_dir/bg.out"
    ( $CLICKHOUSE_CLIENT $SETTINGS -q "$1" > "$out_dir/bg.out" 2>&1; echo "rc=$?" >> "$out_dir/bg.out" ) &
    bg_pid=$!
}
function wait_background()
{
    wait "$bg_pid"
    grep -o -m1 -E "NO_SUCH_DATA_PART|LOGICAL_ERROR|UNKNOWN_STATUS_OF_TRANSACTION" "$out_dir/bg.out" || grep -o "rc=0" "$out_dir/bg.out"
}

echo "-- M-DROP-RANGE: _before (not sent) and _after (applied, response lost)"
q "INSERT INTO scmt_drop_fi SELECT number, 1 FROM numbers(10)"
entries=$(log_entries)
q "SYSTEM ENABLE FAILPOINT scmt_m_drop_range_before"
q "ALTER TABLE scmt_drop_fi DROP PARTITION 1"
assert_consumed scmt_m_drop_range_before
echo "before: rows $(rows_in 1), fence $(fence_version 1), new log entries $(( $(log_entries) - entries ))"

q "INSERT INTO scmt_drop_fi SELECT 100 + number, 2 FROM numbers(10)"
entries=$(log_entries)
q "SYSTEM ENABLE FAILPOINT scmt_m_drop_range_after"
q "ALTER TABLE scmt_drop_fi DROP PARTITION 2"
assert_consumed scmt_m_drop_range_after
echo "after: rows $(rows_in 2), fence $(fence_version 2), new log entries $(( $(log_entries) - entries ))"
# A second drop of the partition after the resolved one: the fence moves from 1 to 2.
q "SYSTEM ENABLE FAILPOINT scmt_m_drop_range_after"
q "ALTER TABLE scmt_drop_fi DROP PARTITION 2"
assert_consumed scmt_m_drop_range_after
echo "after, present fence: fence $(fence_version 2), new log entries $(( $(log_entries) - entries ))"

q "INSERT INTO scmt_drop_fi SELECT 200 + number, 3 FROM numbers(10)"
entries=$(log_entries)
table_fence=$(table_fence_version)
q "SYSTEM ENABLE FAILPOINT scmt_m_drop_range_after"
q "TRUNCATE TABLE scmt_drop_fi"
assert_consumed scmt_m_drop_range_after
echo "TRUNCATE after: rows $(q "SELECT count() FROM scmt_drop_fi"), table_fence +$(( $(table_fence_version) - table_fence )), new log entries $(( $(log_entries) - entries ))"

echo "-- M-PART-DROP: _before and _after"
q "INSERT INTO scmt_drop_fi VALUES (301, 3)"
q "INSERT INTO scmt_drop_fi VALUES (302, 3)"
q "INSERT INTO scmt_drop_fi VALUES (303, 3)"
entries=$(log_entries)
q "SYSTEM ENABLE FAILPOINT scmt_m_part_drop_before"
q "ALTER TABLE scmt_drop_fi DROP PART '$(part_in 3)'"
assert_consumed scmt_m_part_drop_before
q "SYSTEM ENABLE FAILPOINT scmt_m_part_drop_after"
q "ALTER TABLE scmt_drop_fi DROP PART '$(part_in 3)'"
assert_consumed scmt_m_part_drop_after
echo "part drops: rows $(q "SELECT groupArray(k) FROM (SELECT k FROM scmt_drop_fi WHERE p = 3 ORDER BY k)"), new log entries $(( $(log_entries) - entries )), fence $(fence_version 3)"

echo "-- M-DROP-RANGE _late: the lost copy arrives after an insert that follows the drop"
q "INSERT INTO scmt_drop_fi SELECT 400 + number, 4 FROM numbers(10)"
entries=$(log_entries)
q "SYSTEM ENABLE FAILPOINT scmt_m_drop_range_late"
q "SYSTEM ENABLE FAILPOINT scmt_drop_range_before_late_copy"
start_background "ALTER TABLE scmt_drop_fi DROP PARTITION 4"
q "SYSTEM WAIT FAILPOINT scmt_drop_range_before_late_copy PAUSE"
# The drop is resolved: its group is in the log. The statement is paused before it waits for the node to apply the group, so
# the test does. The partition is then empty. A new insert follows the drop.
q "SYSTEM SYNC REPLICA scmt_drop_fi"
echo "resolved drop: rows $(rows_in 4), fence $(fence_version 4)"
q "INSERT INTO scmt_drop_fi SELECT 500 + number, 4 FROM numbers(7)"
q "SYSTEM NOTIFY FAILPOINT scmt_drop_range_before_late_copy"
echo -n "drop: "; wait_background
assert_consumed scmt_m_drop_range_late
echo "late copy failed: rows $(q "SELECT count(), min(k) FROM scmt_drop_fi WHERE p = 4"), fence $(fence_version 4), new log entries $(( $(log_entries) - entries ))"

echo "-- a lagging committer: another node creates the fence after the basis of DROP PART (CHECK_NOT_EXISTS fails)"
q "INSERT INTO scmt_drop_fi VALUES (601, 5)"
q "INSERT INTO scmt_drop_fi VALUES (602, 5)"
entries=$(log_entries)
q "SYSTEM ENABLE FAILPOINT scmt_drop_after_basis"
start_background "ALTER TABLE scmt_drop_fi DROP PART '$(part_in 5)'"
q "SYSTEM WAIT FAILPOINT scmt_drop_after_basis PAUSE"
node2 "ALTER TABLE d.scmt_drop_fi DROP PARTITION 5;"
q "SYSTEM NOTIFY FAILPOINT scmt_drop_after_basis"
echo -n "server DROP PART: "; wait_background
echo "rows $(rows_in 5), fence $(fence_version 5), new log entries $(( $(log_entries) - entries ))"

echo "-- a lagging committer: another node bumps the fence after the basis of DROP PARTITION (versioned set fails)"
q "INSERT INTO scmt_drop_fi SELECT 700 + number, 6 FROM numbers(5)"
q "ALTER TABLE scmt_drop_fi DROP PARTITION 6"
q "INSERT INTO scmt_drop_fi SELECT 710 + number, 6 FROM numbers(5)"
entries=$(log_entries)
q "SYSTEM ENABLE FAILPOINT scmt_drop_after_basis"
start_background "ALTER TABLE scmt_drop_fi DROP PARTITION 6"
q "SYSTEM WAIT FAILPOINT scmt_drop_after_basis PAUSE"
node2 "ALTER TABLE d.scmt_drop_fi DROP PARTITION 6;"
q "SYSTEM NOTIFY FAILPOINT scmt_drop_after_basis"
echo -n "server DROP PARTITION: "; wait_background
echo "rows $(rows_in 6), fence $(fence_version 6), new log entries $(( $(log_entries) - entries ))"

echo "-- a lagging committer: another node bumps the fence after the basis of DROP PART (versioned check fails)"
q "INSERT INTO scmt_drop_fi VALUES (720, 6)"
q "INSERT INTO scmt_drop_fi VALUES (721, 6)"
entries=$(log_entries)
q "SYSTEM ENABLE FAILPOINT scmt_drop_after_basis"
start_background "ALTER TABLE scmt_drop_fi DROP PART '$(part_in 6)'"
q "SYSTEM WAIT FAILPOINT scmt_drop_after_basis PAUSE"
node2 "ALTER TABLE d.scmt_drop_fi DROP PARTITION 6;"
q "SYSTEM NOTIFY FAILPOINT scmt_drop_after_basis"
echo -n "server DROP PART: "; wait_background
echo "rows $(rows_in 6), fence $(fence_version 6), new log entries $(( $(log_entries) - entries ))"

echo "-- a lagging committer: another node truncates the table after the basis of DROP PART (table_fence check fails)"
q "INSERT INTO scmt_drop_fi VALUES (801, 8)"
q "INSERT INTO scmt_drop_fi VALUES (802, 8)"
entries=$(log_entries)
table_fence=$(table_fence_version)
q "SYSTEM ENABLE FAILPOINT scmt_drop_after_basis"
start_background "ALTER TABLE scmt_drop_fi DROP PART '$(part_in 8)'"
q "SYSTEM WAIT FAILPOINT scmt_drop_after_basis PAUSE"
node2 "TRUNCATE TABLE d.scmt_drop_fi;"
q "SYSTEM NOTIFY FAILPOINT scmt_drop_after_basis"
echo -n "server DROP PART: "; wait_background
echo "rows $(q "SELECT count() FROM scmt_drop_fi"), table_fence +$(( $(table_fence_version) - table_fence )), new log entries $(( $(log_entries) - entries ))"

echo "-- a lagging committer: another node drops the same part after the basis (the record removal fails)"
q "INSERT INTO scmt_drop_fi VALUES (901, 9)"
q "INSERT INTO scmt_drop_fi VALUES (902, 9)"
part=$(part_in 9)
entries=$(log_entries)
q "SYSTEM ENABLE FAILPOINT scmt_drop_after_basis"
start_background "ALTER TABLE scmt_drop_fi DROP PART '${part}'"
q "SYSTEM WAIT FAILPOINT scmt_drop_after_basis PAUSE"
node2 "ALTER TABLE d.scmt_drop_fi DROP PART '${part}';"
q "SYSTEM NOTIFY FAILPOINT scmt_drop_after_basis"
echo -n "server DROP PART: "; wait_background
echo "rows $(q "SELECT groupArray(k) FROM scmt_drop_fi WHERE p = 9"), new log entries $(( $(log_entries) - entries ))"

echo "-- random Keeper faults: every drop applies at most once, and a successful one exactly once"
failures=0
inconsistent=0
for round in $(seq 1 30); do
    partition=$(( 20 + round % 4 ))
    q "INSERT INTO scmt_drop_fi SELECT 10000 * ${round} + number, ${partition} FROM numbers(5)"
    q "INSERT INTO scmt_drop_fi VALUES (10000 * ${round} + 99, ${partition})"
    before_fence=$(fence_version $partition)
    before_rows=$(rows_in $partition)
    if (( round % 3 == 0 )); then
        part=$(part_in $partition)
        part_rows=$(q "SELECT rows FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_drop_fi' AND active AND name = '${part}'")
        if ! $CLICKHOUSE_CLIENT $SETTINGS --scmt_keeper_fault_injection_probability=0.2 --insert_keeper_max_retries=50 \
            -q "ALTER TABLE scmt_drop_fi DROP PART '${part}'" > "$out_dir/round.err" 2>&1; then
            failures=$(( failures + 1 ))
        fi
        after_rows=$(rows_in $partition)
        # Applied: exactly the part's rows are gone; not applied: nothing is. Never more.
        if [ "$after_rows" != "$(( before_rows - part_rows ))" ] && [ "$after_rows" != "$before_rows" ]; then
            inconsistent=$(( inconsistent + 1 )); echo "round ${round}: DROP PART left ${after_rows} of ${before_rows} rows (part ${part_rows})"
        fi
        [ "$(fence_version $partition)" == "$before_fence" ] || { inconsistent=$(( inconsistent + 1 )); echo "round ${round}: DROP PART moved the fence"; }
    else
        if $CLICKHOUSE_CLIENT $SETTINGS --scmt_keeper_fault_injection_probability=0.2 --insert_keeper_max_retries=50 \
            -q "ALTER TABLE scmt_drop_fi DROP PARTITION ${partition}" > "$out_dir/round.err" 2>&1; then
            expected_fence=$(( ${before_fence:-0} + 1 ))
            if [ "$(fence_version $partition)" != "$expected_fence" ] || [ "$(rows_in $partition)" != "0" ]; then
                inconsistent=$(( inconsistent + 1 )); echo "round ${round}: fence $(fence_version $partition), expected ${expected_fence}, rows $(rows_in $partition)"
            fi
        else
            failures=$(( failures + 1 ))
            # The outcome may be unknown: the drop applied once (fence + 1, no rows) or not at all (fence and rows unchanged).
            fence=$(fence_version $partition)
            rows=$(rows_in $partition)
            if ! { [ "$fence" == "$(( ${before_fence:-0} + 1 ))" ] && [ "$rows" == "0" ]; } && ! { [ "$fence" == "$before_fence" ] && [ "$rows" == "$before_rows" ]; }; then
                inconsistent=$(( inconsistent + 1 )); echo "round ${round}: failed drop left fence ${fence} (was ${before_fence}), rows ${rows} (was ${before_rows})"
            fi
        fi
    fi
done
echo "inconsistent rounds: ${inconsistent}"
# Failed drops are allowed (their outcome was resolved or reported), but most rounds must succeed.
[ "$failures" -le 10 ] && echo "failures within bounds" || echo "too many failures: ${failures}"

# Section 2, item 3 of the fault-injection test plan: the invariants of protocol section 6 hold on the whole catalog of
# the table after the faults. `SYSTEM CHECK SCMT CATALOG` returns one row per violation (design section 5.13).
for table in scmt_drop_fi; do
    violations=$($CLICKHOUSE_CLIENT -q "SYSTEM CHECK SCMT CATALOG $table")
    echo "catalog_check $table: $(echo -n "$violations" | grep -c .) violations"
    if [ -n "$violations" ]; then echo "$violations"; fi
done

echo "-- every node agrees: the server after DETACH / ATTACH, and a fresh start of the second node"
server_state=$(q "SELECT count(), sum(k) FROM scmt_drop_fi")
q "DETACH TABLE scmt_drop_fi"
q "ATTACH TABLE scmt_drop_fi"
server_after=$(q "SELECT count(), sum(k) FROM scmt_drop_fi")
node2_state=$(node2 "SELECT count(), sum(k) FROM d.scmt_drop_fi;")
[ "$server_state" == "$server_after" ] && echo "same rows after ATTACH" || echo "different rows after ATTACH: ${server_state}, ${server_after}"
[ "$server_after" == "$node2_state" ] && echo "same rows on both nodes" || echo "different rows: server ${server_after}, node2 ${node2_state}"
