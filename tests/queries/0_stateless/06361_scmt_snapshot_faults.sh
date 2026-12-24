#!/usr/bin/env bash
# Tags: no-ordinary-database, no-fasttest, no-parallel
# no-ordinary-database: `SharedCatalogMergeTree` requires a table UUID.
# no-fasttest: needs Keeper.
# no-parallel: a GC round acts on the catalogs of all tables of the server, and the test arms server-global failpoints.
#
# P1.17: unknown outcomes and late copies (adversary K12) of `M-SNAPSHOT-PUBLISH`, `M-TRUNCATE` and `M-LOG-DELETE`, and a GC
# leader that stops between the snapshot objects and the pointer (protocol sections 10.1, 10.2; fault-injection test plan,
# sections 3.1 to 3.3). After each fault a table that is attached again has every row, and the next rounds complete the snapshot, the
# truncation and the deletion of the entries and of the objects of the attempts.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

disk_name="${CLICKHOUSE_TEST_UNIQUE_NAME}_faults"
disk_path="${CLICKHOUSE_DISKS_FILES%/}/${CLICKHOUSE_TEST_UNIQUE_NAME}_faults_blobs/"
disk_definition="disk = disk(name = '${disk_name}', type = 'object_storage', object_storage_type = 'local_blob_storage', metadata_type = 'local', path = '${disk_path}')"
rm -rf "$disk_path"

failpoints="scmt_snapshot_between_write_and_publish"
for write in scmt_m_snapshot_publish scmt_m_truncate scmt_m_log_delete; do
    for point in before after late; do failpoints+=" ${write}_${point}"; done
done

cleanup()
{
    for failpoint in scmt_gc_snapshot_every_commit $failpoints; do
        $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT ${failpoint}" >/dev/null 2>&1 || true
    done
    $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS scmt_faults SYNC" >/dev/null 2>&1 || true
    # GC purges the catalog, which needs the snapshots, before the directory of the disk is removed.
    [ -n "${uuid:-}" ] && for _ in $(seq 1 100); do
        [ "$($CLICKHOUSE_CLIENT -q "SELECT count() FROM system.zookeeper WHERE path = '/clickhouse/scmt/tables' AND name = '${uuid}'")" == 0 ] && break
        $CLICKHOUSE_CLIENT --send_logs_level=fatal -q "SYSTEM SCMT GC" >/dev/null 2>&1
        sleep 0.1
    done
    rm -rf "$disk_path"
}
trap cleanup EXIT

SETTINGS="--async_insert=0 --max_insert_threads=1 --optimize_on_insert=0 --insert_keeper_fault_injection_probability=0 --scmt_keeper_fault_injection_probability=0"

function q()
{
    $CLICKHOUSE_CLIENT $SETTINGS -q "$1"
}

function gc()
{
    $CLICKHOUSE_CLIENT --send_logs_level=fatal -q "SYSTEM SCMT GC" > /dev/null 2>&1
}

# Rounds until the query `$1` returns `$2`.
function gc_until()
{
    local result=""
    for _ in $(seq 1 300); do
        gc
        result=$(q "$1")
        [ "$result" == "$2" ] && return
        sleep 0.1
    done
    echo "Timeout: \`$1\` returned \`$result\`, expected \`$2\`"
}

q "DROP TABLE IF EXISTS scmt_faults SYNC;
   CREATE TABLE scmt_faults (k UInt64, p UInt8) ENGINE = SharedCatalogMergeTree PARTITION BY p ORDER BY k
   SETTINGS ${disk_definition}, max_bytes_to_merge_at_max_space_in_pool = 1" || exit 1
uuid=$(q "SELECT uuid FROM system.tables WHERE database = currentDatabase() AND name = 'scmt_faults'")
root="/clickhouse/scmt/tables/${uuid}"
completed="SELECT snapshot_position = applied_position, truncated_below = applied_position, lag,
    (SELECT count() FROM system.zookeeper WHERE path = '${root}/log')
    FROM system.scmt_catalog WHERE database = currentDatabase() AND table = 'scmt_faults'"

q "SYSTEM ENABLE FAILPOINT scmt_gc_snapshot_every_commit"
rows=0
for failpoint in $failpoints; do
    # One partition never changes, the other one does.
    [ "$rows" == 0 ] && q "INSERT INTO scmt_faults SELECT number, 0 FROM numbers(10)"
    q "INSERT INTO scmt_faults SELECT ${rows} + number, 1 FROM numbers(10)"
    rows=$((rows + 10))
    q "SYSTEM ENABLE FAILPOINT ${failpoint}"
    gc_until "SELECT enabled = 0 FROM system.fail_points WHERE name = '${failpoint}'" 1
    # What a node that starts now sees.
    q "DETACH TABLE scmt_faults SYNC"
    q "ATTACH TABLE scmt_faults"
    result=$(q "SELECT p, count(), sum(k) FROM scmt_faults GROUP BY p ORDER BY p")
    [ "$result" == "0	10	45
1	${rows}	$((rows * (rows - 1) / 2))" ] && state="all rows" || state="wrong rows: $result"
    gc_until "$completed" "1	1	0	1"
    # The snapshot at the tip, and the two before it: a root and the object of partition 1 each, and one object of partition 0.
    echo "${failpoint}: ${state}, objects <= 7: $(($(find "$disk_path" -type f -path "*snapshots/${uuid}*" | wc -l) <= 7))"
done
q "SELECT count() FROM system.scmt_catalog WHERE database = currentDatabase() AND table = 'scmt_faults' AND (skipped_groups != 0 OR fatal_error_code != 0)"
