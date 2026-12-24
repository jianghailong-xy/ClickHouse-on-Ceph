#!/usr/bin/env bash
# Tags: no-ordinary-database, no-fasttest, no-parallel
# no-ordinary-database: `SharedCatalogMergeTree` requires a table UUID.
# no-fasttest: needs Keeper.
# no-parallel: arms the server-global failpoints of the catalog writes.
#
# P5.4: the final commits of `ATTACH` / `REPLACE PARTITION FROM` (`M-OP-COMMIT-ATTACH`, `M-OP-COMMIT-REPLACE`, and `M-ATTACH-COPY` for
# tables on different Keeper clusters) apply once, also with an unknown outcome or a late copy (protocol sections 3.6, 3.7, 9.4;
# fault-injection test plan, section 3.2), and what they do after a conflict and after a failure before the commit.
# A server has the catalogs of one Keeper cluster: `scmt_attach_from_another_cluster` takes the route of two clusters with one.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

disk_name="${CLICKHOUSE_TEST_UNIQUE_NAME}_from"
disk_path="${CLICKHOUSE_DISKS_FILES%/}/${CLICKHOUSE_TEST_UNIQUE_NAME}_from_blobs/"
disk_definition="disk = disk(name = '${disk_name}', type = 'object_storage', object_storage_type = 'local_blob_storage', metadata_type = 'local', path = '${disk_path}')"
rm -rf "$disk_path"

commit_failpoints=$(echo scmt_m_op_commit_{attach,replace}_{before,after,late} scmt_m_attach_copy_{before,after,late})
write_failpoints="scmt_restore_attach_after_manifest_write scmt_attach_copy_after_blob_write scmt_attach_copy_after_manifest_write"

cleanup()
{
    for failpoint in $commit_failpoints $write_failpoints scmt_op_before_final_commit scmt_attach_from_another_cluster; do
        $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT ${failpoint}" >/dev/null 2>&1 || true
    done
    wait
    $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS src SYNC; DROP TABLE IF EXISTS dst SYNC" >/dev/null 2>&1 || true
    rm -rf "$disk_path"
}
trap cleanup EXIT

SETTINGS="--async_insert=0 --max_insert_threads=1 --optimize_on_insert=0 --insert_keeper_fault_injection_probability=0 --scmt_keeper_fault_injection_probability=0 --alter_sync=1 --mutations_sync=1 --alter_partition_verbose_result=0"

function q()
{
    $CLICKHOUSE_CLIENT $SETTINGS -q "$1"
}

# A statement that failed before the failpoint never pauses at it.
function wait_pause()
{
    timeout 60 $CLICKHOUSE_CLIENT -q "SYSTEM WAIT FAILPOINT $1 PAUSE" && return
    echo "$1 is not reached"
    exit 1
}

function triggered()
{
    q "SELECT enabled = 0 FROM system.fail_points WHERE name = '$1'"
}

function contents()
{
    q "SELECT count(), sum(k) FROM dst" | tr '\t' ' '
}

function log_entries()
{
    q "SELECT count() FROM system.zookeeper WHERE path = '${root}/log'"
}

# Runs the statement `$2` with the failpoint `$1`. A commit adds a header and two parts to the log.
function with_failpoint()
{
    local before
    before=$(log_entries)
    q "SYSTEM ENABLE FAILPOINT $1"
    q "$2" 2>&1 | grep -o -m1 -E "Injected failure after [a-z -]*"
    echo "$1: triggered $(triggered "$1"), log entries +$(($(log_entries) - before)), rows $(contents)"
}

q "CREATE TABLE src (k UInt64, p UInt8) ENGINE = SharedCatalogMergeTree PARTITION BY p ORDER BY k
   SETTINGS ${disk_definition}, merges_executor = 'local', max_bytes_to_merge_at_max_space_in_pool = 1"
q "CREATE TABLE dst AS src"
q "INSERT INTO src SELECT number, 0 FROM numbers(10);
   INSERT INTO src SELECT 10 + number, 0 FROM numbers(10)"
root="/clickhouse/scmt/tables/$(q "SELECT uuid FROM system.tables WHERE database = currentDatabase() AND name = 'dst'")"

echo "-- M-OP-COMMIT-ATTACH"
for outcome in before after late; do
    with_failpoint "scmt_m_op_commit_attach_${outcome}" "ALTER TABLE dst ATTACH PARTITION 0 FROM src"
done
echo "-- M-OP-COMMIT-REPLACE"
for outcome in before after late; do
    with_failpoint "scmt_m_op_commit_replace_${outcome}" "ALTER TABLE dst REPLACE PARTITION 0 FROM src"
done
echo "-- M-ATTACH-COPY"
q "SYSTEM ENABLE FAILPOINT scmt_attach_from_another_cluster"
for outcome in before after late; do
    with_failpoint "scmt_m_attach_copy_${outcome}" "ALTER TABLE dst ATTACH PARTITION 0 FROM src"
done
for outcome in before after late; do
    with_failpoint "scmt_m_attach_copy_${outcome}" "ALTER TABLE dst REPLACE PARTITION 0 FROM src"
done
q "SYSTEM DISABLE FAILPOINT scmt_attach_from_another_cluster"
q "SYSTEM CHECK SCMT CATALOG dst"
q "SYSTEM CHECK SCMT CATALOG src"

echo "-- a failure while the parts are written"
with_failpoint scmt_restore_attach_after_manifest_write "ALTER TABLE dst ATTACH PARTITION 0 FROM src"
q "SYSTEM ENABLE FAILPOINT scmt_attach_from_another_cluster"
with_failpoint scmt_attach_copy_after_blob_write "ALTER TABLE dst REPLACE PARTITION 0 FROM src"
with_failpoint scmt_attach_copy_after_manifest_write "ALTER TABLE dst REPLACE PARTITION 0 FROM src"
q "SYSTEM DISABLE FAILPOINT scmt_attach_from_another_cluster"

# Runs the statement `$1`, and the statement `$2` before its final commit.
function with_conflict()
{
    q "SYSTEM ENABLE FAILPOINT scmt_op_before_final_commit"
    q "$1" 2>&1 | grep -o -m1 "ABORTED" &
    wait_pause scmt_op_before_final_commit
    q "$2"
    q "SYSTEM DISABLE FAILPOINT scmt_op_before_final_commit"
    wait
    echo "rows $(contents)"
}

for another_cluster in 0 1; do
    [ "$another_cluster" == 1 ] && q "SYSTEM ENABLE FAILPOINT scmt_attach_from_another_cluster"
    echo "-- a range drop before the final commit: the commit is sent again on a new basis (another cluster: ${another_cluster})"
    with_conflict "ALTER TABLE dst ATTACH PARTITION 0 FROM src" "ALTER TABLE dst DROP PARTITION 0"
    with_conflict "ALTER TABLE dst REPLACE PARTITION 0 FROM src" "TRUNCATE TABLE dst"
    with_conflict "ALTER TABLE dst REPLACE PARTITION 0 FROM src" "ALTER TABLE dst DROP PARTITION 0"
    echo "-- a new layout before the final commit: the statement fails"
    with_conflict "ALTER TABLE dst ATTACH PARTITION 0 FROM src" "ALTER TABLE dst ADD COLUMN c UInt8"
    q "ALTER TABLE dst DROP COLUMN c"
    echo "-- a new layout of the source does not matter: its parts were taken before"
    with_conflict "ALTER TABLE dst REPLACE PARTITION 0 FROM src" "ALTER TABLE src ADD COLUMN c UInt8"
    q "ALTER TABLE src DROP COLUMN c"
done
q "SYSTEM DISABLE FAILPOINT scmt_attach_from_another_cluster"
q "SYSTEM CHECK SCMT CATALOG dst"
