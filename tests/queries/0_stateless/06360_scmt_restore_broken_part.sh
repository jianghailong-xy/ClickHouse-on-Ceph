#!/usr/bin/env bash
# Tags: no-ordinary-database, no-fasttest, no-parallel
# no-ordinary-database: `SharedCatalogMergeTree` requires a table UUID.
# no-fasttest: needs Keeper.
# no-parallel: arms the server-global failpoints `scmt_restore_load_part_network_error` and
# `restore_part_inject_no_space_error`.
#
# `RESTORE` with `restore_broken_parts_as_detached` is not supported by `SharedCatalogMergeTree`: a broken part fails the
# `RESTORE` with a final error, and nothing is added to the catalog as a detached part. The two ways to get the data out of
# such a backup, which the error suggests, work.

# `BACKUP` to a disk of the type `local_blob_storage` warns that `fsync_backup_files` has no effect on it.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal
CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

disk_name="${CLICKHOUSE_TEST_UNIQUE_NAME}_scmt"
disk_path="${CLICKHOUSE_DISKS_FILES%/}/${CLICKHOUSE_TEST_UNIQUE_NAME}_scmt_blobs/"
disk_definition="disk = disk(name = '${disk_name}', type = 'object_storage', object_storage_type = 'local_blob_storage', metadata_type = 'local', path = '${disk_path}')"
rm -rf "$disk_path"

# One part per insert, and no random Keeper faults.
SETTINGS="--async_insert=0 --max_insert_threads=1 --optimize_on_insert=0 --insert_keeper_fault_injection_probability=0 --scmt_keeper_fault_injection_probability=0"

function q()
{
    $CLICKHOUSE_CLIENT $SETTINGS -q "$1"
}

backup="Disk('backups', '${CLICKHOUSE_TEST_UNIQUE_NAME}')"
backup_path="$(q "SELECT path FROM system.disks WHERE name = 'backups'")${CLICKHOUSE_TEST_UNIQUE_NAME}"
with_detach="SETTINGS restore_broken_parts_as_detached = 1"

cleanup()
{
    $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT scmt_restore_load_part_network_error" >/dev/null 2>&1 || true
    $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT restore_part_inject_no_space_error" >/dev/null 2>&1 || true
    for table in t ok refused partitions plain copy; do
        $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS ${table} SYNC" >/dev/null 2>&1 || true
    done
    rm -rf "$disk_path" "$backup_path"
}
trap cleanup EXIT

columns="(k UInt64, p UInt8)"
definition="ENGINE = SharedCatalogMergeTree PARTITION BY p ORDER BY k SETTINGS ${disk_definition}"

function contents() # table
{
    q "SELECT p, count(), sum(k) FROM $1 GROUP BY p ORDER BY p"
}

function detached() # table
{
    q "SELECT count() FROM system.detached_parts WHERE database = currentDatabase() AND table = '$1'"
}

function restore_error() # table, settings
{
    q "RESTORE TABLE t AS $1 FROM ${backup} ${2:-}" 2>&1
}

q "CREATE TABLE t ${columns} ${definition}"
for p in 0 1 2; do
    q "INSERT INTO t SELECT number + 10 * ${p}, ${p} FROM numbers(${p} + 2)"
done
q "BACKUP TABLE t TO ${backup}" | cut -f2

echo "-- the setting does nothing if no part is broken"
q "RESTORE TABLE t AS ok FROM ${backup} ${with_detach}" | cut -f2
contents ok

echo "-- a transient failure to load a part is not reported as a broken part"
q "SYSTEM ENABLE FAILPOINT scmt_restore_load_part_network_error"
error=$(restore_error refused "$with_detach")
grep -o -m1 "Injected network error" <<< "$error"
grep -c "does not support" <<< "$error"

echo "-- neither is a failure of the destination"
q "SYSTEM ENABLE FAILPOINT restore_part_inject_no_space_error"
q "DROP TABLE IF EXISTS refused SYNC"
error=$(restore_error refused "$with_detach")
q "SYSTEM DISABLE FAILPOINT restore_part_inject_no_space_error"
grep -o -m1 "Injected failure to write a file" <<< "$error"
grep -c "does not support" <<< "$error"

# Break the part of partition 1, keeping the size of the file.
checksums=$(echo "$backup_path"/data/*/t/1_*/checksums.txt)
size=$(stat -c %s "$checksums")
head -c "$size" /dev/zero | tr '\0' 'x' > "$checksums"

echo "-- a broken part without the setting"
q "DROP TABLE IF EXISTS refused SYNC"
error=$(restore_error refused)
grep -c "RESTORED" <<< "$error"
grep -c "does not support" <<< "$error"
q "SELECT count() FROM refused"

echo "-- a broken part with the setting is refused"
error=$(restore_error refused "$with_detach")
grep -o -m1 'does not support `restore_broken_parts_as_detached`' <<< "$error"
grep -o -m1 "NOT_IMPLEMENTED" <<< "$error"
q "SELECT count() FROM refused"
detached refused
q "SYSTEM CHECK SCMT CATALOG refused"

echo "-- instead: the other partitions"
q "RESTORE TABLE t AS partitions PARTITIONS '0', '2' FROM ${backup}" | cut -f2
contents partitions

echo "-- instead: through a MergeTree table, which keeps the broken part as a detached one"
q "CREATE TABLE plain ${columns} ENGINE = MergeTree PARTITION BY p ORDER BY k"
q "RESTORE TABLE t AS plain FROM ${backup} SETTINGS restore_broken_parts_as_detached = 1, allow_different_table_def = 1" | cut -f2
detached plain
q "CREATE TABLE copy ${columns} ${definition}"
q "INSERT INTO copy SELECT * FROM plain"
contents copy
