#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: needs Keeper.
#
# `MOVE PARTITION ... TO TABLE` writes the commit record of the moved parts (protocol section 8.11) to the disk of the target table,
# where their blobset is. There GC looks for the record after a restore of Keeper, and removes it with the blobset.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./06367_scmt_local_catalog.lib
. "$CUR_DIR"/06367_scmt_local_catalog.lib

other_disk_path="${disk_path%/}_other/"
other_disk_definition="disk = disk(name = '${CLICKHOUSE_TEST_UNIQUE_NAME}_other', type = 'object_storage', object_storage_type = 'local_blob_storage', metadata_type = 'local', path = '${other_disk_path}')"
rm -rf "$other_disk_path"
trap 'drop_catalog; rm -rf "$other_disk_path"' EXIT

# The commit records on the disk `$1`.
function list_records()
{
    find "$1" -type f -path "*/commits/*" -printf '%f\n' | sort
}

# `$1`: the name of the check, `$2`: the target. Prints on which disks the new blobset has a record.
function check_move()
{
    local before new
    node "INSERT INTO d.t SELECT number, 0 FROM numbers(10)"
    before=$(list_blobsets)
    node "ALTER TABLE d.t MOVE PARTITION 0 TO TABLE $2"
    new=$(comm -13 <(echo "$before") <(list_blobsets))
    echo "$1: rows $(node "SELECT count() FROM $2"), record on the disk of the source $(list_records "$disk_path" | grep -c "$new"), on the other disk $(list_records "$other_disk_path" | grep -c "$new")"
}

gc_config "<orphan_grace_ms>0</orphan_grace_ms>"
columns="(k UInt64, p UInt8) ENGINE = SharedCatalogMergeTree PARTITION BY p ORDER BY k"
node "CREATE DATABASE d ENGINE = Atomic;
    CREATE TABLE d.t ${columns} SETTINGS ${disk_definition};
    CREATE TABLE d.same_disk ${columns} SETTINGS ${disk_definition};
    CREATE TABLE d.other_disk ${columns} SETTINGS ${other_disk_definition}"

check_move "one disk" "d.same_disk"
check_move "another disk" "d.other_disk"

echo "-- GC deletes the records with the blobsets"
node "TRUNCATE TABLE d.t; TRUNCATE TABLE d.same_disk; TRUNCATE TABLE d.other_disk"
load_all="SELECT * FROM d.t FORMAT Null; SELECT * FROM d.same_disk FORMAT Null; SELECT * FROM d.other_disk FORMAT Null;"
for _ in 1 2; do node "$load_all SYSTEM SCMT GC; SELECT latched, errors FROM system.scmt_gc"; done
echo "blobsets $(list_blobsets | grep -c .), records $(list_records "$disk_path" | grep -c .) and $(list_records "$other_disk_path" | grep -c .)"
