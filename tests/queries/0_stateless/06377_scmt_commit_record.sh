#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: needs Keeper.
#
# A statement that adds data to a `SharedCatalogMergeTree` table writes a commit record, `commits/<blobset>`, before it is acknowledged
# (protocol section 8.11): after a restore of Keeper to a point before the commit, GC finds the record and does not delete the data.
# `test_shared_catalog_keeper_restore` restores Keeper; this test checks who writes the records, and that they do not stay for ever.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./06367_scmt_local_catalog.lib
. "$CUR_DIR"/06367_scmt_local_catalog.lib
trap drop_catalog EXIT

function list_records()
{
    find "$disk_path" -type f -path "*/commits/*" -printf '%f\n' | sort
}

# `$1`: the name of the check, `$2`: the statements. Prints how many blobsets they left, and how many of those have a record.
function check()
{
    local before new
    before=$(list_blobsets)
    node "$2"
    new=$(comm -13 <(echo "$before") <(list_blobsets) | grep .)
    echo "$1: blobsets $(echo "$new" | grep -c .), with a record $(comm -12 <(echo "$new") <(list_records) | grep -c .)"
}

gc_config "<orphan_grace_ms>0</orphan_grace_ms>"
node "CREATE DATABASE d ENGINE = Atomic;
    CREATE TABLE d.t (k UInt64, p UInt8, v UInt64) ENGINE = SharedCatalogMergeTree PARTITION BY p ORDER BY k SETTINGS ${disk_definition}, enable_block_number_column = 1, enable_block_offset_column = 1;
    CREATE TABLE d.copy AS d.t"

check "INSERT" "INSERT INTO d.t SELECT number, 0, 0 FROM numbers(10)"
check "INSERT into two partitions" "INSERT INTO d.t SELECT number, 1 + number % 2, 0 FROM numbers(10)"
check "lightweight UPDATE" "SET allow_experimental_lightweight_update = 1; UPDATE d.t SET v = 1 WHERE p = 1"
check "ATTACH PARTITION FROM" "ALTER TABLE d.copy ATTACH PARTITION 0 FROM d.t"
check "REPLACE PARTITION FROM" "ALTER TABLE d.copy REPLACE PARTITION 0 FROM d.t"
check "RESTORE" "BACKUP TABLE d.copy TO Memory('backup') FORMAT Null; RESTORE TABLE d.copy AS d.restored FROM Memory('backup') FORMAT Null"

echo "-- the record is not written: the insert is not acknowledged, and its repetition writes the record"
before=$(list_blobsets)
insert="INSERT INTO d.t VALUES (1, 3, 0), (2, 3, 0)"
node "SYSTEM ENABLE FAILPOINT scmt_commit_record_write_error; ${insert}" 2>&1 | grep -o -m1 "UNKNOWN_STATUS_OF_INSERT"
lost=$(comm -13 <(echo "$before") <(list_blobsets) | grep .)
echo "rows $(node "SELECT count() FROM d.t WHERE p = 3"), record $(list_records | grep -c "$lost")"
node "$insert"
echo "rows $(node "SELECT count() FROM d.t WHERE p = 3"), record $(list_records | grep -c "$lost")"

echo "-- the same with two partitions, one of which is dropped: the repetition is a duplicate in one, and a new part in the other"
before=$(list_blobsets)
insert="INSERT INTO d.t VALUES (1, 4, 0), (2, 4, 0), (1, 5, 0)"
node "SYSTEM ENABLE FAILPOINT scmt_commit_record_write_error; ${insert}" 2>&1 | grep -o -m1 "UNKNOWN_STATUS_OF_INSERT"
lost=$(comm -13 <(echo "$before") <(list_blobsets) | grep .)
node "ALTER TABLE d.t DROP PARTITION 5"
echo "rows $(node "SELECT p, count() FROM d.t WHERE p >= 4 GROUP BY p ORDER BY p FORMAT TSV" | xargs), record $(list_records | grep -c "$lost")"
node "$insert"
echo "rows $(node "SELECT p, count() FROM d.t WHERE p >= 4 GROUP BY p ORDER BY p FORMAT TSV" | xargs), record $(list_records | grep -c "$lost")"
new=$(comm -13 <(echo "$before") <(list_blobsets) | grep -v "$lost")
echo "of the new part: $(list_records | grep -c "$new")"

echo "-- GC deletes the records with the blobsets"
node "TRUNCATE TABLE d.t; TRUNCATE TABLE d.copy; TRUNCATE TABLE d.restored"
load_all="SELECT * FROM d.t FORMAT Null; SELECT * FROM d.copy FORMAT Null; SELECT * FROM d.restored FORMAT Null;"
for _ in 1 2; do node "$load_all SYSTEM SCMT GC; SELECT latched, errors FROM system.scmt_gc"; done
echo "blobsets $(list_blobsets | grep -c .), records $(list_records | grep -c .)"
