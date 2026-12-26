#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: needs Keeper.
#
# A writer records the keys of new objects in the journal of the blobset in blocks, not one by one (design section 5.6), so the
# number of writes to the journal does not grow by one per file. Every object is in the journal, also when the writer fails or is
# killed between the two writes, and GC and the orphan scan are not disturbed by keys that were recorded and never used.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./06367_scmt_local_catalog.lib
. "$CUR_DIR"/06367_scmt_local_catalog.lib
trap drop_catalog EXIT

# The writes to the journal of the blobset `$1`: on this disk each one is a file. A file `.tmp_*` is a write that is not finished.
function journal_writes()
{
    find "$disk_path" -type f -path "*/journals/$1/*" -not -name ".tmp_*" | wc -l
}

function unfinished_journal_writes()
{
    find "$disk_path" -type f -path "*/journals/$1/.tmp_*" | wc -l
}

# The blobs and manifests of the blobset `$1`.
function written_objects()
{
    find "$disk_path" -type f -path "*$1*" -not -path "*/journals/*" | wc -l
}

# How many of them the journal of the blobset `$1` does not name.
function unrecorded_objects()
{
    local journal="${node_dir}/journal" key count=0
    find "$disk_path" -type f -path "*/journals/$1/*" -exec cat {} + > "$journal"
    while read -r key; do
        grep -qaF "$key" "$journal" || count=$((count + 1))
    done < <(find "$disk_path" -type f -path "*$1*" -not -path "*/journals/*" | grep -oE "(manifests/)?[0-9a-f-]{36}/[0-9a-f-]{36}$")
    echo "$count"
}

# `$1`: the name of the check, `$2`: the blobset, `$3`: at least so many objects, `$4`: at most so many writes to the journal.
function check()
{
    local writes objects
    [ -n "$2" ] || { echo "$1: no new blobset"; exit 1; }
    writes=$(journal_writes "$2")
    objects=$(written_objects "$2")
    if [ "$objects" -ge "$3" ] && [ "$writes" -ge 1 ] && [ "$writes" -le "$4" ]; then
        echo "$1: few writes to the journal, not recorded: $(unrecorded_objects "$2")"
    else
        echo "$1: ${writes} writes to the journal for ${objects} objects"
    fi
}

gc_config "<orphan_grace_ms>0</orphan_grace_ms>"
columns=$(for i in $(seq 1 100); do echo -n ", c$i UInt64 DEFAULT k + $i"; done)
node "CREATE DATABASE d ENGINE = Atomic;
    CREATE TABLE d.t (k UInt64, p UInt8) ENGINE = SharedCatalogMergeTree PARTITION BY p ORDER BY k SETTINGS ${disk_definition};
    CREATE TABLE d.wide (k UInt64${columns}) ENGINE = SharedCatalogMergeTree ORDER BY k
        SETTINGS ${disk_definition}, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_level_for_wide_part = 0"

echo "-- the number of writes to the journal"
insert_part "INSERT INTO d.t VALUES (1, 0)"
check "a small part" "$new_blobset" 4 1
insert_part "INSERT INTO d.t SELECT number, number FROM numbers(50)"
check "50 parts of one insert" "$new_blobset" 200 7
insert_part "INSERT INTO d.wide (k) SELECT number FROM numbers(10)"
check "a wide part with 101 columns" "$new_blobset" 200 6

# A merge, and a mutation that writes a file with statistics for every column, on the server: `clickhouse-local` does not schedule
# them. The table has a disk of its own, because its objects do not belong to the catalog that this test scans.
server_disk="disk = disk(name = '${CLICKHOUSE_TEST_UNIQUE_NAME}_server', type = 'object_storage', object_storage_type = 'local_blob_storage',
    metadata_type = 'local', path = '${CLICKHOUSE_DISKS_FILES%/}/${CLICKHOUSE_TEST_UNIQUE_NAME}_server/')"
$CLICKHOUSE_CLIENT --async_insert=0 --max_insert_threads=1 -q "
    CREATE TABLE wide (k UInt64${columns}) ENGINE = SharedCatalogMergeTree ORDER BY k
        SETTINGS ${server_disk}, merges_executor = 'local',
            min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_level_for_wide_part = 0;
    INSERT INTO wide (k) SELECT number FROM numbers(10);
    INSERT INTO wide (k) SELECT number FROM numbers(10, 10);
    OPTIMIZE TABLE wide FINAL;
    ALTER TABLE wide UPDATE c1 = 0, c2 = 0 WHERE 1 SETTINGS mutations_sync = 1;
    SELECT count(), sum(c1), sum(c3) FROM wide;
    SYSTEM FLUSH LOGS part_log;
    SELECT event_type, max(ProfileEvents['SharedCatalogJournalWrites']) BETWEEN 1 AND 6
    FROM system.part_log WHERE database = currentDatabase() AND table = 'wide' AND event_type IN ('MergeParts', 'MutatePart') AND error = 0
    GROUP BY event_type ORDER BY event_type;
    DROP TABLE wide SYNC"

echo "-- an insert fails, or its process is killed, after the write to the journal and before the write of the object"
before=$(list_blobsets)
node "SYSTEM ENABLE FAILPOINT scmt_insert_before_blob_write; INSERT INTO d.t VALUES (2, 100)" 2>&1 | grep -o -m1 "Injected failure before blob write"
echo "objects in the storage: $(comm -13 <(echo "$before") <(list_blobsets) | while read -r blobset; do written_objects "$blobset"; done | paste -sd,)"

# Its own Keeper session and no candidate for the GC leadership, because these outlive the killed process. The session is short,
# because GC waits for its end.
sed -e "s|<sessions_path>.*</sessions_path>|<sessions_path>${sessions_root}/killed</sessions_path>|" \
    -e "s|</zookeeper>|<session_timeout_ms>10000</session_timeout_ms></zookeeper>|" \
    -e "s|<gc_leader_eligible>true|<gc_leader_eligible>false|" "$node_dir/config.xml" > "$node_dir/killed.xml"
before=$(list_blobsets)
${CLICKHOUSE_BINARY} local --config-file "$node_dir/killed.xml" --path "$node_dir/data" --log-level=fatal --async_insert=0 --max_insert_threads=1 \
    --insert_keeper_fault_injection_probability=0 --scmt_keeper_fault_injection_probability=0 \
    -q "SYSTEM ENABLE FAILPOINT scmt_insert_pause_before_blob_write; INSERT INTO d.t VALUES (3, 101)" > /dev/null 2>&1 &
writer=$!
for _ in $(seq 1 600); do
    killed=$(comm -13 <(echo "$before") <(list_blobsets))
    # The writer is in the failpoint, or between the end of the write to the journal and the failpoint.
    [ -n "$killed" ] && [ "$(journal_writes "$killed")" -gt 0 ] && [ "$(unfinished_journal_writes "$killed")" -eq 0 ] && break
    kill -0 "$writer" 2>/dev/null || break
    sleep 0.1
done
kill -9 "$writer" 2>/dev/null
wait "$writer" 2>/dev/null
[ -n "$killed" ] || { echo "the killed insert has no blobset"; exit 1; }
echo "killed: $(journal_writes "$killed") write to the journal, objects in the storage: $(written_objects "$killed")"

echo "-- GC deletes the attempts and the dropped parts, whose journals name objects that do not exist"
node "ALTER TABLE d.t DROP PARTITION 0; TRUNCATE TABLE d.wide"
load_table="SELECT * FROM d.t FORMAT Null; SELECT * FROM d.wide FORMAT Null;"
for _ in $(seq 1 60); do
    node "$load_table SYSTEM SCMT GC"
    [ "$(list_blobsets | wc -l)" -eq 1 ] && break
    sleep 0.5
done
echo "blobsets: $(list_blobsets | wc -l), objects of the killed insert: $(objects_of "$killed")"
blobset=$(list_blobsets)
echo "objects of other blobsets: $(find "$disk_path" -type f -not -path "*${blobset}*" -not -path "*/meta/gc_state/*" -not -path "*/meta/tombstones/*" \
    -not -path "*/meta/snapshots/*" -not -path "*/meta/orphans/*" -not -path "*/meta/probes/*" | wc -l)"

echo "-- the orphan scan finds nothing to delete and nothing that it cannot attribute"
for _ in 1 2; do
    node "$load_table SYSTEM SCMT GC; SELECT latched, orphan_scans_finished AS scans, orphan_candidates AS candidates, orphan_objects_deleted AS deleted,
        orphan_objects_unattributed AS unattributed, errors FROM system.scmt_gc FORMAT TSKV"
done
node "SELECT count(), sum(k) FROM d.t"
