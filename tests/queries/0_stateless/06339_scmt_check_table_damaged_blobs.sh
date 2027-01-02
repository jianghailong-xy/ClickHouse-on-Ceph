#!/usr/bin/env bash
# Tags: no-ordinary-database, no-fasttest, no-parallel
# no-ordinary-database: `SharedCatalogMergeTree` requires a table UUID.
# no-fasttest: needs Keeper.
# no-parallel: arms server-global failpoints that make the next read of the object storage or the next check fail.
#
# P5.8: `CHECK TABLE` of `SharedCatalogMergeTree` reports a damaged or missing object as a failed part, an error of the access to
# Keeper or the object storage as an exception, and changes nothing: neither the parts, nor the catalog, nor the objects.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

disk_name="${CLICKHOUSE_TEST_UNIQUE_NAME}_check"
disk_path="${CLICKHOUSE_DISKS_FILES%/}/${CLICKHOUSE_TEST_UNIQUE_NAME}_check_blobs/"
# With a filesystem cache, which has the healthy data when an object is damaged: the check must not read it.
disk_definition="disk = disk(name = '${disk_name}_cache', type = 'cache', max_size = '100Mi', path = '${disk_name}_cache/', cache_on_write_operations = 1,
    disk = disk(name = '${disk_name}', type = 'object_storage', object_storage_type = 'local_blob_storage', metadata_type = 'local', path = '${disk_path}'))"
saved="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_saved"
failpoints="check_data_part_retryable_error scmt_object_storage_read_error check_table_inject_retryable_zk_error check_table_inject_shutdown_abort check_table_inject_no_keeper"
rm -rf "$disk_path" "$saved"

function cleanup()
{
    for failpoint in $failpoints; do
        $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT ${failpoint}" >/dev/null 2>&1 || true
    done
    $CLICKHOUSE_CLIENT --send_logs_level=fatal -q "DROP TABLE IF EXISTS scmt_check_damaged SYNC" >/dev/null 2>&1 || true
    rm -rf "$disk_path" "$saved"
}
trap cleanup EXIT

# The failed parts are logged as warnings.
SETTINGS="--send_logs_level=fatal --async_insert=0 --max_insert_threads=1 --insert_keeper_fault_injection_probability=0 --scmt_keeper_fault_injection_probability=0"

function q()
{
    $CLICKHOUSE_CLIENT $SETTINGS -q "$1"
}

# One wide part per partition; no merge is selected in the background. `replace_long_file_name_to_hash` is pinned, because the
# test looks up the objects by the names of the files.
q "
    CREATE TABLE scmt_check_damaged (p UInt8, k UInt64, s String, PROJECTION proj (SELECT k, s ORDER BY s))
    ENGINE = SharedCatalogMergeTree PARTITION BY p ORDER BY k
    SETTINGS ${disk_definition}, min_rows_for_wide_part = 0, min_bytes_for_wide_part = 0, max_bytes_to_merge_at_max_space_in_pool = 1,
        replace_long_file_name_to_hash = 0, serialization_info_version = 'with_types'
"
q "INSERT INTO scmt_check_damaged SELECT 1, number, toString(cityHash64(number)) FROM numbers(1000)"
manifest=$(find "${disk_path}scmt/meta/manifests" -type f)
q "INSERT INTO scmt_check_damaged SELECT 2, number, toString(cityHash64(number)) FROM numbers(1000)"

all_files=$(find "$disk_path" -type f | sort)

# The object of a file of the part in partition 1: `<file>` or `<projection>/<file>`, from the index of its manifest.
function object_of()
{
    local key
    key=$(python3 - "$manifest" "$1" <<'PYTHON'
import struct
import sys

document = open(sys.argv[1], "rb").read()
wanted_projection, _, wanted_name = sys.argv[2].rpartition("/")
index_offset, count, _, _, _, magic = struct.unpack("<QIQQI4s", document[-36:])
assert magic == b"SCPF", magic
pos = index_offset


def string(at):
    length = struct.unpack_from("<Q", document, at)[0]
    return document[at + 8 : at + 8 + length].decode(), at + 8 + length


for _ in range(count):
    projection, pos = string(pos + 1)
    name, pos = string(pos)
    offset, _ = struct.unpack_from("<QQ", document, pos)
    pos += 16
    if (projection, name) == (wanted_projection, wanted_name):
        print(string(offset)[0])
        break
else:
    sys.exit(f"no file {sys.argv[2]} in the manifest")
PYTHON
    ) || return
    echo "$all_files" | grep -F -- "$key"
}

# What the check must not change: the parts, the catalog, the objects (not those of the access check of the disk, which the disk
# removes in the background: the objects of the table are in `scmt/` and in directories named by a UUID; nor what a round of GC
# writes for itself: its generation, its tombstones and the list of its orphan scan).
function state()
{
    q "SELECT name, uuid, active FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_check_damaged' ORDER BY ALL"
    q "SELECT count() FROM system.detached_parts WHERE database = currentDatabase() AND table = 'scmt_check_damaged'"
    q "SELECT scmtCatalogPosition(currentDatabase(), 'scmt_check_damaged')"
    find "${disk_path}scmt" "$disk_path"/*-*-*-*-* -type f -not -path '*/scmt/meta/gc_state/*' -not -path '*/scmt/meta/tombstones/*' \
        -not -path '*/scmt/meta/orphans/*' -print0 | sort -z | xargs -0 md5sum
}

# The result of the check by partition, and whether the message of the failed part has the given text.
function check()
{
    local before after
    before=$(state)
    q "CHECK TABLE scmt_check_damaged SETTINGS check_query_single_value_result = 0" \
        | awk -F'\t' -v text="$1" '{split($1, name, "_"); print "  partition " name[1] ": " ($2 ? "passed" : "failed" (index($3, text) ? "" : ", message: " $3))}' | sort
    after=$(state)
    [ "$before" == "$after" ] || { echo "  the check changed something:"; diff <(echo "$before") <(echo "$after"); }
}

# Damages an object with a command, checks the table, restores the object, and checks the table again.
function damage()
{
    local title=$1 object=$2 text=$3
    shift 3
    echo "-- ${title}"
    [ -f "$object" ] || { echo "no object to damage: '${object}'"; return; }
    cp -p "$object" "$saved"
    "$@" "$object"
    cmp -s "$object" "$saved" 2>/dev/null && echo "the object is not damaged"
    check "$text"
    q "CHECK TABLE scmt_check_damaged PARTITION 1 SETTINGS check_query_single_value_result = 1"
    cp -p "$saved" "$object"
    q "CHECK TABLE scmt_check_damaged SETTINGS check_query_single_value_result = 1"
}

# Changes one byte in the middle; the size stays.
function flip_byte()
{
    python3 -c '
import sys
with open(sys.argv[1], "r+b") as f:
    f.seek(0, 2)
    middle = f.tell() // 2
    f.seek(middle)
    byte = f.read(1)[0]
    f.seek(middle)
    f.write(bytes([byte ^ 1]))
' "$1"
}

echo "-- healthy"
check ""
# Fills the cache.
q "SELECT sum(cityHash64(*)) FROM scmt_check_damaged FORMAT Null SETTINGS enable_filesystem_cache = 1"

damage "a changed byte of a data file" "$(object_of s.bin)" "" flip_byte
damage "a truncated data file" "$(object_of s.bin)" "" truncate -s 100
damage "an empty data file" "$(object_of s.bin)" "" truncate -s 0
damage "a missing data file" "$(object_of s.bin)" "does not exist in the object storage" rm
damage "a missing file without checksum" "$(object_of proj/columns_substreams.txt)" "does not exist in the object storage" rm
damage "a changed file without checksum" "$(object_of proj/columns_substreams.txt)" "" flip_byte
damage "a changed byte of a projection" "$(object_of proj/s.bin)" "broken projection" flip_byte
damage "a missing file of a projection" "$(object_of proj/k.bin)" "broken projection" rm
damage "a changed manifest" "$manifest" "Part manifest" flip_byte
damage "a missing manifest" "$manifest" "does not exist" rm

echo "-- a truncated data file, and an error of the access when it is read: S3 refuses a range after the end of an object"
object=$(object_of s.bin)
cp -p "$object" "$saved"
truncate -s 100 "$object"
q "SYSTEM ENABLE FAILPOINT check_data_part_retryable_error"
q "CHECK TABLE scmt_check_damaged PARTITION 1 SETTINGS check_query_single_value_result = 0" | grep -o -m1 "has 100 bytes in the object storage"
cp -p "$saved" "$object"
q "SYSTEM DISABLE FAILPOINT check_data_part_retryable_error"

echo "-- a part that the node cannot load: the check names it"
cp -p "$manifest" "$saved"
q "DETACH TABLE scmt_check_damaged SYNC"
rm "$manifest"
q "ATTACH TABLE scmt_check_damaged"
q "CHECK TABLE scmt_check_damaged SETTINGS check_query_single_value_result = 0" \
    | awk -F'\t' '{split($1, name, "_"); print "  partition " name[1] ": " ($2 ? "passed" : "failed")}' | sort
cp -p "$saved" "$manifest"
q "CHECK TABLE scmt_check_damaged SETTINGS check_query_single_value_result = 1"
q "SELECT p, count(), sum(k) FROM scmt_check_damaged GROUP BY p ORDER BY p"

echo "-- an error of the access is an exception, and the data is healthy"
function check_fails()
{
    q "SYSTEM ENABLE FAILPOINT $1"
    q "CHECK TABLE scmt_check_damaged SETTINGS check_query_single_value_result = $2" 2>&1 | grep -o -m1 -E "^[01]$|\($3\)"
    q "SYSTEM DISABLE FAILPOINT $1"
}
for single_value in 0 1; do
    check_fails check_data_part_retryable_error $single_value POCO_EXCEPTION
    check_fails scmt_object_storage_read_error $single_value ABORTED
    check_fails check_table_inject_retryable_zk_error $single_value KEEPER_EXCEPTION
    check_fails check_table_inject_no_keeper $single_value ABORTED
    check_fails check_table_inject_shutdown_abort $single_value ABORTED
done
q "CHECK TABLE scmt_check_damaged SETTINGS check_query_single_value_result = 1"

echo "-- violations of the catalog invariants"
q "SYSTEM CHECK SCMT CATALOG scmt_check_damaged"
