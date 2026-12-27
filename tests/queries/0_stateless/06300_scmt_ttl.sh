#!/usr/bin/env bash
# Tags: no-ordinary-database, no-fasttest
# no-ordinary-database: `SharedCatalogMergeTree` requires a table UUID.
# no-fasttest: needs Keeper.
#
# P5.2: TTL of `SharedCatalogMergeTree` (design section 5.5; protocol sections 7.3, 11.5). The scheduler selects TTL
# merges over the applied catalog state, with the full TTL infos and the default codec of every part in its catalog
# record:
#  - a whole-part TTL drop is a `DROP_EXPIRED_PARTS` assignment that writes no data (no blobset), committed as `REPLACE_PARTS` of kind
#    `ttl` without a result, which removes the parts and checks (does not bump) the fences;
#  - a TTL merge deletes expired rows (`TTLDeleteMerge`), and one whose result has no rows (chosen as a `TTLDropMerge`, but
#    executed, because the TTL has a condition) drops its sources instead of adding an empty part;
#  - `RECOMPRESS` TTL rewrites expired parts with the new codec (`TTLRecompressMerge`);
#  - `ttl_only_drop_parts = 1` drops whole expired parts and leaves partially expired ones.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

disk_name="${CLICKHOUSE_TEST_UNIQUE_NAME}_ttl"
disk_path="${CLICKHOUSE_DISKS_FILES%/}/${CLICKHOUSE_TEST_UNIQUE_NAME}_ttl_blobs/"
disk_definition="disk = disk(name = '${disk_name}', type = 'object_storage', object_storage_type = 'local_blob_storage', metadata_type = 'local', path = '${disk_path}')"
tables="scmt_ttl_drop scmt_ttl_delete scmt_ttl_empty scmt_ttl_recompress scmt_ttl_only_drop"
rm -rf "$disk_path"

cleanup()
{
    for table in $tables; do
        $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS ${table} SYNC" >/dev/null 2>&1 || true
    done
    rm -rf "$disk_path"
}
trap cleanup EXIT

# One part per insert (`max_insert_threads = 1`, `optimize_on_insert = 0`), no random Keeper faults: the test waits for
# background TTL merges, which a failed commit would only delay.
SETTINGS="--async_insert=0 --max_insert_threads=1 --optimize_on_insert=0 --insert_keeper_fault_injection_probability=0 --scmt_keeper_fault_injection_probability=0"
# Pinned table settings: TTL merges are not postponed (`merge_with_ttl_timeout`, `merge_with_recompression_ttl_timeout`),
# and `ttl_only_drop_parts` is set explicitly where the case depends on it, so randomized MergeTree settings do not
# change what is selected.
TABLE_SETTINGS="${disk_definition}, merge_with_ttl_timeout = 0, merge_with_recompression_ttl_timeout = 0"

function q()
{
    $CLICKHOUSE_CLIENT $SETTINGS -q "$1"
}

# Polls until `$1` returns `$2` (background TTL merges), for at most 120 seconds; the test stops on a timeout.
function wait_for()
{
    local result=""
    for _ in $(seq 1 1200); do
        result=$(q "$1")
        [ "$result" == "$2" ] && return 0
        sleep 0.1
    done
    echo "Timeout: \`$1\` returned \`$result\`, expected \`$2\`"
    exit 1
}

function active_parts()
{
    q "SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = '$1' AND active"
}

function table_uuid()
{
    q "SELECT uuid FROM system.tables WHERE database = currentDatabase() AND name = '$1'"
}

function merge_reasons()
{
    q "SYSTEM FLUSH LOGS part_log"
    q "SELECT merge_reason, sum(length(merged_from)) FROM system.part_log
       WHERE database = currentDatabase() AND table = '$1' AND event_type = 'MergeParts' AND error = 0
       GROUP BY merge_reason ORDER BY merge_reason"
}

function check_catalog()
{
    q "SYSTEM CHECK SCMT CATALOG $1"
}

old="toDateTime('2000-01-01 00:00:00', 'UTC')"
future="toDateTime('2100-01-01 00:00:00', 'UTC')"

echo "-- whole-part TTL drop"
q "CREATE TABLE scmt_ttl_drop (d DateTime('UTC'), k UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k
   TTL d + INTERVAL 1 DAY SETTINGS ${TABLE_SETTINGS}" || exit 1
q "SYSTEM STOP MERGES scmt_ttl_drop"
for i in 0 1 2; do
    q "INSERT INTO scmt_ttl_drop SELECT ${old} + number, number + ${i} * 100 FROM numbers(10)"
done
q "INSERT INTO scmt_ttl_drop SELECT ${future} + number, number + 1000 FROM numbers(10)"
live_part=$(q "SELECT name FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_ttl_drop' AND active ORDER BY max_block_number DESC LIMIT 1")
active_parts scmt_ttl_drop
q "SYSTEM START MERGES scmt_ttl_drop"
wait_for "SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_ttl_drop' AND active" "1"
q "SELECT count(), sum(k) FROM scmt_ttl_drop"
# The part that did not expire is untouched: no merge rewrote it.
q "SELECT name = '${live_part}', level FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_ttl_drop' AND active"
merge_reasons scmt_ttl_drop
# A whole-part drop writes no data: no blobset of kind `merge` was ever created for the table.
uuid=$(table_uuid scmt_ttl_drop)
q "SELECT count() FROM system.scmt_blobsets WHERE table = '${uuid}' AND kind = 'merge'"
check_catalog scmt_ttl_drop

echo "-- TTL merge deleting expired rows"
# `ttl_only_drop_parts = 0`: the partially expired part is rewritten.
q "CREATE TABLE scmt_ttl_delete (d DateTime('UTC'), k UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k
   TTL d + INTERVAL 1 DAY SETTINGS ${TABLE_SETTINGS}, ttl_only_drop_parts = 0" || exit 1
q "INSERT INTO scmt_ttl_delete SELECT if(number % 2 = 0, ${old}, ${future}), number FROM numbers(10)"
wait_for "SELECT count() FROM scmt_ttl_delete" "5"
q "SELECT count(), sum(k) FROM scmt_ttl_delete"
active_parts scmt_ttl_delete
merge_reasons scmt_ttl_delete
check_catalog scmt_ttl_delete

echo "-- TTL merge whose result has no rows"
# A `WHERE` TTL: not a table with only a rows TTL, so the expired part is merged, and the result has no rows.
q "CREATE TABLE scmt_ttl_empty (d DateTime('UTC'), k UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k
   TTL d + INTERVAL 1 DAY DELETE WHERE k < 1000 SETTINGS ${TABLE_SETTINGS}, ttl_only_drop_parts = 0" || exit 1
q "INSERT INTO scmt_ttl_empty SELECT ${old}, number FROM numbers(10)"
wait_for "SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_ttl_empty' AND active" "0"
q "SELECT count() FROM scmt_ttl_empty"
merge_reasons scmt_ttl_empty
# The blobset of the empty result is abandoned: no blobset of kind `merge` is `writing` or `committed`.
uuid=$(table_uuid scmt_ttl_empty)
q "SELECT count() FROM system.scmt_blobsets WHERE table = '${uuid}' AND kind = 'merge' AND state IN ('writing', 'committed')"
check_catalog scmt_ttl_empty

echo "-- RECOMPRESS TTL"
q "CREATE TABLE scmt_ttl_recompress (d DateTime('UTC'), k UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k
   TTL d + INTERVAL 1 DAY RECOMPRESS CODEC(ZSTD(12)) SETTINGS ${TABLE_SETTINGS}" || exit 1
q "INSERT INTO scmt_ttl_recompress SELECT ${old} + number, number FROM numbers(10)"
wait_for "SELECT default_compression_codec FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_ttl_recompress' AND active" "ZSTD(12)"
q "SELECT count(), sum(k) FROM scmt_ttl_recompress"
merge_reasons scmt_ttl_recompress
check_catalog scmt_ttl_recompress

echo "-- ttl_only_drop_parts"
q "CREATE TABLE scmt_ttl_only_drop (d DateTime('UTC'), k UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k
   TTL d + INTERVAL 1 DAY SETTINGS ${TABLE_SETTINGS}, ttl_only_drop_parts = 1" || exit 1
q "SYSTEM STOP MERGES scmt_ttl_only_drop"
q "INSERT INTO scmt_ttl_only_drop SELECT if(number % 2 = 0, ${old}, ${future}), number FROM numbers(10)"
q "INSERT INTO scmt_ttl_only_drop SELECT ${old}, number + 100 FROM numbers(10)"
q "SYSTEM START MERGES scmt_ttl_only_drop"
wait_for "SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'scmt_ttl_only_drop' AND active" "1"
# The partially expired part keeps all its rows.
q "SELECT count(), sum(k) FROM scmt_ttl_only_drop"
merge_reasons scmt_ttl_only_drop
check_catalog scmt_ttl_only_drop
