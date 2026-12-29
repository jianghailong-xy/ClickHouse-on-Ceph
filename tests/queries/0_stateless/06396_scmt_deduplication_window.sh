#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: needs Keeper.
#
# P1.10: GC removes the deduplication hashes outside of `replicated_deduplication_window` and of `replicated_deduplication_window_seconds`
# (`M-DEDUP-CLEANUP`, protocol section 11.6), with the settings of the table in the catalog.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./06367_scmt_local_catalog.lib
. "$CUR_DIR"/06367_scmt_local_catalog.lib
trap drop_catalog EXIT

gc_config ""
node "CREATE DATABASE d ENGINE = Atomic;
    CREATE TABLE d.t (k UInt64, p UInt8) ENGINE = SharedCatalogMergeTree PARTITION BY p ORDER BY k
    SETTINGS ${disk_definition}, replicated_deduplication_window = 3"
table_root="${catalog_root}/tables/$(keeper "ls '${catalog_root}/tables'")"

function show()
{
    local partition
    for partition in $(keeper "ls '${table_root}/dedup'"); do
        echo "    partition ${partition}: $(keeper "ls '${table_root}/dedup/${partition}'" | tr ' ' '\n' | grep -c .) hashes"
    done
}

# `$1`: the partition, the others: the keys, each a synchronous insert. Repeating an insert whose hash exists does nothing.
function insert()
{
    local partition=$1 queries="" key
    shift
    for key in "$@"; do queries="${queries} INSERT INTO d.t VALUES (${key}, ${partition});"; done
    node "$queries"
}

gc="${load_table} SYSTEM SCMT GC; SELECT 'expired', dedup_hashes_expired, 'errors', errors FROM system.scmt_gc"

insert 0 1 2 3 4 5
insert 1 1 2
echo "-- five inserts into partition 0, two into partition 1, the window is three hashes"
show
node "$gc"
show
insert 0 5 4 3
echo "the last three again: $(node "SELECT count() FROM d.t WHERE p = 0")"
insert 0 1
echo "the first one again: $(node "SELECT count() FROM d.t WHERE p = 0")"

echo "-- the window is one second"
node "ALTER TABLE d.t MODIFY SETTING replicated_deduplication_window_seconds = 1"
for _ in $(seq 1 100); do
    node "$gc" | grep -q "errors.0" || break
    [ -z "$(show)" ] && break
done
show
insert 0 1
echo "the same insert again: $(node "SELECT count() FROM d.t WHERE p = 0")"
show

echo "-- without a window there is no deduplication, and GC removes the hashes that are left"
node "ALTER TABLE d.t MODIFY SETTING replicated_deduplication_window_seconds = 3600, replicated_deduplication_window = 0"
insert 0 1
echo "the same insert again: $(node "SELECT count() FROM d.t WHERE p = 0")"
node "$gc"
show
