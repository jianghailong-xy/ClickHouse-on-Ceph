#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: needs Keeper.
#
# The meta store of an S3 disk checks the storage with an object `probes/<uuid>` that it removes at once. A process that is killed in
# between leaves it, and no blobset, journal or tombstone leads to it. The orphan scan of GC (design section 5.6, step 4) records
# it, and deletes it after `orphan_grace`. Here the object is written by hand; `test_shared_catalog` kills a server on S3.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./06367_scmt_local_catalog.lib
. "$CUR_DIR"/06367_scmt_local_catalog.lib
trap drop_catalog EXIT

stats="SELECT latched, orphan_scans_finished AS scans, orphan_candidates AS candidates, orphan_objects_deleted AS deleted,
    orphan_objects_unattributed AS unattributed, errors FROM system.scmt_gc FORMAT TSKV"

function gc()
{
    node "$load_table SYSTEM SCMT GC; $stats"
    find "$disk_path" -type f -path "*/probes/*" | sed "s|.*/probes/||; s|${probe}|<probe>|" | LC_ALL=C sort
}

gc_config "<orphan_grace_ms>3600000</orphan_grace_ms>"
node "CREATE DATABASE d ENGINE = Atomic; CREATE TABLE d.t (k UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k SETTINGS ${disk_definition};
    INSERT INTO d.t SELECT number FROM numbers(10)"

probe=$($CLICKHOUSE_CLIENT -q "SELECT generateUUIDv4()")
mkdir -p "${disk_path}scmt/meta/probes"
echo -n first > "${disk_path}scmt/meta/probes/${probe}"
# Not the name of a probe.
echo -n first > "${disk_path}scmt/meta/probes/other"

echo "-- the scan records the probe, which stays during the grace"
gc
echo "-- after the grace it is deleted, and nothing else is"
gc_config "<orphan_grace_ms>0</orphan_grace_ms>"
gc
gc
node "SELECT count(), sum(k) FROM d.t"
