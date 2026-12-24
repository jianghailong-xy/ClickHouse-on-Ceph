#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: needs Keeper.
#
# P2.7: `ALTER` of a `SharedCatalogMergeTree` table in a `Replicated` database, and with `ON CLUSTER` (design sections 5.12, 9.2).
#  - No `ALTER` goes through the DDL log of the database, and the stub it stores does not change.
#  - Each node rewrites its copy of the definition, and registers the dependencies of the new one.
#  - `ON CLUSTER` is refused for every kind of `ALTER`, `DELETE` and `UPDATE`, also outside a `Replicated` database: every host
#    would commit the change to the same catalog.
# `test_scmt_replicated_database` runs `ALTER` on two servers, and restarts one of them.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

db="${CLICKHOUSE_DATABASE}_scmt_alt"
zk_path="/test/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}/scmt_alt"
disk_name="${CLICKHOUSE_TEST_UNIQUE_NAME}_scmt"
disk_path="${CLICKHOUSE_DISKS_FILES%/}/${CLICKHOUSE_TEST_UNIQUE_NAME}_scmt_blobs/"
disk_definition="disk = disk(name = '${disk_name}', type = 'object_storage', object_storage_type = 'local_blob_storage', metadata_type = 'local', path = '${disk_path}')"
rm -rf "$disk_path"

SETTINGS="--distributed_ddl_output_mode=none --insert_keeper_fault_injection_probability=0 --scmt_keeper_fault_injection_probability=0 --async_insert=0 --max_insert_threads=1 --mutations_sync=1 --alter_sync=1 --check_table_dependencies=1 --check_referential_table_dependencies=1 --enable_lightweight_update=1"

function q()
{
    $CLICKHOUSE_CLIENT $SETTINGS -q "$1"
}

function ddl_entries()
{
    q "SELECT count() FROM system.zookeeper WHERE path = '${zk_path}/log'"
}

function stub()
{
    q "SELECT value FROM system.zookeeper WHERE path = '${zk_path}/metadata' AND name = 't'"
}

function create_table_query()
{
    q "SELECT create_table_query FROM system.tables WHERE database = '${db}' AND name = 't' FORMAT TSVRaw" | sed -e "s/${db}/<db>/g" -e "s|disk = disk([^)]*)|disk = disk(...)|" \
        | grep -o -E "\(\`k\`.*\) ENGINE|COMMENT '[a-z ]*'$" | tr '\n' ' '; echo
}

q "CREATE DATABASE ${db} ENGINE = Replicated('${zk_path}', 's1', 'r1')"
q "CREATE DICTIONARY ${db}.dict (k UInt64, v String) PRIMARY KEY k
   SOURCE(CLICKHOUSE(QUERY 'SELECT number AS k, toString(number * 10) AS v FROM numbers(100)')) LIFETIME(0) LAYOUT(FLAT())"
q "CREATE TABLE ${db}.t (k UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k SETTINGS ${disk_definition}"
q "INSERT INTO ${db}.t SELECT number FROM numbers(10)"
stub_before=$(stub)
entries_before=$(ddl_entries)

echo "-- ALTERs, also one that changes settings, the comment and the columns together"
q "ALTER TABLE ${db}.t ADD COLUMN v String DEFAULT dictGet('${db}.dict', 'v', k), ADD COLUMN w UInt8"
q "ALTER TABLE ${db}.t MODIFY COLUMN w UInt16, MODIFY COMMENT 'a comment', MODIFY SETTING merge_with_ttl_timeout = 100"
q "USE ${db}; ALTER TABLE t RENAME COLUMN w TO x"
q "ALTER TABLE ${db}.t DROP PARTITION tuple()"
q "INSERT INTO ${db}.t (k) SELECT number FROM numbers(5)"
create_table_query
q "SELECT count(), any(toTypeName(x)), max(v) FROM ${db}.t"
echo "DDL entries: $(( $(ddl_entries) - entries_before ))"
[ "$(stub)" == "$stub_before" ] && echo "the stub is the same"

echo "-- the dependencies are those of the new definition"
q "SELECT loading_dependencies_table FROM system.tables WHERE database = '${db}' AND name = 't'"
q "DROP DICTIONARY ${db}.dict" 2>&1 | grep -o -m1 "HAVE_DEPENDENT_OBJECTS"

echo "-- the database loads the table from the rewritten copy of the definition"
q "DETACH DATABASE ${db}"
q "ATTACH DATABASE ${db}"
create_table_query
q "SELECT loading_dependencies_table FROM system.tables WHERE database = '${db}' AND name = 't'"
q "SELECT count(), any(toTypeName(x)), max(v) FROM ${db}.t"
uuid=$(q "SELECT uuid FROM system.tables WHERE database = '${db}' AND name = 't'")
q "SYSTEM FLUSH LOGS text_log"
q "SELECT count() FROM system.text_log WHERE event_date >= yesterday() AND event_time >= now() - INTERVAL 1 HOUR AND logger_name = 'SharedCatalog' AND message LIKE '%${uuid}%reading it from the catalog%'"
q "ALTER TABLE ${db}.t DROP COLUMN v"
q "SELECT loading_dependencies_table FROM system.tables WHERE database = '${db}' AND name = 't'"
q "DROP DICTIONARY ${db}.dict"

echo "-- metadata commands and mutations in one ALTER stay refused"
q "ALTER TABLE ${db}.t ADD COLUMN y UInt8, UPDATE x = 1 WHERE 1" 2>&1 | grep -o -m1 "QUERY_IS_PROHIBITED"

echo "-- ON CLUSTER is refused"
q "CREATE TABLE atomic_t (k UInt64, x UInt8) ENGINE = SharedCatalogMergeTree ORDER BY k
   SETTINGS ${disk_definition}, enable_block_number_column = 1, enable_block_offset_column = 1"
q "INSERT INTO atomic_t SELECT number, 0 FROM numbers(3)"
for table in "${db}.t" "${CLICKHOUSE_DATABASE}.atomic_t"; do
    for query in \
        "ALTER TABLE ${table} ON CLUSTER test_shard_localhost ADD COLUMN z UInt8" \
        "ALTER TABLE ${table} ON CLUSTER test_shard_localhost MODIFY COMMENT 'z'" \
        "ALTER TABLE ${table} ON CLUSTER test_shard_localhost UPDATE x = x + 1 WHERE 1" \
        "ALTER TABLE ${table} ON CLUSTER test_shard_localhost DROP PARTITION tuple()" \
        "DELETE FROM ${table} ON CLUSTER test_shard_localhost WHERE 1" \
        "UPDATE ${table} ON CLUSTER test_shard_localhost SET x = x + 1 WHERE 1"
    do
        q "$query" 2>&1 | grep -o -m1 "is in effect on every node already" || echo "FAIL: not refused: $query"
    done
    # The setting that removes the clause for a `Replicated` database does not make the query run.
    q "ALTER TABLE ${table} ON CLUSTER test_shard_localhost ADD COLUMN z UInt8 SETTINGS ignore_on_cluster_for_replicated_database = 1" 2>&1 | grep -o -m1 "is in effect on every node already"
    q "SELECT count(), sum(x) FROM ${table}"
done
q "SYSTEM CHECK SCMT CATALOG ${db}.t"
q "SYSTEM CHECK SCMT CATALOG atomic_t"

q "DROP TABLE atomic_t SYNC"
q "DROP TABLE ${db}.t SYNC"
q "DROP DATABASE ${db} SYNC"
rm -rf "$disk_path"
