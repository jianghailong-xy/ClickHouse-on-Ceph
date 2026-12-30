#!/usr/bin/env bash
# Tags: no-ordinary-database, no-fasttest, no-scmt
# no-fasttest: needs Keeper and the `local_disk_2` object storage disk of the full test configuration.
# no-scmt: the setting is also refused for a mutation of a plain `MergeTree` table.
#
# P4.2: who may use the setting `scmt_read_buckets`, and for what. It never reads more rows than the query without it, it tells nothing about
# rows or columns that the user may not read, and it is never ignored: a query that names something else than a table with buckets fails.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

db=$CLICKHOUSE_DATABASE
user="user_06519_$db"
limited="limited_06519_$db"

function q()
{
    $CLICKHOUSE_CLIENT --mutations_sync=2 --enable_lightweight_update=1 -q "$1"
}

# The error of a query as a user: its name, and its text without the names that depend on the run.
function error_of()
{
    local as=$1
    $CLICKHOUSE_CLIENT --user "$as" --enable_lightweight_update=1 -q "$2" 2>&1 | grep -m1 -F 'DB::Exception' \
        | sed -E "s/^.*DB::Exception: //; s/$db/db/g; s/ \([0-9a-f-]{36}\)//g; s/ \(version .*//; s/ \(in query: .*//; s/$user/user/g; s/$limited/limited/g"
}

function cleanup()
{
    q "DROP USER IF EXISTS $user, $limited"
}
trap cleanup EXIT
cleanup

q "
    CREATE TABLE scmt_t (id UInt64, user UInt64, secret UInt64) ENGINE = SharedCatalogMergeTree ORDER BY id
        SETTINGS sharding_key = 'user', disk = 'local_disk_2', enable_block_number_column = 1, enable_block_offset_column = 1;
    INSERT INTO scmt_t SELECT number, number, number FROM numbers(1000);
    CREATE TABLE scmt_other (id UInt64) ENGINE = SharedCatalogMergeTree ORDER BY id
        SETTINGS disk = 'local_disk_2', enable_block_number_column = 1, enable_block_offset_column = 1;
    INSERT INTO scmt_other SELECT number FROM numbers(1000);
    CREATE TABLE scmt_hidden (id UInt64) ENGINE = SharedCatalogMergeTree ORDER BY id SETTINGS disk = 'local_disk_2', sharding_key = 'id';
    CREATE TABLE plain (id UInt64) ENGINE = Memory;
    CREATE TABLE over_merge AS scmt_t ENGINE = Merge(currentDatabase(), '^scmt_t\$');
    CREATE TABLE over_distributed AS scmt_t ENGINE = Distributed(test_shard_localhost, currentDatabase(), scmt_t);
    CREATE VIEW view_invoker SQL SECURITY INVOKER AS SELECT id FROM scmt_t;
    CREATE USER $user IDENTIFIED WITH no_password;
    GRANT SELECT, ALTER UPDATE, ALTER DELETE ON $db.* TO $user;
    GRANT CREATE TEMPORARY TABLE, REMOTE ON *.* TO $user;
    CREATE USER $limited IDENTIFIED WITH no_password;
    GRANT SELECT(id) ON $db.scmt_t TO $limited;
    GRANT SELECT ON $db.view_invoker TO $limited;
    CREATE VIEW view_definer DEFINER = CURRENT_USER SQL SECURITY DEFINER AS SELECT id FROM scmt_t;
    CREATE VIEW view_none SQL SECURITY NONE AS SELECT id FROM scmt_t;
    CREATE VIEW view_of_other DEFINER = CURRENT_USER SQL SECURITY DEFINER AS SELECT id FROM plain;
    GRANT SELECT ON $db.view_definer TO $limited;
    GRANT SELECT ON $db.view_none TO $limited;
    GRANT SELECT ON $db.view_of_other TO $limited;
"

expected=$(q "SELECT count(), sum(id) FROM scmt_t WHERE sipHash64(user) < bitShiftLeft(1::UInt64, 63)")
function same()
{
    [ "$($CLICKHOUSE_CLIENT --user "$user" -q "$1" 2>&1)" = "$expected" ] && echo "$2: the rows of the buckets" || echo "$2: other rows"
}

echo "-- the names of the table, and the objects that read it"
same "SELECT count(), sum(id) FROM scmt_t SETTINGS scmt_read_buckets = {'scmt_t': '0-127'}" "table"
same "SELECT count(), sum(id) FROM scmt_t SETTINGS scmt_read_buckets = {'$db.scmt_t': '0-127'}" "database.table"
same "SELECT count(), sum(t.id) FROM scmt_t AS t SETTINGS scmt_read_buckets = {'scmt_t': '0-127'}" "table with an alias"
same "SELECT count(), sum(id) FROM view_invoker SETTINGS scmt_read_buckets = {'scmt_t': '0-127'}" "view"
same "SELECT count(), sum(id) FROM over_merge SETTINGS scmt_read_buckets = {'scmt_t': '0-127'}" "Merge"
same "SELECT count(), sum(id) FROM over_distributed SETTINGS scmt_read_buckets = {'$db.scmt_t': '0-127'}, prefer_localhost_replica = 0" "Distributed"
same "SELECT count(), sum(id) FROM remote('127.0.0.2', $db.scmt_t) SETTINGS scmt_read_buckets = {'$db.scmt_t': '0-127'}" "remote"
same "SELECT count(), sum(id) FROM scmt_t SETTINGS scmt_read_buckets = {'scmt_t': '0-127', 'scmt_hidden': '0'}" "with an entry for another table"
same "SELECT count(), sum(id) FROM scmt_t WHERE id IN (SELECT id FROM scmt_other) SETTINGS scmt_read_buckets = {'scmt_t': '0-127'}" "with a table that has no key"

echo "-- a name that is not such a table is an error, not a read of all buckets"
for name in t missing plain view_invoker over_merge over_distributed "$db" "$db." ".scmt_t" "$db.missing" "missing.scmt_t" "SCMT_T"; do
    echo "'${name//$db/db}': $(error_of "$user" "SELECT count() FROM scmt_t AS t SETTINGS scmt_read_buckets = {'$name': '0-127'}" | cut -d, -f1)"
done
# The current database of the other server is another one.
error_of "$user" "SELECT count() FROM remote('127.0.0.2', $db.scmt_t) SETTINGS scmt_read_buckets = {'scmt_t': '0-127'}" | grep -o -F "The setting \`scmt_read_buckets\` names 'scmt_t', which is not a table of the \`SharedCatalogMergeTree\` family"

echo "-- the same error for a table that the user may not see as for one that does not exist"
error_of "$limited" "SELECT count() FROM scmt_t SETTINGS scmt_read_buckets = {'scmt_hidden': '0-127'}"
error_of "$limited" "SELECT count() FROM scmt_t SETTINGS scmt_read_buckets = {'missing': '0-127'}"

echo "-- the lists"
for list in '256' '0-256' '5-3' '-1' '1-' 'a' '1,,2' ',' '1;2' '0x1' '1.5' '18446744073709551616' '1 - 2'; do
    error_of "$user" "SELECT count() FROM scmt_t SETTINGS scmt_read_buckets = {'scmt_t': '$list'}"
done
error_of "$user" "SELECT count() FROM scmt_t SETTINGS scmt_read_buckets = {'scmt_t': '0-127', '$db.scmt_t': '128-255'}"
error_of "$user" "SELECT count() FROM scmt_other SETTINGS scmt_read_buckets = {'scmt_other': '0-127'}"
for list in ' 0-127' '0-63,64-127' '64 , 0-63,65-127' '0-100,50-127' '127,0-126'; do
    same "SELECT count(), sum(id) FROM scmt_t SETTINGS scmt_read_buckets = {'scmt_t': '$list'}" "'$list'"
done

echo "-- the user needs the columns of the key, also for all buckets"
$CLICKHOUSE_CLIENT --user "$limited" -q "SELECT count(), sum(id) FROM scmt_t"
error_of "$limited" "SELECT sum(id) FROM scmt_t SETTINGS scmt_read_buckets = {'scmt_t': '0-127'}"
error_of "$limited" "SELECT sum(id) FROM scmt_t SETTINGS scmt_read_buckets = {'scmt_t': '0-255'}"
q "GRANT SELECT(user) ON $db.scmt_t TO $limited"
$CLICKHOUSE_CLIENT --user "$limited" -q "SELECT count(), sum(id) FROM scmt_t SETTINGS scmt_read_buckets = {'scmt_t': '0-255'}"
q "REVOKE SELECT(user) ON $db.scmt_t FROM $limited"

echo "-- views that read the table with other privileges"
$CLICKHOUSE_CLIENT --user "$limited" -q "SELECT count() FROM view_definer"
error_of "$user" "SELECT count() FROM view_definer SETTINGS scmt_read_buckets = {'$db.scmt_t': '0-127'}"
error_of "$user" "SELECT count() FROM view_none SETTINGS scmt_read_buckets = {'$db.scmt_t': '0-127'}" | cut -d, -f1 | cut -c1-60
error_of "$limited" "SELECT count() FROM view_definer SETTINGS scmt_read_buckets = {'$db.scmt_hidden': '0-127'}" | cut -d, -f1 | cut -c1-60
$CLICKHOUSE_CLIENT --user "$user" -q "SELECT count() FROM view_of_other SETTINGS scmt_read_buckets = {'$db.scmt_t': '0-127'}"

echo "-- a row policy, on the sharding key and on another column"
q "CREATE ROW POLICY p1 ON $db.scmt_t USING user < 500 AND secret % 2 = 0 TO $user"
for buckets in '0-127' '128-255'; do
    for columns in 'count()' 'sum(id)' 'sum(user)' 'sum(secret)' 'max(id)'; do
        actual=$($CLICKHOUSE_CLIENT --user "$user" -q "SELECT $columns FROM scmt_t SETTINGS scmt_read_buckets = {'scmt_t': '$buckets'}")
        # The rows of the table that the policy lets through.
        right=$(q "SELECT $columns FROM (SELECT number AS id, number AS user, number AS secret FROM numbers(500) WHERE number % 2 = 0)
            WHERE bitShiftRight(sipHash64(user), 63) = $([ "$buckets" = 0-127 ] && echo 0 || echo 1)")
        [ "$actual" = "$right" ] && echo "$buckets $columns: right" || echo "$buckets $columns: $actual, not $right"
    done
done
$CLICKHOUSE_CLIENT --user "$user" -q "SELECT count(), max(user), max(secret) FROM scmt_t PREWHERE user SETTINGS scmt_read_buckets = {'scmt_t': '0-255'}"
$CLICKHOUSE_CLIENT --user "$user" -q "
    SELECT count(), uniqExact(id), max(id) FROM
    (
        SELECT id FROM scmt_t PREWHERE user WHERE id > 10 SETTINGS scmt_read_buckets = {'scmt_t': '0-99'}
        UNION ALL SELECT id FROM scmt_t PREWHERE user WHERE id > 10 SETTINGS scmt_read_buckets = {'scmt_t': '100-255'}
    )"
q "DROP ROW POLICY p1 ON $db.scmt_t"

echo "-- the setting is only for reads"
q "
    CREATE TABLE plain_target (id UInt64) ENGINE = MergeTree ORDER BY id;
    INSERT INTO plain_target SELECT number FROM numbers(1000);
    GRANT SELECT, ALTER UPDATE, ALTER DELETE ON $db.* TO $user;
"
error_of "$user" "UPDATE scmt_t SET secret = 0 WHERE 1 SETTINGS scmt_read_buckets = {'scmt_t': '0-127'}"
# Mutations are executed later, without the settings of the query. So this concerns the tables that a mutation only reads, and the mutations of
# every engine.
for statement in "ALTER TABLE scmt_t UPDATE secret = 0 WHERE 1" "ALTER TABLE scmt_t DELETE WHERE 1" "DELETE FROM scmt_t WHERE 1" \
    "ALTER TABLE scmt_other DELETE WHERE id IN (SELECT id FROM $db.scmt_t)" "ALTER TABLE plain_target DELETE WHERE id IN (SELECT id FROM $db.scmt_t)" \
    "DELETE FROM plain_target WHERE id IN (SELECT id FROM $db.scmt_t)"; do
    error_of "$user" "$statement SETTINGS scmt_read_buckets = {'$db.scmt_t': '0-127'}, lightweight_delete_mode = 'alter_update'"
done
q "SELECT count(), sum(secret) FROM scmt_t"
q "SELECT count() FROM scmt_other"
q "SELECT count() FROM plain_target"
# Statements that are executed at once read the buckets.
q "DELETE FROM scmt_other WHERE id NOT IN (SELECT id FROM $db.scmt_t) SETTINGS scmt_read_buckets = {'$db.scmt_t': '0-127'}, lightweight_delete_mode = 'lightweight_update_force'"
[ "$(q "SELECT count(), sum(id) FROM scmt_other")" = "$expected" ] && echo "deleted the rows of the other buckets" || echo "wrong"
q "INSERT INTO plain SELECT id FROM scmt_t SETTINGS scmt_read_buckets = {'scmt_t': '0-127'}"
[ "$(q "SELECT count(), sum(id) FROM plain")" = "$expected" ] && echo "inserted the rows of the buckets" || echo "wrong"
