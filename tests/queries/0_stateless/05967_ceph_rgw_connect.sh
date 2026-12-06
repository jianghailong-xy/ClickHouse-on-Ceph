#!/usr/bin/env bash
# Tags: rados, no-fasttest
# rados: needs the Ceph cluster of the optional `rados` configuration (`tests/config/install.sh --rados`,
# `clickhouse-test --rados`, ci/jobs/scripts/functional_tests/setup_ceph.sh).

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The server connects to Ceph through its RADOS Gateway (the named collection `ceph_rgw` of
# tests/config/config.d/rados.xml): write an object and read it back.
table="s3(ceph_rgw, filename = '${CLICKHOUSE_TEST_UNIQUE_NAME}.csv', format = 'CSVWithNames', structure = 'n UInt64, s String')"
$CLICKHOUSE_CLIENT -q "INSERT INTO TABLE FUNCTION $table SELECT number, toString(number) FROM numbers(1000) SETTINGS s3_truncate_on_insert = 1"
$CLICKHOUSE_CLIENT -q "SELECT count(), sum(n), max(s) FROM $table"
