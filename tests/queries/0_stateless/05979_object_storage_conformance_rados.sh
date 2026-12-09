#!/usr/bin/env bash
# Tags: rados, no-fasttest
# rados: needs the Ceph cluster of the optional `rados` configuration (`tests/config/install.sh --rados`,
# `clickhouse-test --rados`, ci/jobs/scripts/functional_tests/setup_ceph.sh) and a glibc build with ENABLE_RADOS.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./object_storage_conformance.lib
. "$CUR_DIR"/object_storage_conformance.lib

# The object storage conformance suite (plan item P1R.9) on `rados`, with a tenant of its own, so a namespace that
# holds only the objects of this test, and stripes of 65536 bytes, so that the largest file has 193 stripes.
CEPH_CONF_DIR="${CEPH_EXPORT_DIR:-/etc/ceph}"
CONFORMANCE_STORAGE="
                <object_storage_type>rados</object_storage_type>
                <ceph_conf>$CEPH_CONF_DIR/ceph.conf</ceph_conf>
                <client_name>client.clickhouse-query</client_name>
                <keyring>$CEPH_CONF_DIR/ceph.client.clickhouse-query.keyring</keyring>
                <data_pool>clickhouse-data</data_pool>
                <namespace_prefix>stateless</namespace_prefix>
                <tenant>${CLICKHOUSE_DATABASE}_${RANDOM}_conformance</tenant>
                <stripe_size>65536</stripe_size>
                <op_timeout_ms>30000</op_timeout_ms>"

# Every RADOS object of the namespace, stripes included, except the record of the stripe size of the namespace.
function conformance_storage_objects()
{
    conformance_disks "list-objects --raw" | grep -vx '\.ch\.layout'
}

run_object_storage_conformance
