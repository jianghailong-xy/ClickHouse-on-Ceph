#!/usr/bin/env bash
# Tags: rados, no-fasttest
# rados: needs the Ceph cluster of the optional `rados` configuration (`tests/config/install.sh --rados`,
# `clickhouse-test --rados`, ci/jobs/scripts/functional_tests/setup_ceph.sh) and a glibc build with ENABLE_RADOS.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./part_manifest_conformance.lib
. "$CUR_DIR"/part_manifest_conformance.lib

# The conformance suite of part manifests (plan item P1R.13) on `rados`, with a tenant of its own, so a namespace that
# holds only the objects of this test.
CEPH_CONF_DIR="${CEPH_EXPORT_DIR:-/etc/ceph}"
TENANT="${CLICKHOUSE_DATABASE}_${RANDOM}_part_manifest"
MANIFEST_STORAGE="
                <object_storage_type>rados</object_storage_type>
                <ceph_conf>$CEPH_CONF_DIR/ceph.conf</ceph_conf>
                <client_name>client.clickhouse-query</client_name>
                <keyring>$CEPH_CONF_DIR/ceph.client.clickhouse-query.keyring</keyring>
                <data_pool>clickhouse-data</data_pool>
                <meta_pool>clickhouse-meta</meta_pool>
                <namespace_prefix>stateless</namespace_prefix>
                <tenant>$TENANT</tenant>
                <op_timeout_ms>30000</op_timeout_ms>"

run_part_manifest_conformance
