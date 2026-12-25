#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: needs S3 (MinIO)

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./catalog_meta_store_conformance.lib
. "$CUR_DIR"/catalog_meta_store_conformance.lib

# The conformance suite of the catalog meta store (plan item P1R.14) on `s3` (MinIO), in a key prefix of its own.
META_STORE_STORAGE="
                <object_storage_type>s3</object_storage_type>
                <endpoint>http://localhost:11111/test/${CLICKHOUSE_DATABASE}_${RANDOM}_meta_store/</endpoint>
                <access_key_id>clickhouse</access_key_id>
                <secret_access_key>clickhouse</secret_access_key>"

run_catalog_meta_store_conformance
