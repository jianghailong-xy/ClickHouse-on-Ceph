#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./catalog_meta_store_conformance.lib
. "$CUR_DIR"/catalog_meta_store_conformance.lib

# The conformance suite of the catalog meta store (plan item P1R.14) on `local_blob_storage`, in a directory of its own.
META_STORE_STORAGE="
                <object_storage_type>local_blob_storage</object_storage_type>
                <path>$META_STORE_WORK/blobs/</path>"

run_catalog_meta_store_conformance
