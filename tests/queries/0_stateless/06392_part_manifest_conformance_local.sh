#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./part_manifest_conformance.lib
. "$CUR_DIR"/part_manifest_conformance.lib

# The conformance suite of part manifests (plan item P1R.13) on `local_blob_storage`, in a directory of its own.
MANIFEST_STORAGE="
                <object_storage_type>local_blob_storage</object_storage_type>
                <path>$MANIFEST_WORK/blobs/</path>"

run_part_manifest_conformance
