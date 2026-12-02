#!/usr/bin/env bash
# The manifest conformance suite for the plain layout, built standalone (no server build needed):
# `PartManifest.cpp` and `PartManifestStorePlain.cpp` depend only on the standard library and `base/types.h`;
# `Common/Exception.h` is replaced by a stand-in from `tests/standalone/`.
# The omap layout (`P1R.13`) runs the same suite through `manifest_conformance.h` with its own store factory.
set -e

HERE=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
SRC=$(cd "$HERE/../../../.." && pwd)
OUT=${1:-${TMPDIR:-/tmp}/manifest_conformance_$$}
mkdir -p "$OUT"

${CXX:-g++} -std=c++23 -O1 -g -Wall -Wextra -Werror -fsanitize=address,undefined \
    -I"$HERE/standalone" -I"$SRC" \
    "$HERE/manifest_conformance_plain.cpp" "$HERE/../PartManifest.cpp" "$HERE/../PartManifestStorePlain.cpp" \
    -o "$OUT/manifest_conformance_plain"

"$OUT/manifest_conformance_plain"
