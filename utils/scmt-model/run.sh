#!/usr/bin/env bash
# Model-checks the catalog protocol model (P0.2, P0.3, P0.4, P2.9; in-place backups and restores of P5.5: the configurations
# with `bk_` in their names) with TLC: every configuration of configs.tsv, or the ones
# named on the command line. A configuration passes when TLC's result matches its expectation: "pass" means no invariant
# (or temporal property) violated; an invariant name means TLC must report exactly that invariant as violated
# (regression scenarios, mutants, and reachability witnesses); "liveness" means TLC must report the temporal property
# of the configuration as violated (mutants of the liveness configurations).
#
#   utils/scmt-model/run.sh                 # all configurations
#   utils/scmt-model/run.sh drop f1         # some of them
#
# Environment: SCMT_MODEL_OUT (logs; default <repository>/tmp/scmt-model), SCMT_MODEL_CACHE (TLC jar; default
# ~/.cache/scmt-model), SCMT_MODEL_WORKERS (TLC workers; default 4), SCMT_MODEL_HEAP (Java heap; default 3g),
# SCMT_MODEL_TIMEOUT (seconds per configuration; default none).
# Needs Java 11 or later; downloads tla2tools.jar of TLA+ release v1.7.4 once and checks its SHA-256.
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO="$(cd "$HERE/../.." && pwd)"
OUT="${SCMT_MODEL_OUT:-$REPO/tmp/scmt-model}"
CACHE="${SCMT_MODEL_CACHE:-$HOME/.cache/scmt-model}"
WORKERS="${SCMT_MODEL_WORKERS:-4}"
HEAP="${SCMT_MODEL_HEAP:-3g}"
TIMEOUT="${SCMT_MODEL_TIMEOUT:-0}"

TLA_VERSION="1.7.4"
TLA_SHA256="936a262061c914694dfd669a543be24573c45d5aa0ff20a8b96b23d01e050e88"
JAR="$CACHE/tla2tools-$TLA_VERSION.jar"

mkdir -p "$OUT" "$CACHE"
OUT="$(cd "$OUT" && pwd)"   # TLC runs in the model directory: the paths it gets must be absolute
if [[ ! -f "$JAR" ]]; then
    curl -sSL --fail -o "$JAR.part" "https://github.com/tlaplus/tlaplus/releases/download/v$TLA_VERSION/tla2tools.jar"
    mv "$JAR.part" "$JAR"
fi
if [[ "$(sha256sum "$JAR" | cut -d' ' -f1)" != "$TLA_SHA256" ]]; then
    echo "SHA-256 of $JAR does not match $TLA_SHA256" >&2
    exit 2
fi

if [[ $# -gt 0 ]]; then
    NAMES=("$@")
else
    mapfile -t NAMES < <(tail -n +2 "$HERE/configs.tsv" | cut -f1)
fi

declare -A EXPECT
while IFS=$'\t' read -r name expect _; do
    EXPECT[$name]="$expect"
done < <(tail -n +2 "$HERE/configs.tsv")

failures=0
printf '%-30s %-24s %-33s %12s %12s %6s %8s\n' config expected result generated distinct depth seconds
for name in "${NAMES[@]}"; do
    expect="${EXPECT[$name]:?unknown configuration $name}"
    log="$OUT/MC_$name.log"
    rm -rf "$OUT/meta_$name" "$OUT/jtmp_$name"
    mkdir -p "$OUT/jtmp_$name"
    start=$(date +%s)
    set +e
    # Run from the model directory so that TLC finds the modules; its state files go to $OUT.
    (cd "$HERE" && timeout "$TIMEOUT" java -XX:+UseParallelGC -Xmx"$HEAP" -Djava.io.tmpdir="$OUT/jtmp_$name" \
        -cp "$JAR" tlc2.TLC -deadlock -workers "$WORKERS" -metadir "$OUT/meta_$name" \
        -config "MC_$name.cfg" "MC_$name.tla") > "$log" 2>&1
    code=$?
    set -e
    seconds=$(( $(date +%s) - start ))
    rm -rf "$OUT/meta_$name" "$OUT/jtmp_$name"

    if [[ $code -eq 0 ]] && grep -q "Model checking completed. No error has been found." "$log"; then
        result="pass"
    elif [[ $code -eq 12 ]]; then
        result="$(grep -m1 -o 'Invariant [A-Za-z0-9_]* is violated' "$log" | cut -d' ' -f2 || true)"
        result="${result:-violation}"
    elif [[ $code -eq 13 ]] && grep -q "Temporal properties were violated" "$log"; then
        result="liveness"
    else
        result="error($code)"
    fi
    stats="$(grep -m1 -E '^[0-9,]+ states generated, [0-9,]+ distinct states found' "$log" || true)"
    generated="$(echo "$stats" | awk '{print $1}')"
    distinct="$(echo "$stats" | awk '{print $4}')"
    depth="$(grep -m1 -o 'depth of the complete state graph search is [0-9]*' "$log" | awk '{print $NF}' || true)"
    [[ "$result" == "$expect" ]] || failures=$((failures + 1))
    printf '%-30s %-24s %-33s %12s %12s %6s %8s\n' "$name" "$expect" \
        "$result$([[ "$result" == "$expect" ]] && echo '' || echo ' MISMATCH')" \
        "${generated:--}" "${distinct:--}" "${depth:--}" "$seconds"
done

if [[ $failures -ne 0 ]]; then
    echo "$failures configuration(s) did not give the expected result; logs in $OUT" >&2
    exit 1
fi
echo "All ${#NAMES[@]} configuration(s) gave the expected result; logs in $OUT"
