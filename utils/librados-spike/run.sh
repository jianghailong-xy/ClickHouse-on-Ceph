#!/usr/bin/env bash
# P1R.1 load-time spike: runs the checks of design section 4.2 against the system `librados.so.2` and asserts the
# recorded outcomes, including the negative controls. See `design/clickhouse-on-ceph-load-spike.md`.
#
# usage: run.sh <glibc release build dir> <glibc ASan build dir> <musl build dir>
set -u

if [ $# -ne 3 ]; then
    echo "usage: $0 <glibc release build dir> <glibc ASan build dir> <musl build dir>" >&2
    exit 2
fi
REL=$(realpath "$1")/utils/librados-spike/librados_spike
ASAN=$(realpath "$2")/utils/librados-spike/librados_spike
MUSL=$(realpath "$3")/utils/librados-spike/librados_spike
SRC=$(dirname "$(realpath "$0")")
OUT=$(realpath "$1")/librados_spike_run
mkdir -p "$OUT"
export ASAN_SYMBOLIZER_PATH=${ASAN_SYMBOLIZER_PATH:-$(command -v llvm-symbolizer-23 || command -v llvm-symbolizer)}

failures=0
pass() { echo "PASS $1"; }
fail() { echo "FAIL $1"; failures=$((failures + 1)); }

# check <name> <expected exit code> <log> <command...>
run() {
    local name=$1 expected=$2 log=$3
    shift 3
    timeout 120 "$@" > "$log" 2>&1
    local rc=$?
    if [ "$rc" = "$expected" ]; then pass "$name (exit $rc)"; else fail "$name: exit $rc, expected $expected, see $log"; fi
}
has() { if grep -q -- "$2" "$3"; then pass "$1"; else fail "$1: '$2' not found in $3"; fi; }
hasnt() { if grep -q -- "$2" "$3"; then fail "$1: '$2' found in $3"; else pass "$1"; fi; }

LIBRADOS=$(g++ -print-file-name=librados.so.2)
[ -e "$LIBRADOS" ] || LIBRADOS=/usr/lib/$(g++ -dumpmachine)/librados.so.2

echo "=== environment"
getconf GNU_LIBC_VERSION
g++ --version | head -1
echo "librados: $LIBRADOS -> $(readlink -f "$LIBRADOS")"
dpkg-query -W -f='${Package} ${Version}\n' librados2 2>/dev/null

g++ -shared -fPIC -O2 -fexceptions "$SRC/foreign_fixture.cpp" -o "$OUT/libfixture.so" || exit 1

echo "=== static properties of librados and its dependencies"
ldd "$LIBRADOS" | awk '$3 ~ /^\//{print $3}' > "$OUT/deps.txt"
echo "$LIBRADOS" >> "$OUT/deps.txt"
hasnt "no tcmalloc / jemalloc among the dependencies" 'tcmalloc\|jemalloc\|profiler' "$OUT/deps.txt"
: > "$OUT/tls.txt"
while read -r lib; do
    tls=$(readelf -lW "$lib" | awk '$1 == "TLS" {print $6}')
    static=$(readelf -dW "$lib" | grep -c STATIC_TLS)
    echo "$lib PT_TLS=${tls:-0} DF_STATIC_TLS=$static" >> "$OUT/tls.txt"
done < "$OUT/deps.txt"
cat "$OUT/tls.txt"
# `libc.so.6`, `libm.so.6` and `libresolv.so.2` are glibc's own and are accounted for by the loader.
if grep -v '/lib\(c\|m\|resolv\)\.so' "$OUT/tls.txt" | grep -q 'DF_STATIC_TLS=[1-9]'; then
    fail "no library outside glibc requires static TLS"
else
    pass "no library outside glibc requires static TLS"
fi

echo "=== musl (the default build of this tree)"
run "musl: harness cannot dlopen" 1 "$OUT/musl_info.log" "$MUSL" info
has "musl: dlopen reports that dynamic loading is unsupported" 'dlopen FAILED: Dynamic loading not supported' "$OUT/musl_info.log"

echo "=== exported symbols"
nm -D --defined-only "$REL" | awk '{print $3}' > "$OUT/exports_rel.txt"
nm -D --defined-only "$ASAN" | awk '{print $3}' > "$OUT/exports_asan.txt"
echo "glibc release exports $(wc -l < "$OUT/exports_rel.txt") symbols: $(tr '\n' ' ' < "$OUT/exports_rel.txt")"
for s in malloc free calloc realloc posix_memalign aligned_alloc memalign __cxa_thread_atexit_impl; do
    has "glibc release exports $s" "^$s\$" "$OUT/exports_rel.txt"
done
hasnt "glibc release exports no unwinder, operator new or je_ symbol" '^_Unwind_\|^_Zn\|^je_\|^dl_iterate_phdr$' "$OUT/exports_rel.txt"
has "ASan exports malloc" '^malloc$' "$OUT/exports_asan.txt"

echo "=== symbol bindings of the loaded libraries (glibc release)"
LD_DEBUG=bindings timeout 120 "$REL" info > "$OUT/bind.out" 2> "$OUT/bind.err"
sed -n "s/.*binding file \([^ ]*\(librados\|libceph-common\|libstdc++\)[^ ]*\) \[0\] to [^ ]*librados_spike \[0\]: normal symbol \`\([^']*\)'.*/\1 \3/p" "$OUT/bind.err" \
    | sed 's#^.*/##' | sort -u > "$OUT/bound_to_exe.txt"
cat "$OUT/bound_to_exe.txt"
for lib in librados libceph-common libstdc++; do
    has "$lib malloc binds to the executable" "^$lib[^ ]* malloc\$" "$OUT/bound_to_exe.txt"
    has "$lib free binds to the executable" "^$lib[^ ]* free\$" "$OUT/bound_to_exe.txt"
done

for variant in release ASan; do
    if [ $variant = release ]; then B=$REL; else B=$ASAN; fi
    p="$OUT/$variant"

    echo "=== $variant: load"
    run "$variant: dlopen, updatePHDRCache, create, connect, shutdown" 0 "$p.info.log" "$B" info
    grep -v '^  object' "$p.info.log"
    has "$variant: dlopen succeeds" '^dlopen OK' "$p.info.log"
    has "$variant: process-wide malloc is the executable's" "RESULT process-wide malloc is the executable's: 1" "$p.info.log"
    hasnt "$variant: no sanitizer report" 'ERROR: .*Sanitizer\|runtime error:' "$p.info.log"
    if [ $variant = release ]; then
        if awk '/^total_memory_tracker:/ {exit !($6 > $2 + 100000)}' "$p.info.log"; then
            pass "release: librados allocations are counted by total_memory_tracker"
        else
            fail "release: librados allocations are not counted by total_memory_tracker"
        fi
    fi

    echo "=== $variant: profiler signal unwinding through librados"
    run "$variant: profiler with updatePHDRCache" 0 "$p.profiler.log" "$B" profiler
    grep -v '^conf_set' "$p.profiler.log"
    has "$variant: sample unwinds through librados back into the executable" 'unwound through them into the executable: 1' "$p.profiler.log"
    has "$variant: SymbolIndex built after dlopen knows all librados frames" 'known to SymbolIndex: \([1-9][0-9]*\) of \1$' "$p.profiler.log"
    # LeakSanitizer finds the globals of loaded libraries through the same cached `dl_iterate_phdr`, so without the
    # refresh it does not scan those of `librados` and reports what they point to as leaked.
    if [ $variant = release ]; then expected=0; else expected=1; fi
    run "$variant: profiler without updatePHDRCache (control)" $expected "$p.profiler_norefresh.log" "$B" profiler --no-refresh
    grep '^RESULT\|^SUMMARY' "$p.profiler_norefresh.log"
    if [ $variant = ASan ]; then
        has "ASan: control: LeakSanitizer reports false leaks without updatePHDRCache" 'LeakSanitizer: detected memory leaks' "$p.profiler_norefresh.log"
        hasnt "ASan: no sanitizer report with updatePHDRCache" 'ERROR: .*Sanitizer\|runtime error:' "$p.profiler.log"
    fi
    has "$variant: control: sample is truncated inside librados" 'unwound through them into the executable: 0' "$p.profiler_norefresh.log"
    run "$variant: profiler with SymbolIndex built before dlopen" 0 "$p.profiler_early.log" "$B" profiler --early-symbols
    grep '^RESULT' "$p.profiler_early.log"
    has "$variant: SymbolIndex built before dlopen knows no librados frame" 'known to SymbolIndex: 0 of [1-9]' "$p.profiler_early.log"

    echo "=== $variant: exceptions"
    run "$variant: exception caught across a frame without personality" 0 "$p.plain.log" "$B" exceptions "$OUT/libfixture.so" plain
    grep '^(' "$p.plain.log"
    has "$variant: exceptions on ClickHouse threads after dlopen" '(1) caught on a new thread' "$p.plain.log"
    has "$variant: exception inside a libstdc++ library" 'thrown and caught inside the libstdc++ fixture: 1' "$p.plain.log"
    has "$variant: caught across the foreign frame" 'RESULT caught across a plain frame' "$p.plain.log"
    run "$variant: control: without updatePHDRCache the same throw terminates" 134 "$p.plain_norefresh.log" "$B" exceptions "$OUT/libfixture.so" plain --no-refresh
    has "$variant: control: library-internal exceptions work without updatePHDRCache" 'thrown and caught inside the libstdc++ fixture: 1' "$p.plain_norefresh.log"
    # Mixing unwinders: the `libstdc++` personality routine reads a `libunwind` context with `libgcc_s` accessors.
    # - x86_64: release dereferences an unmapped slot (`SIGSEGV`, 139); ASan aborts (`SIGABRT`, 134).
    # - aarch64: depending on ASLR and `libstdc++` version, `__gxx_personality_v0` either faults reading a misaligned
    #   `unw_cursor_t` slot (`SIGSEGV`: 139 in release, or 1 with `AddressSanitizer: SEGV` under ASan's `DEADLYSIGNAL`
    #   handler) or reaches `std::terminate` (`SIGABRT`, 134 in release or ASan).
    if [ "$(uname -m)" = aarch64 ]; then
        timeout 120 "$B" exceptions "$OUT/libfixture.so" cleanup > "$p.cleanup.log" 2>&1
        rc=$?
        if [ $variant = release ] && { [ "$rc" = 134 ] || [ "$rc" = 139 ]; }; then
            pass "$variant: throw across a libstdc++ frame with a cleanup kills the process (exit $rc)"
        elif [ $variant = ASan ] && { [ "$rc" = 134 ] || { [ "$rc" = 1 ] && grep -q 'AddressSanitizer: SEGV' "$p.cleanup.log"; }; }; then
            pass "$variant: throw across a libstdc++ frame with a cleanup kills the process (exit $rc)"
        else
            fail "$variant: throw across a libstdc++ frame with a cleanup kills the process: exit $rc, see $p.cleanup.log"
        fi
    else
        if [ $variant = release ]; then expected=139; else expected=134; fi
        run "$variant: throw across a libstdc++ frame with a cleanup kills the process" $expected "$p.cleanup.log" "$B" exceptions "$OUT/libfixture.so" cleanup
    fi
    hasnt "$variant: it is never caught" 'RESULT caught across' "$p.cleanup.log"
done

echo "=== $failures failure(s)"
[ "$failures" = 0 ]
