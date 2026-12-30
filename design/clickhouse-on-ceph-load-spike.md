# `librados` load-time spike (`P1R.1`, gate D1)

Written result of plan item `P1R.1`, 2026-12-04. It tests the load-time questions of design section 4.2.

## 1. Gate D1 verdict

**In-process `dlopen` of `librados` works in a glibc build. It does not work in the default build of this tree.**
Two statements of design revision 6 were wrong, and one of them is part of the P1R exit criterion:

1. The default Linux build is a static musl binary (`USE_MUSL=ON` in `cmake/linux/toolchain-x86_64.cmake`), not a
   glibc one. `dlopen` there returns `Dynamic loading not supported`. A `rados` disk needs a separate
   `-DUSE_MUSL=OFF` build.
2. A glibc build **does export `malloc`**, on purpose (`src/Common/malloc.cpp`). So the check "the binary exports no
   `malloc`" fails as written. What actually happens is that the whole process, `librados` included, uses one
   allocator, ClickHouse's. No problem was observed from this.

| Check of section 4.2 | glibc release | glibc ASan | default (musl) |
|----------------------|---------------|------------|----------------|
| `dlopen("librados.so.2")` | works | works | **fails** |
| No static TLS exhaustion | passes | passes | — |
| No `tcmalloc` / `jemalloc` dependency | passes | passes | — |
| Binary exports no `malloc` (`nm -D`) | **fails as written** | fails (ASan interceptors) | — |
| Profiler-style signal unwinding through `librados` after `updatePHDRCache` | passes | passes | — |
| Exceptions on ClickHouse threads and inside the loaded libraries | passes | passes | — |
| C++ exception propagating through a foreign C++ frame | **kills the process** | **kills the process** | — |

Recommendation: keep D1 (in-process C API) and ship the `rados` disk only in `-DUSE_MUSL=OFF` builds, with the
rules of section 4. The out-of-process sidecar is needed only if `rados` must work in the default musl binary.
Which of the two the product needs is a decision for the project owner; this spike cannot make it.

## 2. Setup

- x86_64, Debian, glibc 2.41, `librados2` 18.2.7 (Reef, the minimum release of section 4.2), g++ 14.2.0 libraries.
- Harness `utils/librados-spike` (built only with `-DENABLE_LIBRADOS_SPIKE=1`), linked with
  `clickhouse_add_executable` and `clickhouse_common_io`, so with the global link flags (`--no-export-dynamic`),
  `clickhouse_malloc`, jemalloc, static libc++ and `libunwind`, and `base/base/phdr_cache.cpp` like the main binary.
- Three builds: `Release` with the default `USE_MUSL=ON`; `Release` with `-DUSE_MUSL=OFF`; `RelWithDebInfo` with
  `-DUSE_MUSL=OFF -DSANITIZE=address`.
- Reproduce: `utils/librados-spike/run.sh <glibc release dir> <glibc ASan dir> <musl dir>`. It asserts every
  statement below that it can, including negative controls: 61 checks passed, 0 failed.
- No Ceph cluster is used. `rados_connect` is pointed at an address where nothing listens, which keeps a thread
  blocked inside `librados` for the mount timeout.

## 3. Results

### 3.1 Loading

- musl: `dlopen FAILED: Dynamic loading not supported`.
- glibc: `dlopen` with `RTLD_NOW | RTLD_LOCAL` succeeds, release and ASan. `rados_create`, `rados_conf_set`,
  `rados_connect` (returns `-110`) and `rados_shutdown` work. The process goes from 8 to 28 loaded objects.
- Static TLS: no library outside glibc has `DF_STATIC_TLS`. `libceph-common` has a 6235-byte TLS segment and
  `librados` a 1987-byte one, both dynamic. All `PT_TLS` segments of the release process, including the
  executable's, sum to 10932 bytes.
- No `tcmalloc`, `jemalloc`, or `libprofiler` among the dependencies of `librados.so.2`.

### 3.2 Exported symbols and allocator

The glibc release harness exports 75 symbols despite `--no-export-dynamic`: the linker exports what the shared
libraries on the link line also refer to, and `malloc.cpp` marks its functions with default visibility. They are
`malloc`, `free`, `calloc`, `realloc`, `posix_memalign`, `aligned_alloc`, `memalign` and related functions, and the
`glibc-compatibility` replacements. No `_Unwind_*`, `operator new`, `je_*`, or `dl_iterate_phdr` is exported.

`LD_DEBUG=bindings` shows these symbols of the loaded libraries bound to the executable: `malloc`, `calloc`,
`realloc`, `free`, `posix_memalign`, `aligned_alloc`, `clock_gettime`, `eventfd`, `pthread_mutex_lock`,
`pthread_mutex_unlock`, `pthread_getname_np`, `pthread_setname_np`, `memchr`, `strlen`, `pipe2`, `splice`,
`explicit_bzero`, `utimensat`, and, from `libstdc++`, `__cxa_thread_atexit_impl`.

Consequences:

- Memory allocated inside `librados` is jemalloc memory, and allocation and release agree in the whole process.
- It **is** counted in `total_memory_tracker` (release: 19960 bytes before `dlopen`, 1893080 after one failed
  connect and shutdown). Allocations through `malloc` are counted but never refused. Under ASan they go to the ASan
  allocator and are not counted.
- `thread_local` destructors of `libstdc++` code are registered with the `__cxa_thread_atexit_impl` of
  `contrib/llvm-project/libcxxabi/src/cxa_thread_atexit.cpp`, which ignores the library handle. That is acceptable
  only because `librados` is never `dlclose`d. The comment in that file ("we don't use thread-local objects from
  different DSO") stops being true.
- `RTLD_DEEPBIND` must not be used: it would give the libraries a second allocator for some of these calls.

### 3.3 `updatePHDRCache` and stack unwinding

A `SIGPROF` timer interrupts a thread blocked in `rados_connect`; the handler calls `unw_backtrace`, as the query
profiler does.

- With `updatePHDRCache` after `dlopen`: 12 frames in release, from `libc` through
  `libceph-common` (`MonClient::authenticate`, `MonClient::get_monmap_and_config`) and `librados` back into the
  executable's thread function and `libc`.
- Without it (control): 6 frames; the sample ends before the first `librados` frame.
- **`SymbolIndex` is a second snapshot.** `DB::SymbolIndex::instance` is built once. If it is built before the
  `dlopen`, as in a running server, it knows none of the three `librados` / `libceph-common` frames (0 of 3), so
  they cannot be symbolized. Built after, it knows all of them.
- **Under ASan, `updatePHDRCache` is also needed for LeakSanitizer.** The statically linked runtime walks the same
  cached `dl_iterate_phdr`. Without the refresh it reports 74116 bytes of `librados` allocations as leaked
  (control); with it there is no report.

### 3.4 Exceptions

A small library built like `librados` (system g++, `libstdc++`, `libgcc_s`; `foreign_fixture.cpp`) gives controlled
cases, because the C API offers no way to make real `librados` frames carry an exception without a cluster.

| Case | With `updatePHDRCache` | Without |
|------|------------------------|---------|
| Throw and catch in ClickHouse code, any thread, after `dlopen` | caught | caught |
| Throw and catch inside the `libstdc++` library | caught | caught |
| Our exception through a foreign frame with no personality routine | caught | `std::terminate` |
| Our exception through a foreign C++ frame with a destructor | release: `SIGSEGV` or `SIGABRT`; ASan: `SIGABRT` or `DEADLYSIGNAL` `SEGV` | `std::terminate` |

- The warning in `base/base/phdr_cache.h` applies to exceptions unwound by ClickHouse's unwinder. Exceptions that
  stay inside the loaded libraries use `libgcc_s` and do not depend on the cache.
- The last row cannot be fixed by the cache. The debugger shows `_Unwind_RaiseException` of the executable's
  `libunwind` calling `__gxx_personality_v0` of `libstdc++`, which crashes reading that context with `libgcc_s`
  accessors. `librados` is C++ inside, so **no exception may ever leave a function that `librados` calls**: aio
  completion callbacks, log callbacks, and any other callback must be `noexcept`.
- Real `librados` error paths (missing configuration file, unknown option, bad value, no monitor) return error codes
  and do not terminate the process.

## 4. Requirements for `P1R.3` and later

1. Compile the `rados` backend as supported only when `USE_MUSL` is off. CI needs a glibc release and a glibc ASan
   build for every `rados` job (`P1R.2`, `P3.3`).
2. Call `updatePHDRCache` after `dlopen`, never `dlclose`, never `RTLD_DEEPBIND`.
3. Make `SymbolIndex` see the libraries loaded later: either add a reload or load `librados` before the first
   `SymbolIndex::instance`. Neither exists today.
4. `libceph-common` calls `dlopen` itself (plugins). None was loaded up to a failed connect. With a real cluster,
   check which objects appear after connect and the first I/O, and refresh the cache and the symbol index then.
5. Every callback handed to `librados` is `noexcept`.
6. Update the comments in `CMakeLists.txt`, `base/base/phdr_cache.h`, and `cxa_thread_atexit.cpp`.

## 5. Not established here

- aarch64: verified at the `P1R` exit (2026-12-30), section 7.
- The RADOS integration and stateless suites under a `glibc` ASan build: verified at the `P1R` exit (2026-12-30), section 9. (The full `SharedCatalogMergeTree` stateless suite on `rados` as a CI job remains `P3.3`.)
- Anything that needs a cluster: aio and finisher threads, I/O paths, plugins loaded after connect, long-run
  stability, behaviour of `MemoryTracker` sampling on `librados` threads.
- The `SymbolIndex` result was measured on the index itself, not through `system.trace_log` of a server.
- The fatal-signal handler was not exercised; it unwinds with the same `libunwind`.
- UBSan and debug builds.

## 6. Full `clickhouse` binary of a `-DUSE_MUSL=OFF` build (follow-up, 2026-12-05)

Built `ninja clickhouse` from commit `608e0fd27ea` (project tip at that time plus the spike), x86_64, `Release`,
`-DUSE_MUSL=OFF -DENABLE_THINLTO=0 -DENABLE_RUST=OFF`, clang-23, with the memory settings of the project (2 compile
jobs, 1 link job). Result: a dynamically linked PIE (`ld-linux-x86-64.so.2`), 755 MB, `NEEDED`: `librt`, `libpthread`,
`libc`, `libm`, `libdl` only; `BIND_NOW`, `NOOPEN`.

`nm -D --defined-only` lists **108** symbols (harness: 75). All 75 harness symbols are also exported by
the full binary, including `malloc`, `free`, `calloc`, `realloc`, `posix_memalign`, `aligned_alloc`, `memalign`,
`malloc_usable_size`, the `__libc_*` allocator aliases and `__cxa_thread_atexit_impl`. No `_Unwind_*`, `operator new`,
`je_*` or `dl_iterate_phdr` is exported, as in the harness. So the allocator finding of `P1R.1` holds for the real
binary: `librados` shares ClickHouse's jemalloc, and the check "exports no `malloc`" fails as written, by design.

Exported only by the full binary (33): `accept4 backtrace clock_getres dlclose dlerror dlmopen dlopen dup3 epoll_create epoll_create1 epoll_ctl epoll_pwait epoll_wait fallocate fallocate64 futimens getentropy glob globfree inotify_add_watch inotify_init inotify_init1 inotify_rm_watch mkstemps pwritev pwritev64 recvmmsg secure_getenv sendmmsg strsignal timerfd_create timerfd_gettime timerfd_settime`.
Most are `glibc-compatibility` replacements of newer libc functions (`epoll_*`, `inotify_*`, `timerfd_*`, `glob`, ...)
that the shared libraries on the harness link line did not refer to. They have no effect on `librados`, with
**one exception that matters**:

### 6.1 The real binary overrides `dlopen`: `librados` cannot be loaded as built

`dlopen`, `dlmopen`, `dlclose` and `dlerror` are in the export list. `programs/main.cpp` (and the same guard in
`programs/keeper/keeper_main.cpp`) defines them for every build that is not `USE_MUSL`, `USE_OPENSSL_FIPS` or `USE_GPU`,
with default visibility so that libc and every loaded library bind to them: `dlopen` and `dlmopen` return `nullptr`,
`dlclose` returns 0, `dlerror` returns "ClickHouse does not allow dynamic library loading". The disassembly of the
exported `dlopen` is `xor eax,eax; ret`. The harness does not link `main.cpp`, which is why `P1R.1` did not see it.

Consequences:

- In a `-DUSE_MUSL=OFF` binary built as is, `dlopen("librados.so.2")` fails, and so does the `dlopen` of plugins that
  `libceph-common` does by itself, because the stub is exported and wins the symbol binding.
- The stub must be disabled in a build that has the `rados` disk, by adding the `rados` build option to the guard
  at both places (the same way `USE_OPENSSL_FIPS` and `USE_GPU` do). `-DUSE_MUSL=OFF` alone is not enough. This
  belongs to `P1R.3` (build option, `SUPPORT_IS_DISABLED` when it is off) and is recorded in its plan row.
- `checkHarmfulEnvironment` (`src/Common/EnvironmentChecks.cpp`) clears `LD_LIBRARY_PATH` and `LD_PRELOAD` and
  re-executes the binary. A `librados.so.2` outside the default loader path must be found through `ldconfig` or an
  absolute path in the disk configuration, not through `LD_LIBRARY_PATH`.
- `-z nodlopen` (`NOOPEN`) only forbids loading the executable itself, and does not matter here.
- Only `dlopen`, `dlmopen`, and `dlerror` may be lifted in `USE_RADOS` builds; **`dlclose` must stay a no-op**
  (`return 0`), and `updatePHDRCache` must run again on process exit (`programs/main.cpp`,
  `programs/keeper/keeper_main.cpp`, `base/base/safeExit.cpp`). Once `dlopen` is enabled process-wide, bundled
  libraries such as `aws-c-common` load optional libraries (`libnuma.so.1`) and call `dlclose` at shutdown,
  which otherwise unmaps program headers cached in `phdr_cache` and faults LeakSanitizer or the unwinder
  (section 9).

### 6.2 Thread-local storage

The executable has a `PT_TLS` segment of 48112 bytes in memory (the harness: 10932 bytes of all segments). `librados`
and `libceph-common` have no `DF_STATIC_TLS` (section 3.1), so they use dynamic TLS and do not draw on the static TLS
surplus of glibc. The result of section 3.1 therefore stands. It was not run by loading `librados` into the full
binary, which is impossible until the stub of 6.1 is lifted.

## 7. aarch64 load-time checks (`P1R` exit, 2026-12-30)

Run natively on an `aarch64` Linux VM (`ch-ceph-arm`, `t2a-standard-16`, 16 Ampere Altra Neoverse-N1 cores,
62 GiB RAM, Linux `7.0.0-1022-gcp` `aarch64`, `clang-23` `23.1.8`), building `librados_spike` in the three
configurations (`glibc` `Release` with `-DUSE_MUSL=OFF`, `glibc` `RelWithDebInfo` with
`-DUSE_MUSL=OFF -DSANITIZE=address`, and default `musl` `Release`) and running
`utils/librados-spike/run.sh build_spike_rel build_spike_asan build_spike_musl` against both the host Ubuntu
24.04 package (`librados2` `19.2.3`, Squid) and the minimum supported Ceph release (`librados2` `18.2.8`, Reef,
inside `quay.io/ceph/ceph:v18.2.8` on the same `aarch64` host). **61 checks passed, 0 failed** in both
environments:

| Check | Squid `19.2.3` (Ubuntu 24.04, `glibc` 2.39, `g++` 13.3.0) | Reef `18.2.8` (EL9 container, `glibc` 2.34, `g++` 11.5.0) |
|---|---|---|
| Default `musl` `dlopen` | fails (`Dynamic loading not supported`) | fails (`Dynamic loading not supported`) |
| `glibc` release & ASan `dlopen`, `rados_version` | works (`3.0.0`), `8` → `27` objects | works (`3.0.0`), `8` → `39` objects |
| `tcmalloc` / `jemalloc` / `libprofiler` in `ldd` | none | none |
| Static TLS (`DF_STATIC_TLS` outside `glibc`) | `0` (`libceph-common.so.2` `PT_TLS=0x185c`, `librados.so.2` `PT_TLS=0x7bc`; sum `11,316` B rel / `8,948` B ASan) | `0` (`libceph-common.so.2` `PT_TLS=0x1818`, `librados.so.2` `PT_TLS=0x7b0`; sum `11,594` B rel / `9,226` B ASan) |
| Exported symbols & allocator binding | `75` symbols; `librados`, `libceph-common`, `libstdc++` `malloc`/`free` bind to executable | `75` symbols; `librados`, `libceph-common`, `libstdc++` `malloc`/`free` bind to executable |
| `total_memory_tracker` (release) | `19,784` B before `dlopen` → `1,960,344` B after failed connect | `19,784` B before `dlopen` → `1,979,552` B after failed connect |
| `SIGPROF` unwinding + `SymbolIndex` after `dlopen` | `11` frames rel / `12` ASan, `4` in `librados`/`libceph-common`, `4 of 4` in `SymbolIndex` (`0 of 4` before `dlopen`; truncated to `4` frames without `updatePHDRCache`) | `11` frames rel / `12` ASan, `4` in `librados`/`libceph-common`, `4 of 4` in `SymbolIndex` (`0 of 4` before `dlopen`; truncated to `4` frames without `updatePHDRCache`) |
| ASan LeakSanitizer with / without `updatePHDRCache` | `0` leaks with refresh; `74,116` B in `21` allocations without refresh (control) | `0` leaks with refresh; `93,510` B in `462` allocations without refresh (control) |
| Exceptions & mixed-unwinder cleanup control | ClickHouse & internal `libstdc++` exceptions caught; throw across `libstdc++` cleanup kills process and is never caught | ClickHouse & internal `libstdc++` exceptions caught; throw across `libstdc++` cleanup kills process and is never caught |

- **Architecture note on the mixed-unwinder cleanup control.** When `__gxx_personality_v0` (`libstdc++`) reads
  LLVM `libunwind`'s `unw_cursor_t` through `libgcc_s` `_Unwind_Context` accessors on `aarch64`, the misaligned
  slots contain ASLR-dependent values: depending on address layout and `libstdc++` build, it either faults with
  `SIGSEGV` (exit `139` in release, or exit `1` with `AddressSanitizer: SEGV` under ASan's `DEADLYSIGNAL`
  handler) or reaches `std::terminate` (`SIGABRT`, exit `134` in release or ASan). `utils/librados-spike/run.sh`
  checks for those fatal signal exits on `aarch64` (verified with a negative control replacing `cleanup` with
  `plain`, which exits `0` and reports `4` failures).
- **Full `aarch64` `clickhouse` binary.** Built in `build_asan` (`-DUSE_MUSL=OFF -DENABLE_RADOS=1
  -DCMAKE_BUILD_TYPE=RelWithDebInfo -DSANITIZE=address`): dynamically linked PIE (`ld-linux-aarch64.so.1`),
  `NEEDED` `librt.so.1`, `libpthread.so.0`, `libc.so.6`, `ld-linux-aarch64.so.1`, `libm.so.6`, `libdl.so.2`;
  `BIND_NOW`, `NOOPEN`; `PT_TLS` `memsz = 0x5ef0` (`24,304` bytes). With the section 6.1 / section 9 fix applied,
  it exports strong `T dlclose` (no-op) and weak `W dlopen` (ASan interceptor forwarding to `libdl`), with no
  `dlmopen` or `dlerror` stub.

## 8. Open librados items (`P1R.4`, 2026-12-06)

Written result of plan item `P1R.4`: the four open librados items of design sections 4.2, 4.6, 4.7 and 5.3/5.15,
verified against a live cluster. All four hold on Reef; the design is unchanged. **113 checks passed, 0 failed.**

### 8.1 Setup

- Cluster: the single-host Ceph of `P1R.2` (`clickhouse/ceph-single-host`, `quay.io/ceph/ceph:v18.2.8`), Reef 18.2.8,
  `librados2-18.2.8-0.el9`, one BlueStore OSD, the `clickhouse-data` and `clickhouse-meta` pools of design section 4.3,
  plus a throwaway pool with a `max_bytes` quota of 1 MiB for the full-pool test.
- Harness: `utils/rados-verify/rados_verify.c`, built in-tree with `-DENABLE_RADOS_VERIFY=1` (plain C, links only
  libc and libdl). Like `RadosAPI` it `dlopen`s `librados.so.2` and resolves every symbol with `dlsym`, so the same
  binary runs inside the cluster's container against the cluster's own Reef library. The needed declarations beyond
  the `P1R.3` subset are copied from `src/include/rados/librados.h` and `rados_types.h` of Ceph v18.2.8 into the
  harness; `P1R.5`, `P1R.6`, `P1R.13` and `P1R.14` move the ones they need into `contrib/librados-headers/`.
- Run: `utils/rados-verify/run.sh build p1r4-ceph` (creates the quota pool, copies the binary in, runs it, deletes
  the pool). Everything the harness creates has the `p1r4/` prefix or lives in the throwaway pool.
- Break-check: with one listing expectation inverted, the harness reported 3 FAILs and exited 1 (reverted, not
  committed). The full-pool checks also failed as designed while the quota propagation was still being worked out
  (section 8.3).

### 8.2 `LIBRADOS_OPERATION_FULL_TRY` on writes and removals (design section 4.7)

On a pool over its quota:

- A write with `LIBRADOS_OPERATION_FULL_TRY` fails fast: `-EDQUOT` (-122) after 20 x 64 KiB on a 1 MiB quota, the
  failing write took 3 ms. **Confirmed.**
- The same write **without** the flag blocks (still incomplete after 3 s). **Confirmed** — the flag is what turns
  a full pool into `NOT_ENOUGH_SPACE` instead of a hang.
- A removal **with** the flag succeeds on the full pool (returned 0; the object is gone). **Confirmed.**
- A removal **without** the flag blocks on the full pool (still incomplete after 3 s, cancelled). **Confirmed** —
  garbage collection must issue removals with the flag, exactly as section 4.7 says.
- After removing objects below the quota, writes with the flag succeed again.

One operational note: the OSD enforces the quota against its usage statistics, which lag a few seconds, so a fast
writer overshoots a small quota before it trips, and the first write after freeing space can still see the pool as
full. `P1R.8` owns the `NOT_ENOUGH_SPACE` mapping and should expect both `-EDQUOT` and `-ENOSPC` and this lag.

### 8.3 `rados_object_list_slice` with `LIBRADOS_ALL_NSPACES` (design section 4.6)

**Confirmed: slicing honours `LIBRADOS_ALL_NSPACES`.** 11 objects in two namespaces and the default namespace were
listed with the ioctx namespace set to `LIBRADOS_ALL_NSPACES` (`"\001"`, `rados_types.h`), sliced into 1, 4 and 16
PG slices with `rados_object_list_slice`: every slice set was complete and free of duplicates, and a listing of one
namespace returned only that namespace. One sliced pool-wide scan per PG slice set (the orphan scan of section 5.6)
works as designed; the fallback of one scan per namespace is not needed.

Two API pitfalls for `P1R.7`:

- `rados_object_list_slice` dereferences `*split_start` / `*split_finish` unconditionally
  (`librados_c.cc`): the output cursors must already exist (`rados_object_list_begin` / `rados_object_list_end`),
  passing uninitialised cursors segfaults inside librados.
- The batched `rados_object_list(io, start, finish, ...)` idiom of `src/test/librados/list.cc` iterates a slice
  directly between two cursors; driving `rados_nobjects_list_*` with `seek_cursor` overruns slice boundaries.

### 8.4 Omap C symbols on Reef (design sections 5.3 and 5.15)

**All present and working on Reef 18.2.8** (`nm -D` and `dlsym`): `rados_write_op_omap_set2`,
`rados_read_op_omap_get_vals2`, `rados_read_op_omap_get_vals_by_keys2`, `rados_write_op_omap_cmp` (and the iteration
pair `rados_omap_get_next2` / `rados_omap_get_end`). Functional results on the meta pool:

- one write operation with `omap_set2` writes all 3 keys atomically (the manifest write of section 5.3);
- `omap_get_vals2` with `max_return = 1` paginates through all keys in key order (the OSD-side cap of section 5.3);
- `omap_get_vals_by_keys2` returns exactly the requested keys with their values (part loading of selected files);
- `omap_cmp` with `LIBRADOS_CMPXATTR_OP_EQ` passes with the current value and fails the whole operation with
  `-ECANCELED` (-125) on a stale value (the `gc_state` compare-and-set of section 5.15).

One API pitfall: `rados_omap_get_next2` returns pointers **into** the iterator, valid only until
`rados_omap_get_end`; they must never be freed by the caller (unlike the old `rados_omap_get_next`). `P1R.13` and
`P1R.14` must copy what they keep.

### 8.5 `rados_aio_cancel` availability (design section 4.2)

**Present on Reef 18.2.8** (`nm -D`, `dlsym`) and working: it cancelled the genuinely blocked asynchronous write of
section 8.2 (returned 0) and the completion was released cleanly. The load-time check of `RadosAPI` can treat it as
required on the minimum release; the reaper of `P1R.6` still exists for completions that finish after cancellation.

## 9. ASan run of the RADOS tests (`P1R` exit, 2026-12-30)

Built `clickhouse` and `unit_tests_dbms` in a `glibc` ASan + LeakSanitizer configuration (`-DUSE_MUSL=OFF
-DENABLE_RADOS=1 -DCMAKE_BUILD_TYPE=RelWithDebInfo -DSANITIZE=address -DENABLE_THINLTO=0 -DENABLE_RUST=OFF`,
`clang-23` `23.1.8`, default sanitizer options with LeakSanitizer enabled) on `ch-ceph-arm` (`aarch64`, Ubuntu
24.04, host `librados2` `19.2.3-0ubuntu0.24.04.3`).

- **Ceph container image on 52-bit VA `aarch64` kernels.** On `ch-ceph-arm`'s `7.0.0-1022-gcp` `aarch64` kernel
  (52-bit user virtual addresses), EL9 `libtcmalloc.so.4` inside `quay.io/ceph/ceph:v18.2.8` faults during
  `ceph-osd --mkfs`. Building `clickhouse/ceph-single-host` from Ceph Squid `quay.io/ceph/ceph:v19.2.3` runs
  cleanly on 52-bit VA `aarch64` kernels (while `librados2-18.2.8-0.el9.aarch64` itself was verified in section
  7). Two Squid CLI output differences in `06512_scmt_rados_check_table` were adjusted (`ceph auth caps` prints
  the updated entity stanza to stdout, and `ceph tell osd.0 status` formats `"newest_map"` as a quoted JSON
  string).
- **Two real defects uncovered by ASan + LeakSanitizer and fixed:**
  1. **`DB::SymbolIndex::reload` leaked superseded indices (`src/Common/SymbolIndex.cpp`).** `RadosAPI` reloads
     `SymbolIndex` once after `dlopen("librados.so.2")` and a second time after `rados_connect` loads Ceph
     plugins (`libceph_crypto_openssl.so`, compressor/EC plugins). The first reload replaced the initial index
     (still rooted in a function-local static), and the second reload overwrote `initialized_instance`, leaving
     the intermediate `SymbolIndex` (`~51.4` MB in `156` allocations) unreachable at exit. Superseded pointers
     are now appended to a trivially destructible static linked list (`retired_instances`) under `build_mutex`.
     Covered by `SymbolIndexDeathTest.ReloadTwiceKeepsSupersededIndexReachable`.
  2. **`dlclose` of `libnuma.so.1` by `aws-c-common` invalidated `phdr_cache` (`programs/main.cpp`,
     `programs/keeper/keeper_main.cpp`, `base/base/safeExit.cpp`).** Lifting the `dlopen` stub in `USE_RADOS`
     builds also lifted the no-op `dlclose` stub. Whenever S3 (`S3::ClientFactory`) initialized `aws-c-common`,
     it loaded `libnuma.so.1` via `dlopen`, `RadosAPI::refreshLoadedObjects` cached `libnuma.so.1`'s `dlpi_phdr`
     in `phdr_cache`, and `ClientFactory::~ClientFactory` called `Aws::ShutdownAPI` → `dlclose` at shutdown,
     unmapping `libnuma.so.1` and faulting LeakSanitizer (`SIGSEGV` in `__lsan::ProcessGlobalRegionsCallback`;
     any unwinder walk after `dlclose` in release builds would fault on the same dangling entry). `USE_RADOS`
     builds now keep `dlclose` as an exported no-op (`return 0`) and call `updatePHDRCache` on exit (`SCOPE_EXIT`
     in `main` and before `__lsan_do_leak_check` in `safeExit`) so optional libraries loaded after the last
     `RadosAPI::refreshLoadedObjects` call have their `.data`/`.bss` roots scanned too. Covered by stateless
     test `06525_rados_s3_dlclose_phdr_cache` (both initialization orders).
- **Clean test results on the rebuilt `glibc` ASan binary:**
  - `tests/integration/test_rados_disk/test.py`: **11 passed, 0 failed** (`244.89` s), zero ASan, LeakSanitizer,
    or fatal log entries across all server instances.
  - Object storage conformance (`05977_object_storage_conformance_s3`,
    `05978_object_storage_conformance_local_blob_storage`, `05979_object_storage_conformance_rados`,
    `--test-runs 3` with randomized settings, unmodified `tests/config/install.sh --rados --no-azure`):
    **9 passed, 0 failed**.
  - All `21` `P1R` and `P3.1` `rados` stateless tests (`05966`–`05976`, `06318`, `06374`, `06375`, `06392`,
    `06393`, `06510`–`06512`, `06514`, `06525`, `--test-runs 3` with randomized settings): **60 passed, 3
    skipped** (`05970_rados_disk_librados_symbols` is tagged `no-asan`), **0 failed**.
  - `SymbolIndex` stateless tests (`02420`, `02911`, `03150` × 2, `03642`, `04040`, `06135`, `--test-runs 3`
    with randomized settings): **9 passed, 12 skipped** (`no-asan` / `use-xray`), **0 failed**.
  - Graceful `SIGTERM` shutdown of `clickhouse-server` after the stateless batches: **exit code `0`**, zero ASan
    or LeakSanitizer reports.
  - `unit_tests_dbms` (`src/Common` gtest suites, including `SymbolIndex*`, `SymbolIndexDeathTest*`, and
    `SanitizerDeathTest*`): **1,064 passed, 4 skipped, 0 failed** across `181` suites.
