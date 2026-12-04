/// P1R.1 load-time spike: loads the distribution's `librados.so.2` with `dlopen` into a binary that is linked like
/// the main `clickhouse` binary (static libc++ and libunwind, jemalloc, `--no-export-dynamic`, the cached
/// `dl_iterate_phdr` of `base/base/phdr_cache.cpp`) and checks what design section 4.2 says is unverified.

#include <base/phdr_cache.h>
#include <Common/MemoryTracker.h>
#include <Common/SymbolIndex.h>

#include <libunwind.h>

#include <dlfcn.h>
#include <link.h>
#include <pthread.h>
#include <signal.h>
#include <sys/syscall.h>
#include <time.h>
#include <unistd.h>

#include <atomic>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <stdexcept>
#include <string>
#include <thread>

/// `sa_handler` is a macro over a union member in both libcs.
#pragma clang diagnostic ignored "-Wdisabled-macro-expansion"

namespace
{

using rados_t = void *;
using RadosCreate = int (*)(rados_t *, const char *);
using RadosConfSet = int (*)(rados_t, const char *, const char *);
using RadosConfReadFile = int (*)(rados_t, const char *);
using RadosConnect = int (*)(rados_t);
using RadosShutdown = void (*)(rados_t);
using RadosVersion = void (*)(int *, int *, int *);

void * handle = nullptr;

template <typename F>
F sym(const char * name)
{
    void * p = dlsym(handle, name);
    if (!p)
        throw std::runtime_error(std::string("missing symbol ") + name);
    return reinterpret_cast<F>(p);
}

bool isRadosFrame(const char * path)
{
    return path && (strstr(path, "/librados.so") || strstr(path, "/libceph-common.so"));
}

/// `dladdr` names the main executable by `argv[0]`.
const char * executable_name = nullptr;

bool isExecutableFrame(const char * path)
{
    return path && strcmp(path, executable_name) == 0;
}

int countObjects()
{
    int count = 0;
    dl_iterate_phdr(
        [](dl_phdr_info *, size_t, void * data) -> int
        {
            ++*static_cast<int *>(data);
            return 0;
        },
        &count);
    return count;
}

/// Load the library; the caller decides whether the PHDR cache is refreshed afterwards.
bool load(bool refresh_cache)
{
    handle = dlopen("librados.so.2", RTLD_NOW | RTLD_LOCAL);
    if (!handle)
    {
        printf("dlopen FAILED: %s\n", dlerror());
        return false;
    }
    printf("dlopen OK\n");
    if (refresh_cache)
    {
        updatePHDRCache();
        printf("updatePHDRCache called after dlopen\n");
    }
    else
        printf("updatePHDRCache NOT called after dlopen\n");
    return true;
}

rados_t makeCluster(int timeout_sec)
{
    rados_t cluster = nullptr;
    int rc = sym<RadosCreate>("rados_create")(&cluster, "admin");
    printf("rados_create rc=%d\n", rc);
    auto conf_set = sym<RadosConfSet>("rados_conf_set");
    /// Nothing listens on port 1: rados_connect blocks inside librados for the whole timeout.
    printf("conf_set mon_host rc=%d\n", conf_set(cluster, "mon_host", "127.0.0.1:1"));
    printf("conf_set client_mount_timeout rc=%d\n", conf_set(cluster, "client_mount_timeout", std::to_string(timeout_sec).c_str()));
    conf_set(cluster, "keyring", "/dev/null");
    conf_set(cluster, "log_to_stderr", "false");
    return cluster;
}

int cmdInfo()
{
    updatePHDRCache(); /// as `main` does at startup, before the dlopen
    printf("hasAsyncSignalSafeUnwind before dlopen: %d\n", hasAsyncSignalSafeUnwind());

    Int64 tracked_before = total_memory_tracker.get();
    int objects_before = countObjects();
    if (!load(true))
        return 1;

    int maj = 0, min = 0, ext = 0;
    sym<RadosVersion>("rados_version")(&maj, &min, &ext);
    printf("rados_version: %d.%d.%d\n", maj, min, ext);

    /// Loaded objects, with their TLS blocks.
    size_t total_tls = 0;
    dl_iterate_phdr(
        [](dl_phdr_info * info, size_t, void * data) -> int
        {
            size_t tls = 0;
            for (int i = 0; i < info->dlpi_phnum; ++i)
                if (info->dlpi_phdr[i].p_type == PT_TLS)
                    tls = info->dlpi_phdr[i].p_memsz;
            const char * n = info->dlpi_name && *info->dlpi_name ? info->dlpi_name : "(main)";
            printf("  object %-70s tls_modid=%zu tls_memsz=%zu\n", n, info->dlpi_tls_modid, tls);
            *static_cast<size_t *>(data) += tls;
            return 0;
        },
        &total_tls);
    printf("sum of PT_TLS memsz over all loaded objects: %zu bytes\n", total_tls);
    printf("objects: %d before dlopen, %d after dlopen + updatePHDRCache\n", objects_before, countObjects());

    /// Allocator binding.
    void * default_malloc = dlsym(RTLD_DEFAULT, "malloc");
    void * libc_malloc = dlsym(dlopen("libc.so.6", RTLD_NOW | RTLD_NOLOAD), "malloc");
    Dl_info di{};
    dladdr(default_malloc, &di);
    printf("dlsym(RTLD_DEFAULT, malloc) = %p in %s; libc malloc = %p; same=%d\n", default_malloc, di.dli_fname, libc_malloc, default_malloc == libc_malloc);
    printf("dlsym(RTLD_DEFAULT, tc_malloc) = %p; dlsym(RTLD_DEFAULT, je_malloc) = %p; dlsym(RTLD_DEFAULT, mallctl) = %p\n",
           dlsym(RTLD_DEFAULT, "tc_malloc"), dlsym(RTLD_DEFAULT, "je_malloc"), dlsym(RTLD_DEFAULT, "mallctl"));
    printf("RESULT process-wide malloc is the executable's: %d\n", isExecutableFrame(di.dli_fname));

    /// A blocking call which starts the client threads, to see what is loaded lazily and what is accounted.
    rados_t cluster = makeCluster(1);
    printf("rados_connect rc=%d (expected failure: no cluster)\n", sym<RadosConnect>("rados_connect")(cluster));
    sym<RadosShutdown>("rados_shutdown")(cluster);
    updatePHDRCache();
    printf("objects after rados_connect + updatePHDRCache: %d\n", countObjects());
    printf("total_memory_tracker: %lld bytes before dlopen, %lld after use\n",
           static_cast<long long>(tracked_before), static_cast<long long>(total_memory_tracker.get()));
    return 0;
}

/// Frames recorded by the profiler signal handler.
constexpr int max_frames = 128;
void * frames[max_frames];
std::atomic<int> frame_count{0};
std::atomic<int> samples{0};

void profilerHandler(int)
{
    void * local[max_frames];
    int n = unw_backtrace(local, max_frames);
    /// Keep the deepest sample (most frames) for reporting.
    if (n > frame_count.load())
    {
        memcpy(frames, local, sizeof(void *) * n);
        frame_count.store(n);
    }
    ++samples;
}

struct ConnectArgs
{
    rados_t cluster;
    RadosConnect connect;
    int rc = 0;
    std::atomic<pid_t> tid{0};
};

void * connectThread(void * p)
{
    auto * a = static_cast<ConnectArgs *>(p);
    a->tid = static_cast<pid_t>(syscall(SYS_gettid));
    a->rc = a->connect(a->cluster);
    return nullptr;
}

/// Profiler: SIGPROF-style timer signal delivered to a thread blocked in rados_connect; the handler unwinds.
int cmdProfiler(bool refresh_cache, bool early_symbols)
{
    updatePHDRCache(); /// startup cache, before dlopen
    if (early_symbols)
    {
        DB::SymbolIndex::instance(); /// the server builds the index long before a disk is created
        printf("SymbolIndex built before dlopen\n");
    }
    if (!load(refresh_cache))
        return 1;

    rados_t cluster = makeCluster(4);
    ConnectArgs args{cluster, sym<RadosConnect>("rados_connect"), 0, {}};

    struct sigaction sa{};
    sa.sa_handler = profilerHandler;
    sigemptyset(&sa.sa_mask);
    sa.sa_flags = SA_RESTART;
    sigaction(SIGPROF, &sa, nullptr);

    pthread_t th;
    pthread_create(&th, nullptr, connectThread, &args);
    while (!args.tid.load())
        std::this_thread::yield();

    timer_t timer;
    sigevent sev{};
    sev.sigev_notify = SIGEV_THREAD_ID;
    sev.sigev_signo = SIGPROF;
    #if defined(USE_MUSL)
    sev.sigev_notify_thread_id = args.tid.load();
#else
    sev._sigev_un._tid = args.tid.load();
#endif
    timer_create(CLOCK_MONOTONIC, &sev, &timer);
    itimerspec its{};
    its.it_interval.tv_nsec = 20 * 1000 * 1000;
    its.it_value.tv_nsec = 500 * 1000 * 1000;
    timer_settime(timer, 0, &its, nullptr);

    pthread_join(th, nullptr);
    timer_delete(timer);
    printf("rados_connect rc=%d (expected failure: no cluster), samples=%d\n", args.rc, samples.load());

    /// The sample is complete if unwinding goes into `librados` and comes out again into `connectThread`.
    int rados = 0;
    int rados_in_index = 0;
    int last_rados = -1;
    bool exe_after_rados = false;
    for (int i = 0; i < frame_count.load(); ++i)
    {
        Dl_info di{};
        const char * f = "?";
        if (dladdr(frames[i], &di) && di.dli_fname)
            f = di.dli_fname;
        if (isRadosFrame(f))
        {
            ++rados;
            if (DB::SymbolIndex::instance().findObject(frames[i]))
                ++rados_in_index;
            last_rados = i;
            exe_after_rados = false;
        }
        else if (last_rados >= 0 && isExecutableFrame(f))
            exe_after_rados = true;
        printf("  #%-2d %p %s %s\n", i, frames[i], f, di.dli_sname ? di.dli_sname : "");
    }
    printf("RESULT deepest sample: %d frames, %d in librados/libceph-common, unwound through them into the executable: %d\n",
           frame_count.load(), rados, exe_after_rados);
    printf("RESULT librados/libceph-common frames known to SymbolIndex: %d of %d\n", rados_in_index, rados);
    sym<RadosShutdown>("rados_shutdown")(cluster);
    return 0;
}

/// The fixture is built by `run.sh` with the system compiler against `libstdc++`, like `librados` is.
using FixtureInternal = int (*)();
using FixtureCall = void (*)(void (*)(void *), void *);

struct CallbackError : std::runtime_error
{
    CallbackError() : std::runtime_error("thrown by the executable's callback") { }
};

void throwingCallback(void *)
{
    throw CallbackError();
}

/// Exceptions: (1) on our threads after `dlopen`, (2) inside the real `librados`, (3) thrown and caught inside a
/// dlopened `libstdc++` library, (4) our exception propagating through a frame of a dlopened library, with and without
/// a cleanup (that is, a personality routine) in that frame.
int cmdExceptions(bool refresh_cache, const char * fixture_path, const std::string & which)
{
    updatePHDRCache();
    if (!load(refresh_cache))
        return 1;

    try
    {
        throw std::runtime_error("plain exception on the main thread after dlopen");
    }
    catch (const std::exception & e)
    {
        printf("(1) caught: %s\n", e.what());
    }
    std::thread([]
    {
        try
        {
            throw std::logic_error("exception on another thread");
        }
        catch (const std::exception & e)
        {
            printf("(1) caught on a new thread: %s\n", e.what());
        }
    }).join();

    rados_t cluster = makeCluster(1);
    printf("(2) rados_conf_read_file(nonexistent) rc=%d\n", sym<RadosConfReadFile>("rados_conf_read_file")(cluster, "/nonexistent/ceph.conf"));
    printf("(2) rados_conf_set(bad option) rc=%d\n", sym<RadosConfSet>("rados_conf_set")(cluster, "no_such_option_at_all", "x"));
    printf("(2) rados_conf_set(bad value) rc=%d\n", sym<RadosConfSet>("rados_conf_set")(cluster, "client_mount_timeout", "not-a-number"));
    printf("(2) rados_connect(no cluster) rc=%d\n", sym<RadosConnect>("rados_connect")(cluster));
    sym<RadosShutdown>("rados_shutdown")(cluster);

    handle = dlopen(fixture_path, RTLD_NOW | RTLD_LOCAL);
    if (!handle)
    {
        printf("dlopen of the fixture FAILED: %s\n", dlerror());
        return 1;
    }
    if (refresh_cache)
        updatePHDRCache();

    printf("(3) exception thrown and caught inside the libstdc++ fixture: %d\n", sym<FixtureInternal>("fixture_internal_throw")());
    fflush(stdout);

    auto call = sym<FixtureCall>(which == "cleanup" ? "fixture_call_with_cleanup" : "fixture_call_plain");
    try
    {
        call(throwingCallback, nullptr);
    }
    catch (const CallbackError & e)
    {
        printf("(4) RESULT caught across a %s frame of the dlopened library: %s\n", which.c_str(), e.what());
        return 0;
    }
    printf("(4) the callback did not throw\n");
    return 1;
}

}

int main(int argc, char ** argv)
{
    executable_name = argv[0];
    setvbuf(stdout, nullptr, _IOLBF, 0);
    std::string cmd = argc > 1 ? argv[1] : "info";
    std::string last = argv[argc - 1];
    bool no_refresh = last == "--no-refresh";
    try
    {
        if (cmd == "info")
            return cmdInfo();
        if (cmd == "profiler")
            return cmdProfiler(!no_refresh, last == "--early-symbols");
        if (cmd == "exceptions" && argc >= 4)
            return cmdExceptions(!no_refresh, argv[2], argv[3]);
        printf("usage: librados_spike info | profiler [--no-refresh|--early-symbols] | exceptions <fixture.so> plain|cleanup [--no-refresh]\n");
        return 2;
    }
    catch (const std::exception & e)
    {
        printf("FAILED: %s\n", e.what());
        return 1;
    }
}
