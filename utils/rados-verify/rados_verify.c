/// P1R.4: functional verification of the open librados items of design/clickhouse-on-ceph.md against a live
/// Ceph cluster of the minimum release (Reef, 18.2):
///
///   1. `LIBRADOS_OPERATION_FULL_TRY` on writes and removals (section 4.7): on a pool over its quota a write
///      with the flag fails fast with -EDQUOT instead of blocking, a write without the flag blocks (and is then
///      cancelled with `rados_aio_cancel`), and a removal with the flag succeeds on the full pool.
///   2. `rados_object_list_slice` with `LIBRADOS_ALL_NSPACES` (section 4.6): PG slices of one listing over all
///      namespaces are disjoint and their union is the whole object set.
///   3. The omap C symbols of sections 5.3 and 5.15 (`rados_write_op_omap_set2`, `rados_read_op_omap_get_vals2`,
///      `rados_read_op_omap_get_vals_by_keys2`, `rados_write_op_omap_cmp`): present and working, including
///      pagination of `omap_get_vals2` and the compare result of `omap_cmp`.
///   4. `rados_aio_cancel` (section 4.2): present and cancels a genuinely blocked asynchronous operation.
///
/// Like `RadosAPI`, the harness loads `librados.so.2` with `dlopen` and resolves every symbol with `dlsym`,
/// so it links against nothing but libc and libdl and runs inside the cluster's container. The declarations
/// below are copied from `src/include/rados/librados.h` and `src/include/rados/rados_types.h` of Ceph v18.2.8
/// (LGPL-2.1); the ones `RadosAPI` needs later move into `contrib/librados-headers/` by their plan items.
///
/// Usage: rados_verify <ceph.conf> <data pool> <meta pool> <quota pool>
/// The quota pool must exist and have a `max_bytes` quota (see run.sh).

#include <dlfcn.h>
#include <errno.h>
#include <inttypes.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

typedef void * rados_t;
typedef void * rados_ioctx_t;
typedef void * rados_completion_t;
typedef void * rados_write_op_t;
typedef void * rados_read_op_t;
typedef void * rados_list_ctx_t;
typedef void * rados_object_list_cursor;
typedef void * rados_omap_iter_t;
typedef void (*rados_callback_t)(rados_completion_t cb, void * arg);

/// src/include/rados/librados.h of Ceph v18.2.8.
typedef struct
{
    size_t oid_length;
    char * oid;
    size_t nspace_length;
    char * nspace;
    size_t locator_length;
    char * locator;
} rados_object_list_item;

/// src/include/rados/rados_types.h of Ceph v18.2.8.
#define LIBRADOS_ALL_NSPACES "\001"

/// src/include/rados/librados.h of Ceph v18.2.8.
#define LIBRADOS_OPERATION_NOFLAG 0
#define LIBRADOS_OPERATION_FULL_TRY 64
#define LIBRADOS_CREATE_EXCLUSIVE 1
#define LIBRADOS_CMPXATTR_OP_EQ 1

static int failed = 0;

static void check(int condition, const char * what)
{
    printf("%s: %s\n", condition ? "PASS" : "FAIL", what);
    if (!condition)
        ++failed;
}

static void note(const char * what)
{
    printf("NOTE: %s\n", what);
}

/// The function table, filled by dlsym like `RadosAPI::fromResolver`.
static struct
{
    int (*rados_create)(rados_t *, const char *);
    int (*rados_conf_read_file)(rados_t, const char *);
    int (*rados_conf_set)(rados_t, const char *, const char *);
    int (*rados_connect)(rados_t);
    void (*rados_shutdown)(rados_t);
    int (*rados_ioctx_create)(rados_t, const char *, rados_ioctx_t *);
    void (*rados_ioctx_destroy)(rados_ioctx_t);
    void (*rados_ioctx_set_namespace)(rados_ioctx_t, const char *);
    int (*rados_write_full)(rados_ioctx_t, const char *, const char *, size_t);
    int (*rados_remove)(rados_ioctx_t, const char *);
    int (*rados_stat)(rados_ioctx_t, const char *, uint64_t *, time_t *);

    rados_write_op_t (*rados_create_write_op)(void);
    void (*rados_release_write_op)(rados_write_op_t);
    void (*rados_write_op_create)(rados_write_op_t, int, const char *);
    void (*rados_write_op_write_full)(rados_write_op_t, const char *, size_t);
    void (*rados_write_op_remove)(rados_write_op_t);
    int (*rados_write_op_operate)(rados_write_op_t, rados_ioctx_t, const char *, time_t *, int);
    void (*rados_write_op_omap_set2)(rados_write_op_t, char const * const *, char const * const *, const size_t *, const size_t *, size_t);
    void (*rados_write_op_omap_cmp)(rados_write_op_t, const char *, uint8_t, const char *, size_t, int *);

    rados_read_op_t (*rados_create_read_op)(void);
    void (*rados_release_read_op)(rados_read_op_t);
    int (*rados_read_op_operate)(rados_read_op_t, rados_ioctx_t, const char *, int);
    void (*rados_read_op_omap_get_vals2)(rados_read_op_t, const char *, const char *, uint64_t, rados_omap_iter_t *, unsigned char *, int *);
    void (*rados_read_op_omap_get_vals_by_keys2)(rados_read_op_t, char const * const *, size_t, const size_t *, rados_omap_iter_t *, int *);
    int (*rados_omap_get_next2)(rados_omap_iter_t, char **, char **, size_t *, size_t *);
    void (*rados_omap_get_end)(rados_omap_iter_t);

    int (*rados_aio_create_completion)(void *, rados_callback_t, rados_callback_t, rados_completion_t *);
    int (*rados_aio_write)(rados_ioctx_t, const char *, rados_completion_t, const char *, size_t, uint64_t);
    int (*rados_aio_remove)(rados_ioctx_t, const char *, rados_completion_t);
    int (*rados_aio_is_complete)(rados_completion_t);
    int (*rados_aio_wait_for_complete)(rados_completion_t);
    int (*rados_aio_get_return_value)(rados_completion_t);
    void (*rados_aio_release)(rados_completion_t);
    int (*rados_aio_cancel)(rados_ioctx_t, rados_completion_t);

    int (*rados_nobjects_list_open)(rados_ioctx_t, rados_list_ctx_t *);
    void (*rados_nobjects_list_close)(rados_list_ctx_t);
    rados_object_list_cursor (*rados_object_list_begin)(rados_ioctx_t);
    rados_object_list_cursor (*rados_object_list_end)(rados_ioctx_t);
    void (*rados_object_list_cursor_free)(rados_ioctx_t, rados_object_list_cursor);
    int (*rados_object_list_cursor_cmp)(rados_ioctx_t, rados_object_list_cursor, rados_object_list_cursor);
    void (*rados_object_list_slice)(rados_ioctx_t, rados_object_list_cursor, rados_object_list_cursor, size_t, size_t, rados_object_list_cursor *, rados_object_list_cursor *);
    int (*rados_object_list)(rados_ioctx_t, rados_object_list_cursor, rados_object_list_cursor, size_t, const char *, size_t, rados_object_list_item *, rados_object_list_cursor *);
    void (*rados_object_list_free)(size_t, rados_object_list_item *);
} r;

#define RESOLVE_OR_FAIL(name) \
    do \
    { \
        *(void **)(&r.name) = dlsym(handle, #name); \
        char what[256]; \
        snprintf(what, sizeof(what), "dlsym: %s is present", #name); \
        check(r.name != NULL, what); \
    } while (0)

static uint64_t now_ms(void)
{
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * 1000 + (uint64_t)ts.tv_nsec / 1000000;
}

/// The object set of the listing test: "nspace\0oid" pairs, all with the "p1r4/" prefix.
struct entry
{
    char nspace[64];
    char oid[64];
};

static struct entry expected_entries[] = {
    {"p1r4/ns_a", "p1r4/list/a0"}, {"p1r4/ns_a", "p1r4/list/a1"}, {"p1r4/ns_a", "p1r4/list/a2"}, {"p1r4/ns_a", "p1r4/list/a3"},
    {"p1r4/ns_b", "p1r4/list/b0"}, {"p1r4/ns_b", "p1r4/list/b1"}, {"p1r4/ns_b", "p1r4/list/b2"}, {"p1r4/ns_b", "p1r4/list/b3"},
    {"", "p1r4/list/d0"}, {"", "p1r4/list/d1"}, {"", "p1r4/list/d2"},
};
static const size_t num_expected = sizeof(expected_entries) / sizeof(expected_entries[0]);

static int seen_entries[64];
static size_t num_seen = 0;
static size_t unexpected = 0;
static size_t duplicates = 0;

static void seen_reset(void)
{
    num_seen = 0;
    unexpected = 0;
    duplicates = 0;
    memset(seen_entries, 0, sizeof(seen_entries));
}

/// Records one listed object. Anything without the "p1r4/" prefix is foreign to this test and ignored.
/// The strings are not null-terminated; the lengths come from `rados_object_list_item`.
static void seen_add(const char * nspace, size_t nspace_len, const char * oid, size_t oid_len)
{
    if (oid_len < 5 || memcmp(oid, "p1r4/", 5) != 0)
        return;
    for (size_t i = 0; i < num_expected; ++i)
        if (strlen(expected_entries[i].nspace) == nspace_len && memcmp(expected_entries[i].nspace, nspace, nspace_len) == 0
            && strlen(expected_entries[i].oid) == oid_len && memcmp(expected_entries[i].oid, oid, oid_len) == 0)
        {
            if (seen_entries[i])
                ++duplicates;
            else
            {
                seen_entries[i] = 1;
                ++num_seen;
            }
            return;
        }
    ++unexpected;
}

static void check_seen(const char * what)
{
    char buf[256];
    snprintf(buf, sizeof(buf), "%s: all %zu objects listed, none unexpected, none duplicated", what, num_expected);
    check(num_seen == num_expected && unexpected == 0 && duplicates == 0, buf);
    if (num_seen != num_expected || unexpected || duplicates)
        printf("DETAIL: %s: seen=%zu unexpected=%zu duplicates=%zu\n", buf, num_seen, unexpected, duplicates);
}

static rados_t cluster = NULL;
static rados_ioctx_t io = NULL;

/// One full listing pass with the current ioctx namespace, sliced into `m` PG slices, with the batched
/// `rados_object_list` idiom of the Ceph list test (src/test/librados/list.cc of Ceph v18.2.8).
static void list_all(size_t m)
{
    seen_reset();
    rados_object_list_cursor begin = r.rados_object_list_begin(io);
    rados_object_list_cursor end = r.rados_object_list_end(io);
    for (size_t n = 0; n < m; ++n)
    {
        // The output cursors must exist already: the implementation dereferences *split_start / *split_finish
        // unconditionally (librados_c.cc of Ceph v18.2.8).
        rados_object_list_cursor slice_start = r.rados_object_list_begin(io);
        rados_object_list_cursor slice_finish = r.rados_object_list_end(io);
        r.rados_object_list_slice(io, begin, end, n, m, &slice_start, &slice_finish);
        rados_object_list_cursor c = slice_start;
        while (r.rados_object_list_cursor_cmp(io, c, slice_finish) == -1)
        {
            rados_object_list_item results[12];
            memset(results, 0, sizeof(results));
            int count = r.rados_object_list(io, c, slice_finish, 12, NULL, 0, results, &c);
            check(count >= 0, "rados_object_list batch");
            if (count <= 0)
                break;
            for (int i = 0; i < count; ++i)
                seen_add(results[i].nspace_length ? results[i].nspace : "", results[i].nspace_length, results[i].oid,
                    results[i].oid_length);
            r.rados_object_list_free((size_t)count, results);
        }
        r.rados_object_list_cursor_free(io, slice_start);
        r.rados_object_list_cursor_free(io, slice_finish);
    }
    r.rados_object_list_cursor_free(io, begin);
    r.rados_object_list_cursor_free(io, end);
}

static void test_listing(const char * data_pool)
{
    if (r.rados_ioctx_create(cluster, data_pool, &io) != 0)
    {
        check(0, "listing: ioctx created");
        return;
    }
    check(1, "listing: ioctx created");
    for (size_t i = 0; i < num_expected; ++i)
    {
        r.rados_ioctx_set_namespace(io, expected_entries[i].nspace);
        r.rados_remove(io, expected_entries[i].oid); // idempotent re-runs
        check(r.rados_write_full(io, expected_entries[i].oid, "x", 1) == 0, "listing: object written");
    }

    // The unsliced listing over all namespaces is the reference set.
    r.rados_ioctx_set_namespace(io, LIBRADOS_ALL_NSPACES);
    list_all(1);
    check_seen("LIBRADOS_ALL_NSPACES listing, one slice");

    // The question of section 4.6: slices of one all-namespaces listing stay disjoint and complete.
    list_all(4);
    check_seen("LIBRADOS_ALL_NSPACES listing, 4 PG slices");
    list_all(16);
    check_seen("LIBRADOS_ALL_NSPACES listing, 16 PG slices");

    // Slices do not filter by namespace: a listing of one namespace finds only that namespace.
    r.rados_ioctx_set_namespace(io, "p1r4/ns_a");
    list_all(4);
    check(num_seen == 4 && unexpected == 0 && duplicates == 0, "namespace listing, 4 PG slices: only p1r4/ns_a");

    r.rados_ioctx_set_namespace(io, LIBRADOS_ALL_NSPACES);
    for (size_t i = 0; i < num_expected; ++i)
    {
        r.rados_ioctx_set_namespace(io, expected_entries[i].nspace);
        r.rados_remove(io, expected_entries[i].oid);
    }
    r.rados_ioctx_destroy(io);
    io = NULL;
}

static int write_full_try(const char * oid, const char * buf, size_t len)
{
    rados_write_op_t op = r.rados_create_write_op();
    r.rados_write_op_write_full(op, buf, len);
    int ret = r.rados_write_op_operate(op, io, oid, NULL, LIBRADOS_OPERATION_FULL_TRY);
    r.rados_release_write_op(op);
    return ret;
}

static int remove_full_try(const char * oid)
{
    rados_write_op_t op = r.rados_create_write_op();
    r.rados_write_op_remove(op);
    int ret = r.rados_write_op_operate(op, io, oid, NULL, LIBRADOS_OPERATION_FULL_TRY);
    r.rados_release_write_op(op);
    return ret;
}

static void test_full_try(const char * quota_pool)
{
    enum { OBJ_SIZE = 65536, MAX_OBJECTS = 256, QUOTA_BYTES = 1048576 };
    char * buf;
    int wrote = 0, ret = 0;
    uint64_t fail_ms = 0;
    char msg[256];
    rados_completion_t comp;
    uint64_t wait_start;
    uint64_t size;
    time_t mtime;
    if (r.rados_ioctx_create(cluster, quota_pool, &io) != 0)
    {
        check(0, "full pool: ioctx created");
        return;
    }
    check(1, "full pool: ioctx created");
    buf = (char *)malloc(OBJ_SIZE);
    memset(buf, 'y', OBJ_SIZE);

    // Writes with LIBRADOS_OPERATION_FULL_TRY fill the pool and then fail fast instead of blocking. The OSD
    // enforces the quota against its usage statistics, which lag a few seconds, so writes go in bursts with a
    // pause for the statistics to catch up; otherwise a fast client overruns the quota without ever seeing it.
    for (; wrote < MAX_OBJECTS; ++wrote)
    {
        char oid[64];
        uint64_t start;
        snprintf(oid, sizeof(oid), "p1r4/fill/%d", wrote);
        start = now_ms();
        ret = write_full_try(oid, buf, OBJ_SIZE);
        if (ret != 0)
        {
            fail_ms = now_ms() - start;
            break;
        }
        if (wrote % 8 == 7 && (wrote + 1) * OBJ_SIZE >= QUOTA_BYTES)
        {
            struct timespec ts = {5, 0};
            nanosleep(&ts, NULL);
        }
    }
    snprintf(msg, sizeof(msg), "full pool: write with FULL_TRY fails with -EDQUOT or -ENOSPC (got %d) after %d objects x %d KiB",
        ret, wrote, OBJ_SIZE / 1024);
    check(wrote < MAX_OBJECTS && (ret == -EDQUOT || ret == -ENOSPC), msg);
    snprintf(msg, sizeof(msg), "full pool: the failing write does not block (took %" PRIu64 " ms)", fail_ms);
    check(fail_ms < 10000, msg);
    note((wrote + 1) * OBJ_SIZE > QUOTA_BYTES
        ? "the quota stopped the writes; OSD statistics lag may let a few extra objects through"
        : "WARNING: the quota did not stop the writes, the result above is not about a full pool");

    // Without the flag the same write blocks (section 4.7); cancel it with rados_aio_cancel (section 4.2).
    check(r.rados_aio_create_completion(NULL, NULL, NULL, &comp) == 0, "aio: completion created");
    check(r.rados_aio_write(io, "p1r4/blocked", comp, buf, OBJ_SIZE, 0) == 0, "aio: blocked write submitted");
    wait_start = now_ms();
    while (now_ms() - wait_start < 3000 && !r.rados_aio_is_complete(comp))
    {
        struct timespec ts = {0, 100000000};
        nanosleep(&ts, NULL);
    }
    check(!r.rados_aio_is_complete(comp), "full pool: write without FULL_TRY blocks on the full pool");
    {
        int cancel_ret = r.rados_aio_cancel(io, comp);
        snprintf(msg, sizeof(msg), "rados_aio_cancel cancels the blocked write (returned %d)", cancel_ret);
        check(cancel_ret == 0, msg);
    }
    r.rados_aio_release(comp);

    // A removal with the flag succeeds on the full pool: garbage collection can free a full pool (section 4.7).
    ret = remove_full_try("p1r4/fill/0");
    snprintf(msg, sizeof(msg), "full pool: removal with FULL_TRY succeeds on the full pool (returned %d)", ret);
    check(ret == 0, msg);
    check(r.rados_stat(io, "p1r4/fill/0", &size, &mtime) == -ENOENT, "full pool: the removed object is gone");

    // Document what a removal without the flag does on a full pool (aio, so a block is cancellable).
    check(r.rados_aio_create_completion(NULL, NULL, NULL, &comp) == 0, "aio: completion created");
    check(r.rados_aio_remove(io, "p1r4/fill/1", comp) == 0, "aio: removal without FULL_TRY submitted");
    wait_start = now_ms();
    while (now_ms() - wait_start < 3000 && !r.rados_aio_is_complete(comp))
    {
        struct timespec ts = {0, 100000000};
        nanosleep(&ts, NULL);
    }
    if (r.rados_aio_is_complete(comp))
    {
        snprintf(msg, sizeof(msg), "removal without FULL_TRY completed on the full pool (returned %d)", r.rados_aio_get_return_value(comp));
        note(msg);
    }
    else
    {
        note("removal without FULL_TRY blocked on the full pool; cancelled");
        r.rados_aio_cancel(io, comp);
    }
    r.rados_aio_release(comp);

    // Below the quota again, writes with the flag succeed. The OSD quota statistics lag a few seconds, so the
    // first attempt may still see the pool as full; retry for up to a minute.
    for (int i = 2; i < wrote; ++i)
    {
        char oid[64];
        snprintf(oid, sizeof(oid), "p1r4/fill/%d", i);
        remove_full_try(oid);
    }
    {
        int again = -1;
        for (int attempt = 0; attempt < 12; ++attempt)
        {
            struct timespec ts = {5, 0};
            again = write_full_try("p1r4/after", buf, OBJ_SIZE);
            if (again == 0)
                break;
            nanosleep(&ts, NULL);
        }
        snprintf(msg, sizeof(msg), "full pool: write with FULL_TRY succeeds below the quota (returned %d)", again);
        check(again == 0, msg);
    }
    remove_full_try("p1r4/after");

    free(buf);
    r.rados_ioctx_destroy(io);
    io = NULL;
}

static void test_omap(const char * meta_pool)
{
    const char * oid = "p1r4/omap/test";
    const char * keys[3] = {"f/columns.txt", "f/data.bin", "h"};
    const char * vals[3] = {"columns-body", "blob-key+size", "version+count+checksum"};
    size_t key_lens[3];
    size_t val_lens[3];
    rados_write_op_t op;
    char seen_keys[3][64];
    size_t seen = 0;
    char start_after[64] = "";
    unsigned char more = 1;
    int prval = 0;
    int round;
    key_lens[0] = strlen(keys[0]);
    key_lens[1] = strlen(keys[1]);
    key_lens[2] = strlen(keys[2]);
    val_lens[0] = strlen(vals[0]);
    val_lens[1] = strlen(vals[1]);
    val_lens[2] = strlen(vals[2]);

    if (r.rados_ioctx_create(cluster, meta_pool, &io) != 0)
    {
        check(0, "omap: ioctx created");
        return;
    }
    check(1, "omap: ioctx created");
    r.rados_remove(io, oid); // idempotent re-runs

    op = r.rados_create_write_op();
    r.rados_write_op_create(op, LIBRADOS_CREATE_EXCLUSIVE, "");
    r.rados_write_op_omap_set2(op, keys, vals, key_lens, val_lens, 3);
    check(r.rados_write_op_operate(op, io, oid, NULL, LIBRADOS_OPERATION_NOFLAG) == 0, "omap: omap_set2 writes 3 keys in one operation");
    r.rados_release_write_op(op);

    // Paginated read, one key per request: the OSD-side cap of section 5.3.
    for (round = 0; more && round < 10; ++round)
    {
        rados_read_op_t rop = r.rados_create_read_op();
        rados_omap_iter_t iter = NULL;
        char * key = NULL, * val = NULL;
        size_t key_len = 0, val_len = 0;
        int ret;
        more = 0;
        prval = 0;
        r.rados_read_op_omap_get_vals2(rop, start_after, "", 1, &iter, &more, &prval);
        ret = r.rados_read_op_operate(rop, io, oid, LIBRADOS_OPERATION_NOFLAG);
        r.rados_release_read_op(rop);
        check(ret == 0 && prval == 0, "omap: omap_get_vals2 page operates");
        while (r.rados_omap_get_next2(iter, &key, &val, &key_len, &val_len) == 0 && key)
        {
            // key and val point into the iterator and are never freed by the caller (librados.h of v18.2.8).
            if (seen < 3)
            {
                snprintf(seen_keys[seen], sizeof(seen_keys[seen]), "%.*s", (int)key_len, key);
                snprintf(start_after, sizeof(start_after), "%s", seen_keys[seen]);
            }
            ++seen;
            key = NULL;
        }
        r.rados_omap_get_end(iter);
    }
    check(seen == 3 && strcmp(seen_keys[0], "f/columns.txt") == 0 && strcmp(seen_keys[1], "f/data.bin") == 0
            && strcmp(seen_keys[2], "h") == 0,
        "omap: omap_get_vals2 with max_return=1 paginates through all 3 keys in order");

    // Read by keys: only the requested keys come back.
    {
        const char * want[2] = {"f/data.bin", "h"};
        size_t want_lens[2] = {strlen(want[0]), strlen(want[1])};
        rados_read_op_t rop = r.rados_create_read_op();
        rados_omap_iter_t iter = NULL;
        size_t got = 0;
        int val_ok = 1;
        char * key = NULL, * val = NULL;
        size_t key_len = 0, val_len = 0;
        int ret;
        prval = 0;
        r.rados_read_op_omap_get_vals_by_keys2(rop, want, 2, want_lens, &iter, &prval);
        ret = r.rados_read_op_operate(rop, io, oid, LIBRADOS_OPERATION_NOFLAG);
        r.rados_release_read_op(rop);
        check(ret == 0 && prval == 0, "omap: omap_get_vals_by_keys2 operates");
        while (r.rados_omap_get_next2(iter, &key, &val, &key_len, &val_len) == 0 && key)
        {
            ++got;
            if ((key_len == strlen("f/data.bin") && memcmp(key, "f/data.bin", key_len) == 0)
                != (val_len == strlen("blob-key+size") && memcmp(val, "blob-key+size", val_len) == 0))
                val_ok = 0;
            key = NULL;
        }
        r.rados_omap_get_end(iter);
        check(got == 2 && val_ok, "omap: omap_get_vals_by_keys2 returns exactly the 2 requested keys with their values");
    }

    // omap_cmp: the gc_state compare-and-set of section 5.15.
    {
        rados_write_op_t wop = r.rados_create_write_op();
        char msg[128];
        int ret;
        prval = -1;
        r.rados_write_op_omap_cmp(wop, "h", LIBRADOS_CMPXATTR_OP_EQ, "version+count+checksum", strlen("version+count+checksum"), &prval);
        ret = r.rados_write_op_operate(wop, io, oid, NULL, LIBRADOS_OPERATION_NOFLAG);
        r.rados_release_write_op(wop);
        snprintf(msg, sizeof(msg), "omap: omap_cmp with an equal value passes (operate %d, prval %d)", ret, prval);
        check(ret == 0 && prval == 0, msg);
    }
    {
        rados_write_op_t wop = r.rados_create_write_op();
        char msg[128];
        int ret;
        prval = 0;
        r.rados_write_op_omap_cmp(wop, "h", LIBRADOS_CMPXATTR_OP_EQ, "stale-value", strlen("stale-value"), &prval);
        ret = r.rados_write_op_operate(wop, io, oid, NULL, LIBRADOS_OPERATION_NOFLAG);
        r.rados_release_write_op(wop);
        snprintf(msg, sizeof(msg), "omap: omap_cmp with a stale value fails the operation (operate %d, prval %d)", ret, prval);
        check(ret != 0 && prval != 0, msg);
    }

    check(r.rados_remove(io, oid) == 0, "omap: cleanup");
    r.rados_ioctx_destroy(io);
    io = NULL;
}

int main(int argc, char ** argv)
{
    void * handle;
    if (argc != 5)
    {
        fprintf(stderr, "usage: %s <ceph.conf> <data pool> <meta pool> <quota pool>\n", argv[0]);
        return 2;
    }

    handle = dlopen("librados.so.2", RTLD_NOW | RTLD_LOCAL);
    check(handle != NULL, "dlopen(\"librados.so.2\")");
    if (!handle)
    {
        printf("%d failed\n", failed);
        return 1;
    }

    RESOLVE_OR_FAIL(rados_create);
    RESOLVE_OR_FAIL(rados_conf_read_file);
    RESOLVE_OR_FAIL(rados_conf_set);
    RESOLVE_OR_FAIL(rados_connect);
    RESOLVE_OR_FAIL(rados_shutdown);
    RESOLVE_OR_FAIL(rados_ioctx_create);
    RESOLVE_OR_FAIL(rados_ioctx_destroy);
    RESOLVE_OR_FAIL(rados_ioctx_set_namespace);
    RESOLVE_OR_FAIL(rados_write_full);
    RESOLVE_OR_FAIL(rados_remove);
    RESOLVE_OR_FAIL(rados_stat);
    RESOLVE_OR_FAIL(rados_create_write_op);
    RESOLVE_OR_FAIL(rados_release_write_op);
    RESOLVE_OR_FAIL(rados_write_op_create);
    RESOLVE_OR_FAIL(rados_write_op_write_full);
    RESOLVE_OR_FAIL(rados_write_op_remove);
    RESOLVE_OR_FAIL(rados_write_op_operate);
    RESOLVE_OR_FAIL(rados_write_op_omap_set2);
    RESOLVE_OR_FAIL(rados_write_op_omap_cmp);
    RESOLVE_OR_FAIL(rados_create_read_op);
    RESOLVE_OR_FAIL(rados_release_read_op);
    RESOLVE_OR_FAIL(rados_read_op_operate);
    RESOLVE_OR_FAIL(rados_read_op_omap_get_vals2);
    RESOLVE_OR_FAIL(rados_read_op_omap_get_vals_by_keys2);
    RESOLVE_OR_FAIL(rados_omap_get_next2);
    RESOLVE_OR_FAIL(rados_omap_get_end);
    RESOLVE_OR_FAIL(rados_aio_create_completion);
    RESOLVE_OR_FAIL(rados_aio_write);
    RESOLVE_OR_FAIL(rados_aio_remove);
    RESOLVE_OR_FAIL(rados_aio_is_complete);
    RESOLVE_OR_FAIL(rados_aio_wait_for_complete);
    RESOLVE_OR_FAIL(rados_aio_get_return_value);
    RESOLVE_OR_FAIL(rados_aio_release);
    RESOLVE_OR_FAIL(rados_aio_cancel);
    RESOLVE_OR_FAIL(rados_nobjects_list_open);
    RESOLVE_OR_FAIL(rados_nobjects_list_close);
    RESOLVE_OR_FAIL(rados_object_list_begin);
    RESOLVE_OR_FAIL(rados_object_list_end);
    RESOLVE_OR_FAIL(rados_object_list_cursor_free);
    RESOLVE_OR_FAIL(rados_object_list_cursor_cmp);
    RESOLVE_OR_FAIL(rados_object_list_slice);
    RESOLVE_OR_FAIL(rados_object_list);
    RESOLVE_OR_FAIL(rados_object_list_free);
    if (failed)
    {
        printf("%d failed\n", failed);
        return 1;
    }

    check(r.rados_create(&cluster, NULL) == 0, "rados_create");
    check(r.rados_conf_read_file(cluster, argv[1]) == 0, "rados_conf_read_file");
    check(r.rados_conf_set(cluster, "rados_osd_op_timeout", "30") == 0, "rados_conf_set: rados_osd_op_timeout");
    check(r.rados_conf_set(cluster, "rados_mon_op_timeout", "30") == 0, "rados_conf_set: rados_mon_op_timeout");
    check(r.rados_connect(cluster) == 0, "rados_connect");

    test_listing(argv[2]);
    test_full_try(argv[4]);
    test_omap(argv[3]);

    r.rados_shutdown(cluster);
    printf("%d failed\n", failed);
    return failed ? 1 : 0;
}
