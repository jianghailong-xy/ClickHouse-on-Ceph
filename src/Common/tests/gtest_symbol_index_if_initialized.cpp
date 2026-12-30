#include <gtest/gtest.h>

#include <Common/StackTrace.h>
#include <Common/SymbolIndex.h>

#include <iostream>
#include <string>

#include <cstdlib>

#if defined(__ELF__) && !defined(USE_MUSL)
#    include <cstdint>
#    include <thread>
#    include <dlfcn.h>
#    include <base/phdr_cache.h>
#    include <base/safeExit.h>
#endif

/// `SymbolIndex::instanceIfInitialized` and `StackTrace::tryResolveAddress` exist for the fatal signal
/// handler: its first, bare dump of addresses must never build the symbol index, because building it
/// blocks on the function-local static's guard, which a thread that faulted inside the constructor will
/// never release.

namespace
{

const void * testAddress()
{
    return reinterpret_cast<const void *>(&::testing::Test::SetUpTestSuite);
}

/// A failed gtest assertion in the child would not reach the parent, which sees only the exit code.
void require(bool condition, const std::string & what)
{
    if (!condition)
    {
        std::cerr << "failed: " << what << '\n';
        std::_Exit(1);
    }
}

[[noreturn]] void checkNothingBuildsTheIndex()
{
    require(DB::SymbolIndex::instanceIfInitialized() == nullptr, "the index is not built at startup");
    /// Without the index, an address in the main executable must still resolve, to the same offset the
    /// index gives once it is built, so the bare dump never prints a runtime address.
    const auto before = StackTrace::tryResolveAddress(testAddress());
    require(DB::SymbolIndex::instanceIfInitialized() == nullptr, "asking did not build the index as a side effect");

    const auto after = StackTrace::resolveAddress(testAddress());
    require(before.kind == after.kind && before.address == after.address, "the fallback resolves like the index");
#if defined(__ELF__) && !defined(OS_FREEBSD)
    require(before.kind == StackTrace::AddressKind::MainObject, "the address is in the main executable");
#endif
    std::_Exit(0);
}

/// The server reads its build id at startup without building the index, which then builds in the background.
[[noreturn]] void checkBuildIDWithoutTheIndex()
{
    require(DB::SymbolIndex::instanceIfInitialized() == nullptr, "the index is not built at startup");
    const std::string build_id = DB::SymbolIndex::getSelfBuildIDHex();
    /// Only ELF and Mach-O have a way to read the build id without the index: elsewhere `getSelfBuildIDHex` builds it.
#if defined(__ELF__) || defined(OS_DARWIN)
    require(DB::SymbolIndex::instanceIfInitialized() == nullptr, "reading the build id did not build the index");
#endif
#if (defined(__ELF__) && !defined(OS_FREEBSD)) || defined(OS_DARWIN)
    require(!build_id.empty(), "the executable has a build id");
#endif
    require(build_id == DB::SymbolIndex::instance().getBuildIDHex(), "the build id is the same as from the index");
    require(build_id == DB::SymbolIndex::getSelfBuildIDHex(), "the build id is the same once the index is built");
    std::_Exit(0);
}

}

/// Runs in a fresh process: whether the process-global index has been built depends on what ran before
/// in this binary, and the state this PR is about - not built yet - is only reachable before any other
/// test touches it. The `threadsafe` style re-executes the test binary, so the child runs this test
/// alone and the check below is deterministic rather than dependent on the test order.
TEST(SymbolIndexDeathTest, NothingBuildsTheIndexBeforeTheFirstInstanceCall)
{
    ::testing::FLAGS_gtest_death_test_style = "threadsafe";
    EXPECT_EXIT(checkNothingBuildsTheIndex(), ::testing::ExitedWithCode(0), ".*");
}

TEST(SymbolIndexDeathTest, BuildIDWithoutTheIndex)
{
    ::testing::FLAGS_gtest_death_test_style = "threadsafe";
    EXPECT_EXIT(checkBuildIDWithoutTheIndex(), ::testing::ExitedWithCode(0), ".*");
}

/// Once built, the instance is published, so the handler prints the same addresses as the symbolized
/// trace below it.
TEST(SymbolIndex, InstanceIsPublishedOnceBuilt)
{
    const DB::SymbolIndex & index = DB::SymbolIndex::instance();
    EXPECT_EQ(DB::SymbolIndex::instanceIfInitialized(), &index);

    EXPECT_EQ(StackTrace::tryResolveAddress(testAddress()).address, StackTrace::resolveAddress(testAddress()).address);
}

#if defined(__ELF__) && !defined(USE_MUSL)

namespace
{

[[noreturn]] void checkReloadTwiceKeepsSupersededIndexReachable()
{
    constexpr uintptr_t pointer_mask = ~uintptr_t{0};
    auto mask_ptr = [](const void * p) { return reinterpret_cast<uintptr_t>(p) ^ pointer_mask; };

    const uintptr_t first_masked = mask_ptr(&DB::SymbolIndex::instance());
    const size_t first_objects = DB::SymbolIndex::instance().objects().size();

    constexpr const char * candidates[] = {
        "libnss_files.so.2",
        "libnss_dns.so.2",
        "libutil.so.1",
        "libresolv.so.2",
        "libanl.so.1",
        "libgcc_s.so.1",
        "librados.so.2",
    };
    constexpr size_t candidate_count = sizeof(candidates) / sizeof(candidates[0]);
    size_t next_candidate_idx = 0;

    /// Run each load and reload on a joined thread so no raw `SymbolIndex *` stays on the main
    /// thread's stack during the leak check below.
    auto load_next_and_reload = [&](uintptr_t prev_masked, uintptr_t & new_masked, size_t & new_objects) -> bool
    {
        bool rebuilt = false;
        std::thread worker([&]()
        {
            while (next_candidate_idx < candidate_count)
            {
                const char * name = candidates[next_candidate_idx++];
                if (dlopen(name, RTLD_NOW | RTLD_NOLOAD) != nullptr)
                    continue;
                if (dlopen(name, RTLD_NOW | RTLD_LOCAL) == nullptr)
                    continue;

                updatePHDRCache();
                DB::SymbolIndex::reload();

                const uintptr_t current_masked = mask_ptr(&DB::SymbolIndex::instance());
                if (current_masked != prev_masked)
                {
                    new_masked = current_masked;
                    new_objects = DB::SymbolIndex::instance().objects().size();
                    require(DB::SymbolIndex::instance().thisObject() != nullptr, "reloaded index still contains the executable");

                    DB::SymbolIndex::reload();
                    require(
                        mask_ptr(&DB::SymbolIndex::instance()) == new_masked,
                        "reloading without a new shared object keeps the current index");
                    rebuilt = true;
                    break;
                }
            }
        });
        worker.join();
        return rebuilt;
    };

    uintptr_t second_masked = 0;
    size_t second_objects = 0;
    require(load_next_and_reload(first_masked, second_masked, second_objects), "first candidate triggered reload");
    require(second_masked != first_masked && second_objects > first_objects, "first reload published a larger index");

    uintptr_t third_masked = 0;
    size_t third_objects = 0;
    require(load_next_and_reload(second_masked, third_masked, third_objects), "second candidate triggered reload");
    require(
        third_masked != second_masked && third_masked != first_masked && third_objects > second_objects,
        "second reload published a third index superseding the second");

    safeExit(0);
}

}

TEST(SymbolIndexDeathTest, ReloadTwiceKeepsSupersededIndexReachable)
{
    ::testing::FLAGS_gtest_death_test_style = "threadsafe";
    EXPECT_EXIT(checkReloadTwiceKeepsSupersededIndexReachable(), ::testing::ExitedWithCode(0), ".*");
}

#endif
