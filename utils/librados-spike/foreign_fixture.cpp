/// P1R.1 spike fixture: a library built like `librados.so.2` (system compiler, `libstdc++`, `libgcc_s`).
/// Compiled by `run.sh`, not by CMake.

#include <stdexcept>

extern "C" int fixture_internal_throw()
{
    try
    {
        throw std::runtime_error("inside the fixture");
    }
    catch (const std::exception &)
    {
        return 1;
    }
}

/// A frame with unwind tables but no personality routine.
extern "C" void fixture_call_plain(void (*callback)(void *), void * data)
{
    callback(data);
    asm volatile("" ::: "memory"); /// no tail call
}

namespace
{
struct Cleanup
{
    ~Cleanup() { asm volatile("" ::: "memory"); }
};
}

/// A frame with a destructor to run during unwinding, so it has the `libstdc++` personality routine.
extern "C" void fixture_call_with_cleanup(void (*callback)(void *), void * data)
{
    Cleanup cleanup;
    callback(data);
}
