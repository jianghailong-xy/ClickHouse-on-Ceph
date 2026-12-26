#include <Storages/MergeTree/SharedCatalog/WatchFallback.h>

#include <Common/thread_local_rng.h>

#include <random>

namespace DB::SharedCatalog
{

UInt64 jitteredWatchFallbackMs(UInt64 interval_ms)
{
    if (interval_ms == 0)
        return 0;
    std::uniform_int_distribution<UInt64> distribution(interval_ms - interval_ms / 4, interval_ms + interval_ms / 4);
    return distribution(thread_local_rng);
}

}
