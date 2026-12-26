#pragma once

#include <base/types.h>

#include <chrono>

namespace DB::SharedCatalog
{

/// A table without work sends nothing to Keeper: its log applier and its merge scheduler sleep until a watch fires. The loss
/// of a Keeper session fires every watch of the session, so no event is missed that way. A watch that is lost for another
/// reason (a bug in the client or in Keeper) must still be noticed: once per this interval, each of them reads the `Stat`
/// of the nodes it watches with one multi-read, and does its complete work again only if one of them changed.
/// `shared_catalog.watch_fallback_interval_ms` of the server configuration.
constexpr UInt64 DEFAULT_WATCH_FALLBACK_INTERVAL_MS = 60'000;

/// The time to the next check: `interval_ms` plus or minus a quarter, so that the checks of many tables spread out.
UInt64 jitteredWatchFallbackMs(UInt64 interval_ms);

/// Tells when the next check is due.
class WatchFallbackTimer
{
public:
    /// 0: no check is ever due.
    explicit WatchFallbackTimer(UInt64 interval_ms_) : interval_ms(interval_ms_) { restart(); }

    /// All watches are known to be set, or nothing changed since they were.
    void restart() { due_at = std::chrono::steady_clock::now() + std::chrono::milliseconds(jitteredWatchFallbackMs(interval_ms)); }

    bool isDue() const { return interval_ms > 0 && std::chrono::steady_clock::now() >= due_at; }

private:
    const UInt64 interval_ms;
    std::chrono::steady_clock::time_point due_at;
};

}
