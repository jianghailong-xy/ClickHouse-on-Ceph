#pragma once

#include <Disks/DiskObjectStorage/ObjectStorages/Rados/RadosObjectStorage.h>
#include <IO/WriteBufferFromFileBase.h>
#include <IO/WriteSettings.h>
#include <Common/IThrottler.h>
#include <Common/PODArray.h>
#include <Common/Scheduler/ResourceLink.h>

namespace DB
{

/// Writes a striped logical object of a `rados` disk (design section 4.4): stripes 1..N-1 as they fill up, and the
/// head with stripe 0 and the xattrs last, after every other stripe completed, so that an object has either a complete
/// head or none.
///
/// Stripes are written asynchronously, at most `max_inflight_ops` at once (`P1R.6`): when the window is full, the
/// writer waits for the oldest stripe. A stripe that times out is written again (up to `max_write_attempts`). Each
/// stripe's data is owned by its operation record until librados completed it. If the write is given up (an
/// exception, `cancel`, the destruction of an unfinalized buffer), the stripes in flight go to the reaper of the cluster
/// handle; stripes that were written stay in the pool without a head: with the shared catalog the garbage collection
/// removes them, with `metadata_type = local` they leak (section 4.4).
///
/// Memory: the head, the stripe being filled, and up to `max_inflight_ops` stripes in flight.
class WriteBufferFromRados final : public WriteBufferFromFileBase
{
public:
    WriteBufferFromRados(
        RadosStripedObjects objects_,
        String key_,
        size_t buf_size,
        const WriteSettings & write_settings,
        size_t max_inflight_ops_);

    ~WriteBufferFromRados() override;

    std::string getFileName() const override { return key; }

    void sync() override { next(); }

private:
    void nextImpl() override;

    void finalizeImpl() override;

    void cancelImpl() noexcept override;

    /// Hands `current` over: it becomes the head (stripe 0), or a stripe write is started from it.
    void emitCurrent();

    /// Waits for the oldest stripe write and checks its result, starting it again if it timed out.
    void completeOldest();

    void startStripeWrite(RadosAioOperation & operation);

    const RadosStripedObjects objects;
    const String key;
    /// The `ch.id` of this write (section 4.9).
    const String id;
    const IOSchedulingSettings io_scheduling;
    const ThrottlerPtr throttler;
    RadosAioWindow window;
    PODArray<char> head;
    PODArray<char> current;
    UInt64 stripes_emitted = 0;
    UInt64 total_size = 0;
};

}
