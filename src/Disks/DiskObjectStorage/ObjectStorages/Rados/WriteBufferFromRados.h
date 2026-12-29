#pragma once

#include <Disks/DiskObjectStorage/ObjectStorages/Rados/RadosObjectStorage.h>
#include <IO/WriteBufferFromFileBase.h>
#include <IO/WriteSettings.h>
#include <Common/IThrottler.h>
#include <Common/PODArray.h>
#include <Common/Scheduler/ResourceLink.h>
#include <Common/threadPoolCallbackRunner.h>

#include <future>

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
/// Memory: the head, the stripe being filled, and up to `max_inflight_ops` stripes in flight. After `preFinalize` only the head
/// and the stripes in flight are left, and each is released when its write completes.
///
/// The end of the write (the wait for the last stripes, then the head) runs on a thread of the scheduler when the
/// buffer is pre-finalized, so that the thread producing the data does not wait for Ceph: a part writer pre-finalizes
/// all its files and then finalizes them, and the heads of the files are written concurrently, as the `s3` disk hands
/// its uploads to the `VFSWrite` pool. Without `preFinalize`, or without a scheduler, `finalize` does it in place.
class WriteBufferFromRados final : public WriteBufferFromFileBase
{
public:
    WriteBufferFromRados(
        RadosStripedObjects objects_,
        String key_,
        size_t buf_size,
        const WriteSettings & write_settings,
        size_t max_inflight_ops_,
        ThreadPoolCallbackRunnerUnsafe<void> schedule_ = {});

    ~WriteBufferFromRados() override;

    std::string getFileName() const override { return key; }

    void sync() override { next(); }

    /// Hands the last stripe over and starts the end of the write on the scheduler, without waiting for it.
    void preFinalize() override;

private:
    void nextImpl() override;

    void finalizeImpl() override;

    void cancelImpl() noexcept override;

    /// Hands the last data over: the last stripe, or the head of an object of one stripe.
    void emitLast();

    /// Waits for every stripe, then writes the head and waits for it (section 4.4).
    void completeWrite();

    /// Waits for the end of the write started by `preFinalize`, if any, without throwing: before the window is given up.
    void waitForCompletionJob() noexcept;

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

    const ThreadPoolCallbackRunnerUnsafe<void> schedule;
    /// Set by `preFinalize`: no more data, the last stripe was handed over.
    bool last_emitted = false;
    /// The working buffer after `preFinalize`, which releases the memory. Not empty, so that a write by mistake reaches
    /// `nextImpl`, which throws.
    char fake_buffer_when_prefinalized[1] = {};
    /// The end of the write running on the scheduler. While it is valid and not ready, the job uses the window, the
    /// head and the members above, and nothing else here touches them.
    std::future<void> completion_job;
};

}
