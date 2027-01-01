#include <Disks/DiskObjectStorage/ObjectStorages/Rados/WriteBufferFromRados.h>

#include <Common/Scheduler/ResourceGuard.h>
#include <Common/logger_useful.h>

#include <cerrno>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

WriteBufferFromRados::WriteBufferFromRados(
    RadosStripedObjects objects_,
    String key_,
    size_t buf_size,
    const WriteSettings & write_settings,
    size_t max_inflight_ops_,
    ThreadPoolCallbackRunnerUnsafe<void> schedule_)
    : WriteBufferFromFileBase(
        adaptiveBufferInitialSize(
            write_settings.use_adaptive_write_buffer, write_settings.adaptive_write_buffer_initial_size,
            std::min<size_t>(buf_size, objects_.getStripeSize())),
        nullptr, 0)
    , objects(std::move(objects_))
    , key(std::move(key_))
    , id(RadosStripedObjects::generateObjectID())
    , io_scheduling(write_settings.io_scheduling)
    , throttler(write_settings.remote_throttler)
    , window(objects.getCluster()->getReaper(), max_inflight_ops_)
    , schedule(std::move(schedule_))
{
    /// A part of a wide table has a buffer for every stream, most of them for a few bytes: they start small and grow with the data.
    enableAdaptiveBufferGrowth(write_settings.use_adaptive_write_buffer, std::min<size_t>(buf_size, objects.getStripeSize()));
}

WriteBufferFromRados::~WriteBufferFromRados()
{
    /// An unfinalized, uncancelled buffer (an exception elsewhere): the job of `preFinalize` uses the window, so it ends
    /// first; then the stripes in flight go to the reaper.
    waitForCompletionJob();
    window.abandon();
}

void WriteBufferFromRados::nextImpl()
{
    if (last_emitted)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot write to the RADOS object {} after its last stripe was handed over", key);

    const char * data = working_buffer.begin();
    size_t remaining = offset();
    while (remaining > 0)
    {
        /// A full stripe is handed over only when more data comes, so that `finalizeImpl` sees the last one.
        if (current.size() == objects.getStripeSize())
        {
            emitCurrent();
            /// The object has more than one stripe, and every one but the last is full: allocate the stripe at once.
            current.reserve(objects.getStripeSize());
        }
        const size_t n = std::min<size_t>(remaining, objects.getStripeSize() - current.size());
        current.insert(data, data + n);
        data += n;
        remaining -= n;
        total_size += n;
    }

    growAdaptiveBufferAfterFlush();
}

void WriteBufferFromRados::emitLast()
{
    /// No more data comes.
    use_adaptive_buffer_size = false;
    next();
    if (!current.empty() || stripes_emitted == 0)
        emitCurrent();
    last_emitted = true;
}

void WriteBufferFromRados::preFinalize()
{
    if (isCanceled() || isFinalized() || last_emitted)
        return;

    try
    {
        emitLast();
        /// A delayed stream (`supportParallelWrite`) waits here for the other streams, without the memory it does not need.
        memory = {};
        WriteBuffer::set(fake_buffer_when_prefinalized, sizeof(fake_buffer_when_prefinalized));
        if (schedule)
        {
            /// The job uses only members of this buffer, which waits for the job before it is cancelled or destroyed.
            completion_job = schedule([this] { completeWrite(); }, Priority{});
        }
    }
    catch (...)
    {
        /// As `finalize` does on an error: the stripes in flight go to the reaper.
        cancel();
        throw;
    }
}

void WriteBufferFromRados::finalizeImpl()
{
    if (completion_job.valid())
    {
        /// Rethrows the error of the job.
        completion_job.get();
        return;
    }
    if (!last_emitted)
        emitLast();
    completeWrite();
}

void WriteBufferFromRados::completeWrite()
{
    /// The head last, after every other stripe completed (section 4.4).
    while (!window.empty())
        completeOldest();

    RadosAioOperation & operation = window.add(objects.getCluster()->api(), objects.getIoCtx());
    operation.buffer.swap(head);
    const size_t head_size = operation.buffer.size();
    {
        /// The I/O scheduling of the workload and the server and query write throttlers (section 4.9).
        ResourceGuard guard(ResourceGuard::Metrics::getIOWrite(), io_scheduling.write_resource_link, head_size);
        objects.writeHead(operation, key, total_size, stripes_emitted, id);
        /// Not holding the resource while the throttler sleeps.
        guard.unlock(head_size);
    }
    if (throttler)
        throttler->throttle(head_size);
    window.popFront();
}

void WriteBufferFromRados::cancelImpl() noexcept
{
    waitForCompletionJob();
    window.abandon();
}

void WriteBufferFromRados::waitForCompletionJob() noexcept
{
    /// The job ends at the latest after `op_timeout_ms` per request, earlier when the query is cancelled, because it
    /// waits for its operations on behalf of the query. Its error, if any, is dropped: the write is given up.
    if (completion_job.valid())
        completion_job.wait();
}

void WriteBufferFromRados::emitCurrent()
{
    if (stripes_emitted == 0)
    {
        head.swap(current);
    }
    else
    {
        while (window.full())
            completeOldest();
        RadosAioOperation & operation = window.add(objects.getCluster()->api(), objects.getIoCtx());
        operation.stripe_index = stripes_emitted;
        operation.buffer.swap(current);
        startStripeWrite(operation);
    }
    current.clear();
    ++stripes_emitted;
}

void WriteBufferFromRados::startStripeWrite(RadosAioOperation & operation)
{
    const size_t n = operation.buffer.size();
    /// The I/O scheduling of the workload and the server and query write throttlers (section 4.9): the cost of a write
    /// is its size, accounted when it starts.
    ResourceGuard guard(ResourceGuard::Metrics::getIOWrite(), io_scheduling.write_resource_link, n);
    objects.startStripeWrite(operation, key, operation.stripe_index);
    guard.unlock(n);
    /// A retry is not throttled again, so that the throttlers see each written byte once.
    if (throttler && operation.attempts == 1)
        throttler->throttle(n);
}

void WriteBufferFromRados::completeOldest()
{
    const int rc = window.front().wait();
    RadosAioOperationPtr operation = window.popFront();
    if (rc == -ETIMEDOUT && operation->attempts < RadosStripedObjects::max_write_attempts)
    {
        /// The write may have been applied; writing the stripe again is idempotent.
        LOG_INFO(
            getLogger("RadosObjectStorage"), "The write of {} in {} timed out, attempt {}",
            operation->object_key, objects.getDescription(), operation->attempts);
        startStripeWrite(window.add(std::move(operation)));
        return;
    }
    objects.checkStripeWrite(*operation, rc);
}

}
