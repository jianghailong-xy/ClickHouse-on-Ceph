#include <Disks/DiskObjectStorage/ObjectStorages/Rados/WriteBufferFromRados.h>

#include <Common/Scheduler/ResourceGuard.h>
#include <Common/logger_useful.h>

#include <cerrno>

namespace DB
{

WriteBufferFromRados::WriteBufferFromRados(
    RadosStripedObjects objects_,
    String key_,
    size_t buf_size,
    const WriteSettings & write_settings,
    size_t max_inflight_ops_)
    : WriteBufferFromFileBase(std::min<size_t>(buf_size, objects_.getStripeSize()), nullptr, 0)
    , objects(std::move(objects_))
    , key(std::move(key_))
    , id(RadosStripedObjects::generateObjectID())
    , io_scheduling(write_settings.io_scheduling)
    , throttler(write_settings.remote_throttler)
    , window(objects.getCluster()->getReaper(), max_inflight_ops_)
{
}

WriteBufferFromRados::~WriteBufferFromRados()
{
    /// An unfinalized, uncancelled buffer (an exception elsewhere): the stripes in flight go to the reaper.
    window.abandon();
}

void WriteBufferFromRados::nextImpl()
{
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
}

void WriteBufferFromRados::finalizeImpl()
{
    next();
    if (!current.empty() || stripes_emitted == 0)
        emitCurrent();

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
    window.abandon();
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
