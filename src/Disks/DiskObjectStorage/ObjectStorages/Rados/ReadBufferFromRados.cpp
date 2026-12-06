#include <Disks/DiskObjectStorage/ObjectStorages/Rados/ReadBufferFromRados.h>

#include <Common/Exception.h>
#include <Common/Scheduler/ResourceGuard.h>

#include <cstring>

namespace DB
{

namespace ErrorCodes
{
    extern const int ARGUMENT_OUT_OF_BOUND;
    extern const int NOT_IMPLEMENTED;
}

ReadBufferFromRados::ReadBufferFromRados(
    RadosStripedObjects objects_,
    String key_,
    UInt64 size_,
    const ReadSettings & read_settings,
    bool use_external_buffer_,
    size_t max_inflight_ops_)
    : ReadBufferFromFileBase(use_external_buffer_ ? 0 : read_settings.remote_fs_settings.buffer_size, nullptr, 0, size_)
    , objects(std::move(objects_))
    , key(std::move(key_))
    , size(size_)
    , use_external_buffer(use_external_buffer_)
    , max_inflight_ops(max_inflight_ops_)
    , io_scheduling(read_settings.io_scheduling)
    , throttler(read_settings.remote_throttler)
{
}

off_t ReadBufferFromRados::seek(off_t off, int whence)
{
    if (whence != SEEK_SET)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Only SEEK_SET is supported by the reads of a rados disk");
    if (off < 0)
        throw Exception(ErrorCodes::ARGUMENT_OUT_OF_BOUND, "Seek position {} is negative", off);

    /// Inside the current buffer.
    const size_t buffer_begin = offset - working_buffer.size();
    if (!working_buffer.empty() && static_cast<size_t>(off) >= buffer_begin && static_cast<size_t>(off) <= offset)
    {
        pos = working_buffer.begin() + (off - buffer_begin);
        return off;
    }
    resetWorkingBuffer();
    offset = static_cast<size_t>(off);
    return off;
}

void ReadBufferFromRados::setReadUntilPosition(size_t position)
{
    read_until_position = position;
    if (offset > position)
    {
        /// Drop what was read past the new bound, keeping the position.
        const size_t current = getPosition();
        resetWorkingBuffer();
        offset = current;
    }
}

size_t ReadBufferFromRados::readBigAt(char * to, size_t n, size_t range_begin, const std::function<bool(size_t)> & progress_callback) const
{
    if (range_begin >= size)
        return 0;
    n = std::min<size_t>(n, size - range_begin);
    return readRange(to, n, range_begin, progress_callback);
}

bool ReadBufferFromRados::nextImpl()
{
    const size_t end = std::min<size_t>(size, read_until_position.value_or(size));
    if (offset >= end)
        return false;

    if (use_external_buffer)
        working_buffer = internal_buffer;
    else
        working_buffer = Buffer(memory.data(), memory.data() + memory.size());

    const size_t n = std::min<size_t>(working_buffer.size(), end - offset);
    readRange(working_buffer.begin(), n, offset, {});
    working_buffer.resize(n);
    offset += n;
    return true;
}

void ReadBufferFromRados::resetWorkingBuffer()
{
    working_buffer.resize(0);
    pos = working_buffer.end();
}

size_t ReadBufferFromRados::readRange(char * to, size_t n, UInt64 from, const std::function<bool(size_t)> & progress_callback) const
{
    if (n == 0)
        return 0;

    ResourceGuard guard(ResourceGuard::Metrics::getIORead(), io_scheduling.read_resource_link, n);

    const UInt64 end = from + n;
    const UInt64 stripe_size = objects.getStripeSize();
    const RadosClusterPtr & cluster = objects.getCluster();
    /// Destroyed before the records it gives to the reaper could be released, on every way out of this function.
    RadosAioWindow window(cluster->getReaper(), max_inflight_ops);

    UInt64 next_start = from;
    size_t done = 0;
    while (done < n)
    {
        /// One operation per stripe the range touches, as many as the window allows.
        while (!window.full() && next_start < end)
        {
            const UInt64 index = next_start / stripe_size;
            const UInt64 offset_in_stripe = next_start % stripe_size;
            const size_t length = std::min<UInt64>(end - next_start, stripe_size - offset_in_stripe);
            RadosAioOperation & operation = window.add(cluster->api(), objects.getIoCtx());
            objects.startRead(operation, key, index, offset_in_stripe, length);
            next_start += length;
        }

        /// In order, so that the destination is filled from its start and the progress is contiguous.
        const int rc = window.front().wait();
        RadosAioOperationPtr operation = window.popFront();
        objects.checkRead(*operation, rc);
        const size_t length = operation->buffer.size();
        memcpy(to + done, operation->buffer.data(), length);
        done += length;

        if (progress_callback && progress_callback(length))
            break;
    }
    /// A read stopped by the progress callback: nothing writes to `to` after this.
    window.abandon();

    /// Not holding the resource while the throttler sleeps.
    guard.unlock(done);
    if (throttler)
        throttler->throttle(done);
    return done;
}

}
