#pragma once

#include <Disks/DiskObjectStorage/ObjectStorages/Rados/RadosObjectStorage.h>
#include <IO/ReadBufferFromFileBase.h>
#include <IO/ReadSettings.h>
#include <Common/Scheduler/ResourceLink.h>
#include <Common/IThrottler.h>

namespace DB
{

/// Reads a striped logical object of a `rados` disk (design section 4.4). Seekable, right-bounded, with an external
/// buffer if asked, and with `readBigAt` for parallel ranged reads (`ParallelReadBuffer`, the userspace page cache).
///
/// Every read, of the next buffer or by `readBigAt`, is split at the stripe boundaries into `rados_aio_read`
/// operations, of which at most `max_inflight_ops` are in flight (`P1R.6`). Each reads into the buffer of its own
/// operation record, which is copied to the destination once it completed, in order. When a read is given up while
/// operations are in flight (an error, a cancelled query, a progress callback that returns `true`), the destination
/// is never written to again: the records go to the reaper of the cluster handle, which releases them when librados
/// completes them.
///
/// `readBigAt` is const and may run in several threads at once: each call has its own window.
class ReadBufferFromRados : public ReadBufferFromFileBase
{
public:
    ReadBufferFromRados(
        RadosStripedObjects objects_,
        String key_,
        UInt64 size_,
        const ReadSettings & read_settings,
        bool use_external_buffer_,
        size_t max_inflight_ops_);

    String getFileName() const override { return key; }

    off_t getPosition() override { return static_cast<off_t>(offset - available()); }

    /// The filesystem cache (`CachedOnDiskReadBufferFromFile`) compares it with its offsets to reuse a reader, and
    /// `ReadBufferFromRemoteFSGather` checks it (a `chassert`, so only in debug and sanitizer builds).
    size_t getFileOffsetOfBufferEnd() const override { return offset; }

    off_t seek(off_t off, int whence) override;

    void setReadUntilPosition(size_t position) override;

    void setReadUntilEnd() override { read_until_position.reset(); }

    bool supportsRightBoundedReads() const override { return true; }

    bool supportsExternalBufferMode() const override { return use_external_buffer; }

    bool supportsReadAt() override { return true; }

    /// Every read is an operation of its own, so there is no open stream that a seek would close. To read through a gap costs its bytes and
    /// saves nothing.
    bool isSeekCheap() override { return true; }

    size_t readBigAt(char * to, size_t n, size_t range_begin, const std::function<bool(size_t)> & progress_callback) const override;

private:
    bool nextImpl() override;

    void resetWorkingBuffer();

    /// Reads `n` bytes of the object from `from` into `to`, inside the object. Calls `progress_callback` with the bytes
    /// of each completed operation, in order, and stops when it returns `true`. Returns how many bytes it read.
    /// Under the I/O scheduling of the workload and the server and query read throttlers (section 4.9).
    size_t readRange(char * to, size_t n, UInt64 from, const std::function<bool(size_t)> & progress_callback) const;

    const RadosStripedObjects objects;
    const String key;
    const UInt64 size;
    const bool use_external_buffer;
    const size_t max_inflight_ops;
    const IOSchedulingSettings io_scheduling;
    const ThrottlerPtr throttler;
    /// The position in the object after the end of `working_buffer`.
    size_t offset = 0;
    std::optional<size_t> read_until_position;
};

}
