#pragma once

#include <Disks/DiskObjectStorage/ObjectStorages/Rados/RadosAPI.h>
#include <Common/CurrentMetrics.h>
#include <Common/DequeWithMemoryTracking.h>
#include <Common/PODArray.h>
#include <Common/ProfileEvents.h>
#include <Common/ThreadPool_fwd.h>

#include <condition_variable>
#include <memory>
#include <mutex>
#include <optional>

namespace DB
{

/// One asynchronous librados operation and the buffer it reads into or writes from: the operation record of design
/// section 4.2 ("Buffer lifetime and cancellation", `P1R.6`).
///
/// The record, its buffer, its completion and its write operation are created and released on ClickHouse threads
/// only. The completion callback runs on a librados finisher thread, which has no `ThreadStatus` and no
/// `MemoryTracker`, so it only stores the time of the completion, marks the record complete and signals, under the
/// record's own mutex: it never allocates, releases, throws, or calls ClickHouse code. Whoever observes the
/// completion releases the record: the thread that waits for it, or, for an operation its owner gave up on, the
/// reaper (`RadosAioReaper`). A record is never released while its operation is in flight, because librados may still
/// write into its buffer.
///
/// A record serves one operation at a time; `start` may be called again once the previous operation completed (a
/// retry of a timed out write).
class RadosAioOperation
{
public:
    RadosAioOperation(const RadosAPI & rados_, rados_ioctx_t ioctx_);

    /// Must not be in flight: owners hand in-flight records to the reaper. Should that be broken, it waits for the
    /// operation rather than free memory librados may still write to.
    ~RadosAioOperation();

    RadosAioOperation(const RadosAioOperation &) = delete;
    RadosAioOperation & operator=(const RadosAioOperation &) = delete;

    /// The data of a write, or the destination of a read.
    PODArray<char> buffer;

    /// The RADOS object of the operation, kept for the messages and valid while the operation is in flight.
    String object_key;
    /// Where in the logical object the operation reads or writes, for the owner.
    UInt64 stripe_index = 0;
    UInt64 offset_in_stripe = 0;
    /// Which item of a batch the operation belongs to, for the owner (the logical object of a batch removal).
    size_t batch_index = 0;
    /// How many times an operation was started with this record (the retries of a timed out write).
    size_t attempts = 0;

    /// Starts an operation: `submit(completion)` makes one `rados_aio_*` call with the completion and returns its result.
    /// Counts one request in `requests`. If librados refuses the operation (a negative result), the record is complete
    /// with that result, and the callback will not run.
    template <typename Submit>
    void start(ProfileEvents::Event requests, Submit && submit)
    {
        prepareStart(requests);
        finishStart(submit(completion));
    }

    /// A new `rados_write_op_t` for the next start of a write, released with the record or by the next call, so that
    /// it lives as long as its operation is in flight. Must not be called while an operation is in flight.
    rados_write_op_t newWriteOperation();

    /// Waits for the operation and returns its result (`rados_aio_get_return_value`): a negative errno or a
    /// non-negative value. Throws, with the operation still in flight, if the query of the current thread is cancelled
    /// meanwhile; it checks that every `cancellation_check_period_ms`, because nothing else wakes the waiter. Counts
    /// the time of the operation and its failure in the profile events, like a synchronous request. A missing object
    /// (`-ENOENT`), an existing one on an exclusive creation (`-EEXIST`) and a cancelled operation (`-ECANCELED`) are
    /// not failures.
    int wait();

    /// As `wait`, but never interrupted, for the reaper.
    int waitUninterruptibly();

    bool isInFlight() const;

    /// Asks librados to cancel the operation if it is in flight and the library has `rados_aio_cancel`, without
    /// waiting: the callback still runs, with `-ECANCELED` or the real result.
    void cancel() noexcept;

    static constexpr UInt64 cancellation_check_period_ms = 100;

private:
    friend class RadosAioReaper;

    void prepareStart(ProfileEvents::Event requests);
    void finishStart(int rc);
    int collectResult();

    static void onComplete(rados_completion_t completion, void * arg) noexcept;

    const RadosAPI & rados;
    const rados_ioctx_t ioctx;
    rados_completion_t completion = nullptr;
    rados_write_op_t write_op = nullptr;

    mutable std::mutex mutex;
    std::condition_variable completed;
    /// Set before librados gets the operation, reset by the callback. Guarded by `mutex`.
    bool in_flight = false;
    /// Monotonic times in nanoseconds; `completed_ns` is written by the callback under `mutex`.
    UInt64 started_ns = 0;
    UInt64 completed_ns = 0;
    /// The result of a refused start, when there is no completion to ask.
    std::optional<int> start_error;
    /// The result, once collected (and counted in the profile events) after the completion.
    std::optional<int> result;

    std::optional<CurrentMetrics::Increment> metric_increment;

    /// The next record in the queue of the reaper, which owns the record from `abandon` until it releases it.
    RadosAioOperation * next_abandoned = nullptr;
};

using RadosAioOperationPtr = std::unique_ptr<RadosAioOperation>;

/// Releases the operations that their owners gave up on while they were in flight (a cancelled query, an error of
/// another operation, a cancelled or destroyed write buffer): it cancels them where librados can, and releases each one
/// on its own thread once librados completed it. One per cluster handle; it waits for all of them before the handle is
/// shut down, so destroying it may wait for operations in flight (they end at the latest after `op_timeout_ms`).
class RadosAioReaper
{
public:
    RadosAioReaper();
    ~RadosAioReaper();

    RadosAioReaper(const RadosAioReaper &) = delete;
    RadosAioReaper & operator=(const RadosAioReaper &) = delete;

    /// Takes the record. A completed one is released at once, on the calling thread; an in-flight one is cancelled and
    /// queued without allocating, so it is safe in destructors and during the unwinding of an exception.
    void abandon(RadosAioOperationPtr operation) noexcept;

private:
    void run();

    std::mutex mutex;
    std::condition_variable has_work;
    /// An intrusive list of owned records, through `RadosAioOperation::next_abandoned`, so that `abandon` does not
    /// allocate.
    RadosAioOperation * first = nullptr;
    RadosAioOperation * last = nullptr;
    bool shutdown = false;

    std::unique_ptr<ThreadFromGlobalPoolNoTracingContextPropagation> thread;
};

/// The operations of one buffer that are in flight, in the order they were started, at most `max_in_flight`.
/// An operation is added before it is started, so that adding cannot fail while it is in flight. Destroying the window,
/// or `abandon`, hands every operation still in it to the reaper; completed ones are released at once.
class RadosAioWindow
{
public:
    RadosAioWindow(RadosAioReaper & reaper_, size_t max_in_flight_);
    ~RadosAioWindow();

    RadosAioWindow(const RadosAioWindow &) = delete;
    RadosAioWindow & operator=(const RadosAioWindow &) = delete;

    bool empty() const { return operations.empty(); }
    bool full() const { return operations.size() >= max_in_flight; }
    size_t size() const { return operations.size(); }

    /// Adds a new record at the back and returns it, not started.
    RadosAioOperation & add(const RadosAPI & rados, rados_ioctx_t ioctx);

    /// Adds an existing record at the back, not in flight (a retry). If adding fails, the record is released.
    RadosAioOperation & add(RadosAioOperationPtr operation);

    RadosAioOperation & front() { return *operations.front(); }

    /// Removes the oldest record, which must have completed.
    RadosAioOperationPtr popFront();

    void abandon() noexcept;

private:
    RadosAioReaper & reaper;
    const size_t max_in_flight;
    DequeWithMemoryTracking<RadosAioOperationPtr> operations;
};

}
