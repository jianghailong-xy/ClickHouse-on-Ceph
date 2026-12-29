#include <Disks/DiskObjectStorage/ObjectStorages/Rados/RadosAio.h>

#include <Disks/DiskObjectStorage/ObjectStorages/Rados/RadosException.h>

#include <Common/CurrentThread.h>
#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/ThreadPool.h>
#include <Common/ThreadStatus.h>
#include <Common/logger_useful.h>
#include <Common/setThreadName.h>

#include <base/errnoToString.h>

#include <cerrno>
#include <chrono>
#include <ctime>

namespace ProfileEvents
{
    extern const Event RadosRequestErrors;
    extern const Event RadosTimeouts;
    extern const Event RadosRequestMicroseconds;
    extern const Event RadosAbandonedOperations;
}

namespace CurrentMetrics
{
    extern const Metric RadosAioOperations;
    extern const Metric RadosAbandonedAioOperations;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int QUERY_WAS_CANCELLED;
    extern const int RADOS_ERROR;
}

namespace FailPoints
{
    extern const char rados_aio_skip_cancel[];
}

namespace
{

/// Only `clock_gettime`, which the completion callback may call.
UInt64 monotonicNanoseconds() noexcept
{
    timespec ts{};
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return static_cast<UInt64>(ts.tv_sec) * 1'000'000'000ULL + static_cast<UInt64>(ts.tv_nsec);
}

}

RadosAioOperation::RadosAioOperation(const RadosAPI & rados_, rados_ioctx_t ioctx_)
    : rados(rados_)
    , ioctx(ioctx_)
{
}

RadosAioOperation::~RadosAioOperation()
{
    if (isInFlight())
    {
        /// A bug of the owner. Releasing the record now would free memory that librados may still write to.
        chassert(false && "A RADOS operation record is destroyed while its operation is in flight");
        waitUninterruptibly();
    }
    if (completion)
        rados.aio_release(completion);
    if (write_op)
        rados.release_write_op(write_op);
}

rados_write_op_t RadosAioOperation::newWriteOperation()
{
    chassert(!isInFlight());
    if (write_op)
    {
        rados.release_write_op(write_op);
        write_op = nullptr;
    }
    write_op = rados.create_write_op();
    if (!write_op)
        throw Exception(ErrorCodes::RADOS_ERROR, "Cannot create a RADOS write operation");
    return write_op;
}

void RadosAioOperation::prepareStart(ProfileEvents::Event requests)
{
    chassert(!isInFlight());
    if (completion)
    {
        rados.aio_release(completion);
        completion = nullptr;
    }
    result.reset();
    start_error.reset();

    if (int rc = rados.aio_create_completion2(this, &RadosAioOperation::onComplete, &completion); rc < 0)
    {
        completion = nullptr;
        throw RadosException(rc, "Cannot create a RADOS completion for {}: {}", object_key, errnoToString(-rc));
    }

    metric_increment.emplace(CurrentMetrics::RadosAioOperations);
    ProfileEvents::increment(requests);
    started_ns = monotonicNanoseconds();
    ++attempts;

    /// Before librados gets the operation: the callback may run before the call that starts it returns.
    std::lock_guard lock(mutex);
    in_flight = true;
}

void RadosAioOperation::finishStart(int rc)
{
    if (rc >= 0)
        return;
    /// Refused: librados did not take the completion, so the callback will not run.
    std::lock_guard lock(mutex);
    in_flight = false;
    completed_ns = started_ns;
    start_error = rc;
}

void RadosAioOperation::onComplete(rados_completion_t /* completion */, void * arg) noexcept
{
    /// A librados finisher thread: no allocation, no ClickHouse code, no exception, nothing that waits but this mutex.
    auto * operation = static_cast<RadosAioOperation *>(arg);
    const UInt64 now = monotonicNanoseconds();
    std::lock_guard lock(operation->mutex);
    operation->completed_ns = now;
    operation->in_flight = false;
    /// Under the mutex: once the owner sees the record complete, which needs the mutex, the callback no longer uses it.
    operation->completed.notify_all();
}

bool RadosAioOperation::isInFlight() const
{
    std::lock_guard lock(mutex);
    return in_flight;
}

int RadosAioOperation::wait()
{
    std::unique_lock lock(mutex);
    while (in_flight)
    {
        if (completed.wait_for(lock, std::chrono::milliseconds(cancellation_check_period_ms), [this] { return !in_flight; }))
            break;

        /// Nothing else interrupts the wait: a stuck OSD would keep a killed query waiting for `op_timeout_ms`.
        /// Not under the mutex, which the callback needs.
        lock.unlock();
        if (CurrentThread::isInitialized() && CurrentThread::get().isQueryCanceled())
        {
            CurrentThread::get().throwIfQueryCanceled();
            throw Exception(ErrorCodes::QUERY_WAS_CANCELLED, "The query was cancelled while waiting for the RADOS operation on {}", object_key);
        }
        lock.lock();
    }
    lock.unlock();
    return collectResult();
}

int RadosAioOperation::waitUninterruptibly()
{
    {
        std::unique_lock lock(mutex);
        completed.wait(lock, [this] { return !in_flight; });
    }
    return collectResult();
}

int RadosAioOperation::collectResult()
{
    if (result)
        return *result;

    const int rc = start_error ? *start_error : rados.aio_get_return_value(completion);
    ProfileEvents::increment(ProfileEvents::RadosRequestMicroseconds, (completed_ns - started_ns) / 1000);
    if (rc < 0 && rc != -ENOENT && rc != -EEXIST && rc != -ECANCELED)
    {
        ProfileEvents::increment(ProfileEvents::RadosRequestErrors);
        if (rc == -ETIMEDOUT)
            ProfileEvents::increment(ProfileEvents::RadosTimeouts);
    }
    metric_increment.reset();
    result = rc;
    return rc;
}

void RadosAioOperation::cancel() noexcept
{
    if (!rados.aio_cancel)
        return;
    /// As with a library without `rados_aio_cancel`: abandoned operations stay in flight until they end by themselves.
    fiu_do_on(FailPoints::rados_aio_skip_cancel, { return; });
    {
        std::lock_guard lock(mutex);
        if (!in_flight)
            return;
    }
    /// Not under the mutex: librados may complete the operation, and run the callback, inside this call. The completion
    /// stays valid, because only the owner, which is the caller, releases it. `-ENOENT` means it has just completed.
    rados.aio_cancel(ioctx, completion);
}


RadosAioReaper::RadosAioReaper()
{
    thread = std::make_unique<ThreadFromGlobalPoolNoTracingContextPropagation>([this] { run(); });
}

RadosAioReaper::~RadosAioReaper()
{
    {
        std::lock_guard lock(mutex);
        shutdown = true;
    }
    has_work.notify_all();
    /// The thread releases every queued record before it exits.
    thread->join();
}

void RadosAioReaper::abandon(RadosAioOperationPtr operation) noexcept
{
    if (!operation)
        return;

    operation->cancel();
    if (!operation->isInFlight())
    {
        /// Completed: nothing can write to its buffer any more.
        operation.reset();
        return;
    }

    CurrentMetrics::add(CurrentMetrics::RadosAbandonedAioOperations);

    std::unique_lock lock(mutex);
    if (shutdown)
    {
        /// Nothing abandons after the shutdown, because the buffers keep the cluster handle alive. Should it happen,
        /// waiting here is the only way not to release memory librados may write to.
        lock.unlock();
        operation->waitUninterruptibly();
        operation.reset();
        CurrentMetrics::sub(CurrentMetrics::RadosAbandonedAioOperations);
        return;
    }

    RadosAioOperation * raw = operation.release();
    raw->next_abandoned = nullptr;
    if (last)
        last->next_abandoned = raw;
    else
        first = raw;
    last = raw;
    lock.unlock();
    has_work.notify_one();
}

void RadosAioReaper::run()
{
    DB::setThreadName(ThreadName::RADOS_AIO_REAPER);

    while (true)
    {
        RadosAioOperationPtr operation;
        {
            std::unique_lock lock(mutex);
            has_work.wait(lock, [this] { return first != nullptr || shutdown; });
            if (!first)
                return;
            operation.reset(first);
            first = first->next_abandoned;
            if (!first)
                last = nullptr;
        }
        operation->next_abandoned = nullptr;

        /// Waits as long as librados needs: the operation ends with its result, `-ECANCELED`, or `-ETIMEDOUT` after
        /// `op_timeout_ms`. Only then the buffer can be released.
        const int rc = operation->waitUninterruptibly();
        LOG_TEST(getLogger("RadosAioReaper"), "Released the abandoned RADOS operation on {} with result {}", operation->object_key, rc);
        operation.reset();
        CurrentMetrics::sub(CurrentMetrics::RadosAbandonedAioOperations);
    }
}


RadosAioWindow::RadosAioWindow(RadosAioReaper & reaper_, size_t max_in_flight_)
    : reaper(reaper_)
    , max_in_flight(std::max<size_t>(max_in_flight_, 1))
{
}

RadosAioWindow::~RadosAioWindow()
{
    abandon();
}

RadosAioOperation & RadosAioWindow::add(const RadosAPI & rados, rados_ioctx_t ioctx)
{
    return add(std::make_unique<RadosAioOperation>(rados, ioctx));
}

RadosAioOperation & RadosAioWindow::add(RadosAioOperationPtr operation)
{
    chassert(!operation->isInFlight());
    operations.push_back(std::move(operation));
    return *operations.back();
}

RadosAioOperationPtr RadosAioWindow::popFront()
{
    chassert(!operations.front()->isInFlight());
    auto operation = std::move(operations.front());
    operations.pop_front();
    return operation;
}

void RadosAioWindow::abandon() noexcept
{
    /// Cancel all first, so that they end together instead of one after another. Counted before: `rados_aio_cancel` may
    /// complete an operation at once.
    for (auto & operation : operations)
    {
        if (operation->isInFlight())
            ProfileEvents::increment(ProfileEvents::RadosAbandonedOperations);
        operation->cancel();
    }
    while (!operations.empty())
    {
        reaper.abandon(std::move(operations.front()));
        operations.pop_front();
    }
}

}
