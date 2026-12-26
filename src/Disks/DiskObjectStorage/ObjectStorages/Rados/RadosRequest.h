#pragma once

#include <Disks/DiskObjectStorage/ObjectStorages/Rados/RadosAPI.h>
#include <Common/ProfileEvents.h>
#include <Common/Stopwatch.h>

#include <cerrno>

namespace ProfileEvents
{
    extern const Event RadosRequestErrors;
    extern const Event RadosTimeouts;
    extern const Event RadosRequestMicroseconds;
}

namespace DB
{

/// Makes one synchronous librados request `call` (returning a librados result: negative errno or a non-negative value)
/// and counts it in the profile events: the request in `requests`, its time, and its failure. A missing object
/// (`-ENOENT`), an existing one on an exclusive creation (`-EEXIST`) and a comparison that does not hold (`-ECANCELED`)
/// are answers, not failures.
template <typename Call>
int radosRequest(ProfileEvents::Event requests, Call && call)
{
    ProfileEvents::increment(requests);
    Stopwatch watch;
    const int rc = call();
    ProfileEvents::increment(ProfileEvents::RadosRequestMicroseconds, watch.elapsedMicroseconds());
    if (rc < 0 && rc != -ENOENT && rc != -EEXIST && rc != -ECANCELED)
    {
        ProfileEvents::increment(ProfileEvents::RadosRequestErrors);
        if (rc == -ETIMEDOUT)
            ProfileEvents::increment(ProfileEvents::RadosTimeouts);
    }
    return rc;
}

/// The error code of ClickHouse for a failed librados request.
int radosErrorCode(int rados_code);

/// Owns a `rados_write_op_t`.
class RadosWriteOperation
{
public:
    explicit RadosWriteOperation(const RadosAPI & rados_);
    ~RadosWriteOperation();

    RadosWriteOperation(const RadosWriteOperation &) = delete;
    RadosWriteOperation & operator=(const RadosWriteOperation &) = delete;

    rados_write_op_t get() const { return op; }

private:
    const RadosAPI & rados;
    rados_write_op_t op;
};

}
