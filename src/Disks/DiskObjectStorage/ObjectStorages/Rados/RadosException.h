#pragma once

#include <Common/Exception.h>

namespace DB
{

/// The error code of ClickHouse for a failed librados request.
int radosErrorCode(int rados_code);

/// A failed librados request. It keeps the `errno` of librados, which tells more than the error code of ClickHouse: whether the
/// request failed because of the object or because of the access to it.
class RadosException : public Exception
{
public:
    /// `rados_code` is what librados returned, a negative `errno`.
    template <typename... Args>
    RadosException(int rados_code, FormatStringHelper<Args...> fmt, Args &&... args)
        : Exception(PreformattedMessage{fmt.format(std::forward<Args>(args)...)}, radosErrorCode(rados_code)), rados_errno(-rados_code)
    {
    }

    int getErrno() const { return rados_errno; }

    /// The access to the cluster failed, was refused or was interrupted: the same request can succeed later, and the failure says
    /// nothing about the object.
    bool isErrorOfAccess() const;

    /// The object does not exist or cannot be read. `EIO` is here: Ceph repairs an object that has an intact copy (or enough
    /// shards) while it serves the read, and answers `EIO` when there is none. The one exception is a pool with the flag `eio`,
    /// which an operator sets to refuse the requests to the pool.
    bool isErrorOfData() const;

    RadosException * clone() const override { return new RadosException(*this); }
    void rethrow() const override { throw *this; } /// NOLINT(bugprone-exception-copy-constructor-throws,cert-err60-cpp)

private:
    int rados_errno;
};

}
