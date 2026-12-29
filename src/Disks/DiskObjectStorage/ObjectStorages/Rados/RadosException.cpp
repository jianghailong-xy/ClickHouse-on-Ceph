#include <Disks/DiskObjectStorage/ObjectStorages/Rados/RadosException.h>

#include <cerrno>

namespace DB
{

namespace ErrorCodes
{
    extern const int ACCESS_DENIED;
    extern const int FILE_DOESNT_EXIST;
    extern const int NOT_ENOUGH_SPACE;
    extern const int RADOS_ERROR;
    extern const int SOCKET_TIMEOUT;
}

int radosErrorCode(int rados_code)
{
    switch (-rados_code)
    {
        case ENOENT:
            return ErrorCodes::FILE_DOESNT_EXIST;
        case ENOSPC:
        case EDQUOT:
            return ErrorCodes::NOT_ENOUGH_SPACE;
        case ETIMEDOUT:
            return ErrorCodes::SOCKET_TIMEOUT;
        case EACCES:
        case EPERM:
            return ErrorCodes::ACCESS_DENIED;
        default:
            return ErrorCodes::RADOS_ERROR;
    }
}

bool RadosException::isErrorOfAccess() const
{
    switch (rados_errno)
    {
        case ETIMEDOUT:
        case EAGAIN:
        case EINTR:
        case EBUSY:
        /// The handle lost its connection, or the cluster put the client on the blocklist (`ESHUTDOWN`).
        case ENOTCONN:
        case ESHUTDOWN:
        case ECONNREFUSED:
        case ECONNRESET:
        case ECONNABORTED:
        case EPIPE:
        case EHOSTUNREACH:
        case ENETUNREACH:
        case ENETDOWN:
        /// The capabilities of the user, or its key.
        case EACCES:
        case EPERM:
        case EROFS:
        /// A full pool, a quota, or the memory of the client.
        case ENOSPC:
        case EDQUOT:
        case ENOMEM:
            return true;
        default:
            return false;
    }
}

bool RadosException::isErrorOfData() const
{
    /// `ENODATA`: an object without the attributes that its writer sets in the same operation.
    return rados_errno == ENOENT || rados_errno == EIO || rados_errno == ENODATA;
}

}
