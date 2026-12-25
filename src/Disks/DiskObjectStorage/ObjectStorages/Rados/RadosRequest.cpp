#include <Disks/DiskObjectStorage/ObjectStorages/Rados/RadosRequest.h>

#include <Common/Exception.h>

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

RadosWriteOperation::RadosWriteOperation(const RadosAPI & rados_) : rados(rados_), op(rados.create_write_op())
{
    if (!op)
        throw Exception(ErrorCodes::RADOS_ERROR, "Cannot create a RADOS write operation");
}

RadosWriteOperation::~RadosWriteOperation()
{
    rados.release_write_op(op);
}

}
