#include <Disks/DiskObjectStorage/ObjectStorages/Rados/RadosRequest.h>

#include <Common/Exception.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int RADOS_ERROR;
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
