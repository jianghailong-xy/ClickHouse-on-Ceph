/// What the errors of librados mean for a part whose objects are on a `rados` disk (work item `P3.1`). A test with a real cluster
/// (`06512_scmt_rados_check_table`) provokes a few of them.

#include <Disks/DiskObjectStorage/ObjectStorages/Rados/RadosException.h>
#include <Storages/MergeTree/checkDataPart.h>

#include <gtest/gtest.h>

#include <cerrno>

using namespace DB;

namespace
{

/// Through the base class, as `ThreadPool` and the buffers hand exceptions over.
std::exception_ptr errorOf(int rados_code)
{
    try
    {
        const RadosException error(rados_code, "RADOS read of {} failed", "object");
        const std::unique_ptr<Poco::Exception> copy(error.clone());
        copy->rethrow();
    }
    catch (...)
    {
        return std::current_exception();
    }
}

}

TEST(RadosException, ErrorsOfAccessNeverMarkAPartAsBroken)
{
    for (int code : {ETIMEDOUT, EAGAIN, ENOTCONN, ESHUTDOWN, ECONNRESET, EACCES, EPERM, ENOSPC, EDQUOT})
    {
        SCOPED_TRACE(code);
        EXPECT_TRUE(isRetryableException(errorOf(-code)));
        EXPECT_FALSE(isIOErrorException(errorOf(-code)));
        EXPECT_FALSE(RadosException(-code, "error").isErrorOfData());
    }
}

TEST(RadosException, ErrorsOfData)
{
    for (int code : {ENOENT, EIO, ENODATA})
    {
        SCOPED_TRACE(code);
        EXPECT_FALSE(isRetryableException(errorOf(-code)));
        EXPECT_EQ(isIOErrorException(errorOf(-code)), code == EIO);
        EXPECT_TRUE(RadosException(-code, "error").isErrorOfData());
    }
}

/// An error of the request itself tells nothing about the data, and the same request fails again.
TEST(RadosException, OtherErrors)
{
    for (int code : {EINVAL, EOPNOTSUPP, E2BIG})
    {
        SCOPED_TRACE(code);
        EXPECT_FALSE(isRetryableException(errorOf(-code)));
        EXPECT_FALSE(RadosException(-code, "error").isErrorOfData());
    }
}
