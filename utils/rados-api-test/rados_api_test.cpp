#include <Disks/DiskObjectStorage/ObjectStorages/Rados/RadosAPI.h>

#include <Common/Exception.h>

#include <cstdio>
#include <cstring>
#include <set>
#include <string>

using namespace DB;

namespace
{

int failed = 0;

void check(bool condition, const char * what)
{
    std::printf("%s: %s\n", condition ? "PASS" : "FAIL", what);
    if (!condition)
        ++failed;
}

void dummy() {}

struct Fake
{
    std::set<std::string> missing;
};

void * resolve(void * context, const char * name)
{
    return static_cast<Fake *>(context)->missing.contains(name) ? nullptr : reinterpret_cast<void *>(&dummy);
}

}

int main()
{
    {
        Fake fake;
        bool ok = true;
        try
        {
            RadosAPI api = RadosAPI::fromResolver(resolve, &fake);
            ok = api.version && api.create && api.conf_read_file && api.conf_set && api.connect && api.shutdown && api.ioctx_create
                && api.ioctx_destroy && api.ioctx_set_namespace && api.write_full && api.read && api.remove && api.stat;
        }
        catch (...)
        {
            ok = false;
        }
        check(ok, "all symbols present: the table is filled and nothing throws");
    }

    {
        Fake fake;
        fake.missing = {"rados_stat", "rados_write_full", "rados_version"};
        int code = 0;
        std::string message;
        try
        {
            RadosAPI::fromResolver(resolve, &fake);
        }
        catch (const Exception & e)
        {
            code = e.code();
            message = e.message();
        }
        std::printf("message: %s\n", message.c_str());
        check(code == 300 /* CANNOT_DLSYM */, "missing symbols throw CANNOT_DLSYM");
        check(
            message.find("rados_stat") != std::string::npos && message.find("rados_write_full") != std::string::npos
                && message.find("rados_version") != std::string::npos,
            "one exception names every missing symbol");
        check(message.find("rados_connect") == std::string::npos, "present symbols are not named");
    }

    std::printf("%d failed\n", failed);
    return failed ? 1 : 0;
}
