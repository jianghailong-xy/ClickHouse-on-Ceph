#include <Functions/FunctionConstantBase.h>
#include <DataTypes/DataTypeString.h>
#include <Disks/DiskObjectStorage/ObjectStorages/Rados/RadosAPI.h>

namespace DB
{

namespace
{

/// Loads librados with `RadosAPI` and returns its version, e.g. `18.2.7`. Throws `SUPPORT_IS_DISABLED` in builds
/// without the `rados` disk. It proves that the running server binary can load librados.
class FunctionRadosLibraryVersion final : public FunctionConstantBase<FunctionRadosLibraryVersion, String, DataTypeString>
{
public:
    static constexpr auto name = "radosLibraryVersion";
    static FunctionPtr create(ContextPtr) { return std::make_shared<FunctionRadosLibraryVersion>(); }
    FunctionRadosLibraryVersion() : FunctionConstantBase(RadosAPI::instance().versionString()) {}
};

}

REGISTER_FUNCTION(RadosLibraryVersion)
{
    FunctionDocumentation::Description description = "Loads librados and returns its version. Throws `SUPPORT_IS_DISABLED` if the build does not support the `rados` disk.";
    FunctionDocumentation::Syntax syntax = "radosLibraryVersion()";
    FunctionDocumentation::Arguments arguments = {};
    FunctionDocumentation::ReturnedValue returned_value = {"The API version of the loaded librados library (`rados_version`), not the Ceph release.", {"String"}};
    FunctionDocumentation::Examples examples = {{"Usage", "SELECT radosLibraryVersion()", "3.0.0"}};
    FunctionDocumentation::IntroducedIn introduced_in = {26, 12};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::Other;
    factory.registerFunction<FunctionRadosLibraryVersion>(FunctionDocumentation{description, syntax, arguments, {}, returned_value, examples, introduced_in, category});
}

}
