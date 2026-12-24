#include <Access/Common/AccessFlags.h>
#include <Access/Common/AccessType.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnString.h>
#include <DataTypes/DataTypesNumber.h>
#include <Functions/FunctionAccessCheck.h>
#include <Functions/FunctionFactory.h>
#include <Functions/FunctionHelpers.h>
#include <Functions/IFunction.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Storages/MergeTree/StorageSharedCatalogMergeTree.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
    extern const int SCMT_TABLE_NOT_SERVED;
}

namespace
{

/** scmtCatalogPosition('database', 'table'): the catalog position this node has applied for a `SharedCatalogMergeTree`
  * table (work item `P1.13`, design section 5.10). An insert is acknowledged after the node applied it, so the value
  * read after an insert is a valid `scmt_min_catalog_version` for a later query on any node.
  */
class FunctionScmtCatalogPosition final : public IFunction
{
public:
    static constexpr auto name = "scmtCatalogPosition";

    static FunctionPtr create(ContextPtr context_) { return std::make_shared<FunctionScmtCatalogPosition>(context_); }

    /// Keeps the access rights of the user and not the context: a stored expression may outlive the query context.
    explicit FunctionScmtCatalogPosition(ContextPtr context_) : access_check(context_) {}

    String getName() const override { return name; }
    size_t getNumberOfArguments() const override { return 2; }
    bool isDeterministic() const override { return false; }
    bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo &) const override { return false; }

    DataTypePtr getReturnTypeImpl(const ColumnsWithTypeAndName & arguments) const override
    {
        for (size_t i = 0; i < arguments.size(); ++i)
            if (!checkColumnConst<ColumnString>(arguments[i].column.get()))
                throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Argument {} of function {} must be a constant String", i + 1, getName());
        return make_intrusive<DataTypeUInt64>();
    }

    ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr &, size_t input_rows_count) const override
    {
        const String database_name = checkAndGetColumnConst<ColumnString>(arguments[0].column.get())->getValue<String>();
        const String table_name = checkAndGetColumnConst<ColumnString>(arguments[1].column.get())->getValue<String>();

        /// The position says how far the table changed, the same as reading it.
        access_check.check(AccessType::SELECT, database_name, table_name);
        const auto table = DatabaseCatalog::instance().getTable({database_name, table_name}, Context::getGlobalContextInstance());
        const auto * storage = dynamic_cast<const StorageSharedCatalogMergeTree *>(table.get());
        if (!storage)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Function {} needs a `SharedCatalogMergeTree` table, {} is {}",
                getName(), table->getStorageID().getNameForLogs(), table->getName());

        const auto position = storage->appliedCatalogPosition();
        if (!position)
            throw Exception(ErrorCodes::SCMT_TABLE_NOT_SERVED,
                "The catalog of table {} is not applied on this node now; retry", table->getStorageID().getNameForLogs());
        return DataTypeUInt64().createColumnConst(input_rows_count, *position);
    }

private:
    const FunctionAccessCheck access_check;
};

}

REGISTER_FUNCTION(ScmtCatalogPosition)
{
    FunctionDocumentation::Description description = R"(
Returns the catalog position this server has applied for a `SharedCatalogMergeTree` table.

An insert into such a table is acknowledged only after the server that ran it has applied the insert's commit, so the value returned there right after the insert is at least the insert's position.
Pass it as the setting `scmt_min_catalog_version` to a later query, on any server of the table, to read the inserted data (read-your-writes across connections and servers).
The function fails with the retryable error `SCMT_TABLE_NOT_SERVED` while the server does not apply the table's catalog.
    )";
    FunctionDocumentation::Syntax syntax = "scmtCatalogPosition(database, table)";
    FunctionDocumentation::Arguments arguments = {
        {"database", "Name of the database.", {"const String"}},
        {"table", "Name of a `SharedCatalogMergeTree` table.", {"const String"}}
    };
    FunctionDocumentation::ReturnedValue returned_value = {"The applied catalog position of the table on this server.", {"UInt64"}};
    FunctionDocumentation::Examples examples = {
    {
        "Read-your-writes on another server",
        R"(
INSERT INTO t VALUES (1);
SELECT scmtCatalogPosition(currentDatabase(), 't');
-- On another server, with the returned position:
SELECT count() FROM t SETTINGS scmt_min_catalog_version = 12;
        )",
        R"(
12
1
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in = {26, 12};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::Other;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};
    factory.registerFunction<FunctionScmtCatalogPosition>(documentation);
}

}
