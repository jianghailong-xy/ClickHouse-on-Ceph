#include <Storages/MergeTree/SharedCatalog/BucketFilter.h>

#include <Storages/MergeTree/SharedCatalog/BucketMap.h>
#include <Storages/MergeTree/SharedCatalog/ShardingKey.h>

#include <Columns/ColumnConst.h>
#include <Common/Exception.h>
#include <Core/Block.h>
#include <DataTypes/DataTypesNumber.h>
#include <Functions/FunctionFactory.h>

#include <algorithm>
#include <charconv>
#include <limits>

namespace DB::ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}

namespace DB::SharedCatalog
{

BucketSet BucketSet::parse(const String & text, UInt64 bucket_count)
{
    const auto parse_bucket = [&](std::string_view number)
    {
        UInt64 bucket = 0;
        const char * end = number.data() + number.size();
        if (const auto [parsed, error] = std::from_chars(number.data(), end, bucket); error != std::errc() || parsed != end)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "The list of buckets '{}' is malformed: expected numbers and ranges of buckets, separated by commas, such as '0-63,200'", text);
        if (bucket >= bucket_count)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "The list of buckets '{}' has bucket {}, but the table has {} buckets, 0 to {}", text, bucket, bucket_count, bucket_count - 1);
        return bucket;
    };

    BucketSet result;
    if (text.empty())
        return result;

    VectorWithMemoryTracking<BucketRun> runs;
    std::string_view rest = text;
    while (true)
    {
        const size_t comma = rest.find(',');
        std::string_view item = rest.substr(0, comma);
        while (item.starts_with(' '))
            item.remove_prefix(1);
        while (item.ends_with(' '))
            item.remove_suffix(1);

        const size_t dash = item.find('-');
        const UInt64 first = parse_bucket(item.substr(0, dash));
        const UInt64 last = dash == std::string_view::npos ? first : parse_bucket(item.substr(dash + 1));
        if (first > last)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The list of buckets '{}' has a range that ends before it starts: {}-{}", text, first, last);
        runs.push_back({first, last});

        if (comma == std::string_view::npos)
            break;
        rest.remove_prefix(comma + 1);
    }

    std::ranges::sort(runs, {}, &BucketRun::first);
    for (const auto & run : runs)
    {
        if (!result.bucket_runs.empty() && run.first <= result.bucket_runs.back().last + 1)
            result.bucket_runs.back().last = std::max(result.bucket_runs.back().last, run.last);
        else
            result.bucket_runs.push_back(run);
    }
    return result;
}

String BucketSet::toString() const
{
    String result;
    for (const auto & run : bucket_runs)
    {
        if (!result.empty())
            result += ",";
        result += std::to_string(run.first);
        if (run.last != run.first)
            result += "-" + std::to_string(run.last);
    }
    return result;
}

BucketFilter makeBucketFilter(
    const ShardingKey & sharding_key, const BucketSet & buckets, UInt64 bucket_count, const Block & header, const Names & result_columns,
    const ContextPtr & context)
{
    ActionsDAG actions(header.getColumnsWithTypeAndName());

    const auto add_function = [&](const String & name, ActionsDAG::NodeRawConstPtrs arguments) -> const ActionsDAG::Node *
    {
        return &actions.addFunction(FunctionFactory::instance().get(name, context), std::move(arguments), /*result_name=*/ {});
    };
    const auto add_constant = [&](const DataTypePtr & type, UInt64 value) -> const ActionsDAG::Node *
    {
        return &actions.addColumn(type->createColumnConst(1, value), type, std::to_string(value));
    };
    const DataTypePtr boolean = make_intrusive<DataTypeUInt8>();
    const DataTypePtr hash_type = make_intrusive<DataTypeUInt64>();

    const ActionsDAG::Node * condition = nullptr;
    if (buckets.runs().empty())
    {
        condition = add_constant(boolean, 0);
    }
    else
    {
        ActionsDAG::NodeRawConstPtrs key_columns;
        for (const auto & name : sharding_key.columnNames())
            key_columns.push_back(&actions.findInOutputs(name));
        const auto * hash = add_function("sipHash64", std::move(key_columns));

        ActionsDAG::NodeRawConstPtrs run_conditions;
        for (const auto & run : buckets.runs())
        {
            const HashRange range = hashRangeOfBuckets(run.first, run.last, bucket_count);
            ActionsDAG::NodeRawConstPtrs bounds;
            if (range.min != 0)
                bounds.push_back(add_function("greaterOrEquals", {hash, add_constant(hash_type, range.min)}));
            if (range.max != std::numeric_limits<UInt64>::max())
                bounds.push_back(add_function("less", {hash, add_constant(hash_type, range.max + 1)}));
            if (bounds.empty())
                bounds.push_back(add_constant(boolean, 1));
            run_conditions.push_back(bounds.size() == 1 ? bounds.front() : add_function("and", std::move(bounds)));
        }
        condition = run_conditions.size() == 1 ? run_conditions.front() : add_function("or", std::move(run_conditions));
    }

    /// The condition gets a name of its own, so that removing it removes no column that the query reads.
    String column_name = "__scmt_buckets";
    while (header.has(column_name))
        column_name += "_";

    ActionsDAG::NodeRawConstPtrs outputs;
    for (const auto & name : result_columns)
        outputs.push_back(&actions.findInOutputs(name));
    outputs.push_back(&actions.addAlias(*condition, column_name));
    actions.getOutputs() = std::move(outputs);
    return {std::move(actions), std::move(column_name)};
}

}
