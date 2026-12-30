/// Reads of some of the buckets of a `SharedCatalogMergeTree` table (work item `P4.2`, design section 7.4): the query setting
/// `scmt_read_buckets`. A bucket is a condition on the rows, which is added directly above the read of the parts.

#include <Storages/MergeTree/StorageSharedCatalogMergeTree.h>

#include <Access/ContextAccess.h>
#include <Common/Exception.h>
#include <Core/Settings.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Processors/QueryPlan/FilterStep.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/QueryPlan/SourceStepWithFilter.h>
#include <Storages/MergeTree/MergeTreeDataSelectExecutor.h>
#include <Storages/MergeTree/SharedCatalog/BucketFilter.h>
#include <Storages/MergeTree/SharedCatalog/BucketMap.h>
#include <Storages/SelectQueryInfo.h>
#include <Storages/StorageProxy.h>
#include <Storages/StorageSnapshot.h>

#include <algorithm>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int LOGICAL_ERROR;
    extern const int SUPPORT_IS_DISABLED;
    extern const int UNKNOWN_TABLE;
}

namespace Setting
{
    extern const SettingsUInt64 query_plan_max_step_description_length;
    extern const SettingsMap scmt_read_buckets;
}

namespace
{

/// Whether `name`, a table of the current database or `database.table`, is a table of the family that the user can see.
bool isNameOfSharedCatalogTable(const String & name, const ContextPtr & query_context)
{
    const auto is_table = [&](const String & database, const String & table)
    {
        if (database.empty() || table.empty() || !query_context->getAccess()->isGranted(AccessType::SHOW_TABLES, database, table))
            return false;
        const auto storage = DatabaseCatalog::instance().tryGetTable({database, table}, query_context);
        return storage && castStorage<StorageSharedCatalogMergeTree>(storage, DeferredTable::Load);
    };

    if (is_table(query_context->getCurrentDatabase(), name))
        return true;
    /// The names are not quoted, and each of them can have dots.
    for (size_t dot = name.find('.'); dot != String::npos; dot = name.find('.', dot + 1))
        if (is_table(name.substr(0, dot), name.substr(dot + 1)))
            return true;
    return false;
}

/// Makes the actions of a `PREWHERE` or of a row policy, which are executed inside the read, also return `columns`: the condition on the
/// buckets is above them. If the filter column is one of `columns`, a copy of it becomes the filter column, so that it can be removed.
void keepColumns(ActionsDAG & actions, String & filter_column_name, bool & remove_filter_column, const Names & columns)
{
    for (const auto & column : columns)
    {
        const auto has_name = [&](const ActionsDAG::Node * node) { return node->result_name == column; };
        const auto input = std::ranges::find_if(actions.getInputs(), has_name);
        /// The actions return a column that they do not read as it is.
        if (input == actions.getInputs().end())
            continue;

        const auto * input_node = *input;
        auto & outputs = actions.getOutputs();
        const auto output = std::ranges::find_if(outputs, has_name);
        if (output == outputs.end())
        {
            outputs.push_back(input_node);
        }
        else if (*output != input_node)
        {
            throw Exception(ErrorCodes::LOGICAL_ERROR, "A filter inside the read of a table returns another column with the name of column {}", column);
        }
        else if (column == filter_column_name)
        {
            filter_column_name = "__scmt_filter";
            remove_filter_column = true;
            outputs.push_back(&actions.addAlias(*input_node, filter_column_name));
        }
    }
}

}

std::optional<SharedCatalog::BucketSet> StorageSharedCatalogMergeTree::getBucketsToRead(const ContextPtr & query_context) const
{
    const Map & entries = query_context->getSettingsRef()[Setting::scmt_read_buckets].value;
    if (entries.empty())
        return std::nullopt;

    const auto table_id = getStorageID();
    /// The body of such a view has the settings of the user who reads the view.
    if (query_context->isSQLSecurityOverriddenBody())
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
            "The setting `scmt_read_buckets` cannot be used in a query of a view with `SQL SECURITY DEFINER` or `SQL SECURITY NONE` that reads "
            "tables of the `SharedCatalogMergeTree` family: it would return results of the view for parts of the rows, which its reader may not see");

    const String * buckets = nullptr;
    for (const auto & entry : entries)
    {
        const auto & name_and_buckets = entry.safeGet<Tuple>();
        const auto & name = name_and_buckets.at(0).safeGet<String>();
        if (name == table_id.getFullNameNotQuoted()
            || (name == table_id.table_name && query_context->getCurrentDatabase() == table_id.database_name))
        {
            if (buckets)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "The setting `scmt_read_buckets` has two entries for table {}", table_id.getNameForLogs());
            buckets = &name_and_buckets.at(1).safeGet<String>();
        }
        else if (!isNameOfSharedCatalogTable(name, query_context))
        {
            /// Without an error the query would read all buckets of the table that the entry was meant for.
            throw Exception(ErrorCodes::UNKNOWN_TABLE,
                "The setting `scmt_read_buckets` names '{}', which is not a table of the `SharedCatalogMergeTree` family. Name the table that has the "
                "buckets as `<table>` or `<database>.<table>`, not an alias of it and not a view or another table that reads it", name);
        }
    }
    if (!buckets)
        return std::nullopt;

    if (sharding_key.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "The setting `scmt_read_buckets` cannot be used with table {}: it has no sharding key, so its rows are in no bucket", table_id.getNameForLogs());
    /// The result tells in which bucket a row is, like a condition on these columns in `WHERE`.
    query_context->checkAccess(AccessType::SELECT, table_id, sharding_key.columnNames());

    getTailer();
    return SharedCatalog::BucketSet::parse(*buckets, bucket_map->bucketCount());
}

void StorageSharedCatalogMergeTree::checkAllBucketsAreRead(const ContextPtr & query_context) const
{
    if (getBucketsToRead(query_context))
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
            "The setting `scmt_read_buckets` names table {}, which the statement changes: the setting is only for reads",
            getStorageID().getNameForLogs());
}

QueryPlanPtr StorageSharedCatalogMergeTree::readBuckets(
    const SharedCatalog::BucketSet & buckets,
    const Names & column_names,
    const StorageSnapshotPtr & pinned_snapshot,
    const SelectQueryInfo & query_info,
    const ContextPtr & query_context,
    size_t max_block_size,
    size_t num_streams) const
{
    const auto & key_columns = sharding_key.columnNames();
    Names columns_to_read = column_names;
    for (const auto & column : key_columns)
        if (!std::ranges::contains(columns_to_read, column))
            columns_to_read.push_back(column);

    SelectQueryInfo info = query_info;
    /// The number of rows that a query without conditions needs: the condition on the buckets drops some of the rows.
    info.trivial_limit = 0;
    if (info.row_level_filter)
    {
        info.row_level_filter = std::make_shared<FilterDAGInfo>(FilterDAGInfo{
            .actions = info.row_level_filter->actions.clone(),
            .column_name = info.row_level_filter->column_name,
            .do_remove_column = info.row_level_filter->do_remove_column});
        keepColumns(info.row_level_filter->actions, info.row_level_filter->column_name, info.row_level_filter->do_remove_column, key_columns);
    }
    if (info.prewhere_info)
    {
        info.prewhere_info = std::make_shared<PrewhereInfo>(info.prewhere_info->clone());
        keepColumns(
            info.prewhere_info->prewhere_actions, info.prewhere_info->prewhere_column_name, info.prewhere_info->remove_prewhere_column, key_columns);
    }

    auto plan = MergeTreeDataSelectExecutor(*this).read(
        columns_to_read, pinned_snapshot, info, query_context, max_block_size, num_streams,
        /*max_block_numbers_to_read=*/ nullptr, /*enable_parallel_reading=*/ false);
    if (!plan || !plan->isInitialized())
        return plan;

    /// The caller gets the columns of the read without the condition.
    const Block result_header = SourceStepWithFilter::applyPrewhereActions(
        pinned_snapshot->getSampleBlockForColumns(column_names), query_info.row_level_filter, query_info.prewhere_info);
    const UInt64 bucket_count = bucket_map->bucketCount();
    auto filter = SharedCatalog::makeBucketFilter(
        sharding_key, buckets, bucket_count, *plan->getCurrentHeader(), result_header.getNames(), query_context);
    auto step = std::make_unique<FilterStep>(
        plan->getCurrentHeader(), std::move(filter.actions), std::move(filter.column_name), /*remove_filter_column=*/ true);
    step->setStepDescription(
        fmt::format("Buckets {} of {}", buckets.toString(), bucket_count),
        query_context->getSettingsRef()[Setting::query_plan_max_step_description_length]);
    plan->addStep(std::move(step));
    return plan;
}

bool StorageSharedCatalogMergeTree::supportsTrivialCountOptimization(const StorageSnapshotPtr & storage_snapshot, ContextPtr query_context) const
{
    return query_context->getSettingsRef()[Setting::scmt_read_buckets].value.empty()
        && MergeTreeData::supportsTrivialCountOptimization(storage_snapshot, query_context);
}

std::optional<IStorage::ColumnDefaultnessStats> StorageSharedCatalogMergeTree::getColumnDefaultnessStats(
    const String & column_name, ContextPtr query_context) const
{
    if (!query_context->getSettingsRef()[Setting::scmt_read_buckets].value.empty())
        return std::nullopt;
    return MergeTreeData::getColumnDefaultnessStats(column_name, query_context);
}

}
