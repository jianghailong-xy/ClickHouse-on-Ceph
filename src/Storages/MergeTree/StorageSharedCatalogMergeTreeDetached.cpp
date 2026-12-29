/// `DETACH`, `ATTACH` and `DROP DETACHED` of parts and partitions of `SharedCatalogMergeTree` (work item `P5.3`). A detached part
/// is a state of its record in the catalog, not a directory: nothing is copied or renamed (protocol sections 7.4 - 7.6).

#include <Storages/MergeTree/StorageSharedCatalogMergeTree.h>

#include <Common/Exception.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/OptimizedRegularExpression.h>
#include <Common/SetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/likePatternToRegexp.h>
#include <Common/logger_useful.h>
#include <Common/scope_guard_safe.h>
#include <Core/Settings.h>
#include <Core/UUID.h>
#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage.h>
#include <Interpreters/Context.h>
#include <Interpreters/PartLog.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTPartition.h>
#include <Storages/MergeTree/AlterConversions.h>
#include <Storages/MergeTree/Compaction/MergePredicates/SharedCatalogMergePredicate.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/MergeTree/PatchParts/PatchPartsUtils.h>
#include <Storages/MergeTree/SharedCatalog/Blobset.h>
#include <Storages/MergeTree/SharedCatalog/CatalogLogTailer.h>
#include <Storages/MergeTree/SharedCatalog/CatalogNode.h>
#include <Storages/MergeTree/SharedCatalog/CatalogState.h>
#include <Storages/MergeTree/SharedCatalog/DetachCommit.h>
#include <Storages/MergeTree/SharedCatalog/DropCommit.h>
#include <Storages/MergeTree/SharedCatalog/ReaderRegistration.h>
#include <Storages/PartitionCommands.h>

#include <algorithm>
#include <functional>
#include <memory>
#include <optional>
#include <tuple>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int BAD_DATA_PART_NAME;
    extern const int NOT_IMPLEMENTED;
    extern const int NO_SUCH_DATA_PART;
    extern const int TABLE_SIZE_LIMIT_EXCEEDED;
    extern const int UNKNOWN_STATUS_OF_TRANSACTION;
}

namespace Setting
{
    extern const SettingsUInt64 insert_keeper_max_retries;
}

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsUInt64 max_parts_per_commit;
}

namespace
{

using namespace SharedCatalog;

constexpr UInt64 APPLY_OWN_COMMIT_TIMEOUT_MS = 300'000;

String nameOf(const CatalogPartRecord & record)
{
    return catalogPartInfoFromRecord(record).getPartNameV1();
}

/// The UUIDs of the parts for which `filter` holds, in the order of `MergeTreePartInfo`: `ATTACH PARTITION` gives new block
/// numbers in this order, which decides which row `ReplacingMergeTree` keeps.
template <typename Filter>
VectorWithMemoryTracking<UUID> chooseParts(const MapWithMemoryTracking<UUID, CatalogPartRecord> & parts, Filter && filter)
{
    VectorWithMemoryTracking<const CatalogPartRecord *> chosen;
    for (const auto & [_, record] : parts)
        if (filter(record))
            chosen.push_back(&record);
    std::ranges::sort(chosen, [](const auto * lhs, const auto * rhs)
    {
        return std::tie(lhs->partition_id, lhs->min_block, lhs->max_block) < std::tie(rhs->partition_id, rhs->min_block, rhs->max_block);
    });

    VectorWithMemoryTracking<UUID> result;
    result.reserve(chosen.size());
    for (const auto * record : chosen)
        result.push_back(record->part_uuid);
    return result;
}

using RecordFilter = std::function<bool(const CatalogPartRecord &)>;

/// The detached parts that match `filter` when the command starts, and at later bases those of them that are left: parts
/// detached meanwhile are not part of the command. A block range is never used again, so the name identifies a detached part.
DetachCommitRequest::Select selectDetached(RecordFilter filter_)
{
    return [filter = std::move(filter_), first = std::optional<SetWithMemoryTracking<UUID>>{}](const CatalogState & state) mutable
    {
        auto chosen = chooseParts(state.detachedParts(),
            [&](const CatalogPartRecord & record) { return first ? first->contains(record.part_uuid) : filter(record); });
        if (!first)
            first.emplace(chosen.begin(), chosen.end());
        return chosen;
    };
}

/// One detached part. If it is gone, also when another command took it after the first basis, the command fails.
DetachCommitRequest::Select selectDetachedPart(const String & part_name)
{
    return [part_name](const CatalogState & state)
    {
        auto chosen = chooseParts(state.detachedParts(), [&](const CatalogPartRecord & record) { return nameOf(record) == part_name; });
        if (chosen.empty())
            throw Exception(ErrorCodes::BAD_DATA_PART_NAME, "Detached part \"{}\" not found", part_name);
        return chosen;
    };
}

String partNameFromAST(const ASTPtr & partition)
{
    const auto * literal = partition->as<ASTLiteral>();
    if (!literal)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Expected a string literal for part name, got: {}", partition->formatForErrorMessage());
    return literal->value.safeGet<String>();
}

bool isAllPartitions(const ASTPtr & partition)
{
    const auto * partition_ast = partition->as<ASTPartition>();
    return partition_ast && partition_ast->all;
}

}

DetachedPartsInfo StorageSharedCatalogMergeTree::getDetachedParts() const
{
    DetachedPartsInfo result;
    const auto * catalog_tailer = getTailerIfActivated();
    if (!catalog_tailer)
        return result;
    for (const auto & [_, record] : catalog_tailer->detachedParts())
    {
        DetachedPartInfo info;
        static_cast<MergeTreePartInfo &>(info) = catalogPartInfoFromRecord(record);
        info.dir_name = nameOf(record);
        info.valid_name = true;
        info.catalog_part = DetachedPartInfo::CatalogPart{
            .disk_name = object_storage->getName(),
            .path = Blobset::manifestKey(record.manifest_blobset, record.manifestPartUUID()),
            .bytes_on_disk = record.bytes,
            .modification_time = record.creation_time_sec,
        };
        result.push_back(std::move(info));
    }
    return result;
}

VectorWithMemoryTracking<DetachCommitResult> StorageSharedCatalogMergeTree::commitDetachedState(
    DetachCommitRequest request, const ContextPtr & query_context)
{
    auto & catalog_tailer = getTailer();
    catalog_node->checkNotZombie();
    const size_t max_retries = query_context->getSettingsRef()[Setting::insert_keeper_max_retries];
    const auto get_zookeeper = makeCatalogZooKeeperGetter(catalog_node, query_context, "StorageSharedCatalogMergeTree::commitDetachedState");

    request.root = catalog_node->root();
    request.table_root = catalog_paths->root;
    request.issuer_node = catalog_node->registry().nodeId();
    request.issuer_incarnation = catalog_node->registry().incarnation();
    request.max_parts = std::max<size_t>(1, (*getSettings())[MergeTreeSetting::max_parts_per_commit]);

    /// The parts of the choice, over all batches.
    const auto select = std::make_shared<DetachCommitRequest::Select>(std::move(request.select));
    request.select = [select](const CatalogState & state) { return (*select)(state); };

    const bool log_removed_parts = request.kind == DetachCommitRequest::Kind::Detach && getContext()->getPartLog() != nullptr;
    VectorWithMemoryTracking<DetachCommitResult> results;
    while (true)
    {
        request.commit_id = UUIDHelpers::generateV4();
        DataPartsVector parts_before;
        if (log_removed_parts)
        {
            catalog_tailer.recordRemovedParts(request.commit_id);
            parts_before = getDataPartsVectorForInternalUsage({DataPartState::Active}, {DataPartKind::Regular});
        }
        SCOPE_EXIT_SAFE({
            if (log_removed_parts)
                catalog_tailer.takeRemovedParts(request.commit_id);
        });

        DetachCommit commit(request, get_zookeeper, catalog_tailer, max_retries);
        auto result = commit.run();
        if (!result.position)
            break;
        LOG_INFO(log, "Committed the change of the detached state of {} parts at catalog position {} (basis {}, {} attempts, "
            "{} unknown outcomes, {} new bases{}), {} parts are left",
            result.parts.size(), *result.position, result.basis, result.attempts, result.unknown_outcomes, result.new_bases,
            result.resolved_by_log ? ", resolved by the log" : "", result.remaining);

        /// The query returns once this node applied its commits, and its working set has them.
        const auto wait = catalog_tailer.waitForPosition(*result.position, APPLY_OWN_COMMIT_TIMEOUT_MS);
        if (wait != CatalogWaitResult::Reached)
            throw Exception(ErrorCodes::UNKNOWN_STATUS_OF_TRANSACTION,
                "The change of the detached state of parts was committed to the catalog of table {} at position {}, but this node did "
                "not apply it (wait result {})", getStorageID().getNameForLogs(), *result.position, static_cast<int>(wait));
        if (log_removed_parts)
            writeDroppedPartsLog(catalog_tailer.takeRemovedParts(request.commit_id), parts_before);

        const bool last = result.remaining == 0;
        results.push_back(std::move(result));
        if (last)
            break;
    }

    if (!results.empty() && request.kind != DetachCommitRequest::Kind::DropDetached)
    {
        syncWorkingSet();
        /// As in `commitDrop`: the background task may have moved the position without removing the parts from memory yet.
        removeOutdatedPartsAfterSync();
    }
    return results;
}

void StorageSharedCatalogMergeTree::detachPart(const String & part_name, const ContextPtr & query_context)
{
    DetachCommitRequest request;
    request.kind = DetachCommitRequest::Kind::Detach;
    request.command = "DETACH PART " + part_name;
    /// Never a part that merged it instead: that would detach rows that were not asked for.
    request.select = [part_name, table = getStorageID().getNameForLogs()](const CatalogState & state)
    {
        auto chosen = chooseParts(state.activeParts(), [&](const CatalogPartRecord & record) { return nameOf(record) == part_name; });
        if (chosen.empty())
            throw Exception(ErrorCodes::NO_SUCH_DATA_PART, "No active part {} in table {}", part_name, table);
        return chosen;
    };
    commitDetachedState(std::move(request), query_context);
}

void StorageSharedCatalogMergeTree::detachPartition(const ASTPtr & partition, const ContextPtr & query_context)
{
    const bool all = isAllPartitions(partition);
    VectorWithMemoryTracking<String> partitions;
    if (!all)
    {
        const String partition_id = getPartitionIDFromQuery(partition, query_context);
        if (isPatchPartitionId(partition_id))
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Cannot detach partition '{}' of table {}: it holds the patch parts of lightweight updates, which could not be attached "
                "again. To apply the updates to the data, use `ALTER TABLE ... APPLY PATCHES`", partition_id, getStorageID().getNameForLogs());
        partitions.push_back(partition_id);
    }

    getTailer();
    const size_t max_retries = query_context->getSettingsRef()[Setting::insert_keeper_max_retries];
    const auto get_zookeeper = makeCatalogZooKeeperGetter(catalog_node, query_context, "StorageSharedCatalogMergeTree::detachPartition");
    /// Before the first basis, see `newestDeduplicationHash`.
    const Int64 newest_hash
        = DropCommit::newestDeduplicationHash(get_zookeeper, *catalog_paths, all, partitions, max_retries, log.load());

    DetachCommitRequest request;
    request.kind = DetachCommitRequest::Kind::Detach;
    request.command = all ? "DETACH PARTITION ALL" : "DETACH PARTITION " + partitions.front();
    /// Everything committed up to the first basis; inserts after it stay. The part of a merge of both is detached.
    request.select = [all, partitions, last_block = std::optional<UInt64>{}](const CatalogState & state) mutable
    {
        if (!last_block)
            last_block = 2 * *state.position();
        return chooseParts(state.activeParts(), [&](const CatalogPartRecord & record)
        {
            return record.kind == CatalogPartKind::Regular && (all || record.partition_id == partitions.front()) && record.min_block <= *last_block;
        });
    };
    commitDetachedState(std::move(request), query_context);

    try
    {
        DropCommit::clearDeduplicationUpTo(get_zookeeper, *catalog_paths, newest_hash, all, partitions, max_retries, log.load());
    }
    catch (Exception & e)
    {
        e.addMessage("The parts of table {} were detached, but the deduplication hashes of the partitions were not cleared: an "
            "identical insert into them is deduplicated until they are", getStorageID().getNameForLogs());
        throw;
    }
}

PartitionCommandsResultInfo StorageSharedCatalogMergeTree::attachPartition(
    const PartitionCommand & command, const StorageMetadataPtr &, ContextPtr query_context)
{
    auto component_guard = Coordination::setCurrentComponent("StorageSharedCatalogMergeTree::attachPartition");
    if (!command.from_path.empty())
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
            "`ATTACH PART ... FROM` is not supported by {}: a detached part is a record in the catalog, not a directory", getName());

    DetachCommitRequest request;
    request.kind = DetachCommitRequest::Kind::AttachDetached;
    request.keep_level = merging_params.mode == MergingParams::Ordinary;
    if (command.part)
    {
        const String part_name = partNameFromAST(command.partition);
        validateDetachedPartName(part_name);
        request.select = selectDetachedPart(part_name);
    }
    else if (isAllPartitions(command.partition))
    {
        request.select = selectDetached([](const CatalogPartRecord &) { return true; });
    }
    else
    {
        request.select = selectDetached([partition_id = getPartitionIDFromQuery(command.partition, query_context)](const CatalogPartRecord & record)
        {
            return record.partition_id == partition_id;
        });
    }

    /// An active part that cannot be loaded makes the table unavailable on every node: load the parts before they are attached.
    /// The pin keeps the files of a part that is dropped meanwhile from garbage collection.
    getTailer();
    const auto pin = reader_registration->acquireQueryPin();
    /// A detached part has the layout of the table, so no pending `RENAME COLUMN` or `DROP COLUMN` changes which column is read.
    const auto metadata_snapshot = getInMemoryMetadataPtr(query_context, false);
    const auto columns_to_check = getColumnsWithSimpleAggregateFunction(metadata_snapshot);
    request.select = [this, select = std::move(request.select), columns_to_check, checked = MapWithMemoryTracking<UUID, NewPartSize>{}](
        const CatalogState & state) mutable
    {
        auto chosen = select(state);
        for (const auto & part_uuid : chosen)
        {
            const auto * record = state.findDetachedPart(part_uuid);
            /// The commit refuses a part with an old layout with a better message.
            if (!record || record->layout_version < state.lastConversionLayout() || checked.contains(part_uuid))
                continue;
            try
            {
                const auto part = loadPartFromCatalog(*record);
                checkSimpleAggregateFunctionsOfPart(*part, AlterConversions{}, columns_to_check);
                checked.emplace(part_uuid, NewPartSize(part));
            }
            catch (Exception & e)
            {
                e.addMessage("Cannot attach the detached part {}", nameOf(*record));
                throw;
            }
        }

        NewPartSizes sizes;
        for (const auto & part_uuid : chosen)
            if (const auto it = checked.find(part_uuid); it != checked.end())
                sizes.push_back(it->second);
        if (auto message = findExceededTableSizeLimitForNewParts(sizes, /*reservation=*/ nullptr))
            throw Exception(std::move(*message), ErrorCodes::TABLE_SIZE_LIMIT_EXCEEDED);
        return chosen;
    };

    PartitionCommandsResultInfo result;
    for (const auto & batch : commitDetachedState(std::move(request), query_context))
        for (size_t i = 0; i < batch.parts.size(); ++i)
            result.push_back(PartitionCommandResultInfo{
                .command_type = "ATTACH PART",
                .partition_id = batch.attached_parts[i].partition_id,
                .part_name = nameOf(batch.attached_parts[i]),
                .old_part_name = nameOf(batch.parts[i]),
            });
    return result;
}

void StorageSharedCatalogMergeTree::dropDetached(const ASTPtr & partition, bool part, bool part_like, ContextPtr query_context)
{
    auto component_guard = Coordination::setCurrentComponent("StorageSharedCatalogMergeTree::dropDetached");
    DetachCommitRequest request;
    request.kind = DetachCommitRequest::Kind::DropDetached;
    if (part_like)
    {
        const auto regexp = std::make_shared<const OptimizedRegularExpression>(
            likePatternToRegexp(partNameFromAST(partition)), OptimizedRegularExpression::RE_NO_CAPTURE | OptimizedRegularExpression::RE_DOT_NL);
        request.select = selectDetached([regexp](const CatalogPartRecord & record) { return regexp->match(nameOf(record)); });
    }
    else if (part)
    {
        const String part_name = partNameFromAST(partition);
        validateDetachedPartName(part_name);
        request.select = selectDetachedPart(part_name);
    }
    else if (isAllPartitions(partition))
    {
        request.select = selectDetached([](const CatalogPartRecord &) { return true; });
    }
    else
    {
        request.select = selectDetached([partition_id = getPartitionIDFromQuery(partition, query_context)](const CatalogPartRecord & record)
        {
            return record.partition_id == partition_id;
        });
    }
    commitDetachedState(std::move(request), query_context);
}

}
