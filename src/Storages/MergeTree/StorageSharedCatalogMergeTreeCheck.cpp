/// `CHECK TABLE` of `SharedCatalogMergeTree` (work item `P5.8`, design section 5.13).

#include <Storages/MergeTree/StorageSharedCatalogMergeTree.h>

#include <Common/ErrnoException.h>
#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/ZooKeeper/IKeeper.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/logger_useful.h>
#include <Core/Settings.h>
#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage.h>
#include <Disks/DiskObjectStorage/ObjectStorages/Rados/RadosException.h>
#include <IO/ReadHelpers.h>
#include <IO/ReadSettings.h>
#include <IO/S3Common.h>
#include <Interpreters/Context.h>
#include <Interpreters/ProcessList.h>
#include <Parsers/ASTPartition.h>
#include <Storages/MergeTree/ColumnsSubstreams.h>
#include <Storages/MergeTree/Compaction/MergePredicates/SharedCatalogMergePredicate.h>
#include <Storages/MergeTree/SharedCatalog/Blobset.h>
#include <Storages/MergeTree/SharedCatalog/CatalogLogTailer.h>
#include <Storages/MergeTree/SharedCatalog/CatalogState.h>
#include <Storages/MergeTree/SharedCatalog/IPartManifestStore.h>
#include <Storages/MergeTree/SharedCatalog/PartManifest.h>
#include <Storages/MergeTree/SharedCatalog/ReaderRegistration.h>
#include <Storages/MergeTree/checkDataPart.h>
#include <Storages/MergeTree/checkProjectionContents.h>

#include <algorithm>

namespace DB
{

namespace ErrorCodes
{
    extern const int ABORTED;
    extern const int CORRUPTED_DATA;
    extern const int INVALID_CONFIG_PARAMETER;
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
    extern const int NO_SUCH_DATA_PART;
    extern const int SCMT_BLOB_MISSING;
    extern const int SUPPORT_IS_DISABLED;
    extern const int TABLE_IS_READ_ONLY;
}

namespace FailPoints
{
    extern const char check_table_inject_no_keeper[];
    extern const char check_table_inject_part_check_cancelled[];
    extern const char check_table_inject_retryable_zk_error[];
    extern const char check_table_inject_shutdown_abort[];
    extern const char scmt_check_table_before_part[];
}

namespace Setting
{
    extern const SettingsBool check_query_verify_projection_deleted_rows;
}

/// The parts one `CHECK TABLE` query checks: the active parts of one applied catalog state, and the pin that keeps garbage
/// collection from removing them until the query ends.
struct StorageSharedCatalogMergeTree::CheckTasks final : public IStorage::DataValidationTasksBase
{
    struct Task
    {
        SharedCatalog::CatalogPartRecord record;
        MergeTreePartInfo info;
        /// The part of the working set, if the node holds it. Otherwise the part is loaded for the check alone.
        DataPartPtr loaded_part;
    };

    std::optional<Task> next()
    {
        std::lock_guard lock(mutex);
        if (position == tasks.size())
            return std::nullopt;
        return std::move(tasks[position++]);
    }

    size_t size() const override
    {
        std::lock_guard lock(mutex);
        return tasks.size() - position;
    }

    ContextPtr context;
    /// Declared before the tasks: released after their parts.
    SharedCatalog::ReaderQueryPinPtr pin;
    mutable std::mutex mutex;
    VectorWithMemoryTracking<Task> tasks;
    size_t position = 0;
};

namespace
{

using namespace SharedCatalog;

/// Whether an error of the check of a part tells that its data is damaged. Fail closed: only an error about the contents does.
/// An error of the access to Keeper or to the object storage, of a resource of the server, or of the code does not. A missing
/// blob is reported as `SCMT_BLOB_MISSING` by `FaultInjectingObjectStorage`, whatever the storage answers for it.
bool isErrorOfData(std::exception_ptr error)
{
    if (isRetryableException(error) || isQueryCancellation(error))
        return false;
    try
    {
        std::rethrow_exception(error);
    }
#if USE_AWS_S3
    catch (const S3Exception &)
    {
        return false;
    }
#endif
    catch (const RadosException & e)
    {
        return e.isErrorOfData();
    }
    catch (const Coordination::Exception &)
    {
        return false;
    }
    catch (const ErrnoException &)
    {
        return false;
    }
    catch (const Exception & e)
    {
        /// `INVALID_CONFIG_PARAMETER`: the disk of this server is not the one that the part was written to.
        return e.code() != ErrorCodes::LOGICAL_ERROR && e.code() != ErrorCodes::NOT_IMPLEMENTED && e.code() != ErrorCodes::SUPPORT_IS_DISABLED
            && e.code() != ErrorCodes::INVALID_CONFIG_PARAMETER;
    }
    catch (...)
    {
        /// Ok: the errors of the clients of the storages that are not a `DB::Exception`, such as those of Azure and of the file system.
        return false;
    }
}

/// Throws if a blob does not exist or has another size than the manifest says.
void checkBlob(const IObjectStorage & storage, const String & file_name, const ManifestBlobRef & ref)
{
    const auto metadata = storage.tryGetObjectMetadata(ref.blob_key, /*with_tags=*/ false);
    if (!metadata)
        throw Exception(ErrorCodes::SCMT_BLOB_MISSING, "Blob {} of file {} does not exist in the object storage", ref.blob_key, file_name);
    if (metadata->size_bytes != ref.size)
        throw Exception(ErrorCodes::CORRUPTED_DATA, "Blob {} of file {} has {} bytes in the object storage and {} in the manifest of the part",
            ref.blob_key, file_name, metadata->size_bytes, ref.size);
}

/// Throws if a blob of the part or of its projections does not exist or has a wrong size.
void checkAllBlobs(const IObjectStorage & storage, const PartManifest & manifest)
{
    for (const auto & [name, ref] : manifest.files)
        checkBlob(storage, name, ref);
    for (const auto & [projection, files] : manifest.projection_files)
        for (const auto & [name, ref] : files)
            checkBlob(storage, projection + ".proj/" + name, ref);
}

/// `checkDataPart` does not look at the files that `checksums.txt` does not list. Those which the manifest holds itself are
/// covered by its checksum, and these are the ones in blobs.
void checkBlobsWithoutChecksums(
    const IObjectStorage & storage,
    const IMergeTreeDataPart & part,
    const MapWithMemoryTracking<String, ManifestBlobRef> & files,
    const ReadSettings & read_settings)
{
    for (const auto & [name, ref] : files)
    {
        if (part.checksums.files.contains(name))
            continue;
        checkBlob(storage, name, ref);

        if (name != IMergeTreeDataPart::COLUMNS_SUBSTREAMS_FILE_NAME)
            continue;
        ColumnsSubstreams stored;
        auto in = part.getDataPartStorage().readFile(name, read_settings, std::nullopt);
        stored.readText(*in);
        assertEOF(*in);
        if (stored.toString() != part.getColumnsSubstreams().toString())
            throw Exception(ErrorCodes::CORRUPTED_DATA, "File {} of part {} differs from what was loaded: {} instead of {}",
                name, part.name, stored.toString(), part.getColumnsSubstreams().toString());
    }
}

}

IStorage::DataValidationTasksPtr StorageSharedCatalogMergeTree::getCheckTaskList(
    const CheckTaskFilter & check_task_filter, ContextPtr query_context)
{
    auto component_guard = Coordination::setCurrentComponent("StorageSharedCatalogMergeTree::getCheckTaskList");

    /// What any node committed before the query is checked.
    auto & catalog_tailer = getTailer();
    if (const auto status = catalog_tailer.syncAndApplyToTip(); status != CatalogTailerStatus::Running)
        throw Exception(ErrorCodes::TABLE_IS_READ_ONLY, "The catalog of table {} is not applied (status {}): the table does not serve",
            getStorageID().getNameForLogs(), static_cast<int>(status));

    auto tasks = std::make_shared<CheckTasks>();
    tasks->context = query_context;
    /// The pin first, then the state, which is then at a position at least the pinned one (design section 5.9).
    tasks->pin = acquireQueryPin(query_context);

    /// The parts come from the catalog, and not from the working set: it cannot follow the catalog when the manifest of a new
    /// part is damaged, and the check has to report that part. The parts are loaded with the metadata of the state.
    CatalogState state;
    {
        std::lock_guard sync_lock(working_set_mutex);
        state = catalog_tailer.stateSnapshot();
        useMetadataOfState(state);
    }

    std::optional<String> partition_id;
    if (const auto * partition = std::get_if<ASTPtr>(&check_task_filter))
    {
        if (!(*partition)->as<ASTPartition>())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Expected partition, got {}", (*partition)->formatForErrorMessage());
        partition_id = getPartitionIDFromQuery(*partition, query_context);
    }
    const auto * part_name = std::get_if<String>(&check_task_filter);

    for (const auto & [_, record] : state.activeParts())
    {
        /// The patch parts of a partition hold updates of its rows.
        if (partition_id && record.partition_id != *partition_id && basePartitionIdOf(record) != *partition_id)
            continue;
        auto info = catalogPartInfoFromRecord(record);
        if (part_name && info.getPartNameV1() != *part_name)
            continue;
        tasks->tasks.push_back({.record = record, .info = std::move(info), .loaded_part = nullptr});
    }
    if (part_name && tasks->tasks.empty())
        throw Exception(ErrorCodes::NO_SUCH_DATA_PART, "No such data part '{}' to check in table '{}'",
            *part_name, getStorageID().getFullTableName());

    std::sort(tasks->tasks.begin(), tasks->tasks.end(), [](const auto & lhs, const auto & rhs)
    {
        return std::forward_as_tuple(lhs.info.isPatch(), lhs.info) < std::forward_as_tuple(rhs.info.isPatch(), rhs.info);
    });

    MapWithMemoryTracking<UUID, DataPartPtr> loaded_parts;
    for (auto & part : getDataPartsVectorForInternalUsage({DataPartState::Active, DataPartState::Outdated}, {DataPartKind::Regular, DataPartKind::Patch}))
        loaded_parts.emplace(part->uuid, part);
    for (auto & task : tasks->tasks)
        if (auto it = loaded_parts.find(task.record.part_uuid); it != loaded_parts.end())
            task.loaded_part = it->second;

    LOG_DEBUG(log, "Checking {} parts at catalog position {} with pin {}", tasks->tasks.size(), *state.position(), tasks->pin->position());
    return tasks;
}

std::optional<CheckResult> StorageSharedCatalogMergeTree::checkDataNext(DataValidationTasksPtr & check_task_list)
{
    auto component_guard = Coordination::setCurrentComponent("StorageSharedCatalogMergeTree::checkDataNext");
    auto & tasks = assert_cast<CheckTasks &>(*check_task_list);
    auto task = tasks.next();
    if (!task)
        return std::nullopt;

    /// Only when a part is left: a check of every part is complete whatever happens after it.
    bool stopped = tasks.pin->isCancelled();
    fiu_do_on(FailPoints::check_table_inject_shutdown_abort, { stopped = true; });
    fiu_do_on(FailPoints::check_table_inject_no_keeper, { stopped = true; });
    const auto throw_if_stopped = [&]
    {
        if (stopped)
            throw Exception(ErrorCodes::ABORTED,
                "The check of table {} was stopped: the table was shut down, or the node lost its Keeper session; retry the query",
                getStorageID().getNameForLogs());
    };
    throw_if_stopped();
    /// The state is pinned, and this part is not read yet.
    FailPointInjection::pauseFailPoint(FailPoints::scmt_check_table_before_part);

    const String name = task->info.getPartNameV1();
    CheckResult result(name, true, "");
    std::optional<PartManifest> manifest;
    DataPartPtr part = std::move(task->loaded_part);
    std::exception_ptr error;
    try
    {
        fiu_do_on(FailPoints::check_table_inject_retryable_zk_error,
        {
            throw Coordination::Exception(Coordination::Error::ZCONNECTIONLOSS, "Injected retryable ZooKeeper error for the check_table_inject_retryable_zk_error failpoint");
        });

        const String manifest_key = Blobset::manifestKey(task->record.manifest_blobset, task->record.manifestPartUUID());
        manifest = manifest_store->read(manifest_key);
        if (const UInt64 checksum = PartManifestFormat::checksum(PartManifestFormat::serialize(*manifest)); checksum != task->record.manifest_checksum)
            throw Exception(ErrorCodes::CORRUPTED_DATA, "Manifest {} has checksum {}, the catalog record of the part has {}",
                manifest_key, checksum, task->record.manifest_checksum);

        if (!part)
        {
            auto new_part = loadPartFromCatalog(task->record);
            /// The part is never in the working set: not `Temporary` (nothing to roll back) and not `Outdated` (no removal pending).
            new_part->setState(DataPartState::Active);
            part = std::move(new_part);
        }

        /// The data is in the object storage once, and a cache of this node says nothing about it.
        bool is_broken_projection = false;
        checkDataPart(
            part, /*require_checksums=*/ true, is_broken_projection, /*is_cancelled=*/ [&] { return tasks.pin->isCancelled(); },
            /*throw_on_broken_projection=*/ true, /*allow_direct_io=*/ true, /*bypass_caches=*/ true);

        ReadSettings read_settings;
        read_settings.disableCaches();
        checkBlobsWithoutChecksums(*object_storage, *part, manifest->files, read_settings);
        for (const auto & [projection_name, projection_part] : part->getProjectionParts())
            if (auto it = manifest->projection_files.find(projection_name); it != manifest->projection_files.end())
                checkBlobsWithoutChecksums(*object_storage, *projection_part, it->second, read_settings);
    }
    catch (...)
    {
        error = std::current_exception();
    }

    /// `checkDataPart` returns without checking the whole part when it is cancelled.
    stopped = tasks.pin->isCancelled();
    fiu_do_on(FailPoints::check_table_inject_part_check_cancelled, { stopped = true; });
    throw_if_stopped();

    if (error)
    {
        String damage = getExceptionMessage(error, /*with_stacktrace=*/ false);
        if (!isErrorOfData(error))
        {
            /// With `INVALID_CONFIG_PARAMETER` the disk is not the one of the part, and none of the blobs would be found there.
            if (isQueryCancellation(error) || !manifest || getExceptionErrorCode(error) == ErrorCodes::INVALID_CONFIG_PARAMETER)
                rethrowErrorOfAccess(error, name);
            /// A truncated blob can fail a read as an error of the access: S3 refuses a range after the end of the object.
            try
            {
                checkAllBlobs(*object_storage, *manifest);
            }
            catch (...)
            {
                if (!isErrorOfData(std::current_exception()))
                    rethrowErrorOfAccess(std::current_exception(), name);
                damage = getCurrentExceptionMessage(/*with_stacktrace=*/ false) + ". The check failed with: " + damage;
                error = nullptr;
            }
            if (error)
                rethrowErrorOfAccess(error, name);
        }
        result = CheckResult(name, false, damage);
    }

    if (part && tasks.context->getSettingsRef()[Setting::check_query_verify_projection_deleted_rows])
    {
        try
        {
            result = addProjectionContentsCheck(part, tasks.context, result);
        }
        catch (...)
        {
            /// The damage that is found already is reported, also when the damaged part cannot be read for this check.
            if (result.success || isQueryCancellation(std::current_exception()))
                throw;
            tryLogCurrentException(log, "Cannot check the contents of the projections of the damaged part " + name);
        }
    }

    /// Without the reader node of the pin, garbage collection may have removed the blobs of a part that was merged since: the
    /// part is reported only if the pin still protected it after the failure.
    if (!result.success && !reader_registration->isPinProtected(*tasks.pin))
        throw Exception(ErrorCodes::ABORTED,
            "The check of part {} of table {} failed after the node lost its registration as a reader of the table, so the part may have "
            "been removed by garbage collection; retry the query. The check failed with: {}",
            name, getStorageID().getNameForLogs(), result.failure_message);
    return result;
}

void StorageSharedCatalogMergeTree::rethrowErrorOfAccess(std::exception_ptr error, const String & part_name) const
{
    if (isRetryableException(error) || isQueryCancellation(error))
        std::rethrow_exception(error);
    /// `InterpreterCheckQuery` reports any other error as a failed check of the table.
    throw Exception(ErrorCodes::ABORTED, "Part {} of table {} could not be checked, which does not mean that it is damaged: {}",
        part_name, getStorageID().getNameForLogs(), getExceptionMessage(error, /*with_stacktrace=*/ false));
}

}
