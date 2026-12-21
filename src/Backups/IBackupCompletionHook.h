#pragma once

#include <memory>
#include <vector>


namespace DB
{

/// Something that a table has to do after its data was written to a backup, added with `BackupEntriesCollector::addCompletionHook`.
/// A `SharedCatalogMergeTree` table pins the parts of the backup in its catalog and releases them here.
///
/// If the backup fails or is cancelled at any point, the hook is destroyed without the calls that did not happen yet, and its
/// destructor must clean up. The hook is destroyed after the backup entries.
class IBackupCompletionHook
{
public:
    virtual ~IBackupCompletionHook() = default;

    /// All the backup entries of this host are written. An exception fails the backup.
    virtual void onEntriesWritten() = 0;

    /// The metadata of the backup is written: the backup is complete. Called only on the host that writes it. An exception makes
    /// the `BACKUP` query fail, though the destination has a complete backup.
    virtual void onBackupFinalized() = 0;
};

using BackupCompletionHookPtr = std::unique_ptr<IBackupCompletionHook>;
using BackupCompletionHooks = std::vector<BackupCompletionHookPtr>;

}
