#pragma once

#include <Storages/MergeTree/MergeTreeData.h>


namespace DB
{

/// Calculates checksums and compares them with checksums.txt.
IMergeTreeDataPart::Checksums checkDataPart(
    MergeTreeData::DataPartPtr data_part,
    bool require_checksums,
    bool & is_broken_projection,
    std::function<bool()> is_cancelled = []{ return false; },
    bool throw_on_broken_projection = false,
    bool allow_direct_io = true,
    /// Reads the data from the storage itself, never from a cache of the server.
    bool bypass_caches = false);

bool isNotEnoughMemoryErrorCode(int code);
bool isRetryableException(std::exception_ptr exception_ptr);
/// True for an I/O error (`EIO`) of a read, open or stat: the access failed, which does not mean that the data is wrong.
bool isIOErrorException(std::exception_ptr exception_ptr);
/// True for the cancellation of the current query (`KILL QUERY`, a client disconnect or `max_execution_time`),
/// which can surface from inside a part read and says nothing about the part.
bool isQueryCancellation(std::exception_ptr exception_ptr);

/// True for an object store answering "this object does not exist" (S3 NoSuchKey, Azure HTTP 404).
/// Whether the error describes the disk or the configuration of this server rather than the contents of
/// the backup. The files of the part have already been copied from the backup to the destination disk, so
/// an OS-level failure while accessing them is a failure of that disk (no space, readonly filesystem,
/// permissions, I/O error, ...) - except for a missing file, which means the backup does not contain it.
/// `UNIQUE_KEY_DENSE_INDEX_UNREADABLE` means that `unique_key_index.sst` could not be validated on the
/// destination disk and was left in place for a retry (a corrupt one is rebuilt instead), so it says
/// nothing about the backup either.
bool isDestinationSideError(const Exception & e);

/// Disjoint from isRetryableException: both providers classify not-found as non-retryable.
bool isObjectStorageNotFoundException(std::exception_ptr exception_ptr);

}
