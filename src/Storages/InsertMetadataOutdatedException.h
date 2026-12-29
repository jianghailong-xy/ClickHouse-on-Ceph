#pragma once

#include <Interpreters/InsertDeduplication.h>
#include <Common/Exception.h>

#include <memory>

namespace DB
{

/// An `INSERT` was refused, definitively, because an `ALTER` changed the structure of the table after the `INSERT` took its metadata.
/// The client can send it again. Who still has the rows, such as the queue of asynchronous inserts, can repeat it with the new
/// metadata, but only if `canRepeat` is true.
class InsertMetadataOutdatedException : public Exception
{
public:
    using Exception::Exception;

    /// Called by the sink of the table named in the `INSERT`, if it knows that nothing of the `INSERT` was written: neither into the
    /// table nor into its views. The hashes are those of the refused block. Only the hashes: `DeduplicationInfo` holds the
    /// `InsertDependenciesBuilder`, which keeps the exception for its views, so neither of them would ever be destroyed.
    void allowRepeat(DeduplicationInfo::DataHashes data_hashes_)
    {
        data_hashes = std::make_shared<const DeduplicationInfo::DataHashes>(std::move(data_hashes_));
    }

    bool canRepeat() const { return data_hashes != nullptr; }

    /// The repetition must have the same deduplication hashes, also if the rows are converted (`DeduplicationInfo::adoptDataHashes`).
    const DeduplicationInfo::DataHashes & getDataHashes() const { return *data_hashes; }

private:
    std::shared_ptr<const DeduplicationInfo::DataHashes> data_hashes;
};

}
