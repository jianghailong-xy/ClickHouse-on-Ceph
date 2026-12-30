#pragma once

#include <Common/VectorWithMemoryTracking.h>
#include <Core/Block_fwd.h>
#include <Core/Names.h>
#include <Core/Types.h>
#include <Interpreters/ActionsDAG.h>
#include <Interpreters/Context_fwd.h>

namespace DB::SharedCatalog
{

class ShardingKey;

/// The buckets `first` to `last`, both included.
struct BucketRun
{
    UInt64 first = 0;
    UInt64 last = 0;

    bool operator==(const BucketRun &) const = default;
};

/// A set of buckets of a table: sorted runs with at least one other bucket between two of them. The query setting
/// `scmt_read_buckets` (work item `P4.2`; design section 7.4) has a set for each table that the query reads only in part.
class BucketSet
{
public:
    BucketSet() = default;

    /// Parses numbers and ranges of buckets, separated by commas, such as `0-63,200`; an empty text is the empty set. Throws
    /// `BAD_ARGUMENTS` for any other text and for a bucket that the table does not have.
    static BucketSet parse(const String & text, UInt64 bucket_count);

    const VectorWithMemoryTracking<BucketRun> & runs() const { return bucket_runs; }
    bool isFull(UInt64 bucket_count) const { return bucket_runs.size() == 1 && bucket_runs.front() == BucketRun{0, bucket_count - 1}; }

    /// The text that `parse` reads.
    String toString() const;

    bool operator==(const BucketSet &) const = default;

private:
    VectorWithMemoryTracking<BucketRun> bucket_runs;
};

/// The condition on the rows of a set of buckets, above a read whose columns are those of `header`.
struct BucketFilter
{
    /// The outputs are `result_columns`, which are columns of `header`, and the condition, which is to be removed.
    ActionsDAG actions;
    String column_name;
};

/// For each run of buckets, `sipHash64(<sharding key>) >= <its first hash> AND sipHash64(<sharding key>) < <the first hash after it>`,
/// joined by `OR`. The bounds that are the ends of the whole range of the hash are left out. `header` has the columns of the key.
BucketFilter makeBucketFilter(
    const ShardingKey & sharding_key, const BucketSet & buckets, UInt64 bucket_count, const Block & header, const Names & result_columns,
    const ContextPtr & context);

}
