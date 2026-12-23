#pragma once

#include <Storages/MergeTree/SharedCatalog/CatalogPaths.h>

#include <Common/Logger.h>
#include <Common/ZooKeeper/ZooKeeperWithFaultInjection.h>

#include <functional>
#include <optional>
#include <string_view>

namespace DB::SharedCatalog
{

/// The drop state of a table in its catalog, `T/dropped` (work item `P1.15`; design section 5.12; protocol section
/// 11.4). `CatalogAttachments` removes the database's persistent owner and calls this write when no other owner
/// remains (or for an explicit `DROP TABLE` of a legacy catalog without the registry). GC purges a table that stayed
/// `dropped` for `drop_delay` (`M-TABLE-PURGE`, `GarbageCollector`), after which `UNDROP` fails.
///
/// `entry` names the DDL entry that set the state: the `query-<seq>` entry of a `Replicated` database, so that a node
/// that executes an older `DROP` or `UNDROP` late does not undo a newer one (entries are compared by their parsed
/// sequence number). A DDL statement of a database without a DDL log has an empty entry: it is executed once, by the
/// one node that has the table, and its write applies whenever the state differs.
///
/// The order is fail-closed (work item `P1.19`): a write replaces a recorded state only if it is known to be newer. A
/// write without an entry never replaces a state recorded by an entry, and an entry that does not parse orders before
/// nothing, so neither can mark a table that a newer entry left `live` dropped, which would let GC purge a table in
/// use. A `DROP` that is not newer leaves the state as it is; an `UNDROP` that is not newer because it is unordered
/// throws, so that it does not report a table as restored while its catalog stays `dropped`.
namespace TableLifecycle
{
    using ZooKeeperGetter = std::function<ZooKeeperWithFaultInjectionPtr()>;

    /// Whether a write for DDL entry `entry` may replace a state written for `current`: `entry` is a later entry of
    /// the DDL log than `current`, or `current` is empty and `entry` is an entry or empty as well (local DDL).
    bool entryIsNewer(std::string_view current, std::string_view entry);

    /// `M-TABLE-DROP`: `create T/dropped {dropped, entry}`, or a versioned `set` from `live` (or from an older entry).
    /// Nothing if the table is already `dropped` by this or a later entry, is `live` by an entry `entry` is not newer
    /// than, is `purging`, or has no catalog any more.
    /// Unknown outcomes are resolved by reading `T/dropped` after `sync` and deciding again (protocol section 3.7).
    void markDropped(const ZooKeeperGetter & get_zookeeper, const CatalogTablePaths & paths, const String & entry, size_t max_retries, LoggerPtr log);

    /// `M-TABLE-UNDROP`: a versioned `set` of `T/dropped` from `dropped` to `live`. Throws `UNKNOWN_TABLE` if the table
    /// is `purging` or its catalog is gone: `UNDROP` works only until GC starts the purge. Nothing if the table is
    /// `live`, or `dropped` by a later entry of the same DDL log. Throws `UNKNOWN_TABLE` as well if the drop was recorded
    /// by an entry that `entry` cannot be ordered against: an `UNDROP` without an entry against the `DROP` of a
    /// `Replicated` database, or an entry that does not parse.
    void markUndropped(const ZooKeeperGetter & get_zookeeper, const CatalogTablePaths & paths, const String & entry, size_t max_retries, LoggerPtr log);
}

}
