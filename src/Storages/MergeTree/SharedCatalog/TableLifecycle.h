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
/// 11.4). Every node that executes a `DROP TABLE` or `UNDROP TABLE` writes it; GC purges a table that stayed `dropped`
/// for `drop_delay` (`M-TABLE-PURGE`, `GarbageCollector`), after which `UNDROP` fails.
///
/// `entry` names the DDL entry that set the state: the `query-<seq>` entry of a `Replicated` database, so that a node
/// that executes an older `DROP` or `UNDROP` late does not undo a newer one (entries are compared by their parsed
/// sequence number). A DDL statement of a database without a DDL log has an empty entry: it is executed once, by the
/// one node that has the table, and its write applies whenever the state differs.
namespace TableLifecycle
{
    using ZooKeeperGetter = std::function<ZooKeeperWithFaultInjectionPtr()>;

    /// Whether a write for DDL entry `entry` may replace a state written for `current` (both empty is local DDL).
    bool entryIsNewer(std::string_view current, std::string_view entry);

    /// `M-TABLE-DROP`: `create T/dropped {dropped, entry}`, or a versioned `set` from `live` (or from an older entry).
    /// Nothing if the table is already `dropped` by this or a later entry, is `purging`, or has no catalog any more.
    /// Unknown outcomes are resolved by reading `T/dropped` after `sync` and deciding again (protocol section 3.7).
    void markDropped(const ZooKeeperGetter & get_zookeeper, const CatalogTablePaths & paths, const String & entry, size_t max_retries, LoggerPtr log);

    /// `M-TABLE-UNDROP`: a versioned `set` of `T/dropped` from `dropped` to `live`. Throws `UNKNOWN_TABLE` if the table
    /// is `purging` or its catalog is gone: `UNDROP` works only until GC starts the purge.
    void markUndropped(const ZooKeeperGetter & get_zookeeper, const CatalogTablePaths & paths, const String & entry, size_t max_retries, LoggerPtr log);
}

}
