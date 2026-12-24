#pragma once

#include <Common/VectorWithMemoryTracking.h>
#include <base/types.h>
#include <base/UUID.h>

#include <tuple>

namespace zkutil
{
class ZooKeeper;
}

namespace DB::SharedCatalog
{

/// One violation found by `checkCatalog`: the invariant of protocol section 6 (or rule 1 of section 4.3) that does not
/// hold, the Keeper path where it was found, and what was found there.
struct CatalogViolation
{
    String invariant;
    String path;
    String found;

    bool operator==(const CatalogViolation &) const = default;
    bool operator<(const CatalogViolation & other) const
    {
        return std::tie(invariant, path, found) < std::tie(other.invariant, other.path, other.found);
    }
};

/// The catalog invariant checker of `SYSTEM CHECK SCMT CATALOG` (work item `P1.19` follow-up; fault-injection test plan,
/// section 2, item 3; design section 5.13).
///
/// Reads the catalog of the table `table_uuid` under the catalog root `root` after `sync` and checks every invariant of
/// protocol section 6 that a consistent read of the tree can check: it applies the whole log `T/log` to an applied state
/// of its own, and compares the tree with it and with itself. The list of the invariants it checks, and of those it
/// cannot, is in design section 5.13.
///
/// The read is consistent: the state-against-tree comparisons are bracketed by the child version (`cversion`) of
/// `T/log`, and a read during which a group was committed is repeated (at most `max_attempts` times). Every other
/// check reads in the order that makes a concurrent writer unable to produce a false violation, and re-reads before it
/// reports one (see `CatalogChecker.cpp`).
///
/// Returns the violations, sorted; an empty result is a catalog on which every checked invariant holds. A violation is
/// a row, never an exception. A catalog it cannot read throws: no catalog (`UNKNOWN_TABLE`), a table being purged
/// (`UNKNOWN_TABLE`), a truncated log (`NOT_IMPLEMENTED`: the checker does not start from a snapshot yet), a record of an
/// unsupported format version (`UNKNOWN_FORMAT_VERSION`) or that does not parse (`CORRUPTED_DATA`), a Keeper error,
/// and a log that changed during each of the `max_attempts` reads (`ABORTED`).
VectorWithMemoryTracking<CatalogViolation> checkCatalog(
    zkutil::ZooKeeper & zookeeper, const String & root, const UUID & table_uuid, size_t max_attempts = 20);

/// The invariant that a defense-in-depth violation of protocol section 5.3 (the reason `CatalogState::applyGroup`
/// recorded for a skipped group) breaks: `I-PART` for a source part in the wrong state or a part UUID added twice,
/// `I-PATCH`, `I-MUT`, `I-LAYOUT` and `I-FENCE` for a version that does not match the applied state, else `I-LOG`.
String invariantOfSkippedGroup(const String & reason);

}
