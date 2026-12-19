#include <Storages/MergeTree/SharedCatalog/OwnerSelfCleanup.h>

#include <Storages/MergeTree/SharedCatalog/Blobset.h>
#include <Storages/MergeTree/SharedCatalog/CatalogKeeper.h>
#include <Storages/MergeTree/SharedCatalog/CatalogPaths.h>
#include <Storages/MergeTree/SharedCatalog/MergeAssignment.h>
#include <Storages/MergeTree/SharedCatalog/MultiStepOperation.h>

#include <Common/Exception.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/logger_useful.h>
#include <Core/UUID.h>
#include <IO/WriteHelpers.h>
#include <IO/ReadHelpers.h>

#include <fmt/format.h>

namespace DB::ErrorCodes
{
    extern const int CORRUPTED_DATA;
    extern const int LOGICAL_ERROR;
}

namespace DB::SharedCatalog
{

namespace
{

constexpr auto ABANDON_REASON = "self-cleanup: untracked by its owner";

}

String OwnerSelfCleanupStats::toString() const
{
    return fmt::format(
        "attempts listed {}, tracked {}, abandoned {}; operations listed {}, tracked {}, abandoned {}; "
        "claims listed {}, tracked {}, released {}; errors {}",
        attempts_listed, attempts_tracked, attempts_abandoned, operations_listed, operations_tracked, operations_abandoned,
        claims_listed, claims_tracked, claims_released, errors);
}

OwnerSelfCleanup::OwnerSelfCleanup(String root_, NodeOwner owner_, OwnRecordTrackerPtr own_records_, ZooKeeperGetter get_zookeeper_, LoggerPtr log_)
    : root(std::move(root_))
    , owner(std::move(owner_))
    , own_records(std::move(own_records_))
    , get_zookeeper(std::move(get_zookeeper_))
    , log(std::move(log_))
{
    if (owner.node.empty() || owner.incarnation == 0 || owner.process.empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The self-cleanup needs a registered owner (node, incarnation, process)");
    if (!own_records)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The self-cleanup needs the record tracker of its process");
}

bool OwnerSelfCleanup::isOwn(const NodeOwner & record_owner) const
{
    return record_owner.node == owner.node && record_owner.incarnation == owner.incarnation && record_owner.process == owner.process;
}

OwnerSelfCleanupStats OwnerSelfCleanup::run()
{
    std::lock_guard lock(run_mutex);
    OwnerSelfCleanupStats stats;
    auto zk = get_zookeeper();

    cleanupAttempts(*zk, stats);
    for (const auto & table_root : own_records->operationTables())
        cleanupOperations(*zk, table_root, stats);
    for (const auto & table_root : own_records->claimTables())
        cleanupClaims(*zk, table_root, stats);

    if (stats.attempts_abandoned || stats.operations_abandoned || stats.claims_released || stats.errors)
        LOG_INFO(log, "Self-cleanup of `{}` (incarnation {}, process {}): {}", owner.node, owner.incarnation, owner.process, stats.toString());
    else
        LOG_TRACE(log, "Self-cleanup of `{}`: {}", owner.node, stats.toString());
    return stats;
}

namespace
{

/// A Keeper error that ends the session ends the pass; any other error concerns one record.
bool endsPass(const Exception & e)
{
    const auto * keeper_error = dynamic_cast<const Coordination::Exception *>(&e);
    return keeper_error && Coordination::isHardwareError(keeper_error->code);
}

}

void OwnerSelfCleanup::cleanupAttempts(ZooKeeperWithFaultInjection & zk, OwnerSelfCleanupStats & stats)
{
    const String attempts_path = CatalogPaths::nodeAttemptsPath(root, owner.node);
    zk.sync(attempts_path);
    Strings names;
    const auto code = zk.tryGetChildren(attempts_path, names);
    /// The node record was removed (`M-NODE-REMOVE`): this process is a zombie, which the heartbeat reports.
    if (code == Coordination::Error::ZNONODE)
        return;
    if (code != Coordination::Error::ZOK)
        throw zkutil::KeeperException::fromPath(code, attempts_path);

    for (const auto & name : names)
    {
        ++stats.attempts_listed;
        try
        {
            cleanupAttempt(zk, name, stats);
        }
        catch (const Exception & e)
        {
            if (endsPass(e))
                throw;
            ++stats.errors;
            tryLogCurrentException(log, fmt::format("Self-cleanup cannot process the attempt {} of node `{}`", name, owner.node));
        }
    }
}

void OwnerSelfCleanup::cleanupAttempt(ZooKeeperWithFaultInjection & zk, const String & name, OwnerSelfCleanupStats & stats)
{
    UUID blobset_uuid;
    if (!tryParse(blobset_uuid, name))
        throw Exception(ErrorCodes::CORRUPTED_DATA, "Attempt entry `{}` of node `{}` is not a blobset UUID", name, owner.node);

    /// After the listing (see the class comment): tracked now means in use, untracked means its writer is done with it.
    if (own_records->isAttemptTracked(blobset_uuid))
    {
        ++stats.attempts_tracked;
        return;
    }

    const String path = CatalogPaths::blobsetPath(root, blobset_uuid);
    String data;
    Coordination::Stat stat;
    /// Removed by GC after an abandonment in between (protocol section 8.8).
    if (!zk.tryGet(path, data, &stat))
        return;
    const auto record = BlobsetRecord::parse(data);
    /// `abandoned`: GC deletes it. `committed` and `deleting` have no attempt entry once the listing is current.
    if (record.state != BlobsetState::Writing)
        return;
    /// Another incarnation or another process of this node: GC decides on it by owner liveness (protocol section 8.4).
    if (!isOwn(record.owner))
        return;
    if (stat.version != 0)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Protocol violation: `writing` blobset {} has version {}", blobset_uuid, stat.version);

    /// `M-ABANDON-OWN` (protocol section 8.3).
    Coordination::Requests ops;
    ops.emplace_back(zkutil::makeSetRequest(path, BlobsetRecord::withState(data, BlobsetState::Abandoned, ABANDON_REASON), 0));
    ops.emplace_back(zkutil::makeRemoveRequest(CatalogPaths::blobsetRefsPath(root, blobset_uuid), -1));
    Coordination::Responses responses;
    const auto code = catalogTryMulti(CatalogWriteId::MAbandonOwn, zk, ops, responses);
    if (code == Coordination::Error::ZOK)
    {
        ++stats.attempts_abandoned;
        LOG_INFO(log, "Self-cleanup abandoned blobset {}: its owner, this process, does not track it", blobset_uuid);
        return;
    }
    if (Coordination::isHardwareError(code))
        throw zkutil::KeeperException::fromPath(code, path);
    const size_t failed = zkutil::getFailedOpIndex(code, responses);
    const auto error = responses[failed]->error;
    /// Operation 1, `ZBADVERSION` or `ZNONODE`: a lost commit applied, or GC abandoned the blobset meanwhile. Either
    /// ends the attempt.
    if (failed == 0 && (error == Coordination::Error::ZBADVERSION || error == Coordination::Error::ZNONODE))
        return;
    if (failed == 1 && error == Coordination::Error::ZNOTEMPTY)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Protocol violation: the `writing` blobset {} has references", blobset_uuid);
    throw zkutil::KeeperException::fromPath(error, ops[failed]->getPath());
}

void OwnerSelfCleanup::cleanupOperations(ZooKeeperWithFaultInjection & zk, const String & table_root, OwnerSelfCleanupStats & stats)
{
    const CatalogTablePaths paths(table_root);
    zk.sync(paths.ops());
    Strings names;
    const auto code = zk.tryGetChildren(paths.ops(), names);
    /// The table was purged (protocol section 11.4): GC abandoned and removed its operations.
    if (code == Coordination::Error::ZNONODE)
        return;
    if (code != Coordination::Error::ZOK)
        throw zkutil::KeeperException::fromPath(code, paths.ops());

    for (const auto & op_id : names)
    {
        ++stats.operations_listed;
        try
        {
            cleanupOperation(zk, table_root, op_id, stats);
        }
        catch (const Exception & e)
        {
            if (endsPass(e))
                throw;
            ++stats.errors;
            tryLogCurrentException(log, fmt::format("Self-cleanup cannot process the operation {} of `{}`", op_id, table_root));
        }
    }
}

void OwnerSelfCleanup::cleanupOperation(
    ZooKeeperWithFaultInjection & zk, const String & table_root, const String & op_id, OwnerSelfCleanupStats & stats)
{
    if (own_records->isOperationTracked(table_root, op_id))
    {
        ++stats.operations_tracked;
        return;
    }

    const CatalogTablePaths paths(table_root);
    const String path = paths.op(op_id);
    String data;
    Coordination::Stat stat;
    if (!zk.tryGet(path, data, &stat))
        return;
    auto record = OperationRecord::parse(data);
    /// `abandoned`: GC cleans it up (protocol section 9.6).
    if (record.state == OperationState::Abandoned)
        return;
    if (!isOwn(record.owner))
        return;

    /// `M-OP-ABANDON-OWN` (protocol section 9.5) from the version read. For a `committed` operation, GC then releases
    /// its references, as for a committed operation of a dead owner (section 9.6).
    record.state = OperationState::Abandoned;
    record.reason = ABANDON_REASON;
    Coordination::Requests ops;
    ops.emplace_back(zkutil::makeSetRequest(path, record.serialize(), stat.version));
    Coordination::Responses responses;
    const auto code = catalogTryMulti(CatalogWriteId::MOpAbandonOwn, zk, ops, responses);
    if (code == Coordination::Error::ZOK)
    {
        ++stats.operations_abandoned;
        LOG_INFO(log, "Self-cleanup abandoned multi-step operation {} of `{}`: its owner, this process, does not track it", op_id, table_root);
        return;
    }
    /// Changed or removed meanwhile (by GC): the next pass reads it again.
    if (code == Coordination::Error::ZBADVERSION || code == Coordination::Error::ZNONODE)
        return;
    throw zkutil::KeeperException::fromPath(code, path);
}

void OwnerSelfCleanup::cleanupClaims(ZooKeeperWithFaultInjection & zk, const String & table_root, OwnerSelfCleanupStats & stats)
{
    const CatalogTablePaths paths(table_root);
    zk.sync(paths.mergeQueue());
    Strings names;
    const auto code = zk.tryGetChildren(paths.mergeQueue(), names);
    /// The table was purged (protocol section 11.4): its assignments were removed, and GC abandons the claims' blobsets.
    if (code == Coordination::Error::ZNONODE)
        return;
    if (code != Coordination::Error::ZOK)
        throw zkutil::KeeperException::fromPath(code, paths.mergeQueue());

    for (const auto & name : names)
    {
        ++stats.claims_listed;
        try
        {
            cleanupClaim(zk, table_root, name, stats);
        }
        catch (const Exception & e)
        {
            if (endsPass(e))
                throw;
            ++stats.errors;
            tryLogCurrentException(log, fmt::format("Self-cleanup cannot process the merge assignment {} of `{}`", name, table_root));
        }
    }
}

void OwnerSelfCleanup::cleanupClaim(
    ZooKeeperWithFaultInjection & zk, const String & table_root, const String & name, OwnerSelfCleanupStats & stats)
{
    /// After the listing (see the class comment): tracked now means in use, untracked means its worker is done with it.
    if (own_records->isClaimTracked(table_root, name))
    {
        ++stats.claims_tracked;
        return;
    }

    const CatalogTablePaths paths(table_root);
    String data;
    if (!zk.tryGet(paths.mergeQueue() + "/" + name, data))
        return;
    const auto assignment = MergeAssignment::parse(data);
    /// Unclaimed, or claimed by another incarnation or process (of this node too): the scheduler decides on those by
    /// owner liveness (protocol sections 8.4, 11.5).
    if (!assignment.isOwnedBy(owner) || (!assignment.blobset && !assignment.writesNoData()))
        return;

    /// `M-RELEASE` (protocol section 11.5) of a claim nobody uses: the assignment can be claimed again.
    if (releaseMergeClaim(zk, root, paths, name, owner, assignment.blobset, ABANDON_REASON, /*not_before_ms=*/ 0)
        == MergeReleaseResult::Released)
    {
        ++stats.claims_released;
        LOG_INFO(log, "Self-cleanup released merge assignment {} of `{}`: its owner, this process, does not track the claim", name, table_root);
    }
}

}
