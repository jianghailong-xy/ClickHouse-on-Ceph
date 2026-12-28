#include <Storages/MergeTree/SharedCatalog/OwnRecordTracker.h>

#include <Common/Exception.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Core/UUID.h>
#include <IO/WriteHelpers.h>

namespace DB::ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

namespace DB::SharedCatalog
{

OwnRecordTracker::Handle::Handle(std::shared_ptr<OwnRecordTracker> tracker_, Kind kind_, UUID blobset_, String table_root_, String op_id_)
    : tracker(std::move(tracker_))
    , kind(kind_)
    , blobset(blobset_)
    , table_root(std::move(table_root_))
    , op_id(std::move(op_id_))
{
}

OwnRecordTracker::Handle::~Handle()
{
    tracker->untrack(*this);
}

std::shared_ptr<OwnRecordTracker> OwnRecordTracker::create()
{
    return std::shared_ptr<OwnRecordTracker>(new OwnRecordTracker);
}

OwnRecordTracker::HandlePtr OwnRecordTracker::trackAttempt(const UUID & blobset)
{
    {
        std::lock_guard lock(mutex);
        if (!attempts.insert(blobset).second)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "The attempt of blobset {} is tracked already", blobset);
    }
    try
    {
        return HandlePtr(new Handle(shared_from_this(), Handle::Kind::Attempt, blobset, {}, {}));
    }
    catch (...)
    {
        /// If the handle was constructed, its destructor untracked the attempt already; erasing again is a no-op.
        std::lock_guard lock(mutex);
        attempts.erase(blobset);
        throw;
    }
}

OwnRecordTracker::HandlePtr OwnRecordTracker::trackOperation(const String & table_root, const String & op_id)
{
    auto key = std::make_pair(table_root, op_id);
    {
        std::lock_guard lock(mutex);
        /// The table first: if remembering it throws, nothing is tracked yet.
        operation_tables.insert(table_root);
        if (!operations.insert(key).second)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Operation {} of `{}` is tracked already", op_id, table_root);
    }
    try
    {
        return HandlePtr(new Handle(shared_from_this(), Handle::Kind::Operation, UUIDHelpers::Nil, table_root, op_id));
    }
    catch (...)
    {
        std::lock_guard lock(mutex);
        operations.erase(key);
        throw;
    }
}

OwnRecordTracker::HandlePtr OwnRecordTracker::trackClaim(const String & table_root, const String & assignment)
{
    auto key = std::make_pair(table_root, assignment);
    {
        std::lock_guard lock(mutex);
        /// The table first: if remembering it throws, nothing is tracked yet.
        claim_tables.insert(table_root);
        if (!claims.insert(key).second)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "The claim of merge assignment {} of `{}` is tracked already", assignment, table_root);
    }
    try
    {
        return HandlePtr(new Handle(shared_from_this(), Handle::Kind::Claim, UUIDHelpers::Nil, table_root, assignment));
    }
    catch (...)
    {
        std::lock_guard lock(mutex);
        claims.erase(key);
        throw;
    }
}

void OwnRecordTracker::untrack(const Handle & handle)
{
    std::lock_guard lock(mutex);
    switch (handle.kind)
    {
        case Handle::Kind::Attempt:
            attempts.erase(handle.blobset);
            break;
        case Handle::Kind::Operation:
            if (const auto it = operations.find(PairLess::KeyView{handle.table_root, handle.op_id}); it != operations.end())
                operations.erase(it);
            break;
        case Handle::Kind::Claim:
            if (const auto it = claims.find(PairLess::KeyView{handle.table_root, handle.op_id}); it != claims.end())
                claims.erase(it);
            break;
    }
}

bool OwnRecordTracker::isAttemptTracked(const UUID & blobset) const
{
    std::lock_guard lock(mutex);
    return attempts.contains(blobset);
}

bool OwnRecordTracker::isOperationTracked(const String & table_root, const String & op_id) const
{
    std::lock_guard lock(mutex);
    return operations.contains(PairLess::KeyView{table_root, op_id});
}

bool OwnRecordTracker::isClaimTracked(const String & table_root, const String & assignment) const
{
    std::lock_guard lock(mutex);
    return claims.contains(PairLess::KeyView{table_root, assignment});
}

VectorWithMemoryTracking<String> OwnRecordTracker::claimTables() const
{
    std::lock_guard lock(mutex);
    return VectorWithMemoryTracking<String>(claim_tables.begin(), claim_tables.end());
}

VectorWithMemoryTracking<String> OwnRecordTracker::operationTables() const
{
    std::lock_guard lock(mutex);
    return VectorWithMemoryTracking<String>(operation_tables.begin(), operation_tables.end());
}

void OwnRecordTracker::notifyUnknownOutcome() const
{
    std::lock_guard lock(callback_mutex);
    if (!unknown_outcome_callback)
        return;
    try
    {
        unknown_outcome_callback();
    }
    catch (...)
    {
        /// The periodic self-cleanup runs anyway; the writer reports its own error.
        tryLogCurrentException("OwnRecordTracker", "Cannot schedule the self-cleanup after an unknown outcome");
    }
}

void OwnRecordTracker::setUnknownOutcomeCallback(std::function<void()> callback)
{
    std::lock_guard lock(callback_mutex);
    unknown_outcome_callback = std::move(callback);
}

bool currentExceptionIsDefinitiveKeeperError()
{
    try
    {
        throw;
    }
    catch (const Coordination::Exception & e)
    {
        return !Coordination::isHardwareError(e.code);
    }
    catch (...)
    {
        return false;
    }
}

}
