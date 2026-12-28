#pragma once

#include <Common/SetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <base/types.h>
#include <base/UUID.h>

#include <functional>
#include <memory>
#include <mutex>
#include <string_view>
#include <utility>

namespace DB::SharedCatalog
{

/// The records of this process that are still in use (protocol section 8.3, "Self-cleanup"; the follow-up of work item
/// `P1.9`): the running blobset attempts (`R/blobsets/{b}` with `R/nodes/{n}/attempts/{b}`, `M-INTENT`), the running
/// multi-step operations (`T/ops/{o}`, `M-OP-PIN`), and the claimed merge assignments (`T/merges/queue/{a}`, `M-CLAIM`,
/// work item `P2.2`). One tracker belongs to one process identity (node ID, incarnation,
/// process ID): it is held by the `NodeRegistry` of the process.
///
/// A record counts as tracked from before the write that creates it is sent until the owner is done with it: the
/// handle returned by `trackAttempt` or `trackOperation` must be taken before that write, and the record is untracked
/// when the last copy of the handle is destroyed. The self-cleanup (`OwnerSelfCleanup`) abandons only records of this
/// process that are not tracked, so it never abandons an attempt or an operation that is being created or used.
///
/// The claimed merge assignments `T/merges/queue/*` (`M-CLAIM`, ended by `M-RELEASE`) are the third kind of record of
/// protocol section 8.3 (work item `P2.2`): `trackClaim`, with the same rule, tracked from before `M-CLAIM` is sent.
class OwnRecordTracker : public std::enable_shared_from_this<OwnRecordTracker>
{
public:
    /// Untracks its record when destroyed. Held through `shared_ptr`, so that copies of a `Blobset` share it.
    class Handle
    {
    public:
        ~Handle();
        Handle(const Handle &) = delete;
        Handle & operator=(const Handle &) = delete;

    private:
        friend class OwnRecordTracker;
        enum class Kind : UInt8
        {
            Attempt,
            Operation,
            Claim,
        };
        /// `op_id` is the operation ID for `Operation`, and the assignment name for `Claim`.
        Handle(std::shared_ptr<OwnRecordTracker> tracker_, Kind kind_, UUID blobset_, String table_root_, String op_id_);

        const std::shared_ptr<OwnRecordTracker> tracker;
        const Kind kind;
        const UUID blobset;
        const String table_root;
        const String op_id;
    };
    using HandlePtr = std::shared_ptr<const Handle>;

    static std::shared_ptr<OwnRecordTracker> create();

    /// Tracks the attempt of blobset `blobset`. Call before `M-INTENT` is sent. Throws `LOGICAL_ERROR` if it is
    /// tracked already: each blobset UUID is created at most once (protocol section 8.2).
    HandlePtr trackAttempt(const UUID & blobset);

    /// Tracks the operation `op_id` whose record lives under the table root `table_root`. Call before the write that
    /// creates the record (`M-OP-PIN`, `M-OP-START`) is sent. The table is remembered for the life of the process: the self-cleanup
    /// lists the operations of every table in which this process created one.
    HandlePtr trackOperation(const String & table_root, const String & op_id);

    /// Tracks the claim of the merge assignment `assignment` (`T/merges/queue/{assignment}`) of the table root
    /// `table_root` by this process. Call before `M-CLAIM` is sent; the claim stays tracked until the worker committed,
    /// released or gave up on it. The table is remembered for the life of the process, as for operations. Throws
    /// `LOGICAL_ERROR` if the claim is tracked already: a process works on an assignment at most once at a time.
    HandlePtr trackClaim(const String & table_root, const String & assignment);

    bool isAttemptTracked(const UUID & blobset) const;
    bool isOperationTracked(const String & table_root, const String & op_id) const;
    bool isClaimTracked(const String & table_root, const String & assignment) const;

    /// The table roots in which this process created operation records.
    VectorWithMemoryTracking<String> operationTables() const;

    /// The table roots in which this process claimed merge assignments.
    VectorWithMemoryTracking<String> claimTables() const;

    /// Called by a writer after an unknown outcome of the write that creates a record (`M-INTENT`, `M-OP-PIN`, `M-OP-START`): the
    /// write may apply later with nobody tracking it, so the self-cleanup is asked to run (protocol section 8.3). Calls
    /// the callback set by `setUnknownOutcomeCallback`, if any. Never throws.
    void notifyUnknownOutcome() const;

    /// The callback is called under a mutex that `setUnknownOutcomeCallback` also takes, so after
    /// `setUnknownOutcomeCallback({})` returns, it is no longer called. It must not call back into the tracker.
    void setUnknownOutcomeCallback(std::function<void()> callback);

private:
    OwnRecordTracker() = default;

    void untrack(const Handle & handle);

    struct PairLess
    {
        using is_transparent = void;
        using KeyView = std::pair<std::string_view, std::string_view>;
        static KeyView toView(const std::pair<String, String> & p) noexcept { return {p.first, p.second}; }
        static KeyView toView(const KeyView & p) noexcept { return p; }
        template <typename A, typename B>
        bool operator()(const A & a, const B & b) const noexcept
        {
            return toView(a) < toView(b);
        }
    };

    mutable std::mutex mutex;
    SetWithMemoryTracking<UUID> attempts;
    SetWithMemoryTracking<std::pair<String, String>, PairLess> operations;
    SetWithMemoryTracking<String> operation_tables;
    SetWithMemoryTracking<std::pair<String, String>, PairLess> claims;
    SetWithMemoryTracking<String> claim_tables;

    mutable std::mutex callback_mutex;
    std::function<void()> unknown_outcome_callback;
};

using OwnRecordTrackerPtr = std::shared_ptr<OwnRecordTracker>;

/// Call only inside a `catch` handler of a write that creates a record: whether the current exception is a Keeper
/// error with a definite outcome (for example `ZNONODE`, `ZNODEEXISTS`), which means not applied. Any other exception
/// leaves the outcome unknown (protocol section 3.7), and the writer calls `OwnRecordTracker::notifyUnknownOutcome`.
bool currentExceptionIsDefinitiveKeeperError();

}
