#pragma once

#include <Storages/MergeTree/SharedCatalog/NodeRegistry.h>

#include <Common/Logger.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Common/ZooKeeper/ZooKeeperWithFaultInjection.h>

#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <string_view>

namespace DB::SharedCatalog
{

/// The data of a leader candidate node `candidate-<seq>` (protocol section 11.2): the owner that created it.
struct LeaderCandidateRecord
{
    String node;
    UInt64 incarnation = 0;
    String process;

    String serialize() const;
    static LeaderCandidateRecord parse(std::string_view data);

    bool operator==(const LeaderCandidateRecord &) const = default;
};

/// A leader election of design section 5.16 (work item `P1.15`): the GC leader under `R/leaders/gc/`, and later the
/// scheduler leader under `T/leaders/scheduler/`. The existing `src/Storages/MergeTree/LeaderElection.h` only cleans
/// up legacy election nodes of `ReplicatedMergeTree`, so it is not reused.
///
/// `M-LEADER-CANDIDATE` (protocol section 11.2): each candidate is an ephemeral sequential `candidate-<seq>` with its
/// owner (node, incarnation, process). The candidate with the lowest sequence number, parsed and never compared as a
/// string (K2), is the leader; every other candidate watches its predecessor with an `exists` watch. A leader acts
/// only after it saw itself lowest, and every `multi` issued in the role starts with `fence`, a `check` of its own
/// candidate by its path. After a session loss the ephemeral node disappears (K11), so the `multi`s of a zombie leader
/// fail; a later candidate has a higher number, so leader terms never overlap.
///
/// An unknown outcome of the candidate `create` is resolved in the same session (protocol section 3.7): list the
/// candidates, find ours by node, incarnation and process, and remove the extra ones. A candidate of a lost session
/// disappears with it. The election never compares candidates by owner when it fences: another candidate of the same
/// process (of an earlier session, or left by a late `create`) must not count.
///
/// Not thread-safe for concurrent `refresh` calls; the caller serializes its rounds.
class CatalogLeaderElection
{
public:
    /// `candidates_dir` is `R/leaders/gc` or `T/leaders/scheduler`; it must exist.
    CatalogLeaderElection(String candidates_dir_, NodeOwner owner_, LoggerPtr log_);
    ~CatalogLeaderElection();

    CatalogLeaderElection(const CatalogLeaderElection &) = delete;
    CatalogLeaderElection & operator=(const CatalogLeaderElection &) = delete;

    /// Makes sure that this process has exactly one candidate in the session of `zk` (creating one if the session
    /// changed or the candidate vanished), lists the candidates and returns whether the own candidate is the lowest.
    /// When it is not, arms an `exists` watch on its predecessor that calls the wake callback when it changes.
    bool refresh(ZooKeeperWithFaultInjection & zk);

    /// The path of the own candidate, if there is one.
    std::optional<String> candidatePath() const;

    /// Whether the last `refresh` found this process the leader.
    bool isLeader() const;

    /// The leader fence: `check <own candidate>`. Throws `LOGICAL_ERROR` if this process is not the leader.
    Coordination::RequestPtr fence() const;

    /// Removes the own candidate (resigns). Errors are logged; a candidate of a lost session is gone anyway.
    void resign(ZooKeeperWithFaultInjection & zk) noexcept;

    /// Forgets the candidate without removing it (its session is gone or going).
    void reset();

    /// The callback of the predecessor watch. Must not block; it may run on the Keeper thread.
    void setWakeCallback(std::function<void()> callback);

    /// The sequence number of a candidate name, or nullopt for a name that is not `candidate-<digits>`.
    static std::optional<UInt64> parseCandidateSequence(std::string_view name);

private:
    struct WakeHook
    {
        std::mutex mutex;
        std::function<void()> callback;
    };

    bool isCurrentSession(const zkutil::ZooKeeperPtr & keeper) const;
    String createCandidate(ZooKeeperWithFaultInjection & zk);
    /// Finds the candidates of this owner among the children; removes all but `keep` (if set) or all but the lowest.
    std::optional<String> adoptOwnCandidate(ZooKeeperWithFaultInjection & zk, const std::optional<String> & keep);

    const String candidates_dir;
    const NodeOwner owner;
    const LoggerPtr log;

    mutable std::mutex mutex;
    std::optional<String> candidate;
    std::weak_ptr<zkutil::ZooKeeper> candidate_session;
    bool leader = false;

    std::shared_ptr<WakeHook> wake_hook;
};

}
