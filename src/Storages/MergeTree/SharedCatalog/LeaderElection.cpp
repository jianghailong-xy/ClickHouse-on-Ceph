#include <Storages/MergeTree/SharedCatalog/LeaderElection.h>

#include <Storages/MergeTree/SharedCatalog/CatalogKeeper.h>
#include <Storages/MergeTree/SharedCatalog/CatalogPaths.h>

#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/logger_useful.h>
#include <IO/ReadHelpers.h>

#include <boost/algorithm/string/classification.hpp>
#include <boost/algorithm/string/split.hpp>

namespace DB
{
namespace ErrorCodes
{
    extern const int CORRUPTED_DATA;
    extern const int LOGICAL_ERROR;
}

namespace FailPoints
{
    extern const char scmt_leader_paused_after_win[];
}
}

namespace DB::SharedCatalog
{

namespace
{

constexpr std::string_view CANDIDATE_PREFIX = "candidate-";

}

String LeaderCandidateRecord::serialize() const
{
    return "format version: 1\nnode: " + node + "\nincarnation: " + std::to_string(incarnation) + "\nprocess: " + process + "\n";
}

LeaderCandidateRecord LeaderCandidateRecord::parse(std::string_view data)
{
    LeaderCandidateRecord result;
    bool has_format = false;
    bool has_node = false;
    bool has_incarnation = false;
    bool has_process = false;

    std::vector<String> lines;
    boost::split(lines, data, boost::is_any_of("\n"));
    for (const auto & line : lines)
    {
        const auto pos = line.find(": ");
        if (pos == String::npos)
            continue;
        const String key = line.substr(0, pos);
        const String value = line.substr(pos + 2);
        if (key == "format version")
        {
            if (value != "1")
                throw Exception(ErrorCodes::CORRUPTED_DATA, "Unsupported format version {} of a leader candidate", value);
            has_format = true;
        }
        else if (key == "node")
        {
            result.node = value;
            has_node = true;
        }
        else if (key == "incarnation")
        {
            UInt64 parsed = 0;
            if (!tryParse(parsed, value))
                throw Exception(ErrorCodes::CORRUPTED_DATA, "Malformed incarnation `{}` of a leader candidate", value);
            result.incarnation = parsed;
            has_incarnation = true;
        }
        else if (key == "process")
        {
            result.process = value;
            has_process = true;
        }
    }
    if (!has_format || !has_node || !has_incarnation || !has_process)
        throw Exception(ErrorCodes::CORRUPTED_DATA, "Malformed leader candidate record: `{}`", data);
    return result;
}

CatalogLeaderElection::CatalogLeaderElection(String candidates_dir_, NodeOwner owner_, LoggerPtr log_, UInt64 watch_fallback_ms)
    : candidates_dir(std::move(candidates_dir_))
    , owner(std::move(owner_))
    , log(std::move(log_))
    , watch_fallback(watch_fallback_ms)
    , wake_hook(std::make_shared<WakeHook>())
{
    watch_callback = std::make_shared<Coordination::WatchCallback>(
        [weak = std::weak_ptr<WakeHook>(wake_hook)](const Coordination::WatchResponse &)
        {
            if (auto locked = weak.lock())
            {
                locked->changed.store(true);
                std::lock_guard hook_lock(locked->mutex);
                if (locked->callback)
                    locked->callback();
            }
        });
}

CatalogLeaderElection::~CatalogLeaderElection()
{
    /// The predecessor watch may fire after this object is gone: it only finds an empty callback.
    std::lock_guard lock(wake_hook->mutex);
    wake_hook->callback = {};
}

void CatalogLeaderElection::setWakeCallback(std::function<void()> callback)
{
    std::lock_guard lock(wake_hook->mutex);
    wake_hook->callback = std::move(callback);
}

std::optional<UInt64> CatalogLeaderElection::parseCandidateSequence(std::string_view name)
{
    return CatalogPaths::tryParseSequentialName(CANDIDATE_PREFIX, name);
}

bool CatalogLeaderElection::isCurrentSession(const zkutil::ZooKeeperPtr & keeper) const
{
    return keeper && !candidate_session.owner_before(keeper) && !keeper.owner_before(candidate_session) && !keeper->expired();
}

std::optional<String> CatalogLeaderElection::candidatePath() const
{
    std::lock_guard lock(mutex);
    return candidate;
}

bool CatalogLeaderElection::isLeader() const
{
    std::lock_guard lock(mutex);
    return leader;
}

Coordination::RequestPtr CatalogLeaderElection::fence() const
{
    std::lock_guard lock(mutex);
    if (!leader || !candidate)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "A leader fence of `{}` was requested by a process that is not the leader", candidates_dir);
    /// Existence only: a candidate node is never changed, and the check names it by its path (protocol section 11.2).
    return zkutil::makeCheckRequest(*candidate, -1);
}

void CatalogLeaderElection::reset()
{
    std::lock_guard lock(mutex);
    candidate.reset();
    candidate_session.reset();
    leader = false;
    settled = false;
}

void CatalogLeaderElection::invalidate()
{
    std::lock_guard lock(mutex);
    settled = false;
}

std::optional<String> CatalogLeaderElection::adoptOwnCandidate(ZooKeeperWithFaultInjection & zk, const std::optional<String> & keep)
{
    Strings children;
    const auto code = zk.tryGetChildren(candidates_dir, children);
    if (code != Coordination::Error::ZOK)
        throw zkutil::KeeperException::fromPath(code, candidates_dir);

    std::vector<std::pair<UInt64, String>> own;
    for (const auto & name : children)
    {
        const auto sequence = parseCandidateSequence(name);
        if (!sequence)
            continue;
        String data;
        if (!zk.tryGet(candidates_dir + "/" + name, data))
            continue;
        const auto record = LeaderCandidateRecord::parse(data);
        if (record.node == owner.node && record.incarnation == owner.incarnation && record.process == owner.process)
            own.emplace_back(*sequence, candidates_dir + "/" + name);
    }
    std::sort(own.begin(), own.end());

    std::optional<String> kept;
    if (keep)
    {
        for (const auto & [_, path] : own)
            if (path == *keep)
                kept = path;
    }
    else if (!own.empty())
        kept = own.front().second;

    /// Extra candidates of this process: a `create` whose response was lost and that applied.
    for (const auto & [_, path] : own)
    {
        if (kept && path == *kept)
            continue;
        LOG_INFO(log, "Removing the extra leader candidate {} of this process", path);
        const auto remove_code = zk.tryRemove(path);
        if (remove_code != Coordination::Error::ZOK && remove_code != Coordination::Error::ZNONODE)
            throw zkutil::KeeperException::fromPath(remove_code, path);
    }
    return kept;
}

String CatalogLeaderElection::createCandidate(ZooKeeperWithFaultInjection & zk)
{
    const LeaderCandidateRecord record{owner.node, owner.incarnation, owner.process};
    Coordination::Requests ops;
    ops.emplace_back(zkutil::makeCreateRequest(candidates_dir + "/" + String(CANDIDATE_PREFIX), record.serialize(), zkutil::CreateMode::EphemeralSequential));
    try
    {
        Coordination::Responses responses;
        const auto code = catalogTryMulti(CatalogWriteId::MLeaderCandidate, zk, ops, responses);
        if (code != Coordination::Error::ZOK)
            throw zkutil::KeeperException::fromPath(code, candidates_dir);
        return dynamic_cast<const Coordination::CreateResponse &>(*responses.at(0)).path_created;
    }
    catch (const Coordination::Exception & e)
    {
        /// Unknown outcome (protocol section 3.7): in the same session, list the candidates and find ours. A candidate
        /// created by a lost session disappears with it (K11), so with the session gone there is nothing to resolve.
        if (!Coordination::isHardwareError(e.code) || zk.expired())
            throw;
        if (auto adopted = adoptOwnCandidate(zk, std::nullopt))
            return *adopted;
        throw;
    }
}

bool CatalogLeaderElection::refresh(ZooKeeperWithFaultInjection & zk)
{
    return refreshImpl(zk, /*watch_own_candidate=*/ false);
}

bool CatalogLeaderElection::refreshIfChanged(ZooKeeperWithFaultInjection & zk)
{
    if (isSettled(zk))
        return isLeader();
    return refreshImpl(zk, /*watch_own_candidate=*/ true);
}

bool CatalogLeaderElection::isSettled(ZooKeeperWithFaultInjection & zk)
{
    std::vector<String> node_paths;
    {
        std::lock_guard lock(mutex);
        if (!settled || !candidate || wake_hook->changed.load() || !isCurrentSession(zk.getKeeper()))
            return false;
        if (!watch_fallback.isDue())
            return true;
        node_paths.push_back(*candidate);
        if (!predecessor_path.empty())
            node_paths.push_back(predecessor_path);
    }

    auto responses = zk.exists(node_paths);
    for (size_t i = 0; i < node_paths.size(); ++i)
    {
        if (responses[i].error == Coordination::Error::ZNONODE)
        {
            LOG_DEBUG(log, "The leader candidate {} is gone and no watch fired in time, electing again", node_paths[i]);
            return false;
        }
        if (responses[i].error != Coordination::Error::ZOK)
            throw zkutil::KeeperException::fromPath(responses[i].error, node_paths[i]);
    }
    std::lock_guard lock(mutex);
    watch_fallback.restart();
    return true;
}

bool CatalogLeaderElection::refreshImpl(ZooKeeperWithFaultInjection & zk, bool watch_own_candidate)
{
    /// Before any request: a watch that fires from here on makes the result of this refresh stale.
    wake_hook->changed.store(false);

    const auto keeper = zk.getKeeper();
    std::optional<String> current;
    {
        std::lock_guard lock(mutex);
        if (candidate && !isCurrentSession(keeper))
        {
            /// The session of the candidate is gone, and with it the ephemeral candidate (K11).
            LOG_INFO(log, "The session of leader candidate {} is gone", *candidate);
            candidate.reset();
            candidate_session.reset();
        }
        leader = false;
        settled = false;
        current = candidate;
    }

    /// The candidate may have been removed (an operator, or a resignation): elect again with a new one.
    if (current && !(watch_own_candidate ? zk.existsWatch(*current, nullptr, watch_callback) : zk.exists(*current)))
    {
        LOG_INFO(log, "Leader candidate {} no longer exists", *current);
        current.reset();
    }

    if (!current)
    {
        current = createCandidate(zk);
        LOG_INFO(log, "Created leader candidate {}", *current);
        /// If it is gone already, the listing below does not find it.
        if (watch_own_candidate)
            zk.existsWatch(*current, nullptr, watch_callback);
    }

    /// Removes the candidates of this process other than `current` (a lost `create` that applied late).
    if (!adoptOwnCandidate(zk, current))
    {
        /// Our candidate vanished between the creation and the listing: try again next time.
        std::lock_guard lock(mutex);
        candidate.reset();
        candidate_session.reset();
        return false;
    }

    Strings children;
    const auto code = zk.tryGetChildren(candidates_dir, children);
    if (code != Coordination::Error::ZOK)
        throw zkutil::KeeperException::fromPath(code, candidates_dir);

    const auto own_sequence = parseCandidateSequence(std::string_view(*current).substr(candidates_dir.size() + 1));
    if (!own_sequence)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected name of the own leader candidate {}", *current);

    std::optional<std::pair<UInt64, String>> predecessor;
    bool own_found = false;
    for (const auto & name : children)
    {
        const auto sequence = parseCandidateSequence(name);
        if (!sequence)
            continue;
        if (*sequence == *own_sequence)
            own_found = true;
        else if (*sequence < *own_sequence && (!predecessor || predecessor->first < *sequence))
            predecessor.emplace(*sequence, candidates_dir + "/" + name);
    }

    {
        std::lock_guard lock(mutex);
        candidate = current;
        candidate_session = keeper;
        leader = own_found && !predecessor;
    }

    if (!own_found)
        return false;

    const auto settle = [&]
    {
        std::lock_guard lock(mutex);
        settled = watch_own_candidate;
        predecessor_path = predecessor ? predecessor->second : String{};
        watch_fallback.restart();
    };

    if (predecessor)
    {
        /// Watch the predecessor: when it disappears, this candidate may be the lowest.
        if (!zk.existsWatch(predecessor->second, nullptr, watch_callback))
        {
            /// Gone between the listing and the watch: elect again right away.
            std::lock_guard hook_lock(wake_hook->mutex);
            if (wake_hook->callback)
                wake_hook->callback();
            return false;
        }
        settle();
        return false;
    }

    settle();
    /// The design's adversary "a leader paused right after it saw itself lowest" (fault-injection plan section 3.5).
    FailPointInjection::pauseFailPoint(FailPoints::scmt_leader_paused_after_win);
    return true;
}

void CatalogLeaderElection::resign(ZooKeeperWithFaultInjection & zk) noexcept
{
    std::optional<String> current;
    {
        std::lock_guard lock(mutex);
        current = candidate;
        candidate.reset();
        candidate_session.reset();
        leader = false;
        settled = false;
    }
    if (!current)
        return;
    try
    {
        zk.tryRemove(*current);
    }
    catch (...)
    {
        tryLogCurrentException(log, "Cannot remove the leader candidate " + *current);
    }
}

}
