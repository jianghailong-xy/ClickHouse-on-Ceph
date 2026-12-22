#pragma once

#include <Storages/MergeTree/SharedCatalog/CatalogLogEntry.h>
#include <Storages/MergeTree/SharedCatalog/CatalogPaths.h>
#include <Storages/MergeTree/SharedCatalog/CatalogState.h>

#include <Common/Logger.h>
#include <Common/ZooKeeper/ZooKeeperWithFaultInjection.h>

#include <functional>
#include <optional>

namespace DB::SharedCatalog
{

class CatalogLogTailer;

/// `M-MUTATION` or `M-KILL-MUTATION` (work item `P2.6`; design section 9.1; protocol specification, sections 3.5, 3.6,
/// 7.8, 7.9).
struct MutationCommitRequest
{
    /// `T`, the root of the table's catalog.
    String table_root;
    String issuer_node;
    UInt64 issuer_incarnation = 0;
    /// The same for every attempt of this commit, including those on a new basis (protocol section 3.6).
    UUID commit_id;

    /// `M-MUTATION`: the commands, as `MutationCommands::writeText` writes them, and the only partition they apply to, or
    /// an empty string for a mutation of the whole table.
    String commands;
    String partition_filter;
};

struct MutationCommitResult
{
    /// The position of the group's header. The version of the mutation is twice this number.
    UInt64 position = 0;
    /// The basis the applied copy was built on.
    UInt64 basis = 0;
    /// How many times the `multi` was sent, including re-issues during the resolution of unknown outcomes.
    size_t attempts = 0;
    size_t unknown_outcomes = 0;
    /// How many times the commit was rebuilt on a new basis after a concurrent mutation or `ALTER`.
    size_t new_bases = 0;
    /// Whether the outcome was decided by the `commit_id` in the log (protocol section 3.6, step 4).
    bool resolved_by_log = false;

    UInt64 mutationVersion() const { return 2 * position; }
};

/// `M-MUTATION` with the resolution of an unknown outcome (protocol section 3.6). Its operations, in this order:
///  1. `set T/mutation_fence v<f> {}`, the one-shot guard;
///  2. `check T/metadata v<m>`;
///  3. `GROUP(MUTATION {commands, partition filter, metadata version: m, mutation fence: f + 1};)`.
/// `ZBADVERSION` on 1 is a concurrent mutation or a layout-changing `ALTER`, on 2 an `ALTER` after the basis: the commit
/// is rebuilt on a new basis, where `validate` checks the commands again, and retried.
///
/// Unknown outcome (a Keeper hardware error): after `sync`, read the guard. Unchanged: issue the identical `multi` again.
/// Changed: the lost copy can never apply, and it applied if and only if the applier, after `sync` and applying the log
/// to its tip, reports the header with this `commit_id`. A mutation committed twice would apply its commands twice, which
/// `UPDATE c = c + 1` makes visible. When the attempts run out with the outcome still unknown, an exception says so.
class MutationCommit
{
public:
    using ZooKeeperGetter = std::function<ZooKeeperWithFaultInjectionPtr()>;
    /// Checks the commands against an applied state that becomes the basis. Throws if they are not valid for it.
    using Validator = std::function<void(const CatalogState &)>;

    MutationCommit(
        MutationCommitRequest request_, ZooKeeperGetter get_zookeeper_, CatalogLogTailer & tailer_, Validator validate_, size_t max_retries_);

    /// Runs the commit. Throws on a definitive failure.
    MutationCommitResult run();

private:
    MutationCommitResult commit();
    enum class OpKind : UInt8
    {
        MutationFenceSet,
        MetadataCheck,
        LogHeader,
    };

    /// Applies the log to its tip after `sync`, validates the commands on the applied state and builds the `multi` on it.
    void buildOnAppliedState();
    /// Whether the guard still has the version the `multi` expects, read after `sync`.
    bool isGuardUnchanged(ZooKeeperWithFaultInjection & zookeeper) const;
    /// Section 3.6, step 4: the position of the header with this `commit_id`, if the applier applied it.
    std::optional<UInt64> lookupInLog();
    MutationCommitResult resultApplied(UInt64 position, bool by_log) const;

    const MutationCommitRequest request;
    const CatalogTablePaths paths;
    const ZooKeeperGetter get_zookeeper;
    CatalogLogTailer & tailer;
    const Validator validate;
    const size_t max_retries;
    LoggerPtr log;

    Coordination::Requests ops;
    UInt64 basis_position = 0;
    UInt64 basis_mutation_fence = 0;

    size_t attempts = 0;
    size_t unknown_outcomes = 0;
    size_t new_bases = 0;

    /// `scmt_m_mutation_late` (fault-injection test plan, section 3.2): the first `multi`, held back as a lost copy that arrives after the
    /// commit was resolved.
    std::optional<Coordination::Requests> late_copy;
};

/// `M-KILL-MUTATION` (protocol section 7.9): `GROUP(KILL_MUTATION {mutation version};)` and nothing else. Killing a mutation
/// that is no longer pending does nothing, so an unknown outcome is resolved by issuing the group again. Returns the
/// position of the applied group. The caller refuses to kill the conversion mutation of a layout-changing `ALTER`; a group
/// that names one is skipped by every applier.
UInt64 commitKillMutation(
    const MutationCommitRequest & request, UInt64 mutation_version, UInt64 basis, const MutationCommit::ZooKeeperGetter & get_zookeeper,
    size_t max_retries, LoggerPtr log);

}
