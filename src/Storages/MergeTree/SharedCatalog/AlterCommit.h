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

/// `M-ALTER` (work item `P2.7`; design section 9.2; protocol specification, sections 3.5, 3.6, 7.10).
struct AlterCommitRequest
{
    /// `T`, the root of the table's catalog.
    String table_root;
    String issuer_node;
    UInt64 issuer_incarnation = 0;
    /// The same for every attempt of this commit, including those on a new basis (protocol section 3.6).
    UUID commit_id;
};

/// What an `ALTER` changes, computed against the metadata of one basis.
struct AlterPlan
{
    /// The full new metadata, as `CatalogTableMetadataText::serialize` writes it.
    String metadata;
    /// False only if every command is on the allow-list of metadata-only commands (`AlterCommands::isMetadataOnly`).
    bool layout_changing = true;
    /// The commands that convert the parts to the new layout, as `MutationCommands::writeText` writes them, or empty.
    /// An `ALTER` with conversion commands changes the layout.
    String conversion_commands;
};

struct AlterCommitResult
{
    /// The position of the group's header, or the basis if the `ALTER` changes nothing.
    UInt64 position = 0;
    /// False if the `ALTER` changes nothing in the metadata of the basis: no group was committed.
    bool committed = false;
    /// Whether the applied group has conversion commands: it is then also a mutation with the version `2 * position`.
    bool has_conversion = false;
    bool layout_changing = false;
    UInt64 metadata_version = 0;
    /// The basis the applied copy was built on.
    UInt64 basis = 0;
    /// How many times the `multi` was sent, including re-issues during the resolution of unknown outcomes.
    size_t attempts = 0;
    size_t unknown_outcomes = 0;
    /// How many times the commit was rebuilt on a new basis after a concurrent `ALTER` or mutation.
    size_t new_bases = 0;
    /// Whether the outcome was decided by the `commit_id` in the log (protocol section 3.6, step 4).
    bool resolved_by_log = false;

    UInt64 mutationVersion() const { return 2 * position; }
};

/// `M-ALTER` with the resolution of an unknown outcome (protocol section 3.6). Its operations, in this order:
///  1. `set T/metadata v<m> {full new metadata}`, the one-shot guard;
///  2. layout-changing only: `set T/layout_version v<l> {}`;
///  3. layout-changing: `set T/mutation_fence v<f> {}`; metadata-only: `check T/mutation_fence v<f>`;
///  4. `GROUP(ALTER_METADATA {metadata, metadata version: m + 1, layout version, mutation fence, conversion commands};)`.
/// `ZBADVERSION` is a concurrent `ALTER` or, on 3, a concurrent mutation: the commit is planned again on a new basis, where
/// the `ALTER` may no longer be valid, and retried.
///
/// Unknown outcome (a Keeper hardware error): after `sync`, read the guard. Unchanged: issue the identical `multi` again.
/// Changed: the lost copy can never apply, and it applied if and only if the applier, after `sync` and applying the log to
/// its tip, reports the header with this `commit_id`. Planning the `ALTER` again instead would fail it with "column already
/// exists", although it succeeded. When the attempts run out with the outcome still unknown, an exception says so.
class AlterCommit
{
public:
    using ZooKeeperGetter = std::function<ZooKeeperWithFaultInjectionPtr()>;
    /// Validates the commands against the metadata of an applied state and computes the new metadata. Throws if the `ALTER`
    /// is not valid for it. Returns nullopt if a newer state has to be taken: the table is ahead of this one, or a
    /// mutation had to finish first.
    using Planner = std::function<std::optional<AlterPlan>(const CatalogState &)>;

    AlterCommit(AlterCommitRequest request_, ZooKeeperGetter get_zookeeper_, CatalogLogTailer & tailer_, Planner plan_, size_t max_retries_);

    /// Runs the commit. Throws on a definitive failure.
    AlterCommitResult run();

private:
    AlterCommitResult commit();
    /// Applies the log to its tip after `sync`, plans the `ALTER` on the applied state and builds the `multi` on it. Returns
    /// false if the plan changes nothing: there is nothing to commit.
    bool buildOnAppliedState();
    /// Whether the guard still has the version the `multi` expects, read after `sync`.
    bool isGuardUnchanged(ZooKeeperWithFaultInjection & zookeeper) const;
    /// Section 3.6, step 4: the position of the header with this `commit_id`, if the applier applied it.
    std::optional<UInt64> lookupInLog();
    AlterCommitResult resultApplied(UInt64 position, bool by_log) const;
    AlterCommitResult resultUnchanged() const;

    const AlterCommitRequest request;
    const CatalogTablePaths paths;
    const ZooKeeperGetter get_zookeeper;
    CatalogLogTailer & tailer;
    const Planner plan_on_state;
    const size_t max_retries;
    LoggerPtr log;

    Coordination::Requests ops;
    AlterPlan plan;
    UInt64 basis_position = 0;
    UInt64 basis_metadata_version = 0;

    size_t attempts = 0;
    size_t unknown_outcomes = 0;
    size_t new_bases = 0;

    /// `scmt_m_alter_late` (fault-injection test plan, section 3.2): the first `multi`, held back as a lost copy that arrives after the
    /// commit was resolved.
    std::optional<Coordination::Requests> late_copy;
};

}
