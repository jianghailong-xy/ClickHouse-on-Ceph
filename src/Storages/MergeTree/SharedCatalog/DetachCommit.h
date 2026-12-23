#pragma once

#include <Storages/MergeTree/SharedCatalog/CatalogLogEntry.h>
#include <Storages/MergeTree/SharedCatalog/CatalogPaths.h>
#include <Storages/MergeTree/SharedCatalog/CatalogState.h>
#include <Storages/MergeTree/SharedCatalog/CatalogWriteId.h>

#include <Common/Logger.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/ZooKeeper/ZooKeeperWithFaultInjection.h>

#include <functional>
#include <optional>

namespace DB::SharedCatalog
{

class CatalogLogTailer;

/// One batch of a command on the `detached` state of parts (work item `P5.3`).
struct DetachCommitRequest
{
    enum class Kind : UInt8
    {
        /// `M-DETACH`: active regular parts become detached.
        Detach,
        /// `M-DROP-DETACHED`: detached parts are removed from the catalog.
        DropDetached,
        /// `M-ATTACH-DETACHED`: detached parts become active, with new part UUIDs and block numbers.
        AttachDetached,
    };

    Kind kind = Kind::Detach;
    String root;
    /// `T`, the root of the table's catalog.
    String table_root;
    String issuer_node;
    UInt64 issuer_incarnation = 0;
    /// The same for every attempt of this commit, including those on a new basis (protocol section 3.6).
    UUID commit_id;

    /// The parts of the command, active or detached at the given state, in the order in which they are committed. Called
    /// for every basis, so a retry chooses again: the parts of a partition may have been merged meanwhile. It throws if a
    /// part that the command names is gone, and returns nothing if there is nothing (left) to do.
    using Select = std::function<VectorWithMemoryTracking<UUID>(const CatalogState &)>;
    Select select;
    /// How many of them one commit takes (`max_parts_per_commit`).
    size_t max_parts = 1;

    /// `Detach`: the command, for the message of the exception about unapplied patch parts.
    String command;
    /// `AttachDetached`: whether the merges of the table give the level of a merged part no meaning, so that it is kept.
    /// Otherwise the part gets level 0, and `FINAL` and `OPTIMIZE` process it again (protocol section 5.1).
    bool keep_level = false;
};

struct DetachCommitResult
{
    /// The end of the group; no value if there was nothing to commit.
    std::optional<UInt64> position;
    /// The basis the applied copy was built on.
    UInt64 basis = 0;
    /// The parts of the group, as they were before it.
    VectorWithMemoryTracking<CatalogPartRecord> parts;
    /// `AttachDetached`: the attached parts, in the order of `parts`, with their block numbers.
    VectorWithMemoryTracking<CatalogPartRecord> attached_parts;
    /// How many parts of the command were left at the basis for further commits.
    size_t remaining = 0;
    size_t attempts = 0;
    size_t unknown_outcomes = 0;
    size_t new_bases = 0;
    /// Whether the outcome was decided by the `commit_id` in the log (protocol section 3.6, step 4).
    bool resolved_by_log = false;
};

/// The commits that change the `detached` state of parts, with the resolution of an unknown outcome (protocol section 3.6).
///
/// `M-DETACH` (section 7.4), in this order:
///  1. per part `set T/parts/{s_i} v0 {state: detached}`; the first one is the one-shot guard;
///  2. `FENCE-CHECK(Q)` of the partitions of the parts;
///  3. `PATCH-FENCE-BUMP(Q)`, which orders the detach with lightweight updates;
///  4. `GROUP(DETACH {parts, new patch fence versions};)`.
/// A part with an unapplied patch part of its partition at the basis is refused: attached again, it would get a block number
/// above the version of the patch, which would then never apply (`I-PATCH`). Patch parts are never detached.
///
/// `M-DROP-DETACHED` (section 7.5):
///  1. per part `remove T/parts/{d_i} v1`; the first one is the guard;
///  2. `GROUP(DROP_DETACHED {parts};)`.
/// No fence is checked: range drops do not cover detached parts.
///
/// `M-ATTACH-DETACHED` (section 7.6):
///  1. per part `remove T/parts/{d_i} v1`; the first one is the guard;
///  2. `LAYOUT-CHECK`;
///  3. per part `ADD-PART(u_i, B_i)`, which keeps the blobsets referenced (`R3` holds through operation 1);
///  4. `GROUP(ATTACH {source: detached, d_i -> u_i}; u_1, ..., u_k)`.
/// A part whose layout is older than the last conversion of the basis is refused: it would never be converted (`I-LAYOUT`).
/// The part keeps its manifest, whose key has the UUID the part was written with (`CatalogPartRecord::manifestPartUUID`).
///
/// Every failure of an operation on a part record, a fence or the layout is a concurrent commit: the parts are chosen and
/// checked again on a new basis, where `Select` decides whether a part that is gone is an error. An unknown outcome is
/// resolved as in `DropCommit`: after `sync`, an unchanged guard means that the identical `multi` is sent again, and
/// a changed one that the lost copy can no longer apply, and the log tells whether it did.
class DetachCommit
{
public:
    using ZooKeeperGetter = std::function<ZooKeeperWithFaultInjectionPtr()>;

    DetachCommit(DetachCommitRequest request_, ZooKeeperGetter get_zookeeper_, CatalogLogTailer & tailer_, size_t max_retries_);
    ~DetachCommit();

    /// Runs the commit. Throws on a definitive failure.
    DetachCommitResult run();

private:
    enum class OpKind : UInt8
    {
        SourceRecord,
        FenceCheck,
        PatchFenceBump,
        LayoutCheck,
        PartRecord,
        PartReference,
        LogEntry,
    };

    void add(Coordination::RequestPtr op, OpKind kind);
    void addAll(Coordination::Requests && requests, OpKind kind);

    /// Applies the log to its tip after `sync`, chooses the parts, and builds the `multi`. `ops` are empty if there are none.
    void buildOnTip(const ZooKeeperWithFaultInjection & zookeeper);
    void buildDetach(const CatalogState & state, const ZooKeeperWithFaultInjection & zookeeper, CatalogLogHeader & header);
    void buildAttach(const CatalogState & state, CatalogLogHeader & header);
    /// Whether the guard still has the version the `multi` expects, after `sync` (section 3.6, step 1).
    bool isGuardUnchanged(ZooKeeperWithFaultInjection & zookeeper) const;
    /// Section 3.6, step 4: whether the applier applied a header with this `commit_id`.
    std::optional<UInt64> lookupInLog();
    DetachCommitResult resultApplied(std::optional<UInt64> position, bool by_log) const;
    /// Sets `late_copy` and throws a connection loss if the failpoint `scmt_m_*_late` of this write is enabled.
    void loseIfRequested();

    DetachCommitRequest request;
    const CatalogTablePaths paths;
    const ZooKeeperGetter get_zookeeper;
    CatalogLogTailer & tailer;
    const size_t max_retries;
    const CatalogWriteId write_id;
    LoggerPtr log;

    Coordination::Requests ops;
    VectorWithMemoryTracking<OpKind> op_kinds;
    UInt64 basis_position = 0;
    VectorWithMemoryTracking<CatalogPartRecord> parts;
    VectorWithMemoryTracking<CatalogPartRecord> new_parts;
    size_t remaining = 0;
    /// `u_i` by `d_i`: the same for every attempt.
    MapWithMemoryTracking<UUID, UUID> attached_uuids;

    /// Fault injection (test plan, section 3.2): the first `multi`, held back as a lost copy and sent only after the commit is
    /// resolved, where it must fail on its guard.
    std::optional<Coordination::Requests> late_copy;

    size_t attempts = 0;
    size_t unknown_outcomes = 0;
    size_t new_bases = 0;
};

}
