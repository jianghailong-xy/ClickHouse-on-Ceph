#include <Storages/MergeTree/SharedCatalog/CatalogBackup.h>
#include <Storages/MergeTree/SharedCatalog/CatalogPaths.h>
#include <Storages/MergeTree/SharedCatalog/MultiStepOperation.h>
#include <Storages/MergeTree/tests/scmt_test_operations.h>

#include <Common/Exception.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/ZooKeeper/ZooKeeperWithFaultInjection.h>

#include <gtest/gtest.h>

/// The owner of a multi-step operation loses the answer of a write, and GC abandons the operation, or a copy of the write applies
/// late, before the owner looks: the scenarios that the TLA+ model `SCMTBackup` found (protocol sections 3.7, 9.8 and 14).

namespace DB::ErrorCodes
{
    extern const int ABORTED;
    extern const int SCMT_OPERATION_ABANDONED;
}

using namespace scmt_test;

namespace
{

/// The Keeper session of the owner of an operation. GC and the checks of a test use the session of `OpEnv`.
struct OwnerSession
{
    OpEnv & env;
    zkutil::ZooKeeperPtr zk;
    std::shared_ptr<SpySessionControl> control;
    /// Runs at the start of every attempt of a write, which is before the owner resolves an unknown outcome.
    std::function<void()> before_attempt;
    /// The `multi` that `loseNext` kept.
    Coordination::Requests lost;
    size_t notified = 0;

    explicit OwnerSession(OpEnv & env_)
        : env(env_)
    {
        std::tie(zk, control) = env.harness.newSession();
        env.owner_registry.ownRecords()->setUnknownOutcomeCallback([this] { ++notified; });
    }

    ~OwnerSession() { env.owner_registry.ownRecords()->setUnknownOutcomeCallback({}); }

    MultiStepOperation::ZooKeeperGetter getter()
    {
        return [this]
        {
            if (before_attempt)
                before_attempt();
            return std::make_shared<ZooKeeperWithFaultInjection>(zk);
        };
    }

    /// The next `multi` of the owner is lost on its way: the owner gets `ZCONNECTIONLOSS`, and `sendLate` applies it later.
    void loseNext()
    {
        control->on_multi = [this](std::span<const Coordination::RequestPtr> requests) -> std::optional<Coordination::Error>
        {
            lost.assign(requests.begin(), requests.end());
            control->on_multi = nullptr;
            return Coordination::Error::ZCONNECTIONLOSS;
        };
    }

    Coordination::Error sendLate() const
    {
        Coordination::Responses responses;
        return env.zk->tryMulti(lost, responses);
    }

    /// The next `multi` is lost, and applies after the owner found that it had not, just before the owner's second try.
    void loseNextUntilTheSecondTry()
    {
        control->on_multi = [this](std::span<const Coordination::RequestPtr> requests) -> std::optional<Coordination::Error>
        {
            lost.assign(requests.begin(), requests.end());
            control->on_multi = [this](std::span<const Coordination::RequestPtr>) -> std::optional<Coordination::Error>
            {
                EXPECT_EQ(sendLate(), Coordination::Error::ZOK);
                control->on_multi = nullptr;
                return std::nullopt;
            };
            return Coordination::Error::ZCONNECTIONLOSS;
        };
    }

    std::unique_ptr<MultiStepOperation> pin(OperationKind kind, const std::optional<CatalogBackupRecord> & backup = {}, size_t max_retries = 10)
    {
        MultiStepOperation::PinRequest request;
        request.kind = kind;
        request.owner = env.owner_registry.owner();
        request.own_records = env.owner_registry.ownRecords();
        if (backup)
            request.backup_id = CatalogBackupRecord::idOf(backup->backup_uuid, backup->table);
        request.in_place_backup = backup;
        auto settings = env.settings();
        settings.max_retries = max_retries;
        return MultiStepOperation::pin(env.root, env.harness.table_uuid, request, getter(), settings, getLogger("LostAnswersTest"));
    }

    std::unique_ptr<MultiStepOperation> start(OperationKind kind)
    {
        MultiStepOperation::StartRequest request;
        request.kind = kind;
        request.owner = env.owner_registry.owner();
        request.own_records = env.owner_registry.ownRecords();
        return MultiStepOperation::start(env.root, env.harness.table_uuid, request, getter(), env.settings(), getLogger("LostAnswersTest"));
    }

    /// GC finds the owner dead, abandons its only operation and removes the record. The owner is a zombie from then on.
    void abandonByGc() const
    {
        env.killOwner();
        const auto stats = env.gcRound();
        EXPECT_EQ(stats.errors, 0u);
        EXPECT_EQ(stats.operations_abandoned, 1u);
        EXPECT_EQ(stats.operations_removed, 1u);
    }
};

String idOf(const CatalogBackupRecord & backup)
{
    return CatalogBackupRecord::idOf(backup.backup_uuid, backup.table);
}

}

/// `M-BACKUP-ACTIVATE` applied and its answer was lost; GC abandoned the `committed` operation of the silent owner. The backup is
/// `active`, so the `BACKUP` succeeds.
TEST(LostOperationAnswers, ActivatedBackupOfAnAbandonedOperation)
{
    OpEnv env;
    OwnerSession session(env);
    const UUID blobset = env.committedBlobset(false);
    const auto backup = env.backupRecord("query-1", "backup one");
    const String id = idOf(backup);
    bool is_abandoned = false;

    auto op = session.pin(OperationKind::Backup, backup);
    const String op_id = op->id();
    op->reference({blobset});
    op->convertToBackup();
    session.before_attempt = [&]
    {
        if (is_abandoned || env.record(op_id).state != OperationState::Committed)
            return;
        is_abandoned = true;
        session.abandonByGc();
    };
    {
        FailPointGuard lose_answer("scmt_m_backup_activate_after");
        EXPECT_NO_THROW(op->activateBackup(backup));
    }
    op.reset();

    EXPECT_TRUE(is_abandoned);
    EXPECT_EQ(env.backupState(id), CatalogBackupState::Active);
    EXPECT_TRUE(env.backupRef(blobset, id));
    EXPECT_EQ(env.gcRound().errors, 0u);
    EXPECT_TRUE(env.blobExists(blobset));
    EXPECT_TRUE(env.children(env.paths.ops()).empty());
}

/// The counterpart: `M-BACKUP-ACTIVATE` was lost and did not apply before GC abandoned the operation, so the `BACKUP` fails, no
/// backup stays, and a late copy cannot apply.
TEST(LostOperationAnswers, BackupThatWasNotActivatedFails)
{
    OpEnv env;
    OwnerSession session(env);
    const UUID blobset = env.committedBlobset(false);
    const auto backup = env.backupRecord("query-1", "backup one");
    bool is_abandoned = false;

    auto op = session.pin(OperationKind::Backup, backup);
    op->reference({blobset});
    op->convertToBackup();
    session.before_attempt = [&]
    {
        if (is_abandoned || session.lost.empty())
            return;
        is_abandoned = true;
        session.abandonByGc();
    };
    session.loseNext();
    EXPECT_EQ(errorCodeOf([&] { op->activateBackup(backup); }), ErrorCodes::SCMT_OPERATION_ABANDONED);
    op.reset();

    EXPECT_TRUE(is_abandoned);
    EXPECT_NE(session.sendLate(), Coordination::Error::ZOK);
    EXPECT_EQ(env.gcRound().errors, 0u);
    EXPECT_FALSE(env.exists(CatalogPaths::backupPath(env.root, idOf(backup))));
    EXPECT_FALSE(env.blobExists(blobset));
}

/// `M-OP-START` applied and its answer was lost; GC abandoned the operation and removed its record. The owner continues with a new
/// operation ID, never with the abandoned one.
TEST(LostOperationAnswers, StartAfterAnAbandonmentUsesANewId)
{
    for (const auto kind : {OperationKind::Restore, OperationKind::Copy})
    {
        SCOPED_TRACE(static_cast<char>(kind));
        OpEnv env;
        OwnerSession session(env);
        String abandoned_id;
        session.before_attempt = [&]
        {
            const Strings ops = env.children(env.paths.ops());
            if (!abandoned_id.empty() || ops.empty())
                return;
            abandoned_id = ops.front();
            session.abandonByGc();
        };

        std::unique_ptr<MultiStepOperation> op;
        {
            FailPointGuard lose_answer("scmt_m_op_start_after");
            op = session.start(kind);
        }
        EXPECT_FALSE(abandoned_id.empty());
        EXPECT_NE(op->id(), abandoned_id);
        EXPECT_EQ(session.notified, 1u);
        EXPECT_TRUE(env.owner_registry.ownRecords()->isOperationTracked(env.paths.root, op->id()));
        EXPECT_FALSE(env.owner_registry.ownRecords()->isOperationTracked(env.paths.root, abandoned_id));
        EXPECT_EQ(env.children(env.paths.ops()), Strings{op->id()});
    }
}

/// A copy of a lost `M-OP-START` applies after GC abandoned the operation and removed its record. No batch can be committed after the
/// abandonment (I-OP), and the self-cleanup finds the record that the copy created.
TEST(LostOperationAnswers, LateStartDoesNotReviveAnAbandonedOperation)
{
    for (const auto kind : {OperationKind::Restore, OperationKind::Copy})
    {
        SCOPED_TRACE(static_cast<char>(kind));
        OpEnv env;
        OwnerSession session(env);
        session.loseNext();
        auto op = session.start(kind);
        session.abandonByGc();
        EXPECT_EQ(session.sendLate(), Coordination::Error::ZOK);

        Coordination::Responses responses;
        EXPECT_NE(env.zk->tryMulti({op->batchGuard(1)}, responses), Coordination::Error::ZOK);

        EXPECT_EQ(session.notified, 1u);
        const auto stats = env.selfCleanup(env.owner_registry).run();
        EXPECT_EQ(stats.errors, 0u);
        EXPECT_EQ(stats.operations_abandoned, 1u);
        EXPECT_EQ(env.gcRound().errors, 0u);
        EXPECT_TRUE(env.children(env.paths.ops()).empty());
    }
}

/// `M-OP-PIN` applied and its answer was lost; GC abandoned the operation and removed its record, and the re-issue fails on
/// `gc_horizon`. The owner pins again with a new operation ID.
TEST(LostOperationAnswers, PinAfterAnAbandonmentUsesANewId)
{
    OpEnv env;
    OwnerSession session(env);
    const UUID blobset = env.committedBlobset(true);
    String abandoned_id;
    session.before_attempt = [&]
    {
        const Strings ops = env.children(env.paths.ops());
        if (!abandoned_id.empty() || ops.empty())
            return;
        abandoned_id = ops.front();
        session.abandonByGc();
    };

    std::unique_ptr<MultiStepOperation> op;
    {
        FailPointGuard lose_answer("scmt_m_op_pin_after");
        op = session.pin(OperationKind::Attach);
    }
    EXPECT_FALSE(abandoned_id.empty());
    EXPECT_NE(op->id(), abandoned_id);
    EXPECT_EQ(session.notified, 1u);
    EXPECT_TRUE(env.owner_registry.ownRecords()->isOperationTracked(env.paths.root, op->id()));
    EXPECT_FALSE(env.owner_registry.ownRecords()->isOperationTracked(env.paths.root, abandoned_id));
    EXPECT_EQ(env.children(env.paths.ops()), Strings{op->id()});
    EXPECT_EQ(op->reference({blobset}), 1u);
}

/// The same for an in-place backup, whose record is named after the `BACKUP` query: the query fails, and nothing stays.
TEST(LostOperationAnswers, PinOfAnInPlaceBackupIsNotRepeatedAfterAnAbandonment)
{
    OpEnv env;
    OwnerSession session(env);
    bool is_abandoned = false;
    session.before_attempt = [&]
    {
        if (is_abandoned || env.children(env.paths.ops()).empty())
            return;
        is_abandoned = true;
        session.abandonByGc();
    };
    {
        FailPointGuard lose_answer("scmt_m_op_pin_after");
        EXPECT_EQ(errorCodeOf([&] { session.pin(OperationKind::Backup, env.backupRecord("query-1", "backup one")); }), ErrorCodes::ABORTED);
    }
    EXPECT_TRUE(is_abandoned);
    EXPECT_EQ(session.notified, 1u);
    EXPECT_TRUE(env.children(env.paths.ops()).empty());
    EXPECT_TRUE(env.children(env.root + "/backups").empty());
}

/// A conflict on `gc_horizon` keeps the operation ID if no write with it was lost, and changes it otherwise.
TEST(LostOperationAnswers, ConflictOfAPinKeepsTheIdOnlyWithoutALostCopy)
{
    for (const bool lose : {false, true})
    {
        SCOPED_TRACE(lose);
        OpEnv env;
        OwnerSession session(env);
        String first_path;
        session.control->on_multi = [&](std::span<const Coordination::RequestPtr> requests) -> std::optional<Coordination::Error>
        {
            first_path = requests.front()->getPath();
            session.lost.assign(requests.begin(), requests.end());
            session.control->on_multi = nullptr;
            env.setHorizon(env.horizon().first);
            return lose ? std::optional(Coordination::Error::ZCONNECTIONLOSS) : std::nullopt;
        };
        auto op = session.pin(OperationKind::Attach);
        EXPECT_EQ(op->path() == first_path, !lose);
        EXPECT_EQ(session.notified, lose ? 1u : 0u);
        EXPECT_EQ(env.children(env.paths.ops()), Strings{op->id()});
        /// The conflict made the lost copy impossible.
        EXPECT_NE(session.sendLate(), Coordination::Error::ZOK);
    }
}

/// A copy of a lost `M-OP-REF` applies after its batch was converted, and creates the batch and its references again:
/// `activateBackup` releases them, and the operation ends without a violation.
TEST(LostOperationAnswers, LateReferenceAfterTheConversionIsReleased)
{
    OpEnv env;
    OwnerSession session(env);
    const VectorWithMemoryTracking<UUID> blobsets{env.committedBlobset(false), env.committedBlobset(false)};
    const auto backup = env.backupRecord("query-1", "backup one");
    const String id = idOf(backup);

    auto op = session.pin(OperationKind::Backup, backup);
    const String op_id = op->id();
    session.loseNext();
    op->reference(blobsets);
    op->convertToBackup();
    EXPECT_EQ(session.sendLate(), Coordination::Error::ZOK);
    EXPECT_EQ(env.children(env.paths.opBatches(op_id)), Strings{"0"});

    op->activateBackup(backup);
    EXPECT_TRUE(op->finished());
    EXPECT_EQ(op->state(), OperationState::Committed);
    EXPECT_FALSE(env.exists(env.paths.op(op_id)));
    op.reset();

    EXPECT_EQ(env.children(CatalogPaths::gcReleasedDirPath(env.root)), Strings{operationReleaseId(op_id, 0)});
    EXPECT_EQ(env.gcRound().errors, 0u);
    EXPECT_TRUE(env.children(CatalogPaths::gcReleasedDirPath(env.root)).empty());
    EXPECT_EQ(env.backupState(id), CatalogBackupState::Active);
    for (const auto & blobset : blobsets)
    {
        EXPECT_FALSE(env.opRef(blobset, op_id));
        EXPECT_TRUE(env.backupRef(blobset, id));
        EXPECT_TRUE(env.blobExists(blobset));
    }

    EXPECT_EQ(env.dropBackup("backup one"), 1u);
    EXPECT_EQ(env.gcRound().errors, 0u);
    for (const auto & blobset : blobsets)
        EXPECT_FALSE(env.blobExists(blobset));
}

/// The same, but the answer of `M-OP-BACKUP-CONVERT` is lost too, and the batch exists again when the owner resolves it: the batch of
/// the backup says that the conversion applied.
TEST(LostOperationAnswers, LateReferenceDuringTheResolutionOfTheConversion)
{
    OpEnv env;
    OwnerSession session(env);
    const UUID blobset = env.committedBlobset(false);
    const auto backup = env.backupRecord("query-1", "backup one");
    const String id = idOf(backup);
    bool is_sent = false;

    auto op = session.pin(OperationKind::Backup, backup);
    const String op_id = op->id();
    session.loseNext();
    op->reference({blobset});
    session.before_attempt = [&]
    {
        if (is_sent || env.children(CatalogPaths::backupBatchesPath(env.root, id)).empty())
            return;
        is_sent = true;
        EXPECT_EQ(session.sendLate(), Coordination::Error::ZOK);
    };
    {
        FailPointGuard lose_answer("scmt_m_op_backup_convert_after");
        EXPECT_NO_THROW(op->convertToBackup());
    }
    EXPECT_TRUE(is_sent);
    if (HasFailure())
        return;
    op->activateBackup(backup);
    EXPECT_TRUE(op->finished());
    EXPECT_FALSE(env.exists(env.paths.op(op_id)));
    EXPECT_FALSE(env.opRef(blobset, op_id));
    EXPECT_EQ(env.gcRound().errors, 0u);
    EXPECT_EQ(env.backupState(id), CatalogBackupState::Active);
    EXPECT_TRUE(env.blobExists(blobset));
}

/// A lost copy applies between the owner's read and its last try, which then fails on what the copy wrote: that is success, not a
/// violation.
TEST(LostOperationAnswers, LateCopyAppliesBeforeTheLastTry)
{
    OpEnv env;
    OwnerSession session(env);
    const auto backup = env.backupRecord("query-1", "backup one");
    auto op = session.pin(OperationKind::Backup, backup, /*max_retries=*/ 1);
    op->reference({env.committedBlobset(false)});

    session.loseNextUntilTheSecondTry();
    EXPECT_NO_THROW(op->convertToBackup());
    if (HasFailure())
        return;
    session.loseNextUntilTheSecondTry();
    EXPECT_NO_THROW(op->activateBackup(backup));
    EXPECT_TRUE(op->finished());
    EXPECT_EQ(env.backupState(idOf(backup)), CatalogBackupState::Active);
}
