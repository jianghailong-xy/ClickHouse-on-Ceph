#include <Storages/MergeTree/SharedCatalog/CatalogLogTailer.h>
#include <Storages/MergeTree/SharedCatalog/ReaderRegistration.h>
#include <Storages/MergeTree/tests/scmt_test_keeper.h>

#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/ZooKeeperWithFaultInjection.h>

#include <gtest/gtest.h>

#include <array>
#include <atomic>
#include <future>
#include <limits>
#include <mutex>
#include <thread>

/// Tests of work item `P1.12`: reader registration and the GC horizon protocol (design sections 5.8, 5.9; protocol
/// specification sections 10.3–10.5, 10.4.1). The engine does not reach this code from SQL before `P1.8` / `P1.13`, so
/// the `sh` verification of the plan row is done here against `Coordination::TestKeeper`; the multi-node `integration`
/// verification is `P1.24`.

namespace DB::ErrorCodes
{
    extern const int CORRUPTED_DATA;
    extern const int FILE_DOESNT_EXIST;
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
    extern const int SCMT_TABLE_NOT_SERVED;
    extern const int UNKNOWN_FORMAT_VERSION;
}

using namespace scmt_test;

namespace
{

struct FailPointGuard
{
    explicit FailPointGuard(String name_) : name(std::move(name_)) { FailPointInjection::enableFailPoint(name); }
    ~FailPointGuard() { FailPointInjection::disableFailPoint(name); }
    String name;
};

/// The test's model of the table: a reference state applied by the test itself, with copies at every position, used as
/// the validated snapshots of the meta store (their objects are tested in `gtest_catalog_snapshot.cpp`).
struct ReferenceLog
{
    CatalogState state;
    MapWithMemoryTracking<UInt64, CatalogState> at;

    ReferenceLog()
    {
        CatalogLogHeader create = makeHeader(CatalogLogGroupType::CreateTable, "commit-create");
        create.metadata = "CREATE TABLE t (k UInt64) ENGINE = SharedCatalogMergeTree ORDER BY k";
        state.applyGroup(0, create);
        at.emplace(0, state);
    }

    UInt64 add(SharedKeeperHarness & harness, const String & seed)
    {
        auto part = makePart(seed, "202612");
        auto header = makeHeader(CatalogLogGroupType::AddParts, seed);
        auto [header_seq, end_seq] = harness.commitGroup(header, VectorWithMemoryTracking<CatalogPartRecord>{part});
        header.part_count = 1;
        state.applyGroup(header_seq, header, std::array{part});
        at.emplace(end_seq, state);
        return end_seq;
    }

    CatalogState load(const CatalogSnapshotPointer & pointer) const
    {
        return at.at(pointer.position);
    }

    void restore(UInt64 position)
    {
        state = at.at(position);
        for (auto it = at.upper_bound(position); it != at.end();)
            it = at.erase(it);
    }
};

CatalogGcHorizonRecord readHorizon(SharedKeeperHarness & harness, Coordination::Stat * stat = nullptr)
{
    return CatalogGcHorizonRecord::parse(harness.writer_zk->get(harness.table_paths.gcHorizon(), stat));
}

void setHorizon(SharedKeeperHarness & harness, UInt64 position)
{
    harness.writer_zk->set(harness.table_paths.gcHorizon(), CatalogGcHorizonRecord{position}.serialize());
}

/// GC publishes a snapshot at `position` and truncates the log below `truncated_below` (deleting the entries).
void publishAndTruncate(SharedKeeperHarness & harness, UInt64 position, UInt64 truncated_below)
{
    CatalogSnapshotPointer pointer;
    pointer.position = position;
    pointer.root = fmt::format("snapshots/t/{}/root", position);
    pointer.truncated_below = truncated_below;
    harness.writer_zk->set(harness.table_paths.snapshot(), pointer.serialize());
    for (UInt64 seq = 0; seq < truncated_below; ++seq)
        harness.writer_zk->tryRemove(harness.table_paths.logEntry(seq));
}

ZooKeeperWithFaultInjectionPtr wrap(const zkutil::ZooKeeperPtr & zk)
{
    return std::make_shared<ZooKeeperWithFaultInjection>(zk);
}

std::optional<CatalogLogEntryIdentity> entryIdentity(SharedKeeperHarness & harness, std::optional<UInt64> position)
{
    if (!position)
        return std::nullopt;
    Coordination::Stat stat;
    if (!harness.writer_zk->exists(harness.table_paths.logEntry(*position), &stat))
        return std::nullopt;
    return CatalogLogEntryIdentity{.position = *position, .czxid = stat.czxid, .ctime = stat.ctime};
}

/// One node's view of the table: a Keeper session that the test can replace, a tailer, and the registration wired to
/// the tailer's status (as the storage of `P1.8` / `P1.13` does).
struct TableNode
{
    SharedKeeperHarness & harness;
    const ReferenceLog * reference;
    std::mutex session_mutex;
    zkutil::ZooKeeperPtr zk;
    std::shared_ptr<SpySessionControl> control;
    std::shared_ptr<std::weak_ptr<ReaderRegistration>> registration_slot = std::make_shared<std::weak_ptr<ReaderRegistration>>();
    std::unique_ptr<CatalogLogTailer> tailer;
    ReaderRegistrationPtr registration;
    std::function<UInt64()> epoch_hook;
    /// Called before a snapshot is loaded.
    std::function<void(const CatalogSnapshotPointer &)> load_hook;
    /// `AppliedLimitGetter`: the limit while the metadata of the applied position is not in use.
    std::atomic<UInt64> applied_limit{NO_LIMIT};
    static constexpr UInt64 NO_LIMIT = std::numeric_limits<UInt64>::max();

    TableNode(SharedKeeperHarness & harness_, const ReferenceLog * reference_, const String & node_id,
        CatalogState initial_state = {}, ReaderRegistrationSettings settings = {})
        : harness(harness_), reference(reference_)
    {
        std::tie(zk, control) = harness.newSession();
        auto slot = registration_slot;
        const auto initial_entry = entryIdentity(harness, initial_state.position());
        tailer = std::make_unique<CatalogLogTailer>(
            harness.table_paths,
            CatalogLogTailer::RawZooKeeperGetter([this] { return session(); }),
            std::move(initial_state),
            /*retry_backoff_ms_=*/5,
            [slot](CatalogTailerStatus status)
            {
                if (auto registered = slot->lock())
                    registered->onTailerStatus(status);
            },
            DEFAULT_WATCH_FALLBACK_INTERVAL_MS,
            initial_entry);
        registration = std::make_shared<ReaderRegistration>(
            harness.table_paths,
            node_id,
            /*incarnation_=*/1,
            [this] { return wrap(session()); },
            *tailer,
            [this](const CatalogSnapshotPointer & pointer)
            {
                if (load_hook)
                    load_hook(pointer);
                return reference->load(pointer);
            },
            settings,
            [this] { return epoch_hook ? epoch_hook() : 0; },
            [this]
            {
                const UInt64 limit = applied_limit.load();
                return limit == NO_LIMIT ? std::nullopt : std::optional<UInt64>(limit);
            });
        *registration_slot = registration;
    }

    ~TableNode()
    {
        tailer->stop();
    }

    void resetState(CatalogState state)
    {
        const auto entry = entryIdentity(harness, state.position());
        tailer->resetFromState(std::move(state), entry);
    }

    zkutil::ZooKeeperPtr session()
    {
        std::lock_guard lock(session_mutex);
        return zk;
    }

    /// The server closes the session and removes its ephemeral nodes; the client gets a new session.
    void loseSession(const String & reader_id)
    {
        control->expireSession();
        if (!reader_id.empty())
            harness.writer_zk->tryRemove(harness.table_paths.reader(reader_id));
        auto [new_zk, new_control] = harness.newSession();
        std::lock_guard lock(session_mutex);
        zk = new_zk;
        control = new_control;
    }

    CatalogReaderRecord readerNode() const
    {
        return CatalogReaderRecord::parse(harness.writer_zk->get(harness.table_paths.reader(registration->readerId())));
    }
};

bool isLiveForTest(ReaderPhase phase)
{
    return phase == ReaderPhase::Gated || phase == ReaderPhase::Serving;
}

size_t countReaders(SharedKeeperHarness & harness)
{
    return harness.writer_zk->getChildren(harness.table_paths.readers()).size();
}

}

TEST(CatalogReaderRecords, RoundTripAndFailClosed)
{
    CatalogReaderRecord record;
    record.node = "node-7";
    record.incarnation = 3;
    record.positions = {.pinned = 1'000'000'000'123ULL, .applied = 1'000'000'000'456ULL, .bucket_map_epoch = 9};
    EXPECT_EQ(CatalogReaderRecord::parse(record.serialize()), record);
    EXPECT_EQ(CatalogGcHorizonRecord::parse(CatalogGcHorizonRecord{42}.serialize()).position, 42ULL);

    String wrong_version = record.serialize();
    wrong_version[0] = 2;
    EXPECT_EQ(errorCodeOf([&] { CatalogReaderRecord::parse(wrong_version); }), ErrorCodes::UNKNOWN_FORMAT_VERSION);
    EXPECT_EQ(errorCodeOf([&] { CatalogReaderRecord::parse(record.serialize() + "x"); }), ErrorCodes::CORRUPTED_DATA);
    EXPECT_EQ(errorCodeOf([&] { CatalogReaderRecord::parse(record.serialize().substr(0, 5)); }), ErrorCodes::CORRUPTED_DATA);
    EXPECT_EQ(errorCodeOf([&] { CatalogGcHorizonRecord::parse("0"); }), ErrorCodes::UNKNOWN_FORMAT_VERSION);

    /// Reader IDs are unique per registration (protocol section 10.3).
    EXPECT_NE(makeReaderId("n1"), makeReaderId("n1"));
    EXPECT_TRUE(makeReaderId("n1").starts_with("n1-"));
}

/// `M-READER-REGISTER`: pin `max(A, H)`, the same-value versioned `set`s of `gc_horizon` and `snapshot`, and the
/// serving gate (design 5.8, 5.9; protocol 10.3).
TEST(ReaderRegistration, PinsMaxOfAppliedAndHorizonAndGatesServing)
{
    SharedKeeperHarness harness;
    harness.bootstrapTable();
    ReferenceLog reference;
    reference.add(harness, "a1");                        /// 1..2

    TableNode node(harness, &reference, "n1");
    ASSERT_EQ(node.tailer->pollOnce(), CatalogTailerStatus::Running);
    ASSERT_EQ(node.tailer->appliedPosition(), 2ULL);

    reference.add(harness, "a2");                        /// 3..4
    const UInt64 tip = reference.add(harness, "a3");      /// 5..6
    setHorizon(harness, tip);

    Coordination::Stat horizon_before;
    Coordination::Stat snapshot_before;
    const auto horizon_data = harness.writer_zk->get(harness.table_paths.gcHorizon(), &horizon_before);
    const auto snapshot_data = harness.writer_zk->get(harness.table_paths.snapshot(), &snapshot_before);

    ASSERT_EQ(node.registration->tryRegisterOnce(), ReaderRegisterResult::Registered);
    const auto registered = node.registration->registeredPositions();
    ASSERT_TRUE(registered);
    EXPECT_EQ(registered->applied, 2ULL);
    EXPECT_EQ(registered->pinned, tip);
    EXPECT_EQ(node.readerNode().positions, *registered);
    EXPECT_EQ(node.readerNode().node, "n1");

    /// Same value, new version.
    Coordination::Stat horizon_after;
    Coordination::Stat snapshot_after;
    EXPECT_EQ(harness.writer_zk->get(harness.table_paths.gcHorizon(), &horizon_after), horizon_data);
    EXPECT_EQ(harness.writer_zk->get(harness.table_paths.snapshot(), &snapshot_after), snapshot_data);
    EXPECT_EQ(horizon_after.version, horizon_before.version + 1);
    EXPECT_EQ(snapshot_after.version, snapshot_before.version + 1);

    /// The serving gate: applied 2 < pinned 6, nothing is served.
    EXPECT_EQ(node.registration->phase(), ReaderPhase::Gated);
    EXPECT_FALSE(node.registration->checkServingGate());
    EXPECT_EQ(errorCodeOf([&] { node.registration->acquireQueryPin(); }), ErrorCodes::SCMT_TABLE_NOT_SERVED);

    ASSERT_EQ(node.tailer->pollOnce(), CatalogTailerStatus::Running);
    EXPECT_TRUE(node.registration->checkServingGate());
    EXPECT_EQ(node.registration->phase(), ReaderPhase::Serving);
    auto pin = node.registration->acquireQueryPin();
    EXPECT_GE(pin->position(), tip);

    /// A node whose own state is ahead of the horizon pins its applied position.
    const UInt64 tip2 = reference.add(harness, "a4");    /// 7..8
    TableNode ahead(harness, &reference, "n2");
    ASSERT_EQ(ahead.tailer->pollOnce(), CatalogTailerStatus::Running);
    ASSERT_EQ(ahead.registration->tryRegisterOnce(), ReaderRegisterResult::Registered);
    EXPECT_EQ(ahead.registration->registeredPositions()->pinned, tip2);
    EXPECT_EQ(ahead.registration->registeredPositions()->applied, tip2);
    EXPECT_TRUE(ahead.registration->checkServingGate());

    /// `M-READER-UNREGISTER` removes the node and cancels running pins.
    bool cancelled = false;
    pin->setCancelCallback([&] { cancelled = true; });
    const String id = node.registration->readerId();
    node.registration->unregister();
    EXPECT_TRUE(cancelled);
    EXPECT_FALSE(harness.writer_zk->exists(harness.table_paths.reader(id)));
    EXPECT_EQ(node.registration->tryRegisterOnce(), ReaderRegisterResult::Stopped);
}

/// GC's `set` happens between the reader's reads and its `multi`: the registration fails with `ZBADVERSION` and the
/// retry pins at or above the new horizon (design 5.9, "Why this is safe").
TEST(ReaderRegistration, HorizonAdvanceBetweenReadAndMultiFailsRegistration)
{
    SharedKeeperHarness harness;
    harness.bootstrapTable();
    ReferenceLog reference;
    reference.add(harness, "b1");
    reference.add(harness, "b2");
    const UInt64 tip = reference.add(harness, "b3");

    TableNode node(harness, &reference, "n1");
    node.resetState(reference.at.at(2));

    /// The bucket-map epoch is read between the reads and the `multi`; the hook runs a GC round there once.
    bool advanced = false;
    auto gc_zk = wrap(harness.writer_zk);
    node.epoch_hook = [&]() -> UInt64
    {
        if (!advanced)
        {
            advanced = true;
            auto result = advanceGcHorizon(*gc_zk, harness.table_paths, [&](UInt64) { return tip; });
            EXPECT_EQ(result.status, HorizonAdvanceResult::Status::Advanced);
            EXPECT_EQ(result.new_horizon, tip);
        }
        return 0;
    };

    EXPECT_EQ(node.registration->tryRegisterOnce(), ReaderRegisterResult::Conflict);
    EXPECT_EQ(countReaders(harness), 0u);
    ASSERT_EQ(node.registration->tryRegisterOnce(), ReaderRegisterResult::Registered);
    EXPECT_EQ(node.registration->registeredPositions()->pinned, tip);
    EXPECT_EQ(node.registration->registeredPositions()->applied, 2ULL);
    EXPECT_EQ(node.registration->stats().conflicts, 1u);

    /// The same with a truncation in between: the `snapshot` set fails.
    TableNode other(harness, &reference, "n2");
    other.resetState(reference.at.at(tip));
    bool truncated = false;
    other.epoch_hook = [&]() -> UInt64
    {
        if (!truncated)
        {
            truncated = true;
            CatalogSnapshotPointer pointer = CatalogSnapshotPointer::parse(harness.writer_zk->get(harness.table_paths.snapshot()));
            harness.writer_zk->set(harness.table_paths.snapshot(), pointer.serialize());
        }
        return 0;
    };
    EXPECT_EQ(other.registration->tryRegisterOnce(), ReaderRegisterResult::Conflict);
    EXPECT_EQ(other.registration->tryRegisterOnce(), ReaderRegisterResult::Registered);
}

/// The adversary "GC lists `readers/*` before a reader registered" (fault-injection test plan 3.3,
/// `scmt_gc_after_listing_readers`): the registration's versioned `set` of `gc_horizon` makes GC's `set` fail, and the
/// next round includes the new reader. GC never sets a horizon above a registered reader's pin.
TEST(ReaderRegistration, RegistrationAfterGcListingMakesHorizonAdvanceFail)
{
    SharedKeeperHarness harness;
    harness.bootstrapTable();
    ReferenceLog reference;
    reference.add(harness, "c1");
    const UInt64 tip = reference.add(harness, "c2");

    TableNode late(harness, &reference, "late");
    late.resetState(reference.at.at(0));

    FailPointGuard guard("scmt_gc_after_listing_readers");
    auto gc_zk = wrap(harness.writer_zk);
    auto gc_round = std::async(std::launch::async, [&]
    {
        return advanceGcHorizon(*gc_zk, harness.table_paths, [&](UInt64) { return tip; });
    });
    FailPointInjection::waitForPause("scmt_gc_after_listing_readers");

    /// GC listed no reader and computed `M = tip`. The node registers now, at `A = 0`, `H = 0`.
    ASSERT_EQ(late.registration->tryRegisterOnce(), ReaderRegisterResult::Registered);
    EXPECT_EQ(late.registration->registeredPositions()->pinned, 0ULL);

    FailPointInjection::notifyFailPoint("scmt_gc_after_listing_readers");
    const auto first = gc_round.get();
    EXPECT_EQ(first.status, HorizonAdvanceResult::Status::Conflict);
    EXPECT_EQ(readHorizon(harness).position, 0ULL);

    /// The next round includes the reader.
    const auto second = advanceGcHorizon(*gc_zk, harness.table_paths, [&](UInt64) { return tip; });
    EXPECT_EQ(second.status, HorizonAdvanceResult::Status::Unchanged);
    EXPECT_LE(readHorizon(harness).position, late.readerNode().positions.pinned);

    /// The reader moves its pin up through `M-READER-UPDATE`; then GC may advance to it.
    ASSERT_EQ(late.tailer->pollOnce(), CatalogTailerStatus::Running);
    ASSERT_TRUE(late.registration->checkServingGate());
    ReaderRegistry registry([&] { return wrap(late.session()); });
    registry.add(late.registration);
    EXPECT_EQ(registry.flush().sets, 1u);
    const auto third = advanceGcHorizon(*gc_zk, harness.table_paths, [&](UInt64) { return tip; });
    EXPECT_EQ(third.status, HorizonAdvanceResult::Status::Advanced);
    EXPECT_EQ(third.new_horizon, tip);
    registry.remove(late.registration);
}

/// A starting node older than `gc_horizon` and the truncated log (`scmt_node_start_before_snapshot_read`): it loads the
/// snapshot, registers with `A = S` and `P = max(S, H)`, and serves only after applying up to `P`.
TEST(ReaderRegistration, StartingNodeOlderThanHorizonReloadsSnapshotAndGates)
{
    SharedKeeperHarness harness;
    harness.bootstrapTable();
    ReferenceLog reference;
    reference.add(harness, "d1");                        /// 2
    reference.add(harness, "d2");                        /// 4
    const UInt64 snapshot_position = reference.add(harness, "d3");   /// 6

    TableNode node(harness, &reference, "n1");
    node.resetState(reference.at.at(2));

    FailPointGuard guard("scmt_node_start_before_snapshot_read");
    auto attempt = std::async(std::launch::async, [&] { return node.registration->tryRegisterOnce(); });
    FailPointInjection::waitForPause("scmt_node_start_before_snapshot_read");

    /// Meanwhile: more commits, a snapshot at 6, truncation below 5, and the horizon at 10.
    reference.add(harness, "d4");                        /// 8
    const UInt64 tip = reference.add(harness, "d5");      /// 10
    publishAndTruncate(harness, snapshot_position, 5);
    setHorizon(harness, tip);

    FailPointInjection::notifyFailPoint("scmt_node_start_before_snapshot_read");
    ASSERT_EQ(attempt.get(), ReaderRegisterResult::Registered);

    const auto registered = node.registration->registeredPositions();
    EXPECT_EQ(registered->applied, snapshot_position);
    EXPECT_EQ(registered->pinned, tip);
    EXPECT_EQ(node.registration->stats().snapshot_reloads, 1u);
    EXPECT_EQ(node.tailer->appliedPosition(), snapshot_position);
    EXPECT_FALSE(node.registration->checkServingGate());

    ASSERT_EQ(node.tailer->pollOnce(), CatalogTailerStatus::Running);
    EXPECT_EQ(node.tailer->appliedPosition(), tip);
    EXPECT_TRUE(node.registration->checkServingGate());
    EXPECT_TRUE(node.tailer->stateSnapshot().sharedStateEquals(reference.state));
}

/// GC deletes a snapshot while a node loads it, because it published `snapshot_retention` newer ones: the node loads the latest
/// one (`P1.17`). A missing snapshot that is still the latest one is an error.
TEST(ReaderRegistration, SnapshotDeletedWhileLoading)
{
    SharedKeeperHarness harness;
    harness.bootstrapTable();
    ReferenceLog reference;
    reference.add(harness, "s1");                                /// 2
    const UInt64 first = reference.add(harness, "s2");           /// 4
    const UInt64 second = reference.add(harness, "s3");          /// 6
    publishAndTruncate(harness, first, first);

    TableNode node(harness, &reference, "n1", reference.at.at(2));
    size_t loads = 0;
    node.load_hook = [&](const CatalogSnapshotPointer & pointer)
    {
        ++loads;
        if (pointer.position != first)
            return;
        publishAndTruncate(harness, second, second);
        throw Exception(ErrorCodes::FILE_DOESNT_EXIST, "The snapshot object does not exist");
    };
    EXPECT_EQ(node.registration->tryRegisterOnce(), ReaderRegisterResult::Conflict);
    EXPECT_EQ(countReaders(harness), 0u);
    EXPECT_EQ(node.registration->tryRegisterOnce(), ReaderRegisterResult::Registered);
    EXPECT_EQ(loads, 2u);
    EXPECT_EQ(node.registration->registeredPositions()->applied, second);

    TableNode broken(harness, &reference, "n2", reference.at.at(2));
    broken.load_hook = [](const CatalogSnapshotPointer &) { throw Exception(ErrorCodes::FILE_DOESNT_EXIST, "The snapshot object does not exist"); };
    EXPECT_EQ(errorCodeOf([&] { broken.registration->tryRegisterOnce(); }), ErrorCodes::FILE_DOESNT_EXIST);
}

/// A snapshot that cannot be read does not stop the table for good, unlike a damaged record of the catalog in Keeper: the node
/// serves nothing, tries again, and registers once the snapshot can be read (`P1.17`).
TEST(ReaderRegistration, UnreadableSnapshotIsLoadedAgain)
{
    SharedKeeperHarness harness;
    harness.bootstrapTable();
    ReferenceLog reference;
    reference.add(harness, "s1");                                /// 2
    const UInt64 tip = reference.add(harness, "s2");             /// 4
    publishAndTruncate(harness, tip, tip);

    TableNode node(harness, &reference, "n1", reference.at.at(2));
    for (const int code : {ErrorCodes::CORRUPTED_DATA, ErrorCodes::UNKNOWN_FORMAT_VERSION})
    {
        node.load_hook = [code](const CatalogSnapshotPointer &) { throw Exception(code, "The snapshot object cannot be read"); };
        EXPECT_EQ(errorCodeOf([&] { node.registration->tryRegisterOnce(); }), code);
        EXPECT_EQ(node.registration->phase(), ReaderPhase::Unregistered);
        EXPECT_FALSE(node.registration->checkServingGate());
        EXPECT_EQ(countReaders(harness), 0u);
    }

    node.load_hook = {};
    EXPECT_EQ(node.registration->tryRegisterOnce(), ReaderRegisterResult::Registered);
    EXPECT_EQ(node.registration->registeredPositions()->applied, tip);
    EXPECT_TRUE(node.registration->checkServingGate());
}

/// Unknown outcomes of `M-READER-REGISTER` (protocol 10.3): applied with the response lost, not applied, and the
/// session lost with the response. At most one reader node of the node exists afterwards.
TEST(ReaderRegistration, UnknownOutcomeAdoptsOrRetriesWithTheSameId)
{
    SharedKeeperHarness harness;
    harness.bootstrapTable();
    ReferenceLog reference;
    const UInt64 tip = reference.add(harness, "e1");

    {
        /// Applied, response lost, session alive: `sync`, read, adopt.
        TableNode node(harness, &reference, "after");
        node.resetState(reference.at.at(tip));
        FailPointGuard guard("scmt_m_reader_register_after");
        ASSERT_EQ(node.registration->tryRegisterOnce(), ReaderRegisterResult::Registered);
        EXPECT_EQ(node.registration->stats().adopted_after_unknown_outcome, 1u);
        EXPECT_EQ(countReaders(harness), 1u);
        EXPECT_EQ(node.readerNode().positions, *node.registration->registeredPositions());
        node.registration->unregister();
    }

    {
        /// Not applied, session alive: retry with the same ID.
        TableNode node(harness, &reference, "before");
        node.resetState(reference.at.at(tip));
        FailPointGuard guard("scmt_m_reader_register_before");
        ASSERT_EQ(node.registration->tryRegisterOnce(), ReaderRegisterResult::RetrySameId);
        EXPECT_EQ(countReaders(harness), 0u);
        const String pending_id = node.registration->readerId();
        ASSERT_EQ(node.registration->tryRegisterOnce(), ReaderRegisterResult::Registered);
        EXPECT_EQ(node.registration->readerId(), pending_id);
        EXPECT_EQ(countReaders(harness), 1u);
        node.registration->unregister();
    }

    {
        /// A lost `multi` applies late, after the retry was decided: the retry with the same ID finds the node
        /// (`ZNODEEXISTS`) and adopts the values the late `multi` wrote.
        TableNode node(harness, &reference, "late");
        node.resetState(reference.at.at(tip));
        {
            FailPointGuard guard("scmt_m_reader_register_before");
            ASSERT_EQ(node.registration->tryRegisterOnce(), ReaderRegisterResult::RetrySameId);
        }
        const String pending_id = node.registration->readerId();
        CatalogReaderRecord late_record;
        late_record.node = "late";
        late_record.incarnation = 1;
        late_record.positions = {.pinned = tip, .applied = tip, .bucket_map_epoch = 0};
        harness.writer_zk->create(harness.table_paths.reader(pending_id), late_record.serialize(), zkutil::CreateMode::Ephemeral);
        ASSERT_EQ(node.registration->tryRegisterOnce(), ReaderRegisterResult::Registered);
        EXPECT_EQ(node.registration->readerId(), pending_id);
        EXPECT_EQ(node.registration->stats().adopted_after_unknown_outcome, 1u);
        EXPECT_EQ(countReaders(harness), 1u);
        harness.writer_zk->remove(harness.table_paths.reader(pending_id));
    }

    {
        /// Applied, and the session is lost with the response: register in a new session with a new ID. The node the
        /// lost `multi` created belongs to the lost session and disappears with it (the test plays the server).
        TableNode node(harness, &reference, "lost");
        node.resetState(reference.at.at(tip));
        {
            std::lock_guard lock(node.control->mutex);
            node.control->expire_after_next_multi = true;
            node.control->fail_on_path_substring = "/readers/";
        }
        EXPECT_EQ(node.registration->tryRegisterOnce(), ReaderRegisterResult::SessionLost);
        EXPECT_EQ(countReaders(harness), 1u);
        const String lost_id = node.registration->readerId();
        node.loseSession(harness.writer_zk->getChildren(harness.table_paths.readers()).front());
        EXPECT_EQ(countReaders(harness), 0u);
        ASSERT_EQ(node.registration->tryRegisterOnce(), ReaderRegisterResult::Registered);
        EXPECT_NE(node.registration->readerId(), lost_id);
        EXPECT_EQ(countReaders(harness), 1u);
        node.registration->unregister();
    }

    {
        /// A Keeper fault before the `multi` (`ZooKeeperWithFaultInjection` drops the session on its first operation):
        /// nothing applied, the attempt fails and the next one succeeds.
        TableNode node(harness, &reference, "faulty");
        node.resetState(reference.at.at(tip));
        std::atomic<int> calls = 0;
        auto faulty = std::make_shared<ReaderRegistration>(
            harness.table_paths, "faulty", 1,
            [&]() -> ZooKeeperWithFaultInjectionPtr
            {
                auto zk = wrap(node.session());
                if (calls++ == 0)
                    zk->forceFailureBeforeOperation();
                return zk;
            },
            *node.tailer, [&](const CatalogSnapshotPointer & p) { return reference.load(p); });
        EXPECT_EQ(faulty->tryRegisterOnce(), ReaderRegisterResult::SessionLost);
        EXPECT_EQ(countReaders(harness), 0u);
        ASSERT_EQ(faulty->tryRegisterOnce(), ReaderRegisterResult::Registered);
        EXPECT_EQ(countReaders(harness), 1u);
        faulty->unregister();
    }
}

/// Many nodes registering at once conflict on `gc_horizon` and retry with jitter, while GC advances the horizon.
/// Afterwards every registration succeeded and no reader is pinned below the horizon.
TEST(ReaderRegistration, ConcurrentRegistrationsWithJitterAndGcRounds)
{
    SharedKeeperHarness harness;
    harness.bootstrapTable();
    ReferenceLog reference;
    UInt64 tip = 0;
    for (int i = 0; i < 4; ++i)
        tip = reference.add(harness, "f" + std::to_string(i));

    constexpr size_t node_count = 8;
    ReaderRegistrationSettings settings;
    settings.register_backoff_initial_ms = 1;
    settings.register_backoff_max_ms = 20;
    VectorWithMemoryTracking<std::unique_ptr<TableNode>> nodes;
    for (size_t i = 0; i < node_count; ++i)
    {
        nodes.push_back(std::make_unique<TableNode>(harness, &reference, "n" + std::to_string(i), CatalogState{}, settings));
        nodes.back()->resetState(reference.at.at(2 * (i % 4) + 2 > tip ? tip : 2 * (i % 4) + 2));
    }

    std::atomic<bool> done = false;
    std::atomic<size_t> gc_advances = 0;
    auto gc_zk = wrap(harness.writer_zk);
    auto gc = std::async(std::launch::async, [&]
    {
        while (!done)
        {
            auto result = advanceGcHorizon(*gc_zk, harness.table_paths, [&](UInt64) { return tip; });
            if (result.status == HorizonAdvanceResult::Status::Advanced)
                ++gc_advances;
            /// Invariant (design 5.9): a registered reader is never pinned below a horizon that GC acted on.
            if (result.status == HorizonAdvanceResult::Status::Advanced)
                for (const auto & [id, record] : listReaders(*gc_zk, harness.table_paths))
                    EXPECT_GE(record.positions.pinned, result.new_horizon) << id;
        }
    });

    VectorWithMemoryTracking<std::future<bool>> attempts;
    for (auto & node : nodes)
        attempts.push_back(std::async(std::launch::async, [&node] { return node->registration->registerWithRetries(1000); }));
    for (auto & attempt : attempts)
        EXPECT_TRUE(attempt.get());
    done = true;
    gc.get();

    const UInt64 horizon = readHorizon(harness).position;
    UInt64 conflicts = 0;
    for (auto & node : nodes)
    {
        EXPECT_GE(node->readerNode().positions.pinned, horizon);
        EXPECT_GE(node->registration->registeredPositions()->pinned, node->registration->registeredPositions()->applied);
        conflicts += node->registration->stats().conflicts;
    }
    EXPECT_EQ(countReaders(harness), node_count);
    LOG_INFO(getLogger("gtest"), "{} nodes registered with {} conflicts; {} horizon advances", node_count, conflicts, gc_advances.load());
}

/// `M-READER-UPDATE` batching of `P0.7` (protocol 10.4.1): one `multi` per tick for all tables of the node, only
/// changed tables, chunks of at most `max_ops_per_multi`, `pinned` = the minimum running pin or `applied`, values
/// only grow, and the urgent write.
TEST(ReaderRegistry, BatchedChangeFilteredPositionUpdates)
{
    SharedKeeperHarness harness;
    harness.bootstrapTable();
    ReferenceLog reference;
    reference.add(harness, "g1");

    /// The registrations of one node share its Keeper session; the registry is per node. (The tables of this test are
    /// registrations of the same catalog table by "different tables" of one node: the flusher does not care.)
    TableNode table_a(harness, &reference, "node");
    ASSERT_EQ(table_a.tailer->pollOnce(), CatalogTailerStatus::Running);
    ASSERT_EQ(table_a.registration->tryRegisterOnce(), ReaderRegisterResult::Registered);
    ASSERT_TRUE(table_a.registration->checkServingGate());
    zkutil::ZooKeeperPtr shared_session = table_a.session();

    ReaderRegistrySettings settings;
    settings.max_ops_per_multi = 100;
    ReaderRegistry registry([&] { return wrap(table_a.session()); }, settings);
    registry.add(table_a.registration);

    /// Unchanged: an idle table costs no writes.
    EXPECT_EQ(registry.flush().sets, 0u);

    auto pin = table_a.registration->acquireQueryPin();
    const UInt64 pinned_at = pin->position();
    reference.add(harness, "g2");
    const UInt64 tip = reference.add(harness, "g3");
    ASSERT_EQ(table_a.tailer->pollOnce(), CatalogTailerStatus::Running);

    auto stats = registry.flush();
    EXPECT_EQ(stats.sets, 1u);
    EXPECT_EQ(stats.multis, 1u);
    EXPECT_EQ(table_a.readerNode().positions.pinned, pinned_at);
    EXPECT_EQ(table_a.readerNode().positions.applied, tip);
    EXPECT_EQ(registry.flush().sets, 0u);

    /// The query ends: `pinned` moves up to `applied`.
    pin.reset();
    EXPECT_EQ(registry.flush().sets, 1u);
    EXPECT_EQ(table_a.readerNode().positions.pinned, tip);

    /// Several tables in one `multi`, and chunking.
    TableNode t1(harness, &reference, "node");
    TableNode t2(harness, &reference, "node");
    TableNode t3(harness, &reference, "node");
    VectorWithMemoryTracking<TableNode *> batch{&t1, &t2, &t3};
    for (auto * table : batch)
    {
        /// One node: one session for all its tables.
        {
            std::lock_guard lock(table->session_mutex);
            table->zk = shared_session;
        }
        table->resetState(reference.at.at(2));
        ASSERT_EQ(table->registration->tryRegisterOnce(), ReaderRegisterResult::Registered);
        ASSERT_EQ(table->tailer->pollOnce(), CatalogTailerStatus::Running);
        ASSERT_TRUE(table->registration->checkServingGate());
        registry.add(table->registration);
    }
    stats = registry.flush();
    EXPECT_EQ(stats.sets, 3u);
    EXPECT_EQ(stats.multis, 1u);
    for (auto * table : batch)
        EXPECT_EQ(table->readerNode().positions.applied, tip);

    ReaderRegistrySettings small = settings;
    small.max_ops_per_multi = 2;
    ReaderRegistry chunked([&] { return wrap(table_a.session()); }, small);
    const UInt64 tip2 = reference.add(harness, "g4");
    for (auto * table : batch)
    {
        registry.remove(table->registration);
        chunked.add(table->registration);
        ASSERT_EQ(table->tailer->pollOnce(), CatalogTailerStatus::Running);
    }
    stats = chunked.flush();
    EXPECT_EQ(stats.sets, 3u);
    EXPECT_EQ(stats.multis, 2u);
    for (auto * table : batch)
    {
        EXPECT_EQ(table->readerNode().positions.applied, tip2);
        chunked.remove(table->registration);
    }

    /// Rule 4: the urgent write, outside the tick (an applied `ALTER_METADATA` or a new bucket-map epoch).
    UInt64 epoch = 0;
    table_a.epoch_hook = [&] { return epoch; };
    epoch = 5;
    EXPECT_TRUE(registry.flushUrgent(*table_a.registration));
    EXPECT_EQ(table_a.readerNode().positions.bucket_map_epoch, 5u);
    EXPECT_FALSE(registry.flushUrgent(*table_a.registration));

#ifndef DEBUG_OR_SANITIZER_BUILD
    /// Values never decrease: a lower epoch is refused (a `LOGICAL_ERROR` exception, which aborts debug builds) and
    /// nothing is written.
    epoch = 4;
    EXPECT_EQ(errorCodeOf([&] { table_a.registration->pendingUpdate(); }), ErrorCodes::LOGICAL_ERROR);
    EXPECT_EQ(registry.flush().sets, 0u);
    EXPECT_EQ(table_a.readerNode().positions.bucket_map_epoch, 5u);
    epoch = 5;
#endif

    /// An update whose response is lost is written again on the next tick (values are monotone).
    reference.add(harness, "g5");
    ASSERT_EQ(table_a.tailer->pollOnce(), CatalogTailerStatus::Running);
    {
        FailPointGuard guard("scmt_m_reader_update_after");
        EXPECT_EQ(registry.flush().failed_multis, 1u);
    }
    EXPECT_EQ(registry.flush().sets, 1u);
    EXPECT_EQ(registry.flush().sets, 0u);
    registry.remove(table_a.registration);
}

/// Query pins taken and dropped by many threads while the flusher computes positions, upkeep runs and the tailer applies
/// new commits: rule 3 of protocol 10.4.1 (a computed `pinned` never exceeds a running query's pin), values only grow,
/// and no deadlock when a query drops the last reference to its pin while the flusher looks at it.
/// P2.7: a reader publishes a position above the one whose table metadata it uses only when the metadata is in use, because
/// `ALTER` with `alter_sync = 2` waits for that. The cap never makes the position go back, and `pinned`, which the GC horizon
/// is computed from, does not depend on it.
TEST(ReaderRegistration, AppliedWaitsForTheMetadataInUse)
{
    SharedKeeperHarness harness;
    harness.bootstrapTable();
    ReferenceLog reference;
    const UInt64 in_use = reference.add(harness, "g1");
    const UInt64 with_new_metadata = reference.add(harness, "g2");

    TableNode table(harness, &reference, "node");
    table.applied_limit = in_use;
    ASSERT_EQ(table.tailer->pollOnce(), CatalogTailerStatus::Running);
    ASSERT_EQ(table.registration->tryRegisterOnce(), ReaderRegisterResult::Registered);
    ASSERT_TRUE(table.registration->checkServingGate());
    EXPECT_EQ(table.readerNode().positions.applied, in_use);
    EXPECT_EQ(table.readerNode().positions.pinned, with_new_metadata);

    ReaderRegistry registry([&] { return wrap(table.session()); }, {});
    registry.add(table.registration);
    const UInt64 tip = reference.add(harness, "g3");
    ASSERT_EQ(table.tailer->pollOnce(), CatalogTailerStatus::Running);
    registry.flush();
    EXPECT_EQ(table.readerNode().positions.applied, in_use);
    EXPECT_EQ(table.readerNode().positions.pinned, tip);

    table.applied_limit = TableNode::NO_LIMIT;
    registry.flushUrgent(*table.registration);
    EXPECT_EQ(table.readerNode().positions.applied, tip);

    /// The next `ALTER`: what was published stays.
    table.applied_limit = in_use;
    registry.flush();
    EXPECT_EQ(table.readerNode().positions.applied, tip);
}

TEST(ReaderRegistration, ConcurrentQueryPinsAndFlushes)
{
    SharedKeeperHarness harness;
    harness.bootstrapTable();
    ReferenceLog reference;
    const UInt64 tip = reference.add(harness, "m0");

    TableNode node(harness, &reference, "n1", reference.at.at(tip));
    ASSERT_EQ(node.registration->tryRegisterOnce(), ReaderRegisterResult::Registered);
    ASSERT_TRUE(node.registration->checkServingGate());
    ReaderRegistry registry([&] { return wrap(node.session()); });
    registry.add(node.registration);

    std::atomic<bool> done = false;
    std::atomic<size_t> rule_violations = 0;
    std::atomic<size_t> pins_taken = 0;
    VectorWithMemoryTracking<std::future<void>> workers;
    for (int t = 0; t < 4; ++t)
    {
        workers.push_back(std::async(std::launch::async, [&]
        {
            while (!done)
            {
                auto pin = node.registration->acquireQueryPin();
                ++pins_taken;
                if (auto update = node.registration->pendingUpdate(); update && update->record.positions.pinned > pin->position())
                    ++rule_violations;
            }
        }));
    }
    workers.push_back(std::async(std::launch::async, [&]
    {
        while (!done)
        {
            registry.flush();
            registry.runUpkeep();
        }
    }));

    UInt64 last_pinned = 0;
    for (int i = 0; i < 30; ++i)
    {
        reference.add(harness, "m" + std::to_string(i + 1));
        ASSERT_EQ(node.tailer->pollOnce(), CatalogTailerStatus::Running);
        const UInt64 pinned = node.readerNode().positions.pinned;
        EXPECT_GE(pinned, last_pinned);
        last_pinned = pinned;
    }
    done = true;
    for (auto & worker : workers)
        worker.get();

    EXPECT_EQ(rule_violations, 0u);
    EXPECT_GT(pins_taken, 0u);
    EXPECT_EQ(node.registration->runningPins(), 0u);
    registry.flush();
    EXPECT_EQ(node.readerNode().positions.pinned, *reference.state.position());
    registry.remove(node.registration);
}

/// Session loss: new queries are refused at once, running queries are cancelled after `session_loss_query_grace`, and
/// the node registers again with a new reader ID and the serving gate before serving again (design 5.9).
TEST(ReaderRegistration, SessionLossRefusesQueriesCancelsAfterGraceAndReregisters)
{
    SharedKeeperHarness harness;
    harness.bootstrapTable();
    ReferenceLog reference;
    const UInt64 tip = reference.add(harness, "h1");

    ReaderRegistrationSettings long_grace;
    long_grace.session_loss_query_grace_ms = 3'600'000;
    TableNode node(harness, &reference, "n1", reference.at.at(tip), long_grace);
    ASSERT_EQ(node.registration->tryRegisterOnce(), ReaderRegisterResult::Registered);
    ASSERT_TRUE(node.registration->checkServingGate());

    auto old_pin = node.registration->acquireQueryPin();
    std::atomic<int> cancelled = 0;
    old_pin->setCancelCallback([&] { ++cancelled; });
    const String old_id = node.registration->readerId();

    node.loseSession(old_id);
    node.registration->checkSession();
    EXPECT_EQ(node.registration->phase(), ReaderPhase::Lost);
    EXPECT_EQ(errorCodeOf([&] { node.registration->acquireQueryPin(); }), ErrorCodes::SCMT_TABLE_NOT_SERVED);

    /// GC may advance past the lost reader meanwhile.
    const UInt64 tip2 = reference.add(harness, "h2");
    auto gc_zk = wrap(harness.writer_zk);
    EXPECT_EQ(advanceGcHorizon(*gc_zk, harness.table_paths, [&](UInt64) { return tip2; }).status,
        HorizonAdvanceResult::Status::Advanced);

    /// Upkeep registers again in the new session: a new ID, pinned at `max(applied, H)`, gated until applied.
    node.registration->runUpkeep();
    EXPECT_EQ(node.registration->phase(), ReaderPhase::Gated);
    EXPECT_NE(node.registration->readerId(), old_id);
    EXPECT_EQ(node.registration->registeredPositions()->pinned, tip2);
    EXPECT_EQ(node.registration->registeredPositions()->applied, tip);
    EXPECT_EQ(node.registration->stats().session_losses, 1u);
    EXPECT_EQ(cancelled, 0);
    EXPECT_FALSE(old_pin->isCancelled());

    ASSERT_EQ(node.tailer->pollOnce(), CatalogTailerStatus::Running);
    ASSERT_TRUE(node.registration->checkServingGate());
    auto new_pin = node.registration->acquireQueryPin();
    EXPECT_GE(new_pin->position(), tip2);

    /// The old pin does not hold the new registration's position back (it would be below the new pin).
    ReaderRegistry registry([&] { return wrap(node.session()); });
    registry.add(node.registration);
    new_pin.reset();
    registry.flush();
    EXPECT_EQ(node.readerNode().positions.pinned, tip2);
    registry.remove(node.registration);

    /// With a zero grace the lost registration's running pins are cancelled by the next upkeep.
    ReaderRegistrationSettings no_grace;
    no_grace.session_loss_query_grace_ms = 0;
    TableNode quick(harness, &reference, "n2", reference.at.at(tip2), no_grace);
    ASSERT_EQ(quick.registration->tryRegisterOnce(), ReaderRegisterResult::Registered);
    ASSERT_TRUE(quick.registration->checkServingGate());
    auto doomed = quick.registration->acquireQueryPin();
    std::atomic<int> doomed_cancelled = 0;
    doomed->setCancelCallback([&] { ++doomed_cancelled; });
    quick.loseSession(quick.registration->readerId());
    quick.registration->runUpkeep();
    EXPECT_EQ(doomed_cancelled, 1);
    EXPECT_TRUE(doomed->isCancelled());
    EXPECT_EQ(quick.registration->stats().cancelled_pins, 1u);
    EXPECT_EQ(quick.registration->phase(), ReaderPhase::Serving);
}

/// A running node keeps its applied state when Keeper is restored, even though its client session stays alive and no
/// watch fires (`TestKeeper::restoreBackup`). The next tailer pass rejects that state before it can serve a query or
/// supply operation sources; registration loads the published snapshot and only then serves the restored history.
TEST(ReaderRegistration, KeeperRestoreFailsClosedAndReloadsReadersAndOperationOwners)
{
    for (const bool replace_entry : {false, true})
    {
        SCOPED_TRACE(replace_entry);
        SharedKeeperHarness harness;
        harness.bootstrapTable();
        ReferenceLog reference;
        const String suffix = replace_entry ? "replaced" : "shorter";
        const String kept_seed = "restore-kept-" + suffix;
        const String lost_seed = "restore-lost-" + suffix;
        const String replacement_seed = "restore-replacement-" + suffix;
        const UInt64 snapshot_position = reference.add(harness, kept_seed);

        CatalogSnapshotPointer pointer;
        pointer.position = snapshot_position;
        pointer.root = fmt::format("snapshots/t/{}/root", snapshot_position);
        harness.writer_zk->set(harness.table_paths.snapshot(), pointer.serialize());

        TableNode node(harness, &reference, "running");
        ASSERT_EQ(node.tailer->pollOnce(), CatalogTailerStatus::Running);
        ASSERT_EQ(node.registration->tryRegisterOnce(), ReaderRegisterResult::Registered);
        ASSERT_TRUE(node.registration->checkServingGate());
        const auto backup = harness.backend->makeBackup();

        const UInt64 lost_position = reference.add(harness, lost_seed);
        ASSERT_EQ(node.tailer->pollOnce(), CatalogTailerStatus::Running);
        ASSERT_EQ(node.tailer->appliedPosition(), lost_position);
        ASSERT_NE(node.tailer->stateSnapshot().findActivePart(makeUUID(lost_seed)), nullptr);

        harness.backend->restoreBackup(backup);
        reference.restore(snapshot_position);
        if (replace_entry)
        {
            /// Keeper restores its zxid clock too. Make `ctime` different when the replacement gets the same `czxid`.
            const auto now_ms = [] { return std::chrono::system_clock::now().time_since_epoch() / std::chrono::milliseconds(1); };
            const auto restored_at = now_ms();
            while (now_ms() == restored_at)
                std::this_thread::yield();
            ASSERT_EQ(reference.add(harness, replacement_seed), lost_position);
        }

        EXPECT_EQ(node.tailer->pollOnce(), CatalogTailerStatus::LogLost);
        EXPECT_EQ(node.registration->phase(), ReaderPhase::Lost);
        EXPECT_FALSE(node.registration->checkServingGate());
        EXPECT_EQ(errorCodeOf([&] { node.registration->acquireQueryPin(); }), ErrorCodes::SCMT_TABLE_NOT_SERVED);
        EXPECT_EQ(node.tailer->waitForPosition(lost_position, 0), CatalogWaitResult::LogLost);

        ASSERT_EQ(node.registration->tryRegisterOnce(), ReaderRegisterResult::Registered);
        ASSERT_TRUE(node.registration->checkServingGate());
        EXPECT_EQ(node.registration->registeredPositions()->applied, snapshot_position);
        EXPECT_EQ(node.tailer->appliedPosition(), snapshot_position);
        EXPECT_EQ(node.registration->stats().snapshot_reloads, 1u);
        if (replace_entry)
            EXPECT_EQ(node.tailer->pollOnce(), CatalogTailerStatus::Running);

        const auto state = node.tailer->stateSnapshot();
        EXPECT_NE(state.findActivePart(makeUUID(kept_seed)), nullptr);
        EXPECT_EQ(state.findActivePart(makeUUID(lost_seed)), nullptr);
        EXPECT_EQ(state.findActivePart(makeUUID(replacement_seed)) != nullptr, replace_entry);
        EXPECT_EQ(countReaders(harness), 1u);

        /// Detection is in the tailer's existing reads; starting a query adds no Keeper request.
        const size_t requests_before = node.control->requestCount();
        auto query_pin = node.registration->acquireQueryPin();
        EXPECT_EQ(node.control->requestCount(), requests_before);
    }
}

/// Registration itself validates a reused state on its own session. No tailer pass occurs between the restore and this
/// call, so the old implementation registered and served the lost position while its status was still `Running`.
TEST(ReaderRegistration, RegistrationChecksLogIdentityBeforeAnyTailerPass)
{
    for (const bool replace_entry : {false, true})
    {
        SCOPED_TRACE(replace_entry);
        SharedKeeperHarness harness;
        harness.bootstrapTable();
        ReferenceLog reference;
        const String suffix = replace_entry ? "replaced" : "shorter";
        const String kept_seed = "registration-kept-" + suffix;
        const String lost_seed = "registration-lost-" + suffix;
        const String replacement_seed = "registration-replacement-" + suffix;
        const UInt64 snapshot_position = reference.add(harness, kept_seed);

        CatalogSnapshotPointer pointer;
        pointer.position = snapshot_position;
        pointer.root = fmt::format("snapshots/t/{}/root", snapshot_position);
        harness.writer_zk->set(harness.table_paths.snapshot(), pointer.serialize());

        TableNode node(harness, &reference, "registration-first");
        ASSERT_EQ(node.tailer->pollOnce(), CatalogTailerStatus::Running);
        ASSERT_EQ(node.registration->tryRegisterOnce(), ReaderRegisterResult::Registered);
        ASSERT_TRUE(node.registration->checkServingGate());
        const auto backup = harness.backend->makeBackup();

        const UInt64 lost_position = reference.add(harness, lost_seed);
        ASSERT_EQ(node.tailer->pollOnce(), CatalogTailerStatus::Running);
        ASSERT_EQ(node.tailer->appliedPosition(), lost_position);

        harness.backend->restoreBackup(backup);
        reference.restore(snapshot_position);
        if (replace_entry)
        {
            const auto now_ms = [] { return std::chrono::system_clock::now().time_since_epoch() / std::chrono::milliseconds(1); };
            const auto restored_at = now_ms();
            while (now_ms() == restored_at)
                std::this_thread::yield();
            ASSERT_EQ(reference.add(harness, replacement_seed), lost_position);
        }
        const String old_id = node.registration->readerId();
        node.loseSession(old_id);
        node.registration->checkSession();
        ASSERT_EQ(node.registration->phase(), ReaderPhase::Lost);
        ASSERT_EQ(node.tailer->status(), CatalogTailerStatus::Running);

        /// This is the first action after the restore that touches Keeper; in particular, no `pollOnce` happened.
        ASSERT_EQ(node.registration->tryRegisterOnce(), ReaderRegisterResult::Registered);
        EXPECT_EQ(node.tailer->appliedPosition(), snapshot_position);
        EXPECT_EQ(node.registration->stats().snapshot_reloads, 1u);
        ASSERT_TRUE(node.registration->checkServingGate());
        if (replace_entry)
            EXPECT_EQ(node.tailer->pollOnce(), CatalogTailerStatus::Running);

        const auto state = node.tailer->stateSnapshot();
        EXPECT_NE(state.findActivePart(makeUUID(kept_seed)), nullptr);
        EXPECT_EQ(state.findActivePart(makeUUID(lost_seed)), nullptr);
        EXPECT_EQ(state.findActivePart(makeUUID(replacement_seed)) != nullptr, replace_entry);
        EXPECT_EQ(countReaders(harness), 1u);
    }

    /// A missing entry can also be legal truncation. Registration reloads the published snapshot instead of throwing
    /// or trusting an unverifiable state.
    {
        SharedKeeperHarness harness;
        harness.bootstrapTable();
        ReferenceLog reference;
        const UInt64 snapshot_position = reference.add(harness, "registration-truncated");
        TableNode node(harness, &reference, "truncated");
        ASSERT_EQ(node.tailer->pollOnce(), CatalogTailerStatus::Running);
        ASSERT_EQ(node.registration->tryRegisterOnce(), ReaderRegisterResult::Registered);
        publishAndTruncate(harness, snapshot_position, snapshot_position + 1);
        node.loseSession(node.registration->readerId());
        node.registration->checkSession();
        ASSERT_EQ(node.registration->tryRegisterOnce(), ReaderRegisterResult::Registered);
        EXPECT_EQ(node.tailer->appliedPosition(), snapshot_position);
        EXPECT_EQ(node.registration->stats().snapshot_reloads, 1u);
        EXPECT_TRUE(node.registration->checkServingGate());
    }
}

/// `LogLost` arrives after the registration reads and before its `multi`: the callback observes the already-`Lost`
/// phase, then `installRegistration` would leave `Gated` forever unless the gate forwards the current tailer status.
TEST(ReaderRegistration, TailerFailureDuringRegistrationDoesNotLeaveGated)
{
    SharedKeeperHarness harness;
    harness.bootstrapTable();
    ReferenceLog reference;
    const UInt64 snapshot_position = reference.add(harness, "gated-kept");
    CatalogSnapshotPointer pointer;
    pointer.position = snapshot_position;
    pointer.root = fmt::format("snapshots/t/{}/root", snapshot_position);
    harness.writer_zk->set(harness.table_paths.snapshot(), pointer.serialize());

    TableNode node(harness, &reference, "gated-race");
    ASSERT_EQ(node.tailer->pollOnce(), CatalogTailerStatus::Running);
    ASSERT_EQ(node.registration->tryRegisterOnce(), ReaderRegisterResult::Registered);
    const String old_id = node.registration->readerId();
    const auto backup = harness.backend->makeBackup();
    reference.add(harness, "gated-lost");
    ASSERT_EQ(node.tailer->pollOnce(), CatalogTailerStatus::Running);
    node.loseSession(old_id);
    node.registration->checkSession();
    ASSERT_EQ(node.registration->phase(), ReaderPhase::Lost);

    bool injected = false;
    node.epoch_hook = [&]() -> UInt64
    {
        if (!injected)
        {
            injected = true;
            harness.backend->restoreBackup(backup);
            harness.writer_zk->tryRemove(harness.table_paths.reader(old_id));
            EXPECT_EQ(node.tailer->pollOnce(), CatalogTailerStatus::LogLost);
            EXPECT_EQ(node.registration->phase(), ReaderPhase::Lost);
        }
        return 0;
    };

    ASSERT_EQ(node.registration->tryRegisterOnce(), ReaderRegisterResult::Registered);
    ASSERT_TRUE(injected);
    EXPECT_EQ(node.registration->phase(), ReaderPhase::Lost);

    /// The next upkeep can register again immediately; the old code stayed `Gated` and made no attempt.
    node.registration->runUpkeep();
    EXPECT_EQ(node.registration->phase(), ReaderPhase::Serving);
    EXPECT_EQ(node.registration->stats().snapshot_reloads, 1u);
    EXPECT_EQ(node.tailer->stateSnapshot().findActivePart(makeUUID("gated-lost")), nullptr);
}

/// Keeper stays unreachable after the session is lost, so that asking for a new session does not return: queries are refused
/// and cancelled all the same (design section 5.9). GC does not wait for this node any more.
TEST(ReaderRegistry, SessionLossWhileKeeperIsUnreachable)
{
    SharedKeeperHarness harness;
    harness.bootstrapTable();
    ReferenceLog reference;
    const UInt64 tip = reference.add(harness, "u1");

    /// `get_zookeeper` waits for `reachable`, as the server does for a connection.
    std::promise<void> reachable;
    std::atomic<bool> unreachable = false;
    TableNode node(harness, &reference, "n1", reference.at.at(tip));
    ReaderRegistrationSettings registration_settings;
    registration_settings.session_loss_query_grace_ms = 10;
    auto get_zookeeper = [&, future = reachable.get_future().share()]
    {
        if (unreachable)
            future.wait();
        return wrap(node.session());
    };
    auto registration = std::make_shared<ReaderRegistration>(
        harness.table_paths, "n2", 1, get_zookeeper, *node.tailer, ReaderRegistration::SnapshotLoader{}, registration_settings);

    ReaderRegistrySettings settings;
    settings.upkeep_interval_ms = 10;
    ReaderRegistry registry(get_zookeeper, settings);
    registry.add(registration);
    registry.start();
    ASSERT_TRUE(registration->waitUntilServing(10'000));

    auto pin = registration->acquireQueryPin();
    std::promise<void> cancelled;
    pin->setCancelCallback([&] { cancelled.set_value(); });
    unreachable = true;
    node.control->expireSession();
    EXPECT_EQ(errorCodeOf([&] { registration->acquireQueryPin(); }), ErrorCodes::SCMT_TABLE_NOT_SERVED);
    EXPECT_EQ(cancelled.get_future().wait_for(std::chrono::seconds(10)), std::future_status::ready);
    EXPECT_EQ(registration->phase(), ReaderPhase::Lost);

    unreachable = false;
    reachable.set_value();
    registry.remove(registration);
    registry.stop();
}

/// A vanished reader node while the session is alive (`scmt_reader_node_vanished`), a truncation past the applied
/// position, and a purge (protocol 10.6, fault-injection test plan 3.5).
/// `CHECK TABLE` reports a missing blob only while the pin protected it (work item `P5.8`).
TEST(ReaderRegistration, PinIsProtectedWhileItsReaderNodeExists)
{
    SharedKeeperHarness harness;
    harness.bootstrapTable();
    ReferenceLog reference;
    const UInt64 tip = reference.add(harness, "i1");

    TableNode node(harness, &reference, "n1", reference.at.at(tip));
    ReaderRegistry registry([&] { return wrap(node.session()); });
    registry.add(node.registration);
    {
        /// The node does not learn from the watch that its reader node was removed.
        std::lock_guard lock(node.control->mutex);
        node.control->drop_watches = true;
    }
    registry.runUpkeep();
    auto pin = node.registration->acquireQueryPin();
    EXPECT_TRUE(node.registration->isPinProtected(*pin));

    /// The reader node is gone, and the node has not noticed it: the watch is lost, and it wrote nothing since.
    harness.writer_zk->remove(harness.table_paths.reader(node.registration->readerId()));
    EXPECT_EQ(node.registration->phase(), ReaderPhase::Serving);
    EXPECT_FALSE(node.registration->isPinProtected(*pin));

    /// A new registration does not protect the pins of the lost one.
    node.registration->onReaderNodeVanished(node.registration->readerId());
    EXPECT_FALSE(node.registration->isPinProtected(*pin));
    registry.runUpkeep();
    ASSERT_EQ(node.registration->phase(), ReaderPhase::Serving);
    EXPECT_FALSE(node.registration->isPinProtected(*pin));
    auto new_pin = node.registration->acquireQueryPin();
    EXPECT_TRUE(node.registration->isPinProtected(*new_pin));
}

TEST(ReaderRegistration, VanishedNodeTruncationAndPurge)
{
    SharedKeeperHarness harness;
    harness.bootstrapTable();
    ReferenceLog reference;
    const UInt64 tip = reference.add(harness, "i1");

    TableNode node(harness, &reference, "n1", reference.at.at(tip));
    ReaderRegistry registry([&] { return wrap(node.session()); });
    registry.add(node.registration);
    registry.runUpkeep();
    ASSERT_EQ(node.registration->phase(), ReaderPhase::Serving);
    const String first_id = node.registration->readerId();

    /// The flusher's `set` finds no node.
    reference.add(harness, "i2");
    ASSERT_EQ(node.tailer->pollOnce(), CatalogTailerStatus::Running);
    {
        FailPointGuard guard("scmt_reader_node_vanished");
        EXPECT_EQ(registry.flush().vanished, 1u);
    }
    EXPECT_EQ(node.registration->phase(), ReaderPhase::Lost);
    registry.runUpkeep();
    EXPECT_EQ(node.registration->phase(), ReaderPhase::Serving);
    EXPECT_NE(node.registration->readerId(), first_id);
    EXPECT_FALSE(harness.writer_zk->exists(harness.table_paths.reader(first_id)));
    EXPECT_EQ(countReaders(harness), 1u);

    /// The node's watch sees a removal (an operator or the server removed it) without any write of ours.
    const String second_id = node.registration->readerId();
    registry.runUpkeep();   /// arms the watch
    harness.writer_zk->remove(harness.table_paths.reader(second_id));
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
    while (node.registration->phase() != ReaderPhase::Lost && std::chrono::steady_clock::now() < deadline)
        std::this_thread::yield();
    EXPECT_EQ(node.registration->phase(), ReaderPhase::Lost);
    registry.runUpkeep();
    EXPECT_EQ(node.registration->phase(), ReaderPhase::Serving);
    EXPECT_EQ(countReaders(harness), 1u);

    /// Truncation past the applied position: the tailer reports `Truncated`, the node stops serving, removes its old
    /// node, reloads the snapshot and registers again.
    const String third_id = node.registration->readerId();
    reference.add(harness, "i3");
    const UInt64 snap = reference.add(harness, "i4");
    publishAndTruncate(harness, snap, snap - 1);
    node.tailer->pollOnce();
    ASSERT_EQ(node.tailer->status(), CatalogTailerStatus::Truncated);
    EXPECT_EQ(node.registration->phase(), ReaderPhase::Lost);
    registry.runUpkeep();
    EXPECT_FALSE(harness.writer_zk->exists(harness.table_paths.reader(third_id)));
    EXPECT_EQ(node.registration->stats().snapshot_reloads, 1u);
    EXPECT_EQ(node.registration->registeredPositions()->applied, snap);
    EXPECT_EQ(node.registration->phase(), ReaderPhase::Serving);
    EXPECT_EQ(countReaders(harness), 1u);

    /// Purge: `T/dropped` in state `purging` stops the table for good, and its pins are cancelled at once.
    auto pin = node.registration->acquireQueryPin();
    CatalogDroppedRecord dropped;
    dropped.state = CatalogTableDropState::Purging;
    dropped.entry = "query-0000000001";
    harness.writer_zk->create(harness.table_paths.dropped(), dropped.serialize(), zkutil::CreateMode::Persistent);
    node.tailer->pollOnce();
    ASSERT_EQ(node.tailer->status(), CatalogTailerStatus::Purging);
    EXPECT_EQ(node.registration->phase(), ReaderPhase::Stopped);
    registry.runUpkeep();
    EXPECT_TRUE(pin->isCancelled());
    EXPECT_EQ(node.registration->tryRegisterOnce(), ReaderRegisterResult::Stopped);
    registry.remove(node.registration);
}

/// The registry's own thread: registration, jittered ticks, upkeep after a session loss.
TEST(ReaderRegistry, BackgroundThreadRegistersFlushesAndRecovers)
{
    SharedKeeperHarness harness;
    harness.bootstrapTable();
    ReferenceLog reference;
    const UInt64 tip = reference.add(harness, "j1");

    ReaderRegistrySettings settings;
    settings.position_update_interval_ms = 20;
    settings.upkeep_interval_ms = 10;
    TableNode node(harness, &reference, "n1", reference.at.at(tip));
    node.tailer->start();

    ReaderRegistry registry([&] { return wrap(node.session()); }, settings);

    /// The ticks are jittered by ±20% (protocol 10.4.1, rule 2).
    SetWithMemoryTracking<Int64> delays;
    for (int i = 0; i < 100; ++i)
    {
        const auto delay = registry.nextTickDelay().count();
        EXPECT_GE(delay, 16);
        EXPECT_LE(delay, 24);
        delays.insert(delay);
    }
    EXPECT_GT(delays.size(), 1u);

    registry.add(node.registration);
    registry.start();
    ASSERT_TRUE(node.registration->waitUntilServing(10'000));

    auto pin = node.registration->acquireQueryPin();
    const UInt64 tip2 = reference.add(harness, "j2");
    ASSERT_EQ(node.tailer->waitForPosition(tip2, 10'000), CatalogWaitResult::Reached);

    auto wait_for = [&](auto && predicate)
    {
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
        while (std::chrono::steady_clock::now() < deadline)
        {
            if (predicate())
                return true;
            registry.wake();
            std::this_thread::yield();
        }
        return false;
    };
    EXPECT_TRUE(wait_for([&]
    {
        auto written = node.registration->lastWrittenPositions();
        return written && written->applied == tip2;
    }));
    EXPECT_EQ(node.readerNode().positions.pinned, pin->position());

    const String old_id = node.registration->readerId();
    node.loseSession(old_id);
    EXPECT_TRUE(wait_for([&]
    {
        return node.registration->phase() == ReaderPhase::Serving && node.registration->readerId() != old_id;
    }));

    registry.stop();
    node.registration->unregister();
    EXPECT_EQ(countReaders(harness), 0u);
}

/// `M-HORIZON-ADVANCE` (protocol 10.5): the minimum of reader pins, operation pins and GC's applied position; operations
/// fail closed without a parser; the fence; unknown outcomes.
TEST(GcHorizon, AdvanceComputesMinimumFailsClosedAndResolvesUnknownOutcomes)
{
    SharedKeeperHarness harness;
    harness.bootstrapTable();
    ReferenceLog reference;
    reference.add(harness, "k1");
    reference.add(harness, "k2");
    const UInt64 tip = reference.add(harness, "k3");
    auto gc_zk = wrap(harness.writer_zk);
    auto apply_to_tip = [&](UInt64) { return tip; };

    /// No reader: `M` is GC's applied position.
    auto result = advanceGcHorizon(*gc_zk, harness.table_paths, [&](UInt64) { return UInt64{2}; });
    EXPECT_EQ(result.status, HorizonAdvanceResult::Status::Advanced);
    EXPECT_EQ(readHorizon(harness).position, 2ULL);

#ifndef DEBUG_OR_SANITIZER_BUILD
    /// A lagging GC (applied below `H`) is a violation: it must apply first.
    EXPECT_EQ(errorCodeOf([&] { advanceGcHorizon(*gc_zk, harness.table_paths, [&](UInt64) { return UInt64{1}; }); }),
        ErrorCodes::LOGICAL_ERROR);
#endif

    /// Readers: `M` is the minimum pin.
    TableNode reader(harness, &reference, "n1", reference.at.at(4));
    ASSERT_EQ(reader.registration->tryRegisterOnce(), ReaderRegisterResult::Registered);
    result = advanceGcHorizon(*gc_zk, harness.table_paths, apply_to_tip);
    EXPECT_EQ(result.status, HorizonAdvanceResult::Status::Advanced);
    EXPECT_EQ(result.new_horizon, 4ULL);
    EXPECT_EQ(advanceGcHorizon(*gc_zk, harness.table_paths, apply_to_tip).status, HorizonAdvanceResult::Status::Unchanged);

    /// Operations: without a parser GC does not advance (fail closed); with one, abandoned operations do not pin.
    harness.writer_zk->create(harness.table_paths.op("op-1"), "pinned=4", zkutil::CreateMode::Persistent);
    harness.writer_zk->create(harness.table_paths.op("op-2"), "abandoned", zkutil::CreateMode::Persistent);
    EXPECT_EQ(errorCodeOf([&] { advanceGcHorizon(*gc_zk, harness.table_paths, apply_to_tip); }), ErrorCodes::NOT_IMPLEMENTED);
    auto parser = [](const String &, const String & data) -> std::optional<UInt64>
    {
        if (data == "abandoned")
            return std::nullopt;
        return std::stoull(data.substr(data.find('=') + 1));
    };
    reader.registration->unregister();
    result = advanceGcHorizon(*gc_zk, harness.table_paths, apply_to_tip, {}, parser);
    EXPECT_EQ(result.status, HorizonAdvanceResult::Status::Unchanged);
    harness.writer_zk->remove(harness.table_paths.op("op-1"));
    harness.writer_zk->remove(harness.table_paths.op("op-2"));

    /// The fence: a failed `GC-FENCE` check throws and writes nothing.
    harness.writer_zk->create("/fence", "", zkutil::CreateMode::Persistent);
    Coordination::Requests stale_fence{zkutil::makeCheckRequest("/fence", 7)};
    EXPECT_NE(errorCodeOf([&] { advanceGcHorizon(*gc_zk, harness.table_paths, apply_to_tip, stale_fence); }), 0);
    EXPECT_EQ(readHorizon(harness).position, 4ULL);

    /// Not applied, session alive: re-read shows `H`, so it is a conflict, never an advance.
    {
        FailPointGuard guard("scmt_gc_before_horizon_advance");
        result = advanceGcHorizon(*gc_zk, harness.table_paths, apply_to_tip);
        EXPECT_EQ(result.status, HorizonAdvanceResult::Status::Conflict);
        EXPECT_EQ(readHorizon(harness).position, 4ULL);
    }

    /// Applied, response lost, session alive: re-read shows `M`, an advance.
    {
        FailPointGuard guard("scmt_m_horizon_advance_after");
        Coordination::Requests fence{zkutil::makeCheckRequest("/fence", 0)};
        result = advanceGcHorizon(*gc_zk, harness.table_paths, apply_to_tip, fence);
        EXPECT_EQ(result.status, HorizonAdvanceResult::Status::Advanced);
        EXPECT_EQ(readHorizon(harness).position, tip);
    }

    /// The session is lost with the `multi`: the outcome is unknown, and GC must not collect below `M` until a later
    /// round confirms it.
    const UInt64 tip2 = reference.add(harness, "k4");
    {
        auto [gc_raw, gc_control] = harness.newSession();
        /// Not with `M-GC-PASS`, which comes first and has the same fence.
        gc_control->on_multi = [control = gc_control, horizon_path = harness.table_paths.gcHorizon()](
            std::span<const Coordination::RequestPtr> requests) -> std::optional<Coordination::Error>
        {
            if (std::ranges::any_of(requests, [&](const auto & request)
                { return dynamic_cast<const Coordination::SetRequest *>(request.get()) && request->getPath() == horizon_path; }))
            {
                std::lock_guard lock(control->mutex);
                control->expire_next_get_or_multi = true;
            }
            return std::nullopt;
        };
        auto gc_session = wrap(gc_raw);
        Coordination::Requests fence{zkutil::makeCheckRequest("/fence", 0)};
        result = advanceGcHorizon(*gc_session, harness.table_paths, [&](UInt64) { return tip2; }, fence);
        EXPECT_EQ(result.status, HorizonAdvanceResult::Status::Unknown);
        EXPECT_EQ(result.new_horizon, tip2);
    }
    EXPECT_EQ(readHorizon(harness).position, tip);
    result = advanceGcHorizon(*gc_zk, harness.table_paths, [&](UInt64) { return tip2; });
    EXPECT_EQ(result.status, HorizonAdvanceResult::Status::Advanced);
    EXPECT_EQ(readHorizon(harness).position, tip2);
}

/// Random Keeper faults (`ZooKeeperWithFaultInjection`, probability 0.15 per request) on every registration, update and
/// GC request, with commits, query pins, and reader nodes removed by the "server" (session losses) in between: after
/// every horizon advance no reader node is pinned below the new horizon, and every node ends up registered with exactly
/// one reader node.
TEST(ReaderRegistration, RandomKeeperFaultsKeepTheHorizonRule)
{
    SharedKeeperHarness harness;
    harness.bootstrapTable();
    ReferenceLog reference;
    std::atomic<UInt64> tip = 0;
    for (int i = 0; i < 3; ++i)
        tip = reference.add(harness, "l" + std::to_string(i));

    ReaderRegistrationSettings settings;
    settings.register_backoff_initial_ms = 0;
    settings.register_backoff_max_ms = 0;
    settings.session_loss_query_grace_ms = 0;

    constexpr size_t node_count = 4;
    VectorWithMemoryTracking<std::unique_ptr<TableNode>> nodes;
    VectorWithMemoryTracking<ReaderRegistrationPtr> faulty;
    VectorWithMemoryTracking<std::unique_ptr<ReaderRegistry>> registries;
    std::atomic<UInt64> seed = 1;
    for (size_t i = 0; i < node_count; ++i)
    {
        nodes.push_back(std::make_unique<TableNode>(harness, &reference, "n" + std::to_string(i), reference.at.at(2), settings));
        auto * node = nodes.back().get();
        auto getter = [node, &seed]
        {
            return ZooKeeperWithFaultInjection::createInstance(0.15, seed++, node->session(), "reader", getLogger("gtest"));
        };
        faulty.push_back(std::make_shared<ReaderRegistration>(
            harness.table_paths, "n" + std::to_string(i), 1, getter,
            *node->tailer, [&](const CatalogSnapshotPointer & p) { return reference.load(p); }, settings));
        *node->registration_slot = faulty.back();
        registries.push_back(std::make_unique<ReaderRegistry>(getter));
        registries.back()->add(faulty.back());
    }

    std::atomic<bool> done = false;
    std::atomic<size_t> violations = 0;
    std::atomic<size_t> advances = 0;
    std::atomic<size_t> gc_faults = 0;
    auto gc = std::async(std::launch::async, [&]
    {
        UInt64 gc_seed = 1000;
        while (!done)
        {
            auto zk = ZooKeeperWithFaultInjection::createInstance(0.15, gc_seed++, harness.writer_zk, "gc", getLogger("gtest"));
            try
            {
                auto result = advanceGcHorizon(*zk, harness.table_paths, [&](UInt64) { return tip.load(); });
                if (result.status != HorizonAdvanceResult::Status::Advanced)
                    continue;
                ++advances;
                for (const auto & [id, record] : listReaders(*wrap(harness.writer_zk), harness.table_paths))
                    if (record.positions.pinned < result.new_horizon)
                        ++violations;
            }
            catch (const zkutil::KeeperException & e)
            {
                if (!Coordination::isHardwareError(e.code))
                    throw;
                ++gc_faults;
            }
        }
    });

    VectorWithMemoryTracking<ReaderQueryPinPtr> pins(node_count);
    /// On a busy machine all rounds can be over before the thread of GC runs: go on until it advanced the horizon.
    for (size_t round = 0; round < 200 || (advances == 0 && round < 20000); ++round)
    {
        if (round % 10 == 0)
            tip = reference.add(harness, "lr" + std::to_string(round));
        for (size_t i = 0; i < node_count; ++i)
        {
            nodes[i]->tailer->pollOnce();
            faulty[i]->runUpkeep();
            try
            {
                registries[i]->flush();
            }
            catch (const zkutil::KeeperException & e)
            {
                if (!Coordination::isHardwareError(e.code))
                    throw;
            }
            if (round % 3 == i % 3)
            {
                pins[i].reset();
                if (faulty[i]->checkServingGate())
                    pins[i] = faulty[i]->acquireQueryPin();
            }
            /// The server closes the session of node `i`: its reader node disappears.
            if (round % 23 == i)
            {
                const String id = faulty[i]->readerId();
                if (!id.empty())
                    harness.writer_zk->tryRemove(harness.table_paths.reader(id));
            }
        }
    }
    pins.clear();
    done = true;
    gc.get();

    EXPECT_EQ(violations, 0u);
    EXPECT_GT(advances, 0u);
    UInt64 registrations = 0;
    UInt64 losses = 0;
    for (size_t i = 0; i < node_count; ++i)
    {
        auto & registration = faulty[i];
        /// A fault may have dropped the node (a simulated session loss) after the last upkeep: register again.
        for (int attempt = 0; attempt < 100 && !(isLiveForTest(registration->phase())
                && harness.writer_zk->exists(harness.table_paths.reader(registration->readerId()))); ++attempt)
        {
            registration->onReaderNodeVanished(registration->readerId());
            registration->runUpkeep();
        }
        const String path = harness.table_paths.reader(registration->readerId());
        ASSERT_TRUE(harness.writer_zk->exists(path));
        EXPECT_GE(CatalogReaderRecord::parse(harness.writer_zk->get(path)).positions.pinned, readHorizon(harness).position);
        registrations += registration->stats().registrations;
        losses += registration->stats().session_losses;
        registries[i]->remove(registration);
    }
    EXPECT_EQ(countReaders(harness), node_count);
    /// The run exercised what it claims to: many re-registrations after losses.
    EXPECT_GE(registrations, 20u);
    EXPECT_GE(losses, 10u);
    LOG_INFO(getLogger("gtest"), "Random faults: {} registrations, {} losses, {} horizon advances, {} GC faults",
        registrations, losses, advances.load(), gc_faults.load());
}
