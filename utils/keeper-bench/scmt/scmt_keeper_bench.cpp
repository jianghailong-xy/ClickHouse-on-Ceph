/// The load generator of the Keeper sizing measurement of the shared catalog (work item `P1.25`, design section 6).
///
/// It writes to a real Keeper what the nodes of a `SharedCatalogMergeTree` deployment write. Inserts and merges are the
/// engine's own code (`Blobset::create`, `InsertCommit`, `assignMerges`, `claimMergeAssignment`, `MergeCommit`,
/// `CatalogLogTailer`). The writes of the GC leader, of the reader registry and of `M-TABLE-CREATE` are private to classes
/// that need a server, so they are repeated here: the same requests in the same order, with the engine's own records, paths,
/// expected versions and `GC-FENCE`. No object storage takes part: the time is the time of Keeper and of the client.
///
/// Commands come from the standard input, one per line, `name key=value ...`; each answers with one line of JSON. The state
/// (tables, parts, sessions) lives as long as the process, so `sizing.py` can restart Keeper between commands
/// (`disconnect`, `connect`).

#include <Storages/MergeTree/SharedCatalog/Blobset.h>
#include <Storages/MergeTree/SharedCatalog/BucketMap.h>
#include <Storages/MergeTree/SharedCatalog/CatalogAttachments.h>
#include <Storages/MergeTree/SharedCatalog/CatalogKeeper.h>
#include <Storages/MergeTree/SharedCatalog/CatalogLogEntry.h>
#include <Storages/MergeTree/SharedCatalog/CatalogLogTailer.h>
#include <Storages/MergeTree/SharedCatalog/CatalogPaths.h>
#include <Storages/MergeTree/SharedCatalog/CatalogState.h>
#include <Storages/MergeTree/SharedCatalog/InsertCommit.h>
#include <Storages/MergeTree/SharedCatalog/LeaderElection.h>
#include <Storages/MergeTree/SharedCatalog/MergeAssignment.h>
#include <Storages/MergeTree/SharedCatalog/MergeCommit.h>
#include <Storages/MergeTree/SharedCatalog/NodeRegistry.h>
#include <Storages/MergeTree/SharedCatalog/ReaderRegistration.h>
#include <Storages/MergeTree/SharedCatalog/TableDefinition.h>

#include <Common/EventNotifier.h>
#include <Common/CurrentThread.h>
#include <Common/Exception.h>
#include <Common/SipHash.h>
#include <Common/ThreadStatus.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/logger_useful.h>
#include <Common/randomSeed.h>
#include <Common/thread_local_rng.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>

#include <Poco/ConsoleChannel.h>
#include <Poco/Logger.h>

#include <algorithm>
#include <atomic>
#include <condition_variable>
#include <deque>
#include <iostream>
#include <map>
#include <mutex>
#include <sstream>
#include <thread>
#include <vector>

using namespace DB;
using namespace DB::SharedCatalog;

namespace DB::ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int LOGICAL_ERROR;
}

namespace
{

using Clock = std::chrono::steady_clock;

double secondsSince(Clock::time_point start)
{
    return std::chrono::duration<double>(Clock::now() - start).count();
}

/// `name key=value ...`
struct Command
{
    std::string name;
    std::map<std::string, std::string> values;

    explicit Command(const std::string & line)
    {
        std::istringstream in(line); // STYLE_CHECK_ALLOW_STD_STRING_STREAM
        in >> name;
        std::string word;
        while (in >> word)
        {
            const auto pos = word.find('=');
            if (pos == std::string::npos)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "`{}` is not `key=value`", word);
            values[word.substr(0, pos)] = word.substr(pos + 1);
        }
    }

    std::string str(const std::string & key, const std::string & def) const
    {
        const auto it = values.find(key);
        return it == values.end() ? def : it->second;
    }
    size_t num(const std::string & key, size_t def) const
    {
        const auto it = values.find(key);
        return it == values.end() ? def : parse<size_t>(it->second);
    }
    double real(const std::string & key, double def) const
    {
        const auto it = values.find(key);
        return it == values.end() ? def : parse<double>(it->second);
    }
};

/// The latencies of one kind of write, and the number of its requests and operations.
class Metric
{
public:
    void add(double ms, size_t operations)
    {
        std::lock_guard lock(mutex);
        latencies.push_back(static_cast<float>(ms));
        total_operations += operations;
    }

    size_t count() const
    {
        std::lock_guard lock(mutex);
        return latencies.size();
    }

    size_t operations() const
    {
        std::lock_guard lock(mutex);
        return total_operations;
    }

    void write(const std::string & name, double seconds, std::ostream & out) const
    {
        std::vector<float> sorted;
        size_t ops = 0;
        {
            std::lock_guard lock(mutex);
            sorted = latencies;
            ops = total_operations;
        }
        std::sort(sorted.begin(), sorted.end());
        const auto at = [&](double q) { return sorted[std::min(sorted.size() - 1, static_cast<size_t>(q * static_cast<double>(sorted.size())))]; };
        out << "\"" << name << "\": {\"count\": " << sorted.size() << ", \"per_second\": " << static_cast<double>(sorted.size()) / seconds
            << ", \"operations\": " << ops;
        if (!sorted.empty())
            out << ", \"p50_ms\": " << at(0.5) << ", \"p90_ms\": " << at(0.9) << ", \"p99_ms\": " << at(0.99)
                << ", \"p999_ms\": " << at(0.999) << ", \"max_ms\": " << sorted.back();
        out << "}";
    }

private:
    mutable std::mutex mutex;
    std::vector<float> latencies;
    size_t total_operations = 0;
};

class Metrics
{
public:
    Metric & operator[](const std::string & name)
    {
        std::lock_guard lock(mutex);
        return metrics[name];
    }

    void write(double seconds, std::ostream & out)
    {
        std::lock_guard lock(mutex);
        bool first = true;
        for (const auto & [name, metric] : metrics)
        {
            if (!metric.count())
                continue;
            if (!first)
                out << ", ";
            first = false;
            metric.write(name, seconds, out);
        }
    }

private:
    std::mutex mutex;
    /// `std::map`: references stay valid while others are added.
    std::map<std::string, Metric> metrics;
};

struct Part
{
    UUID uuid;
    UUID blobset;
    /// Empty once its deduplication node is removed.
    String dedup_hash;
};

struct Partition
{
    String id;
    /// Inserted, not merged yet.
    std::vector<Part> fresh;
    /// The result of the last merge of the partition, a source of the next one.
    std::optional<Part> merged;
};

struct Table
{
    UUID uuid;
    CatalogTablePaths paths;
    /// Resolves unknown outcomes; never started.
    CatalogLogTailer tailer;

    std::mutex mutex;
    std::map<String, Partition> partitions;
    /// Planning and `M-ASSIGN` of the table, as the one scheduler leader of a table does it.
    std::mutex scheduler_mutex;
    String scheduler_candidate;
    size_t scheduler_epoch = 0;
    /// The end of the last group that a commit of this process got.
    std::atomic<UInt64> position{0};

    Table(const UUID & uuid_, const String & table_root, const CatalogLogTailer::RawZooKeeperGetter & get_zookeeper)
        : uuid(uuid_), paths(table_root), tailer(CatalogTablePaths(table_root), get_zookeeper)
    {
    }

    void raisePosition(UInt64 value)
    {
        UInt64 current = position.load();
        while (current < value && !position.compare_exchange_weak(current, value))
        {
        }
    }
};

struct Reader
{
    size_t table;
    String path;
};

/// One simulated query node: its Keeper session and its reader nodes.
struct QueryNode
{
    zkutil::ZooKeeperPtr zk;
    std::vector<Reader> readers;
};

/// Runs `body(thread)` in `count` threads and rethrows the first exception.
void parallel(size_t count, const std::function<void(size_t)> & body)
{
    std::vector<std::thread> threads;
    std::mutex mutex;
    std::exception_ptr error;
    threads.reserve(count);
    for (size_t i = 0; i < count; ++i)
        threads.emplace_back([&, i]
        {
            ThreadStatus thread_status;
            auto component = Coordination::setCurrentComponent("scmt_keeper_bench");
            try
            {
                body(i);
            }
            catch (...)
            {
                std::lock_guard lock(mutex);
                if (!error)
                    error = std::current_exception();
            }
        });
    for (auto & thread : threads)
        thread.join();
    if (error)
        std::rethrow_exception(error);
}

class Bench
{
public:
    std::string run(const Command & command)
    {
        const auto started = Clock::now();
        std::ostringstream out; // STYLE_CHECK_ALLOW_STD_STRING_STREAM
        if (command.name == "connect")
            connect(command);
        else if (command.name == "disconnect")
            disconnect();
        else if (command.name == "tables")
            createTables(command);
        else if (command.name == "populate")
            populate(command, out);
        else if (command.name == "truncate")
            truncateAll(command, out);
        else if (command.name == "dedup_clean")
            cleanDedup(command, out);
        else if (command.name == "readers")
            registerReaders(command, out);
        else if (command.name == "watches")
            armWatches(command, out);
        else if (command.name == "tailers")
            startTailers(command);
        else if (command.name == "stop_tailers")
            tailers.clear();
        else if (command.name == "load")
            load(command, out);
        else if (command.name == "attach")
            attach(command, out);
        else
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unknown command `{}`", command.name);
        return fmt::format("{{\"command\": \"{}\", \"seconds\": {:.3f}{}}}", command.name, secondsSince(started), out.str());
    }

private:
    const String root = "/clickhouse/scmt";
    std::string hosts;
    /// Every writing node of the deployment has one session, which all its inserts and merges share, as in a server.
    std::vector<zkutil::ZooKeeperPtr> sessions;
    std::vector<std::unique_ptr<NodeRegistry>> registries;
    std::vector<std::unique_ptr<Table>> tables;
    std::vector<QueryNode> query_nodes;
    std::vector<std::unique_ptr<CatalogLogTailer>> tailers;
    size_t tailer_nodes = 0;

    zkutil::ZooKeeperPtr gc_zk;
    String gc_candidate;
    int32_t gc_generation_version = 0;
    /// Incremented by `connect`: ephemeral nodes of an earlier epoch are gone.
    size_t epoch = 0;

    zkutil::ZooKeeperPtr newSession() const
    {
        zkutil::ZooKeeperArgs args(hosts);
        args.session_timeout_ms = 100'000;
        args.operation_timeout_ms = 60'000;
        return zkutil::ZooKeeper::createWithoutKillingPreviousSessions(std::move(args));
    }

    static ZooKeeperWithFaultInjectionPtr wrap(const zkutil::ZooKeeperPtr & zk)
    {
        return ZooKeeperWithFaultInjection::createInstance(0, 0, zk, "scmt_keeper_bench", nullptr);
    }

    static void checkOk(Coordination::Error code, const Coordination::Requests & ops, const Coordination::Responses & responses)
    {
        if (code != Coordination::Error::ZOK)
            throw zkutil::KeeperException::fromPath(code, ops[zkutil::getFailedOpIndex(code, responses)]->getPath());
    }

    static void multi(zkutil::ZooKeeper & zk, const Coordination::Requests & ops)
    {
        Coordination::Responses responses;
        checkOk(zk.tryMulti(ops, responses), ops, responses);
    }

    void connect(const Command & command)
    {
        hosts = command.str("hosts", "127.0.0.1:19181");
        const size_t nodes = command.num("nodes", 8);
        ++epoch;
        for (size_t i = 0; i < nodes; ++i)
            sessions.push_back(newSession());
        gc_zk = newSession();

        /// `M-BOOTSTRAP` (protocol section 11.3), with the nodes of `CatalogNode`.
        const auto version_and = [](auto && write)
        {
            WriteBufferFromOwnString out;
            writeChar(static_cast<char>(CATALOG_FORMAT_VERSION), out);
            write(out);
            return out.str();
        };
        if (!gc_zk->exists(CatalogPaths::clusterIdPath(root)))
        {
            gc_zk->createAncestors(root);
            gc_zk->createIfNotExists(root, "");
            Coordination::Requests ops;
            const String cluster_id = version_and([](WriteBuffer & out) { writeBinaryLittleEndian(UUIDHelpers::generateV4().toUnderType(), out); });
            ops.emplace_back(zkutil::makeCreateRequest(CatalogPaths::clusterIdPath(root), cluster_id, zkutil::CreateMode::Persistent));
            ops.emplace_back(zkutil::makeCreateRequest(
                CatalogPaths::gcGenerationPath(root), version_and([](WriteBuffer & out) { writeVarUInt(0, out); }), zkutil::CreateMode::Persistent));
            for (const char * child : {"/gc", "/gc/clock", "/gc/released", "/leaders", "/leaders/gc", "/nodes", "/blobsets", "/backups", "/tables"})
                ops.emplace_back(zkutil::makeCreateRequest(root + child, "", zkutil::CreateMode::Persistent));
            multi(*gc_zk, ops);
        }

        registries.clear();
        for (size_t i = 0; i < nodes; ++i)
        {
            registries.push_back(std::make_unique<NodeRegistry>(
                root, fmt::format("clickhouse-{:02}.example.com-9000", i), toString(UUIDHelpers::generateV4()),
                fmt::format("clickhouse-{:02}.example.com", i), "query"));
            registries.back()->start(*sessions[i]);
        }

        /// `M-LEADER-CANDIDATE` and `M-GC-GENERATION`: what `GC-FENCE` checks.
        gc_candidate = gc_zk->create(
            CatalogPaths::gcLeaderCandidatePrefix(root), candidateRecord(*registries[0]), zkutil::CreateMode::EphemeralSequential);
        Coordination::Stat stat;
        const String generation = gc_zk->get(CatalogPaths::gcGenerationPath(root), &stat);
        Coordination::Requests ops;
        ops.emplace_back(zkutil::makeCheckRequest(gc_candidate, -1));
        ops.emplace_back(zkutil::makeCheckRequest(CatalogPaths::gcLatchPath(root), -1, /*not_exists=*/ true));
        ops.emplace_back(zkutil::makeSetRequest(CatalogPaths::gcGenerationPath(root), generation, stat.version));
        multi(*gc_zk, ops);
        gc_generation_version = stat.version + 1;
    }

    static String candidateRecord(const NodeRegistry & registry)
    {
        const auto owner = registry.owner();
        return LeaderCandidateRecord{.node = owner.node, .incarnation = owner.incarnation, .process = owner.process}.serialize();
    }

    void disconnect()
    {
        tailers.clear();
        query_nodes.clear();
        gc_zk.reset();
        sessions.clear();
    }

    /// `M-TABLE-CREATE` (protocol section 11.4), the operations of `StorageSharedCatalogMergeTree::createCatalogIfNotExists`.
    void createTables(const Command & command)
    {
        const size_t count = command.num("count", 100);
        const size_t buckets = command.num("buckets", 16);
        const String metadata_text(command.num("metadata", 4096), 'x');
        const size_t from = tables.size();
        for (size_t i = 0; i < count; ++i)
        {
            const UUID uuid = UUIDHelpers::generateV4();
            tables.push_back(std::make_unique<Table>(uuid, CatalogPaths::tablePath(root, uuid), [this] { return sessions.at(0); }));
        }

        std::atomic<size_t> next{from};
        parallel(std::min<size_t>(count, 32), [&](size_t thread)
        {
            auto & zk = *sessions[thread % sessions.size()];
            for (size_t i = next++; i < tables.size(); i = next++)
            {
                const auto & paths = tables[i]->paths;
                CatalogLogHeader header;
                header.type = CatalogLogGroupType::CreateTable;
                header.commit_id = UUIDHelpers::generateV4();
                header.issuer_node = registries[0]->nodeId();
                header.issuer_incarnation = registries[0]->incarnation();
                header.wall_time_sec = static_cast<UInt64>(::time(nullptr));
                header.metadata = metadata_text;
                WriteBufferFromOwnString table_record;
                writeChar(static_cast<char>(CATALOG_FORMAT_VERSION), table_record);
                writeVarUInt(CATALOG_FORMAT_VERSION, table_record);

                Coordination::Requests ops;
                const auto create = [&](const String & path, const String & data, int mode = zkutil::CreateMode::Persistent)
                {
                    ops.emplace_back(zkutil::makeCreateRequest(path, data, mode));
                };
                create(paths.root, table_record.str());
                create(paths.metadata(), CatalogTableMetadataText::serializeRecord(metadata_text));
                create(paths.layoutVersion(), "");
                create(paths.mutationFence(), "");
                create(paths.tableFence(), "");
                create(paths.log(), "");
                create(paths.logEntryPrefix(), header.serialize(), zkutil::CreateMode::PersistentSequential);
                create(paths.snapshot(), CatalogSnapshotPointer{}.serialize());
                create(paths.gcHorizon(), CatalogGcHorizonRecord{}.serialize());
                create(paths.parts(), "");
                create(paths.fences(), "");
                create(paths.patchFences(), "");
                create(paths.dedup(), "");
                create(paths.readers(), "");
                create(CatalogAttachments::containerPath(paths.root), "");
                create(paths.ops(), "");
                create(paths.root + "/merges", "");
                create(paths.mergeQueue(), "");
                create(paths.root + "/leaders", "");
                create(paths.root + "/leaders/scheduler", "");
                for (auto & request : bucketMapCreateRequests(root, paths, buckets, ""))
                    ops.emplace_back(std::move(request));
                multi(zk, ops);
            }
        });
    }

    /// The record of a part, with the values of a small insert.
    static CatalogPartRecord partRecord(const UUID & uuid, const String & partition_id, size_t bucket, const UUID & blobset)
    {
        CatalogPartRecord record;
        record.part_uuid = uuid;
        record.partition_id = partition_id;
        record.bucket = static_cast<UInt32>(bucket);
        record.rows = 100'000 + thread_local_rng() % 1'000'000;
        record.bytes = 10'000'000 + thread_local_rng() % 100'000'000;
        record.creation_time_sec = static_cast<UInt64>(::time(nullptr));
        record.manifest_blobset = blobset;
        record.manifest_checksum = thread_local_rng();
        record.blobsets.push_back(blobset);
        return record;
    }

    /// The ID of a partition: a month and the bucket.
    static String partitionId(size_t month, size_t bucket)
    {
        return fmt::format("{}{:02}-{}", 2000 + month / 12, month % 12 + 1, bucket);
    }

    /// `M-INTENT` and `M-INSERT` of `buckets` parts, one per bucket of user partition `month`: one insert block.
    void insert(size_t node, size_t table_index, size_t month, size_t buckets, bool dedup, Metrics & metrics, Clock::time_point scheduled)
    {
        auto & table = *tables[table_index];
        const auto & zk = sessions[node];
        const auto & registry = *registries[node];
        const auto get_zookeeper = [&] { return wrap(zk); };

        const auto started = Clock::now();
        auto blobset = Blobset::create(*zk, root, registry, table.uuid, "insert", "ceph", "data");
        const double intent_ms = 1000 * secondsSince(started);

        InsertCommitRequest request{
            .root = root, .paths = table.paths, .blobset = blobset, .owner_node = registry.nodeId(), .owner_incarnation = registry.incarnation(),
            .basis_position = table.position.load(), .layout_version = 0, .commit_id = UUIDHelpers::generateV4(), .parts = {}};
        std::vector<Part> parts;
        for (size_t bucket = 0; bucket < buckets; ++bucket)
        {
            const UUID uuid = UUIDHelpers::generateV4();
            InsertCommitPart part;
            part.record = partRecord(uuid, partitionId(month, bucket), bucket, blobset.id());
            String hash;
            if (dedup)
            {
                /// The form of `getSyncBlockHash`: two 64-bit numbers.
                hash = fmt::format("{}_{}", thread_local_rng(), thread_local_rng());
                part.dedup_hashes.push_back(hash);
            }
            request.parts.push_back(std::move(part));
            parts.push_back({uuid, blobset.id(), hash});
        }
        const auto commit_started = Clock::now();
        const auto result = InsertCommit(std::move(request), get_zookeeper, table.tailer, 10).run();
        const auto finished = Clock::now();
        if (!result.position || result.attempts != 1)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "An insert was deduplicated or repeated ({} attempts)", result.attempts);
        table.raisePosition(*result.position);

        const auto ms = [](auto from, auto to) { return std::chrono::duration<double, std::milli>(to - from).count(); };
        metrics["insert_intent"].add(intent_ms, 3);
        metrics["insert_commit"].add(ms(commit_started, finished), 4 + (dedup ? 5 : 3) * buckets);
        /// From the time the insert was due: an insert that waited for a free thread counts its wait.
        metrics["insert"].add(ms(scheduled, finished), 0);

        std::lock_guard lock(table.mutex);
        for (size_t bucket = 0; bucket < buckets; ++bucket)
        {
            const String id = partitionId(month, bucket);
            auto & partition = table.partitions[id];
            partition.id = id;
            partition.fresh.push_back(std::move(parts[bucket]));
        }
    }

    /// `parts` parts in the tables [first, first + count), over `months` user partitions.
    void populate(const Command & command, std::ostream & out)
    {
        const size_t first = command.num("first", 0);
        const size_t count = command.num("tables", tables.size() - first);
        const size_t buckets = command.num("buckets", 1);
        const size_t months = command.num("months", 32);
        const size_t inserts = command.num("parts", 1000) / buckets;
        const bool dedup = command.num("dedup", 1);
        Metrics metrics;
        std::atomic<size_t> next{0};
        const auto started = Clock::now();
        parallel(command.num("threads", 128), [&](size_t thread)
        {
            for (size_t i = next++; i < inserts; i = next++)
                insert(thread % sessions.size(), first + i % count, 12 * 24 + (i / count) % months, buckets, dedup, metrics, Clock::now());
        });
        const double seconds = secondsSince(started);
        out << ", \"parts\": " << inserts * buckets << ", \"metrics\": {";
        metrics.write(seconds, out);
        out << "}";
    }

    Coordination::Requests gcFence() const
    {
        Coordination::Requests ops;
        ops.emplace_back(zkutil::makeCheckRequest(gc_candidate, -1));
        ops.emplace_back(zkutil::makeCheckRequest(CatalogPaths::gcGenerationPath(root), gc_generation_version));
        ops.emplace_back(zkutil::makeCheckRequest(CatalogPaths::gcLatchPath(root), -1, /*not_exists=*/ true));
        return ops;
    }

    /// A fenced `multi` of the GC leader.
    Coordination::Error gcMulti(zkutil::ZooKeeper & zk, Metrics & metrics, const char * name, const Coordination::Requests & ops)
    {
        auto all = gcFence();
        all.insert(all.end(), ops.begin(), ops.end());
        Coordination::Responses responses;
        const auto started = Clock::now();
        const auto code = zk.tryMulti(all, responses);
        metrics[name].add(1000 * secondsSince(started), all.size());
        if (code != Coordination::Error::ZOK && code != Coordination::Error::ZBADVERSION)
            checkOk(code, all, responses);
        return code;
    }

    /// `M-HORIZON-ADVANCE`, `M-SNAPSHOT-PUBLISH`, `M-TRUNCATE` and `M-LOG-DELETE` of one table (protocol sections 10.1, 10.2,
    /// 10.5). The snapshot object itself is not written.
    size_t truncateTable(zkutil::ZooKeeper & zk, Table & table, UInt64 applied, Metrics & metrics)
    {
        const auto & paths = table.paths;
        const auto versioned_set = [&](const char * name, const String & path, auto && change)
        {
            while (true)
            {
                Coordination::Stat stat;
                const String data = zk.get(path, &stat);
                zk.sync(path);
                const std::optional<String> changed = change(data);
                if (!changed)
                    return;
                Coordination::Requests ops;
                ops.emplace_back(zkutil::makeSetRequest(path, *changed, stat.version));
                /// `ZBADVERSION`: a registration in between; compute the bound again.
                if (gcMulti(zk, metrics, name, ops) == Coordination::Error::ZOK)
                    return;
            }
        };
        const auto reader_bound = [&](auto && field)
        {
            UInt64 bound = applied;
            Strings names = zk.getChildren(paths.readers());
            std::vector<std::string> reader_paths;
            for (const auto & name : names)
                reader_paths.push_back(paths.reader(name));
            auto responses = zk.tryGet(reader_paths);
            for (size_t i = 0; i < reader_paths.size(); ++i)
                if (responses[i].error == Coordination::Error::ZOK)
                    bound = std::min(bound, field(CatalogReaderRecord::parse(responses[i].data).positions));
            zk.getChildren(paths.ops());
            return bound;
        };

        versioned_set("gc_horizon", paths.gcHorizon(), [&](const String & data) -> std::optional<String>
        {
            const UInt64 bound = reader_bound([](const ReaderPositions & p) { return p.pinned; });
            if (bound <= CatalogGcHorizonRecord::parse(data).position)
                return std::nullopt;
            return CatalogGcHorizonRecord{bound}.serialize();
        });
        versioned_set("snapshot_publish", paths.snapshot(), [&](const String & data) -> std::optional<String>
        {
            auto pointer = CatalogSnapshotPointer::parse(data);
            if (applied <= pointer.position)
                return std::nullopt;
            pointer.position = applied;
            pointer.root = fmt::format("snapshots/{}/{}-{}/root", toString(table.uuid), applied, gc_generation_version);
            pointer.checksum = UInt128(thread_local_rng());
            return pointer.serialize();
        });
        UInt64 truncated_below = 0;
        versioned_set("truncate", paths.snapshot(), [&](const String & data) -> std::optional<String>
        {
            auto pointer = CatalogSnapshotPointer::parse(data);
            const UInt64 bound = std::min(pointer.position, reader_bound([](const ReaderPositions & p) { return p.applied; }));
            truncated_below = std::max(pointer.truncated_below, bound);
            if (bound <= pointer.truncated_below)
                return std::nullopt;
            pointer.truncated_below = bound;
            return pointer.serialize();
        });

        std::vector<String> entries;
        for (const auto & name : zk.getChildren(paths.log()))
            if (const UInt64 sequence = CatalogPaths::parseLogEntrySequence(name); sequence < truncated_below)
                entries.push_back(paths.logEntry(sequence));
        for (size_t begin = 0; begin < entries.size(); begin += 100)
        {
            Coordination::Requests ops;
            for (size_t i = begin; i < std::min(entries.size(), begin + 100); ++i)
                ops.emplace_back(zkutil::makeRemoveRequest(entries[i], -1));
            gcMulti(zk, metrics, "log_delete", ops);
        }
        return entries.size();
    }

    void truncateAll(const Command & command, std::ostream & out)
    {
        Metrics metrics;
        std::atomic<size_t> next{0};
        std::atomic<size_t> removed{0};
        parallel(command.num("threads", 32), [&](size_t thread)
        {
            for (size_t i = next++; i < tables.size(); i = next++)
                removed += truncateTable(*sessions[thread % sessions.size()], *tables[i], tables[i]->position.load(), metrics);
        });
        out << ", \"log_entries_removed\": " << removed;
    }

    /// `M-DEDUP-CLEANUP` of every hash of the parts (protocol section 11.6): the deduplication window moved past them.
    void cleanDedup(const Command & command, std::ostream & out)
    {
        Metrics metrics;
        std::atomic<size_t> next{0};
        std::atomic<size_t> removed{0};
        parallel(command.num("threads", 32), [&](size_t thread)
        {
            for (size_t i = next++; i < tables.size(); i = next++)
            {
                auto & table = *tables[i];
                std::lock_guard lock(table.mutex);
                for (auto & [id, partition] : table.partitions)
                    removed += removeHashes(*sessions[thread % sessions.size()], table, id, partition.fresh, metrics);
            }
        });
        out << ", \"hashes_removed\": " << removed;
    }

    size_t removeHashes(zkutil::ZooKeeper & zk, Table & table, const String & partition_id, std::vector<Part> & parts, Metrics & metrics)
    {
        size_t removed = 0;
        Coordination::Requests ops;
        const auto flush = [&]
        {
            if (!ops.empty())
                gcMulti(zk, metrics, "dedup_cleanup", ops);
            removed += ops.size();
            ops.clear();
        };
        for (auto & part : parts)
        {
            if (part.dedup_hash.empty())
                continue;
            ops.emplace_back(zkutil::makeRemoveRequest(table.paths.dedupEntry(partition_id, part.dedup_hash), -1));
            part.dedup_hash.clear();
            if (ops.size() == 100)
                flush();
        }
        flush();
        return removed;
    }

    /// `M-READER-REGISTER` (protocol section 10.3) of `nodes` query nodes on every table, one session per node.
    void registerReaders(const Command & command, std::ostream & out)
    {
        const size_t nodes = command.num("nodes", 50);
        const size_t threads = command.num("threads", 64);
        query_nodes.clear();
        query_nodes.resize(nodes);
        for (auto & node : query_nodes)
        {
            node.zk = newSession();
            node.readers.resize(tables.size());
        }
        Metrics metrics;
        std::atomic<size_t> conflicts{0};
        std::atomic<size_t> next{0};
        const auto started = Clock::now();
        /// A thread registers all nodes on one table, so registrations of the same table do not conflict.
        parallel(threads, [&](size_t)
        {
            for (size_t i = next++; i < tables.size(); i = next++)
            {
                const auto & paths = tables[i]->paths;
                for (size_t n = 0; n < nodes; ++n)
                {
                    auto & node = query_nodes[n];
                    const String node_id = fmt::format("clickhouse-{:02}.example.com-9000", n);
                    const String path = paths.reader(makeReaderId(node_id));
                    while (true)
                    {
                        node.zk->sync(paths.snapshot());
                        Coordination::Stat snapshot_stat;
                        Coordination::Stat horizon_stat;
                        const String snapshot = node.zk->get(paths.snapshot(), &snapshot_stat);
                        const String horizon = node.zk->get(paths.gcHorizon(), &horizon_stat);
                        CatalogReaderRecord record;
                        record.node = node_id;
                        record.incarnation = 1;
                        record.positions.applied = tables[i]->position.load();
                        record.positions.pinned = record.positions.applied;
                        record.positions.bucket_map_epoch = 1;
                        Coordination::Requests ops;
                        ops.emplace_back(zkutil::makeCreateRequest(path, record.serialize(), zkutil::CreateMode::Ephemeral));
                        ops.emplace_back(zkutil::makeSetRequest(paths.gcHorizon(), horizon, horizon_stat.version));
                        ops.emplace_back(zkutil::makeSetRequest(paths.snapshot(), snapshot, snapshot_stat.version));
                        Coordination::Responses responses;
                        const auto request_started = Clock::now();
                        const auto code = node.zk->tryMulti(ops, responses);
                        if (code == Coordination::Error::ZBADVERSION)
                        {
                            ++conflicts;
                            continue;
                        }
                        checkOk(code, ops, responses);
                        metrics["reader_register"].add(1000 * secondsSince(request_started), ops.size());
                        break;
                    }
                    node.readers[i] = {i, path};
                }
            }
        });
        out << ", \"readers\": " << nodes * tables.size() << ", \"conflicts\": " << conflicts << ", \"metrics\": {";
        metrics.write(secondsSince(started), out);
        out << "}";
    }

    /// The watches that a query node keeps on an idle table: `T/snapshot` (data), `T/dropped`, the next log entry and its own
    /// reader node (`exists`), and `T/merges/queue` (children). Nothing fires while the tables are idle.
    void armWatches(const Command &, std::ostream & out)
    {
        const auto callback = std::make_shared<Coordination::WatchCallback>([](const Coordination::WatchResponse &) {});
        std::atomic<size_t> count{0};
        parallel(query_nodes.size(), [&](size_t n)
        {
            auto & node = query_nodes[n];
            constexpr size_t batch = 200;
            for (size_t begin = 0; begin < node.readers.size(); begin += batch)
            {
                std::vector<std::future<Coordination::GetResponse>> gets;
                std::vector<std::future<Coordination::ExistsResponse>> exists;
                std::vector<std::future<Coordination::ListResponse>> lists;
                for (size_t i = begin; i < std::min(node.readers.size(), begin + batch); ++i)
                {
                    const auto & table = *tables[node.readers[i].table];
                    gets.push_back(node.zk->asyncTryGetNoThrow(table.paths.snapshot(), callback));
                    exists.push_back(node.zk->asyncTryExistsNoThrow(table.paths.dropped(), callback));
                    exists.push_back(node.zk->asyncTryExistsNoThrow(table.paths.logEntry(table.position.load() + 1), callback));
                    exists.push_back(node.zk->asyncTryExistsNoThrow(node.readers[i].path, callback));
                    lists.push_back(node.zk->asyncTryGetChildrenNoThrow(table.paths.mergeQueue(), callback));
                }
                for (auto & future : gets)
                    if (future.get().error != Coordination::Error::ZOK)
                        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot arm a watch");
                for (auto & future : exists)
                    if (const auto error = future.get().error; error != Coordination::Error::ZOK && error != Coordination::Error::ZNONODE)
                        throw zkutil::KeeperException(error);
                for (auto & future : lists)
                    if (const auto error = future.get().error; error != Coordination::Error::ZOK)
                        throw zkutil::KeeperException(error);
                count += gets.size() + exists.size() + lists.size();
            }
        });
        out << ", \"watches\": " << count;
    }

    /// The engine's log appliers of `nodes` nodes for the tables [first, first + count), which must be new: they apply the log
    /// from its start. Each node has one session.
    void startTailers(const Command & command)
    {
        const size_t first = command.num("first", 0);
        const size_t count = command.num("tables", tables.size() - first);
        tailer_nodes = command.num("nodes", 3);
        for (size_t n = 0; n < tailer_nodes; ++n)
        {
            auto zk = newSession();
            for (size_t i = first; i < first + count; ++i)
            {
                tailers.push_back(std::make_unique<CatalogLogTailer>(tables[i]->paths, CatalogLogTailer::RawZooKeeperGetter([zk] { return zk; })));
                tailers.back()->start();
            }
        }
    }

    struct MergeJob
    {
        size_t table;
        String partition_id;
        std::vector<Part> sources;
    };

    struct CollectJob
    {
        size_t table;
        String partition_id;
        std::vector<Part> parts;
    };

    template <typename Job>
    class Queue
    {
    public:
        void push(Job job)
        {
            {
                std::lock_guard lock(mutex);
                jobs.push_back(std::move(job));
            }
            condition.notify_one();
        }
        /// Empty once the queue is closed and drained.
        std::optional<Job> pop()
        {
            std::unique_lock lock(mutex);
            condition.wait(lock, [&] { return !jobs.empty() || closed; });
            if (jobs.empty())
                return std::nullopt;
            Job job = std::move(jobs.front());
            jobs.pop_front();
            return job;
        }
        void close()
        {
            {
                std::lock_guard lock(mutex);
                closed = true;
            }
            condition.notify_all();
        }
        size_t size() const
        {
            std::lock_guard lock(mutex);
            return jobs.size();
        }

    private:
        mutable std::mutex mutex;
        std::condition_variable condition;
        std::deque<Job> jobs;
        bool closed = false;
    };

    /// `M-LEADER-CANDIDATE` of the table's scheduler (protocol section 11.2), once per session.
    void ensureScheduler(Table & table)
    {
        if (table.scheduler_epoch == epoch)
            return;
        table.scheduler_candidate
            = sessions[0]->create(table.paths.schedulerCandidatePrefix(), candidateRecord(*registries[0]), zkutil::CreateMode::EphemeralSequential);
        table.scheduler_epoch = epoch;
    }

    /// One merge: the planning reads and `M-ASSIGN` of the scheduler, `M-CLAIM` and `M-MERGE` of the worker.
    Part merge(size_t node, const MergeJob & job, Metrics & metrics)
    {
        auto & table = *tables[job.table];
        const auto & zk = sessions[node];
        const auto & registry = *registries[node];
        const auto get_zookeeper = [&] { return wrap(zk); };

        MergeAssignment assignment;
        assignment.partition_id = job.partition_id;
        assignment.base_partition_id = job.partition_id;
        assignment.result_part_name = job.partition_id + "_100000_200000_3";
        for (const auto & source : job.sources)
            assignment.source_parts.push_back(source.uuid);
        assignment.basis_position = table.position.load();
        assignment.result_data_version = assignment.basis_position;
        assignment.estimated_bytes = 1'000'000'000;
        assignment.estimated_rows = 10'000'000;

        QueuedMergeAssignment queued;
        {
            std::lock_guard lock(table.scheduler_mutex);
            ensureScheduler(table);
            auto scheduler_zk = wrap(sessions[0]);
            int32_t queue_version = 0;
            const auto started = Clock::now();
            listMergeQueue(*scheduler_zk, table.paths, &queue_version);
            const auto names = assignMerges(
                *scheduler_zk, table.paths, zkutil::makeCheckRequest(table.scheduler_candidate, -1), queue_version, {assignment});
            if (!names)
                throw Exception(ErrorCodes::LOGICAL_ERROR, "The merge queue changed under the scheduler's lock");
            metrics["merge_assign"].add(1000 * secondsSince(started), 3);
            queued.name = names->front();
        }
        queued.assignment = assignment;

        auto started = Clock::now();
        auto claim = claimMergeAssignment(
            get_zookeeper, root, table.paths, registry, table.uuid, "ceph", "data", queued, 10, getLogger("scmt_keeper_bench"));
        if (!claim)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Another worker claimed the assignment");
        metrics["merge_claim"].add(1000 * secondsSince(started), 4);

        const UUID uuid = UUIDHelpers::generateV4();
        MergeCommitRequest request{
            .root = root, .paths = table.paths, .blobset = *claim->blobset, .owner_node = registry.nodeId(),
            .owner_incarnation = registry.incarnation(), .basis = claim->assignment.commitBasis(), .commit_id = UUIDHelpers::generateV4(),
            .source_parts = assignment.source_parts, .applied_patches = {}, .base_partition_id = job.partition_id,
            .result_part = partRecord(uuid, job.partition_id, 0, claim->blobset->id()), .replace_kind = CatalogReplaceKind::Merge,
            .scheduler_candidate_path = {}, .assignment_name = claim->name};
        request.result_part.has_explicit_range = true;
        request.result_part.min_block = 2;
        request.result_part.max_block = 2 * assignment.basis_position;
        request.result_part.data_version = 2 * assignment.basis_position;
        request.result_part.level = 1;
        started = Clock::now();
        const auto result = MergeCommit(std::move(request), get_zookeeper, table.tailer, 10).run();
        metrics["merge_commit"].add(1000 * secondsSince(started), 10 + assignment.source_parts.size());
        table.raisePosition(result.position);
        return {uuid, claim->blobset->id(), ""};
    }

    /// Collects the sources of a merge as `GarbageCollector` does: `M-GC-COLLECT-PART`, `M-GC-DELETE` and
    /// `M-GC-REMOVE-BLOBSET` with their reads, one request at a time. Between the last two, GC deletes the objects.
    void collect(zkutil::ZooKeeper & zk, CollectJob & job, Metrics & metrics)
    {
        auto & table = *tables[job.table];
        removeHashes(zk, table, job.partition_id, job.parts, metrics);
        for (const auto & part : job.parts)
        {
            const auto started = Clock::now();
            const String record_path = table.paths.part(part.uuid);
            const std::vector<std::string> ref_paths{CatalogPaths::blobsetRefPath(root, part.blobset, toString(part.uuid))};
            zk.sync(record_path);
            if (zk.exists(record_path))
                throw Exception(ErrorCodes::LOGICAL_ERROR, "The record of a merged part exists");
            auto refs = zk.exists(ref_paths);
            if (refs[0].error != Coordination::Error::ZOK)
                throw Exception(ErrorCodes::LOGICAL_ERROR, "The reference of a merged part does not exist");
            Coordination::Requests ops;
            ops.emplace_back(zkutil::makeRemoveRequest(ref_paths[0], -1));
            gcMulti(zk, metrics, "gc_collect_part", ops);

            const String path = CatalogPaths::blobsetPath(root, part.blobset);
            zk.sync(path);
            Coordination::Stat stat;
            const String data = zk.get(path, &stat);
            ops.clear();
            ops.emplace_back(zkutil::makeSetRequest(path, BlobsetRecord::withState(data, BlobsetState::Deleting), stat.version));
            /// The plain `remove` that fails while a reference exists (R1): other parts of the insert may use the blobset.
            ops.emplace_back(zkutil::makeRemoveRequest(CatalogPaths::blobsetRefsPath(root, part.blobset), -1));
            auto all = gcFence();
            all.insert(all.end(), ops.begin(), ops.end());
            Coordination::Responses responses;
            const auto delete_started = Clock::now();
            const auto code = zk.tryMulti(all, responses);
            metrics["gc_delete"].add(1000 * secondsSince(delete_started), all.size());
            if (code != Coordination::Error::ZNOTEMPTY)
            {
                checkOk(code, all, responses);
                zk.sync(path);
                zk.exists(path, &stat);
                ops.clear();
                ops.emplace_back(zkutil::makeRemoveRequest(path, stat.version));
                gcMulti(zk, metrics, "gc_remove_blobset", ops);
            }
            metrics["gc_part"].add(1000 * secondsSince(started), 0);
        }
    }

    /// The load of a running deployment, on the tables [first, first + tables):
    ///  - inserts, `inserters` threads: a closed loop, or an open loop of `rate` inserts per second;
    ///  - with `width` > 0, the merges of every `width` inserted parts of a partition with its last merged part, and the
    ///    collection of the sources, so that the number of parts in Keeper stays the same;
    ///  - every `truncate_interval` seconds, the truncation of the log of the tables that changed;
    ///  - the heartbeats of the nodes;
    ///  - with `reader_interval` > 0, `M-READER-UPDATE` of a share `reader_share` of the tables per query node and interval;
    ///  - with `polls` > 0, that many re-checks per second of idle tables by the log appliers of the query nodes.
    void load(const Command & command, std::ostream & out)
    {
        const double seconds = command.real("seconds", 30);
        const size_t inserters = command.num("inserters", 16);
        const double rate = command.real("rate", 0);
        const size_t first = command.num("first", 0);
        const size_t count = command.num("tables", tables.size() - first);
        const size_t buckets = command.num("buckets", 1);
        const size_t width = command.num("width", 10);
        const size_t mergers = width ? command.num("mergers", 32) : 0;
        const size_t collectors = width ? command.num("collectors", 128) : 0;
        const size_t max_backlog = command.num("max_backlog", 200);
        const double truncate_interval = command.real("truncate_interval", 10);
        const double reader_interval = command.real("reader_interval", 0);
        const double reader_share = command.real("reader_share", 0.2);
        const double polls = command.real("polls", 0);
        const size_t month = 12 * 26;

        if (mergers)
            for (size_t i = first; i < first + count; ++i)
                ensureScheduler(*tables[i]);

        Metrics metrics;
        Queue<MergeJob> merges;
        Queue<CollectJob> collections;
        std::atomic<size_t> ticket{0};
        std::atomic<size_t> throttled{0};
        std::atomic<bool> stop{false};
        std::mutex stop_mutex;
        std::condition_variable stop_condition;
        const auto started = Clock::now();
        const auto deadline = started + std::chrono::duration_cast<Clock::duration>(std::chrono::duration<double>(seconds));
        /// Waits until `time` or the end of the load; returns false at the end.
        const auto wait_until = [&](Clock::time_point time)
        {
            std::unique_lock lock(stop_mutex);
            stop_condition.wait_until(lock, std::min(time, deadline), [&] { return stop.load(); });
            return !stop && Clock::now() < deadline;
        };

        struct Role
        {
            size_t count;
            std::function<void(size_t)> body;
        };
        std::vector<Role> roles;
        /// Closes the queues when the last thread of the previous stage ends, so that the backlog is drained.
        std::atomic<size_t> running_inserters{inserters};
        std::atomic<size_t> running_mergers{mergers};
        std::atomic<double> drained_seconds{0};

        roles.push_back({inserters, [&](size_t thread)
        {
            const auto finish = [&]
            {
                if (--running_inserters == 0)
                    merges.close();
            };
            try
            {
                while (true)
                {
                    const size_t number = ticket++;
                    auto due = Clock::now();
                    if (rate > 0)
                    {
                        due = started + std::chrono::duration_cast<Clock::duration>(std::chrono::duration<double>(static_cast<double>(number) / rate));
                        if (due >= deadline)
                            break;
                        std::this_thread::sleep_until(due); /// the schedule of the open loop
                    }
                    /// The inserts of a server are delayed as well when merges do not keep up.
                    while (rate == 0 && merges.size() + collections.size() > max_backlog && wait_until(Clock::now() + std::chrono::milliseconds(1)))
                        ++throttled;
                    if (Clock::now() >= deadline || stop)
                        break;
                    if (rate == 0)
                        due = Clock::now();
                    const size_t index = first + number % count;
                    insert(thread % sessions.size(), index, month, buckets, true, metrics, due);
                    if (!width)
                        continue;
                    auto & table = *tables[index];
                    std::lock_guard lock(table.mutex);
                    for (size_t bucket = 0; bucket < buckets; ++bucket)
                    {
                        auto & partition = table.partitions[partitionId(month, bucket)];
                        if (partition.fresh.size() < width)
                            continue;
                        MergeJob job{.table = index, .partition_id = partition.id, .sources = std::move(partition.fresh)};
                        partition.fresh.clear();
                        if (partition.merged)
                            job.sources.push_back(std::move(*partition.merged));
                        partition.merged.reset();
                        merges.push(std::move(job));
                    }
                }
            }
            catch (...)
            {
                stop = true;
                finish();
                throw;
            }
            finish();
        }});

        if (mergers)
        {
            roles.push_back({mergers, [&](size_t thread)
            {
                const auto finish = [&]
                {
                    if (--running_mergers == 0)
                        collections.close();
                };
                try
                {
                    while (auto job = merges.pop())
                    {
                        Part result = merge(thread % sessions.size(), *job, metrics);
                        {
                            auto & table = *tables[job->table];
                            std::lock_guard lock(table.mutex);
                            auto & partition = table.partitions[job->partition_id];
                            if (partition.merged)
                                partition.fresh.push_back(std::move(result));
                            else
                                partition.merged = std::move(result);
                        }
                        collections.push({job->table, job->partition_id, std::move(job->sources)});
                    }
                }
                catch (...)
                {
                    stop = true;
                    finish();
                    throw;
                }
                finish();
            }});
            /// The engine has one GC leader with one thread; more collectors keep up with a closed loop of inserts.
            roles.push_back({collectors, [&](size_t thread)
            {
                while (auto job = collections.pop())
                    collect(*sessions[thread % sessions.size()], *job, metrics);
                double current = drained_seconds.load();
                const double now = secondsSince(started);
                while (current < now && !drained_seconds.compare_exchange_weak(current, now))
                {
                }
            }});
        }

        roles.push_back({1, [&](size_t)
        {
            std::vector<UInt64> truncated(count, 0);
            auto next = started;
            while (wait_until(next += std::chrono::duration_cast<Clock::duration>(std::chrono::duration<double>(truncate_interval))))
                for (size_t i = 0; i < count && Clock::now() < deadline; ++i)
                {
                    auto & table = *tables[first + i];
                    const UInt64 applied = table.position.load();
                    if (applied == truncated[i])
                        continue;
                    /// The log appliers have no reader nodes here: the truncation must not overtake them.
                    for (size_t n = 0; n < tailer_nodes && !tailers.empty(); ++n)
                        tailers[n * count + i]->waitForPosition(applied, 60'000);
                    truncated[i] = applied;
                    truncateTable(*gc_zk, table, applied, metrics);
                }
        }});

        roles.push_back({1, [&](size_t)
        {
            auto next = started;
            while (wait_until(next += std::chrono::seconds(5)))
                for (size_t i = 0; i < registries.size(); ++i)
                {
                    const auto request_started = Clock::now();
                    registries[i]->heartbeat(*sessions[i]);
                    metrics["heartbeat"].add(1000 * secondsSince(request_started), 1);
                }
        }});

        if (reader_interval > 0)
        {
            roles.push_back({query_nodes.size(), [&](size_t n)
            {
                auto & node = query_nodes[n];
                const size_t per_tick = static_cast<size_t>(reader_share * static_cast<double>(node.readers.size()));
                const String node_id = fmt::format("clickhouse-{:02}.example.com-9000", n);
                const auto seconds_to_duration = [](double value) { return std::chrono::duration_cast<Clock::duration>(std::chrono::duration<double>(value)); };
                /// The ticks of the nodes are spread over the interval.
                auto next = started + seconds_to_duration(reader_interval * static_cast<double>(n) / static_cast<double>(query_nodes.size()));
                size_t offset = 0;
                for (; wait_until(next); next += seconds_to_duration(reader_interval))
                {
                    size_t done = 0;
                    while (done < per_tick)
                    {
                        Coordination::Requests ops;
                        for (; done < per_tick && ops.size() < 100; ++done, ++offset)
                        {
                            const auto & reader = node.readers[offset % node.readers.size()];
                            CatalogReaderRecord record;
                            record.node = node_id;
                            record.incarnation = 1;
                            record.positions.applied = tables[reader.table]->position.load();
                            record.positions.pinned = record.positions.applied;
                            record.positions.bucket_map_epoch = 1;
                            ops.emplace_back(zkutil::makeSetRequest(reader.path, record.serialize(), -1));
                        }
                        const auto request_started = Clock::now();
                        multi(*node.zk, ops);
                        metrics["reader_update"].add(1000 * secondsSince(request_started), ops.size());
                    }
                }
            }});
        }

        if (polls > 0)
        {
            roles.push_back({query_nodes.size(), [&](size_t n)
            {
                auto & node = query_nodes[n];
                /// The requests of one idle `CatalogLogTailer::stepImpl`, for `batch` tables at once.
                constexpr size_t batch = 20;
                const auto period = std::chrono::duration_cast<Clock::duration>(
                    std::chrono::duration<double>(static_cast<double>(batch * query_nodes.size()) / polls));
                auto next = started + period * n / query_nodes.size();
                size_t offset = 0;
                for (; wait_until(next); next += period)
                {
                    const auto request_started = Clock::now();
                    std::vector<std::future<Coordination::GetResponse>> gets;
                    std::vector<std::future<Coordination::ExistsResponse>> exists;
                    for (size_t i = 0; i < batch; ++i, ++offset)
                    {
                        const auto & table = *tables[node.readers[offset % node.readers.size()].table];
                        const String entry = table.paths.logEntry(table.position.load() + 1);
                        for (size_t check = 0; check < 2; ++check)
                        {
                            gets.push_back(node.zk->asyncTryGetNoThrow(table.paths.snapshot()));
                            exists.push_back(node.zk->asyncTryExistsNoThrow(table.paths.dropped()));
                            exists.push_back(node.zk->asyncTryExistsNoThrow(table.paths.log()));
                            if (check == 0)
                            {
                                gets.push_back(node.zk->asyncTryGetNoThrow(entry));
                                exists.push_back(node.zk->asyncTryExistsNoThrow(entry));
                            }
                        }
                    }
                    for (auto & future : gets)
                        if (const auto error = future.get().error; error != Coordination::Error::ZOK && error != Coordination::Error::ZNONODE)
                            throw zkutil::KeeperException(error);
                    for (auto & future : exists)
                        if (const auto error = future.get().error; error != Coordination::Error::ZOK && error != Coordination::Error::ZNONODE)
                            throw zkutil::KeeperException(error);
                    metrics["idle_poll_batch"].add(1000 * secondsSince(request_started), gets.size() + exists.size());
                }
            }});
        }

        /// The operations of every write while the inserts run, without the draining of the backlog after them.
        const auto write_operations = [&]
        {
            size_t operations = 0;
            for (const char * name : {"insert_intent", "insert_commit", "merge_assign", "merge_claim", "merge_commit", "dedup_cleanup", "gc_collect_part",
                "gc_delete", "gc_remove_blobset", "gc_horizon", "snapshot_publish", "truncate", "log_delete", "heartbeat", "reader_update"})
                operations += metrics[name].operations();
            return operations;
        };
        size_t window_operations = 0;
        size_t window_inserts = 0;
        size_t window_collected = 0;
        size_t window_backlog = 0;
        roles.push_back({1, [&](size_t)
        {
            while (wait_until(deadline))
            {
            }
            window_operations = write_operations();
            window_inserts = metrics["insert"].count();
            window_collected = metrics["gc_part"].count();
            window_backlog = merges.size() + collections.size();
        }});

        size_t threads = 0;
        for (const auto & role : roles)
            threads += role.count;
        parallel(threads, [&](size_t thread)
        {
            for (const auto & role : roles)
            {
                if (thread < role.count)
                {
                    try
                    {
                        role.body(thread);
                    }
                    catch (...)
                    {
                        stop = true;
                        stop_condition.notify_all();
                        throw;
                    }
                    return;
                }
                thread -= role.count;
            }
        });

        /// The backlog is drained after the inserts end; the rates of the metrics are over the whole time.
        const double elapsed = std::max(seconds, drained_seconds.load());
        out << ", \"elapsed\": " << elapsed << ", \"throttled\": " << (throttled > 0) << ", \"inserts_per_second\": " << static_cast<double>(window_inserts) / seconds
            << ", \"write_operations_per_second\": " << static_cast<double>(window_operations) / seconds
            << ", \"collected_parts_per_second\": " << static_cast<double>(window_collected) / seconds << ", \"backlog_jobs\": " << window_backlog
            << ", \"metrics\": {";
        metrics.write(elapsed, out);
        out << "}";
    }

    /// `M-OP-COMMIT-ATTACH` of `parts` parts (protocol section 9.4), each with one source blobset, taken from the parts of table 0,
    /// repeated if there are fewer.
    void attach(const Command & command, std::ostream & out)
    {
        const size_t count = command.num("parts", 1000);
        auto & source = *tables[0];
        auto & target = *tables[1];
        std::vector<UUID> blobsets;
        for (const auto & [id, partition] : source.partitions)
            for (const auto & part : partition.fresh)
                blobsets.push_back(part.blobset);
        auto & zk = *sessions[0];
        const auto & registry = *registries[0];
        const String op_path = source.paths.op(toString(UUIDHelpers::generateV4()));
        const String op_record(300, 'x');
        zk.create(op_path, op_record, zkutil::CreateMode::Persistent);
        auto blobset = Blobset::create(zk, root, registry, target.uuid, "attach", "ceph", "data");

        const String partition_id = partitionId(12 * 27, 0);
        Coordination::Requests ops;
        ops.emplace_back(zkutil::makeSetRequest(op_path, op_record, 0));
        ops.emplace_back(zkutil::makeSetRequest(CatalogPaths::blobsetPath(root, blobset.id()), blobset.recordWithState(BlobsetState::Committed), 0));
        ops.emplace_back(zkutil::makeRemoveRequest(CatalogPaths::nodeAttemptPath(root, registry.nodeId(), blobset.id()), -1));
        ops.emplace_back(zkutil::makeCheckRequest(target.paths.layoutVersion(), 0));
        ops.emplace_back(zkutil::makeCheckRequest(target.paths.fence(partition_id), -1, /*not_exists=*/ true));
        ops.emplace_back(zkutil::makeCheckRequest(target.paths.tableFence(), 0));
        CatalogLogHeader header;
        header.type = CatalogLogGroupType::Attach;
        header.part_count = count;
        header.commit_id = UUIDHelpers::generateV4();
        header.issuer_node = registry.nodeId();
        header.issuer_incarnation = registry.incarnation();
        header.attach_source = CatalogAttachSource::Operation;
        header.attach_table = source.uuid;
        header.attach_operation = op_path.substr(op_path.rfind('/') + 1);
        std::vector<CatalogPartRecord> records;
        for (size_t i = 0; i < count; ++i)
        {
            const UUID uuid = UUIDHelpers::generateV4();
            auto record = partRecord(uuid, partition_id, 0, blobset.id());
            record.blobsets.push_back(blobsets.at(i % blobsets.size()));
            CatalogPartStateRecord state;
            state.blobsets = record.blobsets;
            ops.emplace_back(zkutil::makeCreateRequest(target.paths.part(uuid), state.serialize(), zkutil::CreateMode::Persistent));
            for (const auto & id : record.blobsets)
                ops.emplace_back(zkutil::makeCreateRequest(CatalogPaths::blobsetRefPath(root, id, toString(uuid)), "", zkutil::CreateMode::Persistent));
            records.push_back(std::move(record));
        }
        ops.emplace_back(zkutil::makeCreateRequest(target.paths.logEntryPrefix(), header.serialize(), zkutil::CreateMode::PersistentSequential));
        for (const auto & record : records)
            ops.emplace_back(zkutil::makeCreateRequest(target.paths.logEntryPrefix(), record.serialize(), zkutil::CreateMode::PersistentSequential));

        const auto started = Clock::now();
        multi(zk, ops);
        out << ", \"parts\": " << count << ", \"operations\": " << ops.size() << ", \"latency_ms\": " << 1000 * secondsSince(started);
    }
};

}

int main()
{
    MainThreadStatus::getInstance();
    EventNotifier::init();
    Poco::Logger::root().setChannel(new Poco::ConsoleChannel);
    Poco::Logger::root().setLevel("warning");
    auto component = Coordination::setCurrentComponent("scmt_keeper_bench");

    Bench bench;
    std::string line;
    while (std::getline(std::cin, line))
    {
        if (line.empty())
            continue;
        try
        {
            std::cout << bench.run(Command(line)) << std::endl;
        }
        catch (...)
        {
            /// The state is not known after an error: the measurement ends.
            std::cerr << getCurrentExceptionMessage(true) << std::endl;
            _exit(1);
        }
    }
    _exit(0);
}
