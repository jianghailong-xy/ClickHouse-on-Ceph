#include <Storages/MergeTree/SharedCatalog/CatalogNode.h>

#include <Storages/MergeTree/SharedCatalog/CatalogKeeper.h>
#include <Storages/MergeTree/SharedCatalog/CatalogLogEntry.h>
#include <Storages/MergeTree/SharedCatalog/CatalogPaths.h>
#include <Storages/MergeTree/SharedCatalog/FaultInjectingObjectStorage.h>
#include <Storages/MergeTree/SharedCatalog/RadosGcPools.h>
#include <Storages/MergeTree/SharedCatalog/ReaderRegistration.h>
#include <Storages/MergeTree/SharedCatalog/TableDefinition.h>

#include <Core/ServerSettings.h>
#include <Disks/DiskObjectStorage/ObjectStorages/Rados/RadosObjectStorage.h>
#include <Disks/IDisk.h>

#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <base/getFQDNOrHostName.h>
#include <Common/logger_useful.h>
#include <Core/BackgroundSchedulePool.h>
#include <Core/UUID.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/Context.h>
#include <Parsers/StorageID.h>

#include <Poco/Util/AbstractConfiguration.h>

#include <mutex>

namespace DB::ErrorCodes
{
    extern const int ABORTED;
    extern const int BAD_ARGUMENTS;
    extern const int INVALID_CONFIG_PARAMETER;
    extern const int NOT_A_LEADER;
    extern const int SUPPORT_IS_DISABLED;
}

namespace DB::FailPoints
{
    extern const char scmt_node_heartbeat_skip[];
}

namespace DB::ServerSetting
{
    extern const ServerSettingsUInt64 database_atomic_delay_before_drop_table_sec;
    extern const ServerSettingsBool merge_worker;
}

namespace DB::SharedCatalog
{

namespace
{

constexpr UInt64 HEARTBEAT_INTERVAL_MS = 5000;

String serializeClusterId(const UUID & cluster)
{
    WriteBufferFromOwnString out;
    writeChar(static_cast<char>(CATALOG_FORMAT_VERSION), out);
    writeBinaryLittleEndian(UUIDHelpers::getHighBytes(cluster), out);
    writeBinaryLittleEndian(UUIDHelpers::getLowBytes(cluster), out);
    return out.str();
}

String serializeGcGeneration(UInt64 generation)
{
    WriteBufferFromOwnString out;
    writeChar(static_cast<char>(CATALOG_FORMAT_VERSION), out);
    writeVarUInt(generation, out);
    return out.str();
}

}

void CatalogNode::bootstrap(const ZooKeeperGetter & get_zookeeper, const String & root, size_t max_retries)
{
    const String cluster_id_path = CatalogPaths::clusterIdPath(root);

    for (size_t attempt = 0;; ++attempt)
    {
        try
        {
            auto zookeeper = get_zookeeper();
            checkRequiredKeeperFeatures(*zookeeper);
            if (zookeeper->exists(cluster_id_path))
                return;

            /// Step 1: `create-if-absent` of the root and its ancestors.
            zookeeper->createAncestors(root);
            zookeeper->createIfNotExists(root, "");

            /// Steps 2-4 in one `multi`: either the catalog is bootstrapped completely, or not at all.
            Coordination::Requests ops;
            ops.emplace_back(zkutil::makeCreateRequest(cluster_id_path, serializeClusterId(UUIDHelpers::generateV4()), zkutil::CreateMode::Persistent));
            ops.emplace_back(zkutil::makeCreateRequest(CatalogPaths::gcGenerationPath(root), serializeGcGeneration(0), zkutil::CreateMode::Persistent));
            for (const char * child : {"/gc", "/gc/clock", "/gc/released", "/leaders", "/leaders/gc", "/nodes", "/blobsets", "/backups", "/tables"})
                ops.emplace_back(zkutil::makeCreateRequest(root + child, "", zkutil::CreateMode::Persistent));

            Coordination::Responses responses;
            const auto code = catalogTryMulti(CatalogWriteId::MBootstrap, *zookeeper, ops, responses);
            if (code == Coordination::Error::ZOK)
                return;
            /// `ZNODEEXISTS` at operation 2: another node bootstrapped the catalog meanwhile.
            if (code == Coordination::Error::ZNODEEXISTS)
            {
                zookeeper->sync(cluster_id_path);
                if (zookeeper->exists(cluster_id_path))
                    return;
            }
            throw zkutil::KeeperException::fromPath(code, root);
        }
        catch (const Coordination::Exception & e)
        {
            if (!Coordination::isHardwareError(e.code))
                throw;
            /// Unknown outcome is resolved by reading `cluster_id` after `sync` on a fresh session (protocol section 3.7).
            try
            {
                auto fresh = get_zookeeper();
                fresh->sync(cluster_id_path);
                if (fresh->exists(cluster_id_path))
                    return;
            }
            catch (const Coordination::Exception & reread_error)
            {
                if (!Coordination::isHardwareError(reread_error.code) || attempt >= max_retries)
                    throw;
            }
            if (attempt >= max_retries)
                throw;
        }
    }
}

void CatalogNode::bootstrap(zkutil::ZooKeeper & zookeeper, const String & root)
{
    zkutil::ZooKeeperPtr non_owning(&zookeeper, [](zkutil::ZooKeeper *) {});
    auto wrapper = std::make_shared<ZooKeeperWithFaultInjection>(non_owning);
    bootstrap([wrapper]() { return wrapper; }, root);
}

namespace
{

/// The storages through which GC works on a disk. On a `rados` disk they have the cephx user of GC, for everything that GC does: this is the only
/// way to delete an object of the catalog there (design section 4.10). They bypass a filesystem cache of the disk; what the cache of
/// this server has of a deleted blob is never read again, and is evicted as on every other server.
BlobsetStorage storageForGc(const ObjectStoragePtr & disk_storage)
{
    auto raw_storage = unwrapUnderlyingObjectStorage(disk_storage);
    if (const auto * rados = dynamic_cast<const RadosObjectStorage *>(raw_storage.get()))
    {
        const auto for_gc = rados->getGcObjectStorage();
        const auto object_storage = std::make_shared<FaultInjectingObjectStorage>(for_gc);
        return {
            .object_storage = object_storage,
            .meta_store = createCatalogMetaStore(object_storage, "scmt/"),
            .pools = createRadosGcPools(*for_gc),
            .pools_namespace = for_gc->getSettings().getNamespace()};
    }

    auto object_storage = std::make_shared<FaultInjectingObjectStorage>(disk_storage);
    auto meta_object_storage = raw_storage == disk_storage ? object_storage : std::make_shared<FaultInjectingObjectStorage>(raw_storage);
    return {object_storage, createCatalogMetaStore(meta_object_storage, "scmt/")};
}

}

bool CatalogNode::canLeadGarbageCollection(const ContextPtr & context, String & reason)
{
    const auto & config = context->getGlobalContext()->getConfigRefSlow();
    constexpr auto setting = "shared_catalog.gc_leader_eligible";
    const bool is_explicit = config.has(setting);
    if (!config.getBool(setting, context->getApplicationType() == Context::ApplicationType::SERVER))
    {
        reason = fmt::format("`{}` is {}", setting, is_explicit ? "false" : "false by default");
        return false;
    }

    /// The disks of the configuration, without opening them. A disk that a query defined is not among them: what is on it
    /// is not deleted while the leader has no credential for it (`RadosObjectStorage::getGcObjectStorage`).
    const String disks = "storage_configuration.disks";
    Poco::Util::AbstractConfiguration::Keys names;
    config.keys(disks, names);
    for (const auto & name : names)
    {
        const String prefix = disks + "." + name;
        /// Without a meta pool, the disk cannot have tables of this engine.
        if (config.getString(prefix + ".type", "") != "object_storage" || config.getString(prefix + ".object_storage_type", "") != "rados"
            || config.getString(prefix + ".meta_pool", "").empty())
            continue;
        String missing;
        if (RadosSettings::fromConfig(config, prefix).hasGcCredential(missing))
            continue;
        reason = fmt::format("this server does not have the cephx user of the garbage collection for the rados disk `{}`: {}", name, missing);
        if (is_explicit)
            throw Exception(ErrorCodes::INVALID_CONFIG_PARAMETER, "`{}` is true, but {}", setting, reason);
        return false;
    }
    return true;
}

CatalogNode::CatalogNode(
    ContextPtr global_context_,
    String root_,
    String node_id_,
    UInt64 reader_position_update_interval_ms,
    bool gc_leader_eligible,
    bool scheduler_eligible_,
    GarbageCollectorSettings gc_settings,
    UInt64 self_cleanup_interval_ms_,
    UInt64 watch_fallback_interval_ms_)
    : global_context(std::move(global_context_))
    , catalog_root(std::move(root_))
    , scheduler_eligible(scheduler_eligible_)
    , merge_worker(global_context->getServerSettings()[ServerSetting::merge_worker])
    , owner_timeout_ms(gc_settings.blobset_owner_timeout_ms)
    , watch_fallback_interval_ms(watch_fallback_interval_ms_)
    /// The role of the node record is informational (protocol section 11.1).
    , node_registry(catalog_root, node_id_, toString(UUIDHelpers::generateV4()), getFQDNOrHostName(), merge_worker ? "merge" : "query")
    , log(getLogger("SharedCatalogNode"))
    , self_cleanup_interval_ms(self_cleanup_interval_ms_)
{
    /// The bootstrap and the node record: the first table of the node, or `SYSTEM SCMT GC`, creates the node.
    auto component_guard = Coordination::setCurrentComponent("SharedCatalog::CatalogNode");
    auto getter = [this]()
    {
        return getZooKeeperWithFaultInjection(nullptr, "CatalogNode", log);
    };
    bootstrap(getter, catalog_root);
    node_registry.start(getter);
    LOG_INFO(log, "Started catalog node `{}` with incarnation {} and process {} under {}",
        node_registry.nodeId(), node_registry.incarnation(), node_registry.processId(), catalog_root);

    ReaderRegistrySettings registry_settings;
    registry_settings.position_update_interval_ms = reader_position_update_interval_ms;
    reader_registry = std::make_unique<ReaderRegistry>(
        [this]() { return getZooKeeperWithFaultInjection(nullptr, "ReaderRegistry", log); }, registry_settings);
    reader_registry->start();

    if (gc_leader_eligible)
    {
        /// The objects of a blobset are found through the disk named in its record (protocol section 8.2). A disk this
        /// node does not know, or with another namespace, fails closed: nothing of that blobset is deleted.
        auto resolve_storage = [context = global_context](const String & storage, const String & objects_namespace) -> BlobsetStorage
        {
            const auto disk = context->getDisk(storage);
            const auto description = disk->getDataSourceDescription();
            if (description.type != DataSourceType::ObjectStorage || description.is_encrypted)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "The disk `{}` of a blobset is not an unencrypted object storage", storage);
            auto disk_storage = disk->getObjectStorage();
            if (disk_storage->getObjectsNamespace() != objects_namespace)
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "The disk `{}` has the namespace `{}`, a blobset names `{}`: its objects are not deleted",
                    storage, disk_storage->getObjectsNamespace(), objects_namespace);
            return storageForGc(disk_storage);
        };
        /// The same storages as those of the table (`StorageSharedCatalogMergeTree`).
        auto resolve_table_storage = [context = global_context](const String & table_metadata) -> BlobsetStorage
        {
            const auto definition = CatalogTableMetadataText::parseRecord(table_metadata).definition;
            if (definition.empty())
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "The catalog of the table has no definition (it was created before work item P1.19): GC does not know the disk of its snapshots");
            return storageForGc(TableDefinition::disk(definition, context)->getObjectStorage());
        };
        garbage_collector = std::make_unique<GarbageCollector>(
            catalog_root,
            node_registry.owner(),
            [this]() { return getZooKeeperWithFaultInjection(nullptr, "GarbageCollector", log); },
            std::move(resolve_storage),
            std::move(resolve_table_storage),
            gc_settings,
            getLogger("SharedCatalogGC"),
            [context = global_context](const String & table_metadata)
            {
                return TableDefinition::deduplicationWindow(CatalogTableMetadataText::parseRecord(table_metadata).definition, context);
            });
        gc_task = global_context->getSchedulePool()->createTask(StorageID::createEmpty(), "SCMTGarbageCollector", [this] { runBackgroundGarbageCollection(); });
        if (gc_settings.interval_ms > 0)
        {
            garbage_collector->setWakeCallback([this] { gc_task->schedule(); });
            gc_task->activateAndSchedule();
        }
    }

    /// The owner's self-cleanup (protocol section 8.3). A new process has no records yet, so the first periodic pass
    /// runs after one interval.
    self_cleanup = std::make_unique<OwnerSelfCleanup>(
        catalog_root,
        node_registry.owner(),
        node_registry.ownRecords(),
        [this]() { return getZooKeeperWithFaultInjection(nullptr, "OwnerSelfCleanup", log); },
        getLogger("SharedCatalogSelfCleanup"));
    self_cleanup_task = global_context->getSchedulePool()->createTask(StorageID::createEmpty(), "SCMTSelfCleanup", [this] { runBackgroundSelfCleanup(); });
    self_cleanup_task->activate();
    if (self_cleanup_interval_ms > 0)
        self_cleanup_task->scheduleAfter(self_cleanup_interval_ms);

    heartbeat_task = global_context->getSchedulePool()->createTask(StorageID::createEmpty(), "SCMTNodeHeartbeat", [this] { heartbeat(); });
    heartbeat_task->activateAndSchedule();

    /// Last: nothing after it can throw, so the callback never outlives a node whose constructor failed.
    node_registry.ownRecords()->setUnknownOutcomeCallback([this] { self_cleanup_task->schedule(); });
}

CatalogNode::~CatalogNode()
{
    /// The GC leader resigns and the reader registry stops: both write to Keeper.
    auto component_guard = Coordination::setCurrentComponent("SharedCatalog::CatalogNode::shutdown");
    if (heartbeat_task)
        heartbeat_task->deactivate();
    /// The tracker outlives the node in the handles of its records: no trigger may reach the task once it is gone.
    node_registry.ownRecords()->setUnknownOutcomeCallback({});
    if (self_cleanup_task)
        self_cleanup_task->deactivate();
    /// `deactivate` waits for the running round, and the drop of the last table of the node waits for this destructor.
    if (garbage_collector)
        garbage_collector->requestStop();
    if (gc_task)
        gc_task->deactivate();
    if (garbage_collector)
    {
        garbage_collector->setWakeCallback({});
        /// Another candidate takes over at once instead of after the session expires.
        garbage_collector->resign();
    }
    if (reader_registry)
        reader_registry->stop();
}

std::mutex CatalogNode::instance_mutex;
std::weak_ptr<CatalogNode> CatalogNode::instance;

std::shared_ptr<CatalogNode> CatalogNode::getIfStarted()
{
    std::lock_guard lock(instance_mutex);
    return instance.lock();
}

std::shared_ptr<CatalogNode> CatalogNode::get(const ContextPtr & context)
{
    const auto global_context = context->getGlobalContext();
    std::shared_ptr<CatalogNode> released_from_context;
    {
        std::lock_guard lock(instance_mutex);
        if (auto existing = instance.lock())
        {
            if (!existing->isZombie())
                return existing;
            released_from_context = global_context->releaseSharedCatalogNodeIfMatch(existing.get());
            if (!released_from_context)
                return existing;
        }
    }
    /// Drop Context's reference outside `instance_mutex`: if no table holds it, ~CatalogNode() runs here and `instance` expires.
    released_from_context.reset();

    std::lock_guard lock(instance_mutex);
    if (auto existing = instance.lock())
        return existing;

    const auto & config = global_context->getConfigRefSlow();
    String root = rootFromConfig(global_context);
    String node_id = config.getString("shared_catalog.node_id", getFQDNOrHostName() + "-" + toString(global_context->getTCPPort()));

    const UInt64 reader_position_update_interval_ms = config.getUInt64("shared_catalog.reader_position_update_interval_ms", 60'000);
    if (reader_position_update_interval_ms == 0)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "`shared_catalog.reader_position_update_interval_ms` must be positive");

    String not_gc_leader_reason;
    const bool gc_leader_eligible = canLeadGarbageCollection(global_context, not_gc_leader_reason);
    const bool scheduler_eligible = config.getBool(
        "shared_catalog.scheduler_eligible", global_context->getApplicationType() == Context::ApplicationType::SERVER);
    GarbageCollectorSettings gc_settings;
    gc_settings.interval_ms = config.getUInt64("shared_catalog.gc.interval_ms", gc_settings.interval_ms);
    gc_settings.blobset_owner_timeout_ms = config.getInt64("shared_catalog.gc.blobset_owner_timeout_ms", gc_settings.blobset_owner_timeout_ms);
    gc_settings.old_parts_lifetime_ms = config.getInt64("shared_catalog.gc.old_parts_lifetime_ms", gc_settings.old_parts_lifetime_ms);
    gc_settings.collection_threads = config.getUInt64("shared_catalog.gc.collection_threads", gc_settings.collection_threads);
    gc_settings.max_parts_per_table = config.getUInt64("shared_catalog.gc.max_parts_per_table", gc_settings.max_parts_per_table);
    if (gc_settings.collection_threads == 0 || gc_settings.max_parts_per_table == 0)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "`shared_catalog.gc.collection_threads` and `shared_catalog.gc.max_parts_per_table` must be positive");
    gc_settings.snapshot_min_log_entries = config.getUInt64("shared_catalog.gc.snapshot_min_log_entries", gc_settings.snapshot_min_log_entries);
    gc_settings.snapshot_retention = config.getUInt64("shared_catalog.gc.snapshot_retention", gc_settings.snapshot_retention);
    if (gc_settings.snapshot_min_log_entries == 0 || gc_settings.snapshot_retention == 0)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "`shared_catalog.gc.snapshot_min_log_entries` and `shared_catalog.gc.snapshot_retention` must be positive");
    auto & orphans = gc_settings.orphans;
    orphans.scan_interval_ms = config.getInt64("shared_catalog.gc.orphan_scan_interval_ms", orphans.scan_interval_ms);
    orphans.grace_ms = config.getInt64("shared_catalog.gc.orphan_grace_ms", orphans.grace_ms);
    orphans.max_fraction = config.getDouble("shared_catalog.gc.orphan_max_fraction", orphans.max_fraction);
    orphans.fraction_min_count = config.getUInt64("shared_catalog.gc.orphan_fraction_min_count", orphans.fraction_min_count);
    orphans.max_count = config.getUInt64("shared_catalog.gc.orphan_max_count", orphans.max_count);
    orphans.objects_per_round = config.getUInt64("shared_catalog.gc.orphan_scan_objects_per_round", orphans.objects_per_round);
    orphans.tombstone_lifetime_ms = config.getInt64("shared_catalog.gc.tombstone_lifetime_ms", orphans.tombstone_lifetime_ms);
    if (orphans.scan_interval_ms < 0 || orphans.grace_ms < 0 || orphans.tombstone_lifetime_ms < 0)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "`shared_catalog.gc.orphan_scan_interval_ms`, `orphan_grace_ms` and `tombstone_lifetime_ms` must not be negative");
    if (!(orphans.max_fraction >= 0 && orphans.max_fraction <= 1))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "`shared_catalog.gc.orphan_max_fraction` must be between 0 and 1");
    orphans.objects_per_slice = config.getUInt64("shared_catalog.gc.orphan_scan_objects_per_slice", orphans.objects_per_slice);
    orphans.listing_threads = config.getUInt64("shared_catalog.gc.orphan_scan_threads", orphans.listing_threads);
    if (orphans.objects_per_slice == 0 || orphans.listing_threads == 0)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "`shared_catalog.gc.orphan_scan_objects_per_slice` and `shared_catalog.gc.orphan_scan_threads` must be positive");
    if (orphans.objects_per_round == 0)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "`shared_catalog.gc.orphan_scan_objects_per_round` must be positive");
    gc_settings.drop_delay_ms = 1000 * config.getInt64("shared_catalog.gc.drop_delay_sec",
        static_cast<Int64>(global_context->getServerSettings()[ServerSetting::database_atomic_delay_before_drop_table_sec]));
    if (gc_settings.blobset_owner_timeout_ms <= static_cast<Int64>(HEARTBEAT_INTERVAL_MS))
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "`shared_catalog.gc.blobset_owner_timeout_ms` must exceed the heartbeat interval of {} ms", HEARTBEAT_INTERVAL_MS);

    const UInt64 self_cleanup_interval_ms = config.getUInt64("shared_catalog.self_cleanup_interval_ms", 60'000);
    const UInt64 watch_fallback_interval_ms = config.getUInt64("shared_catalog.watch_fallback_interval_ms", DEFAULT_WATCH_FALLBACK_INTERVAL_MS);
    if (watch_fallback_interval_ms == 0)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "`shared_catalog.watch_fallback_interval_ms` must be positive");

    std::shared_ptr<CatalogNode> created(new CatalogNode(
        global_context, std::move(root), std::move(node_id), reader_position_update_interval_ms, gc_leader_eligible, scheduler_eligible,
        gc_settings, self_cleanup_interval_ms, watch_fallback_interval_ms));
    created->not_gc_leader_reason = not_gc_leader_reason;
    if (!gc_leader_eligible)
        LOG_INFO(created->log, "This node is not a candidate for the GC leader: {}", not_gc_leader_reason);
    instance = created;
    if (gc_leader_eligible && global_context->getApplicationType() == Context::ApplicationType::SERVER)
        global_context->holdSharedCatalogNode(created);
    return created;
}

String CatalogNode::rootFromConfig(const ContextPtr & context)
{
    String root = context->getGlobalContext()->getConfigRefSlow().getString("shared_catalog.root", "/clickhouse/scmt");
    if (root.empty() || root.front() != '/')
    {
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Invalid `shared_catalog.root` ('{}'): path must begin with `/`; an auxiliary ZooKeeper is not supported (one server serves one Keeper cluster)",
            root);
    }
    if (root.back() == '/')
    {
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Invalid `shared_catalog.root` ('{}'): path must not end with `/`",
            root);
    }
    return root;
}

zkutil::ZooKeeperPtr CatalogNode::getZooKeeper() const
{
    return global_context->getZooKeeper();
}

ZooKeeperWithFaultInjectionPtr CatalogNode::getZooKeeperWithFaultInjection(
    const ContextPtr & query_context, const String & name, LoggerPtr logger, bool is_insert) const
{
    return makeCatalogZooKeeper(query_context ? query_context : global_context, getZooKeeper(), name, std::move(logger), is_insert);
}

std::optional<CatalogNode::LastGcRound> CatalogNode::lastGcRound() const
{
    std::lock_guard lock(last_gc_round_mutex);
    return last_gc_round;
}

void CatalogNode::recordGcRound(const GarbageCollectorRoundStats & stats)
{
    std::lock_guard lock(last_gc_round_mutex);
    last_gc_round = LastGcRound{stats, std::time(nullptr)};
    gc_latched.changeTo(stats.latched);
}

GarbageCollectorRoundStats CatalogNode::runGarbageCollection()
{
    if (!garbage_collector)
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
            "The catalog node `{}` is not eligible as the GC leader: {}", node_registry.nodeId(), not_gc_leader_reason);
    /// A zombie stops all catalog work (protocol section 11.1).
    checkNotZombie();
    auto stats = garbage_collector->runRound();
    recordGcRound(stats);
    if (!stats.leader)
        throw Exception(ErrorCodes::NOT_A_LEADER, "The catalog node `{}` is not the GC leader", node_registry.nodeId());
    return stats;
}

void CatalogNode::runBackgroundGarbageCollection()
{
    auto component_guard = Coordination::setCurrentComponent("SharedCatalog::GarbageCollector");
    bool backlog = false;
    try
    {
        if (!zombie.load())
        {
            auto stats = garbage_collector->runRound(/*skip_unchanged_tables=*/ true);
            backlog = stats.shouldRunNextRoundImmediately();
            recordGcRound(stats);
        }
    }
    catch (...)
    {
        /// The next round starts over: every step reads the state before it writes.
        if (garbage_collector->isStopRequested())
            LOG_INFO(log, "The GC round ended early: {}", getCurrentExceptionMessage(/*with_stacktrace=*/ false));
        else
            tryLogCurrentException(log, "GC round failed");
    }
    /// Continue a bounded pass immediately after progress; a pass that only failed waits for the normal interval.
    if (backlog)
        gc_task->schedule();
    else
        gc_task->scheduleAfter(garbage_collector->getSettings().interval_ms);
}

OwnerSelfCleanupStats CatalogNode::runSelfCleanup()
{
    /// A zombie stops all catalog work (protocol section 11.1).
    checkNotZombie();
    return self_cleanup->run();
}

void CatalogNode::runBackgroundSelfCleanup()
{
    auto component_guard = Coordination::setCurrentComponent("SharedCatalog::OwnerSelfCleanup");
    try
    {
        if (!zombie.load())
            self_cleanup->run();
    }
    catch (...)
    {
        /// The next pass starts over: it reads every record before it writes.
        tryLogCurrentException(log, "Self-cleanup failed");
    }
    if (self_cleanup_interval_ms > 0)
        self_cleanup_task->scheduleAfter(self_cleanup_interval_ms);
}

void CatalogNode::checkNotZombie() const
{
    if (zombie.load())
        throw Exception(ErrorCodes::ABORTED,
            "The catalog node `{}` lost its node record to another process: this process is a zombie and does no catalog work",
            node_registry.nodeId());
}

void CatalogNode::heartbeat()
{
    if (zombie.load())
        return;
    /// The node looks dead to the others while its process goes on (the leases of its merge claims expire, work item
    /// `P2.3`); for tests.
    bool skip = false;
    fiu_do_on(FailPoints::scmt_node_heartbeat_skip, { skip = true; });
    if (skip)
    {
        heartbeat_task->scheduleAfter(HEARTBEAT_INTERVAL_MS);
        return;
    }
    auto component_guard = Coordination::setCurrentComponent("SharedCatalog::CatalogNodeHeartbeat");
    try
    {
        auto getter = [this]()
        {
            return getZooKeeperWithFaultInjection(nullptr, "CatalogNodeHeartbeat", log);
        };
        node_registry.heartbeat(getter);
    }
    catch (const Exception & e)
    {
        if (e.code() == ErrorCodes::ABORTED)
        {
            const auto reason = node_registry.zombieReason();
            zombie_reason.store(reason == ZombieReason::None ? ZombieReason::TakenOver : reason);
            zombie.store(true);
            LOG_ERROR(log, "{}", e.message());
            global_context->onSharedCatalogNodeZombie();
            return;
        }
        /// A Keeper error: the next heartbeat retries. Liveness is hygiene, not safety (protocol section 8.4).
        tryLogCurrentException(log, "Cannot write the heartbeat of the catalog node");
    }
    heartbeat_task->scheduleAfter(HEARTBEAT_INTERVAL_MS);
}

CatalogNode::ZooKeeperGetter makeCatalogZooKeeperGetter(
    const std::shared_ptr<CatalogNode> & node, const ContextPtr & context, const String & name, const LoggerPtr & log)
{
    auto faulty_zookeeper = node->getZooKeeperWithFaultInjection(context, name, log, /*is_insert=*/ false);
    return [faulty_zookeeper, node]
    {
        /// A fault, injected or real, drops the session of the wrapper: continue with the current one of the server.
        if (faulty_zookeeper->expired())
            faulty_zookeeper->setKeeper(node->getZooKeeper());
        return faulty_zookeeper;
    };
}

}
