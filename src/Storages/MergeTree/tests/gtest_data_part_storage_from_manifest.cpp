/// The read side of the manifest part storage (design `clickhouse-on-ceph.md`, section 5.3, work item
/// `P1.6`): files are read through the manifest and the object storage, small files are served from the
/// manifest itself. The test uses the plain manifest layout of `P1.5` over an in-memory object store
/// and `LocalObjectStorage` on a temporary directory for the blobs, so reads go through the real
/// `IObjectStorage::readObject` path.

#include <gtest/gtest.h>

#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/SetWithMemoryTracking.h>
#include <base/scope_guard.h>
#include <Common/ZooKeeper/ZooKeeperArgs.h>
#include <Core/UUID.h>
#include <IO/WriteBufferFromFileBase.h>
#include <IO/WriteHelpers.h>
#include <Storages/MergeTree/SharedCatalog/CatalogPaths.h>
#include <IO/ReadBufferFromFileBase.h>
#include <IO/ReadHelpers.h>
#include <Disks/DiskObjectStorage/ObjectStorages/Local/LocalObjectStorage.h>
#include <Storages/MergeTree/DataPartStorageFromManifest.h>
#include <Storages/MergeTree/MergeTreeDataPartType.h>
#include <Storages/MergeTree/SharedCatalog/PartManifestStorePlain.h>

#include <algorithm>
#include <atomic>
#include <map>
#include <optional>
#include <filesystem>
#include <fstream>
#include <set>
#include <sstream>
#include <thread>

using namespace DB;
using namespace DB::SharedCatalog;

namespace DB::ErrorCodes
{
    extern const int FILE_DOESNT_EXIST;
    extern const int CORRUPTED_DATA;
    extern const int INVALID_CONFIG_PARAMETER;
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
    extern const int CANNOT_READ_ALL_DATA;
}

namespace
{

class MemoryObjectStore : public IPlainObjectStore
{
public:
    std::map<String, String> objects;

    bool putIfAbsent(const String & key, const String & bytes) override { return objects.emplace(key, bytes).second; }

    std::optional<String> get(const String & key) override
    {
        auto it = objects.find(key);
        if (it == objects.end())
            return std::nullopt;
        return it->second;
    }

    String getRange(const String & key, UInt64 offset, UInt64 length) override
    {
        auto it = objects.find(key);
        if (it == objects.end())
            throw Exception(ErrorCodes::FILE_DOESNT_EXIST, "No object {}", key);
        if (offset > it->second.size() || length > it->second.size() - offset)
            throw Exception(ErrorCodes::CANNOT_READ_ALL_DATA, "Range is outside of {}", key);
        return it->second.substr(offset, length);
    }

    std::optional<UInt64> size(const String & key) override
    {
        auto it = objects.find(key);
        if (it == objects.end())
            return std::nullopt;
        return it->second.size();
    }

    bool remove(const String & key) override { return objects.erase(key) > 0; }
};

int errorCodeOf(const std::function<void()> & f)
{
    try
    {
        f();
    }
    catch (const Exception & e)
    {
        return e.code();
    }
    return 0;
}

const String KEY = "manifests/11111111-1111-1111-1111-111111111111/22222222-2222-2222-2222-222222222222";

String readToString(std::unique_ptr<ReadBufferFromFileBase> buf)
{
    String result;
    readStringUntilEOF(result, *buf);
    return result;
}

class DataPartStorageFromManifestTest : public testing::Test
{
protected:
    std::filesystem::path blobs_root;
    ObjectStoragePtr object_storage;
    std::shared_ptr<PartManifestStorePlain> manifest_store;

    /// The blob keys the fixture writes into the object storage, with their contents.
    std::map<String, String> blobs;

    PartManifest manifest;

    void SetUp() override
    {
        blobs_root = std::filesystem::temp_directory_path()
            / ("data_part_storage_from_manifest_" + std::to_string(::getpid()));
        std::filesystem::remove_all(blobs_root);
        std::filesystem::create_directories(blobs_root);
        object_storage = std::make_shared<LocalObjectStorage>(LocalObjectStorageSettings("test_disk", blobs_root.string(), false));
        manifest_store = std::make_shared<PartManifestStorePlain>(std::make_shared<MemoryObjectStore>());

        putBlob("b1/rand0", "column data\n");
        putBlob("b1/rand0-marks", "marks\n");
        putBlob("b1/proj", "projection data\n");
        putBlob("b1/projm", "projection marks\n");
        putBlob("b1/proj-columns", "projection columns\n");

        manifest.files["x.bin"] = {"b1/rand0", "", blobs["b1/rand0"].size()};
        manifest.files["x.mrk3"] = {"b1/rand0-marks", "", blobs["b1/rand0-marks"].size()};
        manifest.projection_files["proj1"]["data.bin"] = {"b1/proj", "", blobs["b1/proj"].size()};
        manifest.projection_files["proj1"]["data.mrk3"] = {"b1/projm", "", blobs["b1/projm"].size()};
        manifest.projection_files["proj1"]["columns.txt"] = {"b1/proj-columns", "", blobs["b1/proj-columns"].size()};
        manifest.small_files["columns.txt"] = "columns format version: 1\n1 columns:\n`x` UInt64\n";
        manifest.small_files["count.txt"] = "7";
        manifest.small_files["checksums.txt"] = String("binary\0checksums\xff", 17);
        manifest.small_files["empty.txt"] = "";

        ASSERT_TRUE(manifest_store->create(KEY, manifest));
    }

    void TearDown() override
    {
        std::filesystem::remove_all(blobs_root);
    }

    void putBlob(const String & key, const String & contents)
    {
        auto path = blobs_root / key;
        std::filesystem::create_directories(path.parent_path());
        std::ofstream out(path, std::ios::binary);
        out << contents;
        blobs[key] = contents;
    }

    std::shared_ptr<DataPartStorageFromManifest> storage()
    {
        return std::make_shared<DataPartStorageFromManifest>("data/db/table", "all_1_2_1", manifest_store, KEY, object_storage);
    }
};

}

TEST_F(DataPartStorageFromManifestTest, StorageType)
{
    EXPECT_EQ(storage()->getType(), MergeTreeDataPartStorageType::FromManifest);
    MergeTreeDataPartStorageType parsed;
    parsed.fromString("FromManifest");
    EXPECT_EQ(parsed, MergeTreeDataPartStorageType::FromManifest);
    EXPECT_EQ(MergeTreeDataPartStorageType(MergeTreeDataPartStorageType::FromManifest).toString(), "FromManifest");
}

/// Reads go to the object storage of the disk whatever namespace the reference has (work item `P3.1`).
TEST_F(DataPartStorageFromManifestTest, BlobInAnotherNamespace)
{
    const auto load = [&](const PartManifest & changed)
    {
        const String key = KEY + "-" + std::to_string(blobs.size());
        manifest_store->remove(key);
        manifest_store->create(key, changed);
        DataPartStorageFromManifest("data/db/table", "all_1_2_1", manifest_store, key, object_storage);
    };
    EXPECT_EQ(errorCodeOf([&] { load(manifest); }), 0);
    auto changed = manifest;
    changed.files.at("x.mrk3").blob_namespace = "data-pool/tenant";
    EXPECT_EQ(errorCodeOf([&] { load(changed); }), ErrorCodes::INVALID_CONFIG_PARAMETER);
    changed = manifest;
    changed.projection_files.at("proj1").at("data.bin").blob_namespace = "data-pool/tenant";
    EXPECT_EQ(errorCodeOf([&] { load(changed); }), ErrorCodes::INVALID_CONFIG_PARAMETER);
}

TEST_F(DataPartStorageFromManifestTest, FileExistenceAndSizes)
{
    auto s = storage();
    EXPECT_EQ(s->getDiskName(), "test_disk");
    EXPECT_TRUE(s->exists());
    EXPECT_TRUE(s->existsFile("x.bin"));
    EXPECT_TRUE(s->existsFile("columns.txt"));
    EXPECT_TRUE(s->existsFile("empty.txt"));
    EXPECT_FALSE(s->existsFile("missing.txt"));

    EXPECT_EQ(s->getFileSize("x.bin"), blobs["b1/rand0"].size());
    EXPECT_EQ(s->getFileSize("columns.txt"), manifest.small_files.at("columns.txt").size());
    EXPECT_EQ(s->getFileSize("empty.txt"), 0u);
    EXPECT_EQ(errorCodeOf([&] { s->getFileSize("missing.txt"); }), ErrorCodes::FILE_DOESNT_EXIST);

    EXPECT_TRUE(s->existsDirectory("proj1.proj"));
    EXPECT_FALSE(s->existsDirectory("proj2.proj"));
    EXPECT_FALSE(s->existsDirectory("x.bin"));
    EXPECT_FALSE(s->existsDirectory("columns.txt"));

    EXPECT_EQ(s->getRemotePaths("x.bin"), std::vector<std::string>{"b1/rand0"});
    EXPECT_TRUE(s->getRemotePaths("columns.txt").empty());
    EXPECT_TRUE(s->getRemotePaths("missing.txt").empty());

    UInt64 total = blobs["b1/rand0"].size() + blobs["b1/rand0-marks"].size()
        + manifest.small_files.at("columns.txt").size() + manifest.small_files.at("count.txt").size()
        + manifest.small_files.at("checksums.txt").size();
    /// The size of a part includes its projections, as that of a directory on a disk.
    const UInt64 total_of_projection = blobs["b1/proj"].size() + blobs["b1/projm"].size() + blobs["b1/proj-columns"].size();
    EXPECT_EQ(s->calculateTotalSizeOnDisk(), total + total_of_projection);
    EXPECT_EQ(s->getProjection("proj1.proj")->calculateTotalSizeOnDisk(), total_of_projection);

    EXPECT_EQ(s->getUniqueId(), KEY);
}

TEST_F(DataPartStorageFromManifestTest, Iterate)
{
    auto s = storage();
    std::map<String, bool> entries;
    for (auto it = s->iterate(); it->isValid(); it->next())
        entries[it->name()] = it->isFile();

    EXPECT_EQ(entries.size(), 7u);
    EXPECT_EQ(entries["x.bin"], true);
    EXPECT_EQ(entries["x.mrk3"], true);
    EXPECT_EQ(entries["columns.txt"], true);
    EXPECT_EQ(entries["count.txt"], true);
    EXPECT_EQ(entries["checksums.txt"], true);
    EXPECT_EQ(entries["empty.txt"], true);
    EXPECT_EQ(entries["proj1.proj"], false);

    for (auto it = s->iterate(); it->isValid(); it->next())
        EXPECT_EQ(it->path(), "data/db/table/all_1_2_1/" + it->name());
}

TEST_F(DataPartStorageFromManifestTest, ReadBlobThroughObjectStorage)
{
    auto s = storage();
    EXPECT_EQ(readToString(s->readFile("x.bin", ReadSettings{}, std::nullopt)), blobs["b1/rand0"]);

    /// A seek on the blob read buffer: the middle of the file is served from the same object.
    auto buf = s->readFile("x.bin", ReadSettings{}, std::nullopt);
    buf->seek(7, SEEK_SET);
    String rest;
    readStringUntilEOF(rest, *buf);
    EXPECT_EQ(rest, blobs["b1/rand0"].substr(7));

    EXPECT_EQ(readToString(s->readFile("x.mrk3", ReadSettings{}, std::nullopt)), blobs["b1/rand0-marks"]);
}

TEST_F(DataPartStorageFromManifestTest, ReadSmallFilesFromManifest)
{
    auto s = storage();
    EXPECT_EQ(readToString(s->readFile("columns.txt", ReadSettings{}, std::nullopt)), manifest.small_files.at("columns.txt"));
    EXPECT_EQ(readToString(s->readFile("count.txt", ReadSettings{}, std::nullopt)), "7");
    EXPECT_EQ(readToString(s->readFile("checksums.txt", ReadSettings{}, std::nullopt)), manifest.small_files.at("checksums.txt"));
    EXPECT_EQ(readToString(s->readFile("empty.txt", ReadSettings{}, std::nullopt)), "");
    EXPECT_EQ(s->readFileIfExists("missing.txt", ReadSettings{}, std::nullopt), nullptr);

    /// Seeking works on small files too.
    auto buf = s->readFile("columns.txt", ReadSettings{}, std::nullopt);
    buf->seek(9, SEEK_SET);
    String rest;
    readStringUntilEOF(rest, *buf);
    EXPECT_EQ(rest, manifest.small_files.at("columns.txt").substr(9));
}

TEST_F(DataPartStorageFromManifestTest, ProjectionView)
{
    auto s = storage();
    auto projection = s->getProjection("proj1.proj");
    EXPECT_TRUE(projection->exists());
    EXPECT_TRUE(projection->existsFile("data.bin"));
    EXPECT_FALSE(projection->existsFile("x.bin"));
    EXPECT_FALSE(projection->existsDirectory("proj1.proj"));
    EXPECT_EQ(projection->getFileSize("data.bin"), blobs["b1/proj"].size());
    EXPECT_EQ(readToString(projection->readFile("data.bin", ReadSettings{}, std::nullopt)), blobs["b1/proj"]);
    EXPECT_EQ(readToString(projection->readFile("columns.txt", ReadSettings{}, std::nullopt)), blobs["b1/proj-columns"]);
    EXPECT_EQ(projection->getRelativePath(), "data/db/table/all_1_2_1/proj1.proj");

    EXPECT_EQ(errorCodeOf([&] { s->getProjection("proj2.proj"); }), ErrorCodes::FILE_DOESNT_EXIST);
#ifndef DEBUG_OR_SANITIZER_BUILD
    /// `LOGICAL_ERROR` aborts in debug and sanitizer builds; check the exception only in Release.
    EXPECT_EQ(errorCodeOf([&] { s->getProjection("data.bin"); }), ErrorCodes::LOGICAL_ERROR);
#endif
}

TEST_F(DataPartStorageFromManifestTest, ManifestIsValidatedAtConstruction)
{
    EXPECT_EQ(errorCodeOf([&] {
        DataPartStorageFromManifest("data/db/table", "all_1_2_1", manifest_store, "manifests/no/such-key", object_storage);
    }), ErrorCodes::FILE_DOESNT_EXIST);

    auto objects = std::make_shared<MemoryObjectStore>();
    objects->objects[KEY] = String(100, 'x');
    auto broken_store = std::make_shared<PartManifestStorePlain>(objects);
    EXPECT_EQ(errorCodeOf([&] {
        DataPartStorageFromManifest("data/db/table", "all_1_2_1", broken_store, KEY, object_storage);
    }), ErrorCodes::CORRUPTED_DATA);
}

TEST_F(DataPartStorageFromManifestTest, ReadOnlyMethods)
{
    auto s = storage();
    WriteSettings write_settings;
    EXPECT_EQ(errorCodeOf([&] { s->writeFile("new.bin", 1024, WriteMode::Rewrite, write_settings); }), ErrorCodes::NOT_IMPLEMENTED);
    EXPECT_EQ(errorCodeOf([&] { s->createFile("new.bin"); }), ErrorCodes::NOT_IMPLEMENTED);
#ifndef DEBUG_OR_SANITIZER_BUILD
    /// `LOGICAL_ERROR` aborts in debug and sanitizer builds; check the exceptions only in Release.
    EXPECT_EQ(errorCodeOf([&] { s->removeFile("x.bin"); }), ErrorCodes::LOGICAL_ERROR);
    EXPECT_EQ(errorCodeOf([&] { s->removeRecursive(); }), ErrorCodes::LOGICAL_ERROR);
    EXPECT_EQ(errorCodeOf([&] {
        s->remove([](void) { return CanRemoveDescription{true, {}}; }, MergeTreeDataPartChecksums{}, {}, false, nullptr);
    }), ErrorCodes::LOGICAL_ERROR);
#endif
    EXPECT_TRUE(s->isReadonly());
    EXPECT_FALSE(s->hasActiveTransaction());
    EXPECT_FALSE(s->hasSharedTransaction());

    /// "Renaming" a temporary part to its final name is a no-op (design section 5.3).
    s->rename("data/db/table", "all_1_2_5", nullptr, false, false);
    EXPECT_EQ(s->getRelativePath(), "data/db/table/all_1_2_5");
    EXPECT_EQ(readToString(s->readFile("x.bin", ReadSettings{}, std::nullopt)), blobs["b1/rand0"]);
}

namespace
{
class ManifestWriterTest : public DataPartStorageFromManifestTest
{
protected:
    zkutil::ZooKeeper::Ptr keeper;
    NodeRegistry registry{"/scmt", "writer", "process", "host", "insert"};
    std::shared_ptr<ICatalogMetaStore> meta;
    UUID table = UUIDHelpers::generateV4();
    UUID part = UUIDHelpers::generateV4();

    void SetUp() override
    {
        DataPartStorageFromManifestTest::SetUp();
        zkutil::ZooKeeperArgs args;
        args.implementation = "testkeeper";
        keeper = zkutil::ZooKeeper::createWithoutKillingPreviousSessions(args);
        keeper->createAncestors("/scmt/nodes/writer");
        keeper->createAncestors("/scmt/blobsets/placeholder");
        registry.start(*keeper);
        meta = createPlainCatalogMetaStore(object_storage, "catalog");
        manifest_store = std::make_shared<PartManifestStorePlain>(meta);
    }

    Blobset intent()
    {
        return Blobset::create(*keeper, "/scmt", registry, table, "insert", "local", "");
    }

    DataPartStorageFromManifest writer(const Blobset & attempt)
    {
        return DataPartStorageFromManifest("table", "tmp", manifest_store, BlobsetJournal(attempt, meta), part, object_storage);
    }

    static void write(IDataPartStorage & storage, const String & name, const String & bytes)
    {
        auto out = storage.writeFile(name, 32, WriteMode::Rewrite, {});
        out->write(bytes.data(), bytes.size());
        out->finalize();
    }
};
}

TEST_F(ManifestWriterTest, IntentRollback)
{
    registry.remove(*keeper);
    EXPECT_THROW(intent(), Coordination::Exception);
    EXPECT_TRUE(keeper->getChildren("/scmt/blobsets").empty());
}

TEST_F(ManifestWriterTest, RoundTrip)
{
    auto attempt = intent();
    auto blobset_path = CatalogPaths::blobsetPath("/scmt", attempt.id());
    EXPECT_TRUE(keeper->getChildren(blobset_path + "/refs").empty());
    EXPECT_TRUE(keeper->exists(CatalogPaths::nodeAttemptPath("/scmt", registry.nodeId(), attempt.id())));

    auto output = writer(attempt);
    output.createDirectories();
    write(output, "x.bin", "column");
    write(output, "count.txt", "1");
    auto projection_output = output.getProjectionNoInitialize("p.proj");
    ASSERT_FALSE(projection_output->exists());
    projection_output->createDirectories();
    write(*projection_output, "x.bin", "projection");
    output.precommitTransaction();
    output.commitTransaction();
    output.rename("table", "all_1_1_0", {}, false, false);
    const auto key = attempt.manifestKey(part);
    auto saved = manifest_store->read(key);
    ASSERT_EQ(saved.small_files.at("count.txt"), "1");
    auto col = saved.files.at("x.bin");
    auto proj = saved.projection_files.at("p").at("x.bin");
    EXPECT_NE(col.blob_key, proj.blob_key);
    EXPECT_TRUE(col.blob_key.starts_with(toString(attempt.id()) + "/"));
    EXPECT_EQ(col.size, 6);
    EXPECT_EQ(proj.size, 10);
    /// The value of each entry is the catalog root, for the orphan scan.
    const auto journal = meta->mapRead(attempt.journalKey(), {});
    EXPECT_EQ(journal.size(), BlobsetJournal::FIRST_BLOCK_SIZE + 1);
    for (const auto & name : {col.blob_key, proj.blob_key, key})
        EXPECT_TRUE(journal.contains(name)) << name;
    for (const auto & [name, value] : journal)
        EXPECT_EQ(value, attempt.catalogRoot()) << name;
    DataPartStorageFromManifest reader("table", "all_1_1_0", manifest_store, key, object_storage);
    EXPECT_EQ(readToString(reader.readFile("x.bin", {}, {})), "column");
    EXPECT_EQ(readToString(reader.getProjection("p.proj")->readFile("x.bin", {}, {})), "projection");
}

/// A mutation reuses the files it does not change (work item `P2.6`, design section 5.6): the new manifest refers to the blobs
/// of the source part, and names their blobsets for the references of the commit.
TEST_F(ManifestWriterTest, ReusesBlobsOfAnotherPart)
{
    const auto source_attempt = intent();
    {
        auto output = writer(source_attempt);
        output.createDirectories();
        write(output, "x.bin", "column");
        write(output, "y.bin", "old");
        write(output, "count.txt", "1");
        auto projection_output = output.getProjectionNoInitialize("p.proj");
        projection_output->createDirectories();
        write(*projection_output, "x.bin", "projection");
        output.commitTransaction();
    }
    const auto source_key = source_attempt.manifestKey(part);
    DataPartStorageFromManifest source("table", "all_1_1_0", manifest_store, source_key, object_storage);
    const auto source_manifest = manifest_store->read(source_key);

    const auto attempt = intent();
    part = UUIDHelpers::generateV4();
    auto output = writer(attempt);
    output.createDirectories();
    output.createHardLinkFrom(source, "x.bin", "x.bin");
    output.createHardLinkFrom(source, "count.txt", "count.txt");
    auto projection_output = output.getProjectionNoInitialize("p.proj");
    projection_output->createDirectories();
    projection_output->createHardLinkFrom(*source.getProjection("p.proj"), "x.bin", "x.bin");
    /// `MutateTask` calls it after each reused projection: the manifest stays writable.
    output.checkpointTransaction();
    write(output, "y.bin", "new");
    EXPECT_THROW(output.createHardLinkFrom(source, "missing.bin", "missing.bin"), DB::Exception);
    output.commitTransaction();

    const auto saved = manifest_store->read(attempt.manifestKey(part));
    EXPECT_EQ(saved.files.at("x.bin"), source_manifest.files.at("x.bin"));
    EXPECT_EQ(saved.projection_files.at("p").at("x.bin"), source_manifest.projection_files.at("p").at("x.bin"));
    EXPECT_EQ(saved.small_files.at("count.txt"), "1");
    EXPECT_TRUE(saved.files.at("y.bin").blob_key.starts_with(toString(attempt.id()) + "/"));

    VectorWithMemoryTracking<UUID> expected{source_attempt.id(), attempt.id()};
    if (expected[1] < expected[0])
        std::swap(expected[0], expected[1]);
    EXPECT_EQ(output.getReferencedBlobsets(), expected);
    EXPECT_EQ(source.getReferencedBlobsets(), VectorWithMemoryTracking<UUID>{source_attempt.id()});

    /// Only the written blob and the manifest belong to the blobset of the mutation.
    const auto journal = meta->mapRead(attempt.journalKey(), {});
    EXPECT_TRUE(journal.contains(saved.files.at("y.bin").blob_key));
    EXPECT_TRUE(journal.contains(attempt.manifestKey(part)));
    EXPECT_FALSE(journal.contains(saved.files.at("x.bin").blob_key));

    DataPartStorageFromManifest reader("table", "all_1_1_0_5", manifest_store, attempt.manifestKey(part), object_storage);
    EXPECT_EQ(readToString(reader.readFile("x.bin", {}, {})), "column");
    EXPECT_EQ(readToString(reader.readFile("y.bin", {}, {})), "new");
    EXPECT_EQ(readToString(reader.getProjection("p.proj")->readFile("x.bin", {}, {})), "projection");
}

namespace
{
/// Counts the writes to the journals, and checks at the start of the write of every other object of a blobset that its key is in the
/// journal on the disk: wherever a writer stops, the journal names all objects that exist.
class JournalCheckingObjectStorage final : public LocalObjectStorage
{
public:
    explicit JournalCheckingObjectStorage(const std::filesystem::path & root)
        : LocalObjectStorage(LocalObjectStorageSettings("checking_disk", root.string(), false))
        , reader(createPlainCatalogMetaStore(std::make_shared<LocalObjectStorage>(LocalObjectStorageSettings("reading_disk", root.string(), false)), "catalog"))
    {
    }

    std::unique_ptr<WriteBufferFromFileBase> writeObject(
        const StoredObject & object, WriteMode mode, std::optional<ObjectAttributes> attributes, size_t buf_size, const WriteSettings & settings) override
    {
        /// The objects of the meta store are below its prefix; the key of a blob is `<blobset>/<random>`.
        String key = object.remote_path;
        if (const auto meta_pos = key.find("catalog/meta/"); meta_pos != String::npos)
            key = key.substr(meta_pos + strlen("catalog/meta/"));

        if (key.starts_with("journals/"))
            ++journal_writes;
        else
        {
            const String blobset = key.starts_with("manifests/") ? key.substr(strlen("manifests/"), 36) : key.substr(0, 36);
            ++object_writes;
            if (!reader->mapRead("journals/" + blobset, VectorWithMemoryTracking<String>{key}).contains(key))
                ++unrecorded_writes;
        }
        return LocalObjectStorage::writeObject(object, mode, std::move(attributes), buf_size, settings);
    }

    std::atomic<size_t> journal_writes = 0;
    std::atomic<size_t> object_writes = 0;
    std::atomic<size_t> unrecorded_writes = 0;

private:
    std::shared_ptr<ICatalogMetaStore> reader;
};
}

TEST_F(ManifestWriterTest, JournalWritesOfAPart)
{
    /// An insert of a few columns, a wide part with about 100 columns, and a part with thousands of files.
    for (const auto & [files, max_journal_writes] : {std::pair<size_t, size_t>{6, 1}, {206, 5}, {3000, 11}})
    {
        SCOPED_TRACE(files);
        auto storage = std::make_shared<JournalCheckingObjectStorage>(blobs_root);
        object_storage = storage;
        meta = createPlainCatalogMetaStore(storage, "catalog");
        manifest_store = std::make_shared<PartManifestStorePlain>(meta);
        part = UUIDHelpers::generateV4();

        const auto attempt = intent();
        auto output = writer(attempt);
        output.createDirectories();
        for (size_t i = 0; i < files; ++i)
            write(output, fmt::format("c{}.bin", i), "column");
        write(output, "count.txt", "1");
        output.commitTransaction();

        EXPECT_EQ(storage->object_writes, files + 1);
        EXPECT_EQ(storage->unrecorded_writes, 0);
        EXPECT_LE(storage->journal_writes, max_journal_writes);

        SetWithMemoryTracking<String> blob_keys;
        for (const auto & [_, ref] : manifest_store->read(attempt.manifestKey(part)).files)
            blob_keys.insert(ref.blob_key);
        EXPECT_EQ(blob_keys.size(), files);
        /// At most as many unused keys as used ones, except for the first block.
        EXPECT_LE(meta->mapRead(attempt.journalKey(), {}).size(), 2 * files + BlobsetJournal::FIRST_BLOCK_SIZE + 1);
    }
}

/// The parts of one attempt (an insert into many partitions) share the journal: a part does not cost a write either.
TEST_F(ManifestWriterTest, JournalWritesOfManyParts)
{
    auto storage = std::make_shared<JournalCheckingObjectStorage>(blobs_root);
    object_storage = storage;
    meta = createPlainCatalogMetaStore(storage, "catalog");
    manifest_store = std::make_shared<PartManifestStorePlain>(meta);

    constexpr size_t parts = 100;
    constexpr size_t files = 6;
    const BlobsetJournal journal(intent(), meta);
    VectorWithMemoryTracking<UUID> part_uuids;
    for (size_t i = 0; i < parts; ++i)
        journal.expectManifest(part_uuids.emplace_back(UUIDHelpers::generateV4()));
    for (const auto & part_uuid : part_uuids)
    {
        DataPartStorageFromManifest output("table", "tmp", manifest_store, journal, part_uuid, object_storage);
        output.createDirectories();
        for (size_t i = 0; i < files; ++i)
            write(output, fmt::format("c{}.bin", i), "column");
        output.commitTransaction();
    }
    EXPECT_EQ(storage->object_writes, parts * (files + 1));
    EXPECT_EQ(storage->unrecorded_writes, 0);
    EXPECT_LE(storage->journal_writes, 7);

    /// A part that nobody announced has its manifest recorded too.
    const String unexpected = journal.recordManifest(UUIDHelpers::generateV4());
    EXPECT_TRUE(meta->mapRead(journal.blobset().journalKey(), {}).contains(unexpected));
}

/// Several threads write files of the same part.
TEST_F(ManifestWriterTest, JournalOfConcurrentWriters)
{
    auto storage = std::make_shared<JournalCheckingObjectStorage>(blobs_root);
    meta = createPlainCatalogMetaStore(storage, "catalog");
    const auto attempt = intent();
    const BlobsetJournal journal(attempt, meta);
    constexpr size_t threads = 8;
    constexpr size_t files = 100;
    std::vector<std::vector<String>> keys(threads);
    {
        std::vector<std::thread> writers;
        for (auto & keys_of_thread : keys)
            writers.emplace_back([copy = journal, &keys_of_thread]
            {
                for (size_t i = 0; i < files; ++i)
                    keys_of_thread.push_back(copy.allocateBlob());
            });
        for (auto & thread : writers)
            thread.join();
    }
    const auto entries = meta->mapRead(attempt.journalKey(), {});
    std::set<String> unique;
    for (const auto & keys_of_thread : keys)
        for (const auto & key : keys_of_thread)
        {
            EXPECT_TRUE(entries.contains(key));
            EXPECT_TRUE(unique.insert(key).second) << "The key " << key << " was returned twice";
        }
    EXPECT_EQ(unique.size(), threads * files);
    EXPECT_LE(storage->journal_writes, 7);
}

/// A merge or a mutation that calculates a projection again writes it as temporary projections, one per block, and merges them
/// until one is left, which gets the name of the projection (`MergeProjectionPartsTask`, work item `P5.1`). Only that one is in the
/// manifest. The objects of the others stay in the journal, so GC deletes them with the blobset.
TEST_F(ManifestWriterTest, TemporaryProjections)
{
    const auto attempt = intent();
    auto output = writer(attempt);
    output.createDirectories();
    write(output, "x.bin", "column");
    write(output, "count.txt", "3");

    const auto write_temporary = [&](const String & name, const String & bytes)
    {
        auto storage = output.getProjectionNoInitialize(name + ".tmp_proj", false);
        EXPECT_FALSE(storage->exists());
        storage->createDirectories();
        write(*storage, "k.bin", bytes);
        /// Unlike those of a part, the small files of a projection are objects.
        write(*storage, "count.txt", "1");
        /// `MergeProjectionPartsTask` commits every temporary projection: the manifest stays writable.
        storage->precommitTransaction();
        storage->commitTransaction();
        return storage;
    };

    auto first = write_temporary("p_0", "first");
    auto second = write_temporary("p_1", "second");
    EXPECT_EQ(readToString(first->readFile("k.bin", {}, {})), "first");
    EXPECT_TRUE(output.existsDirectory("p_0.tmp_proj"));
    EXPECT_FALSE(output.existsDirectory("p_0.proj"));
    EXPECT_FALSE(output.existsDirectory("p.proj"));
    /// Temporary projections are not a part of the contents: a mutation does not reuse them, and `CHECK TABLE` does not read them.
    for (auto it = output.iterate(); it->isValid(); it->next())
        EXPECT_TRUE(it->isFile()) << it->name();

    auto merged = write_temporary("p_2", "firstsecond");
    merged->rename(output.getRelativePath(), "p.proj", nullptr, true, false);
    EXPECT_EQ(merged->getPartDirectory(), "p.proj");
    EXPECT_FALSE(output.existsDirectory("p_2.tmp_proj"));
    ASSERT_TRUE(output.existsDirectory("p.proj"));
    /// The renamed storage writes to the projection it is now.
    write(*merged, "late.bin", "late");

    output.precommitTransaction();
    output.commitTransaction();

    const auto saved = manifest_store->read(attempt.manifestKey(part));
    ASSERT_EQ(saved.projection_files.size(), 1);
    const auto & files = saved.projection_files.at("p");
    EXPECT_EQ(files.size(), 3);
    EXPECT_EQ(files.at("k.bin").size, std::string_view("firstsecond").size());
    EXPECT_TRUE(files.contains("count.txt"));
    EXPECT_TRUE(files.contains("late.bin"));

    DataPartStorageFromManifest reader("table", "all_1_1_0", manifest_store, attempt.manifestKey(part), object_storage);
    EXPECT_EQ(readToString(reader.getProjection("p.proj")->readFile("k.bin", {}, {})), "firstsecond");
    EXPECT_EQ(errorCodeOf([&] { reader.getProjection("p_0.tmp_proj"); }), ErrorCodes::FILE_DOESNT_EXIST);

    const auto journal = meta->mapRead(attempt.journalKey(), {});
    for (const auto & storage : {first, second})
        for (const auto & key : storage->getRemotePaths("k.bin"))
        {
            EXPECT_TRUE(journal.contains(key)) << key;
            EXPECT_TRUE(object_storage->exists(StoredObject(key))) << key;
        }
}

#ifndef DEBUG_OR_SANITIZER_BUILD
/// A projection that is not written to the end cannot get into a manifest, under its temporary name or the final one.
TEST_F(ManifestWriterTest, UnfinishedTemporaryProjection)
{
    const auto attempt = intent();
    auto output = writer(attempt);
    output.createDirectories();
    auto storage = output.getProjectionNoInitialize("p_0.tmp_proj", false);
    storage->createDirectories();
    auto out = storage->writeFile("k.bin", 32, WriteMode::Rewrite, {});
    out->write("part", 4);

    EXPECT_EQ(errorCodeOf([&] { storage->rename("table/tmp", "p.proj", nullptr, true, false); }), ErrorCodes::LOGICAL_ERROR);
    EXPECT_EQ(errorCodeOf([&] { output.commitTransaction(); }), ErrorCodes::LOGICAL_ERROR);
    out->cancel();
    EXPECT_EQ(errorCodeOf([&] { output.commitTransaction(); }), ErrorCodes::LOGICAL_ERROR);
    EXPECT_FALSE(manifest_store->exists(attempt.manifestKey(part)));
    /// Two temporary projections with one name would lose the files of the first.
    EXPECT_EQ(errorCodeOf([&] { output.getProjectionNoInitialize("p_0.tmp_proj", false); }), ErrorCodes::LOGICAL_ERROR);
}
#endif

TEST_F(ManifestWriterTest, SyntheticProjectionOnLoadedManifest)
{
    auto attempt = intent();
    auto output = writer(attempt);
    output.createDirectories();
    write(output, "x.bin", "column");
    write(output, "count.txt", "1");
    output.precommitTransaction();
    output.commitTransaction();
    output.rename("table", "all_1_1_0", {}, false, false);

    DataPartStorageFromManifest reader("table", "all_1_1_0", manifest_store, attempt.manifestKey(part), object_storage);
#ifndef DEBUG_OR_SANITIZER_BUILD
    /// `LOGICAL_ERROR` aborts in debug and sanitizer builds; check the exception only in Release.
    EXPECT_THROW(reader.getProjectionNoInitialize("synth.tmp_proj"), DB::Exception);
#endif

    auto synthetic = reader.getSyntheticProjection("synth.tmp_proj");
    ASSERT_NE(synthetic, nullptr);
    EXPECT_FALSE(synthetic->exists());
    EXPECT_TRUE(synthetic->isReadonly());
    try
    {
        write(*synthetic, "x.bin", "data");
        FAIL() << "Expected write to synthetic projection on loaded manifest to fail";
    }
    catch (const DB::Exception & e)
    {
        EXPECT_EQ(e.code(), ErrorCodes::NOT_IMPLEMENTED);
    }
}

#if USE_LIBFIU
TEST_F(ManifestWriterTest, LostIntent)
{
    FailPointInjection::enableFailPoint("scmt_m_intent_after");
    SCOPE_EXIT({ FailPointInjection::disableFailPoint("scmt_m_intent_after"); });
    EXPECT_THROW(intent(), Coordination::Exception);
    auto attempts = keeper->getChildren("/scmt/nodes/writer/attempts");
    ASSERT_EQ(attempts.size(), 1);
    EXPECT_TRUE(keeper->exists("/scmt/blobsets/" + attempts.front() + "/refs"));
    EXPECT_NE(toString(intent().id()), attempts.front());
}

TEST_F(ManifestWriterTest, FaultBoundaries)
{
    for (auto point : {"scmt_insert_before_blob_write", "scmt_insert_after_blob_write",
                       "scmt_insert_between_blobs_and_manifest", "scmt_insert_after_manifest_write"})
    {
        SCOPED_TRACE(point);
        auto attempt = intent();
        auto output = writer(attempt);
        FailPointInjection::enableFailPoint(point);
        SCOPE_EXIT({ FailPointInjection::disableFailPoint(point); });
        EXPECT_THROW(
            {
                write(output, "x.bin", "payload");
                output.commitTransaction();
            }, DB::Exception);
        auto entries = meta->mapRead(attempt.journalKey(), {});
        auto key = attempt.manifestKey(part);
        auto manifest_written = std::string_view(point) == "scmt_insert_after_manifest_write";
        /// The first write to the journal has the key of the manifest and a block of keys for blobs, of which one is used.
        EXPECT_EQ(entries.erase(key), 1);
        EXPECT_EQ(manifest_store->exists(key), manifest_written);
        EXPECT_EQ(entries.size(), BlobsetJournal::FIRST_BLOCK_SIZE);
        EXPECT_EQ(
            std::ranges::count_if(entries, [&](const auto & entry) { return object_storage->exists(StoredObject(entry.first)); }),
            std::string_view(point) == "scmt_insert_before_blob_write" ? 0 : 1);
    }
}
#endif

namespace
{

/// The object storage of another tenant.
class ObjectStorageOfTenant final : public LocalObjectStorage
{
public:
    ObjectStorageOfTenant(LocalObjectStorageSettings settings_, String tenant_)
        : LocalObjectStorage(std::move(settings_)), tenant(std::move(tenant_))
    {
    }

    String getObjectsNamespace() const override { return tenant; }

private:
    const String tenant;
};

}

/// A manifest that refers to a blob of another tenant is not written: such files are copied (design section 4.10).
TEST_F(ManifestWriterTest, NeverRefersToAnotherNamespace)
{
    const auto source_attempt = intent();
    {
        auto output = writer(source_attempt);
        output.createDirectories();
        write(output, "x.bin", "column");
        output.commitTransaction();
    }
    DataPartStorageFromManifest source("table", "all_1_1_0", manifest_store, source_attempt.manifestKey(part), object_storage);

    object_storage = std::make_shared<ObjectStorageOfTenant>(LocalObjectStorageSettings("test_disk", blobs_root.string(), false), "tenant");
    const auto attempt = intent();
    part = UUIDHelpers::generateV4();
    auto output = writer(attempt);
    output.createDirectories();
    write(output, "y.bin", "own");
    output.createHardLinkFrom(source, "x.bin", "x.bin");
    EXPECT_EQ(errorCodeOf([&] { output.commitTransaction(); }), ErrorCodes::INVALID_CONFIG_PARAMETER);
    EXPECT_FALSE(manifest_store->exists(attempt.manifestKey(part)));
}
