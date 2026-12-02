/// The manifest conformance suite (design section 5.3). The cases are parameterised over a factory of fresh
/// `IPartManifestStore` objects, so every layout runs the same cases. The omap layout of `P1R.13` adds its factory to
/// the `INSTANTIATE_TEST_SUITE_P` list below. The corruption cases at the end are specific to the plain document.

#include <gtest/gtest.h>

#include <Common/Exception.h>
#include <Storages/MergeTree/SharedCatalog/PartManifestStorePlain.h>

#include <fcntl.h>
#include <atomic>
#include <unistd.h>

#include <filesystem>
#include <fstream>
#include <functional>
#include <map>
#include <sstream>

using namespace DB;
using namespace DB::SharedCatalog;

namespace DB::ErrorCodes
{
    extern const int CORRUPTED_DATA;
    extern const int UNKNOWN_FORMAT_VERSION;
    extern const int FILE_DOESNT_EXIST;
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

/// Files created with `O_EXCL` and `fsync`, the way `local_blob_storage` implements `putIfAbsent` (design section 5.15).
class FileObjectStore : public IPlainObjectStore
{
public:
    explicit FileObjectStore(std::filesystem::path root_) : root(std::move(root_)) { std::filesystem::create_directories(root); }

    bool putIfAbsent(const String & key, const String & bytes) override
    {
        auto path = root / key;
        std::filesystem::create_directories(path.parent_path());
        int fd = ::open(path.c_str(), O_WRONLY | O_CREAT | O_EXCL, 0644);
        if (fd < 0)
            return false;
        size_t written = 0;
        while (written < bytes.size())
        {
            ssize_t n = ::write(fd, bytes.data() + written, bytes.size() - written);
            if (n <= 0)
            {
                ::close(fd);
                throw Exception(ErrorCodes::CANNOT_READ_ALL_DATA, "Cannot write {}", path.string());
            }
            written += n;
        }
        ::fsync(fd);
        ::close(fd);
        return true;
    }

    std::optional<String> get(const String & key) override
    {
        std::ifstream in(root / key, std::ios::binary);
        if (!in)
            return std::nullopt;
        std::ostringstream out;
        out << in.rdbuf();
        return out.str();
    }

    String getRange(const String & key, UInt64 offset, UInt64 length) override
    {
        auto data = get(key);
        if (!data)
            throw Exception(ErrorCodes::FILE_DOESNT_EXIST, "No object {}", key);
        if (offset > data->size() || length > data->size() - offset)
            throw Exception(ErrorCodes::CANNOT_READ_ALL_DATA, "Range is outside of {}", key);
        return data->substr(offset, length);
    }

    std::optional<UInt64> size(const String & key) override
    {
        std::error_code ec;
        auto result = std::filesystem::file_size(root / key, ec);
        if (ec)
            return std::nullopt;
        return result;
    }

    bool remove(const String & key) override { return std::filesystem::remove(root / key); }

private:
    std::filesystem::path root;
};

using StoreFactory = std::function<PartManifestStorePtr()>;

struct StoreCase
{
    const char * name;
    StoreFactory factory;
};

PartManifestStorePtr makePlainMemory()
{
    return std::make_shared<PartManifestStorePlain>(std::make_shared<MemoryObjectStore>());
}

PartManifestStorePtr makePlainFiles()
{
    static std::atomic<int> counter = 0;
    auto root = std::filesystem::temp_directory_path() / ("part_manifest_conformance_" + std::to_string(::getpid()))
        / std::to_string(counter++);
    return std::make_shared<PartManifestStorePlain>(std::make_shared<FileObjectStore>(root));
}

const String KEY = "manifests/11111111-1111-1111-1111-111111111111/22222222-2222-2222-2222-222222222222";

PartManifest sampleManifest(size_t files = 5)
{
    PartManifest m;
    for (size_t i = 0; i < files; ++i)
        m.files["col" + std::to_string(i) + ".bin"] = {"b1/rand" + std::to_string(i), i % 2 ? "tenantA" : "", 1000 + i};
    m.projection_files["proj1"]["data.bin"] = {"b1/proj", "", 7};
    m.projection_files["proj1"]["data.mrk3"] = {"b1/projm", "", 8};
    m.small_files["columns.txt"] = "columns format version: 1\n1 columns:\n`x` UInt64\n";
    m.small_files["count.txt"] = "100";
    m.small_files["checksums.txt"] = String("binary\0checksums\xff", 17);
    m.small_files["empty.txt"] = "";
    return m;
}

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

class ManifestConformance : public testing::TestWithParam<StoreCase>
{
protected:
    PartManifestStorePtr store = GetParam().factory();
};

}

TEST_P(ManifestConformance, RoundTrip)
{
    auto m = sampleManifest();
    EXPECT_FALSE(store->exists(KEY));
    EXPECT_TRUE(store->create(KEY, m));
    EXPECT_TRUE(store->exists(KEY));
    EXPECT_TRUE(store->read(KEY) == m);
}

TEST_P(ManifestConformance, CreateIsExclusiveAndImmutable)
{
    auto m = sampleManifest();
    ASSERT_TRUE(store->create(KEY, m));
    EXPECT_FALSE(store->create(KEY, sampleManifest(2)));
    EXPECT_TRUE(store->read(KEY) == m);
}

TEST_P(ManifestConformance, ReadSmallFilesByName)
{
    store->create(KEY, sampleManifest());
    auto small = store->readSmallFiles(KEY, {"count.txt", "columns.txt", "missing.txt", "empty.txt", "checksums.txt"});
    EXPECT_EQ(small.size(), 4u);
    EXPECT_EQ(small["count.txt"], "100");
    EXPECT_EQ(small["empty.txt"], "");
    EXPECT_EQ(small.count("missing.txt"), 0u);
    EXPECT_EQ(small["columns.txt"], sampleManifest().small_files["columns.txt"]);
    EXPECT_EQ(small["checksums.txt"], sampleManifest().small_files["checksums.txt"]);
    EXPECT_TRUE(store->readSmallFiles(KEY, {}).empty());
}

TEST_P(ManifestConformance, ReadFileListHasNoSmallFiles)
{
    auto m = sampleManifest();
    store->create(KEY, m);
    auto list = store->readFileList(KEY);
    EXPECT_TRUE(list.files == m.files);
    EXPECT_TRUE(list.projection_files == m.projection_files);
    EXPECT_TRUE(list.small_files.empty());
}

TEST_P(ManifestConformance, EmptyAndWideManifests)
{
    PartManifest empty;
    ASSERT_TRUE(store->create(KEY, empty));
    EXPECT_TRUE(store->read(KEY) == empty);

    PartManifest wide;
    for (size_t i = 0; i < 5000; ++i)
        wide.files["f" + std::to_string(i)] = {"k" + std::to_string(i), "", i};
    wide.small_files["checksums.txt"] = String(3 << 20, 'z'); /// A 3 MiB small file, as in a very wide table.
    const String wide_key = KEY + "-wide";
    ASSERT_TRUE(store->create(wide_key, wide));
    EXPECT_TRUE(store->read(wide_key) == wide);
    EXPECT_EQ(store->readSmallFiles(wide_key, {"checksums.txt"})["checksums.txt"].size(), 3u << 20);
    EXPECT_EQ(store->readFileList(wide_key).files.size(), 5000u);
}

TEST_P(ManifestConformance, MissingManifest)
{
    EXPECT_EQ(errorCodeOf([&] { store->read(KEY); }), ErrorCodes::FILE_DOESNT_EXIST);
    EXPECT_EQ(errorCodeOf([&] { store->readSmallFiles(KEY, {"a"}); }), ErrorCodes::FILE_DOESNT_EXIST);
    EXPECT_EQ(errorCodeOf([&] { store->readFileList(KEY); }), ErrorCodes::FILE_DOESNT_EXIST);
    EXPECT_FALSE(store->remove(KEY));
}

TEST_P(ManifestConformance, RemoveAndRecreate)
{
    store->create(KEY, sampleManifest());
    EXPECT_TRUE(store->remove(KEY));
    EXPECT_FALSE(store->exists(KEY));
    EXPECT_TRUE(store->create(KEY, sampleManifest(1)));
    EXPECT_TRUE(store->read(KEY) == sampleManifest(1));
}

TEST_P(ManifestConformance, KeysAreIndependent)
{
    store->create(KEY, sampleManifest());
    store->create(KEY + "x", sampleManifest(1));
    EXPECT_TRUE(store->read(KEY) == sampleManifest());
    EXPECT_TRUE(store->read(KEY + "x") == sampleManifest(1));
}

INSTANTIATE_TEST_SUITE_P(
    PartManifestStores,
    ManifestConformance,
    testing::Values(StoreCase{"PlainMemory", makePlainMemory}, StoreCase{"PlainFiles", makePlainFiles}),
    [](const testing::TestParamInfo<StoreCase> & info) { return String(info.param.name); });

/// The document format of the plain layout: damage is detected, never read as a valid manifest.

namespace
{

std::pair<std::shared_ptr<MemoryObjectStore>, PartManifestStorePlain> storeWith(const String & bytes)
{
    auto memory = std::make_shared<MemoryObjectStore>();
    memory->objects[KEY] = bytes;
    return {memory, PartManifestStorePlain(memory)};
}

}

TEST(PartManifestDocument, EveryTruncatedPrefixIsRejected)
{
    const String doc = PartManifestFormat::serialize(sampleManifest());
    for (size_t n = 0; n < doc.size(); ++n)
    {
        auto [memory, store] = storeWith(doc.substr(0, n));
        EXPECT_NE(errorCodeOf([&] { store.read(KEY); }), 0) << "prefix " << n;
        EXPECT_NE(errorCodeOf([&] { store.readSmallFiles(KEY, {"count.txt"}); }), 0) << "prefix " << n;
        EXPECT_NE(errorCodeOf([&] { store.readFileList(KEY); }), 0) << "prefix " << n;
    }
}

TEST(PartManifestDocument, FlippedByteIsDetectedByFullRead)
{
    const String doc = PartManifestFormat::serialize(sampleManifest());
    for (size_t i = 0; i < doc.size(); ++i)
    {
        String bad = doc;
        bad[i] = static_cast<char>(bad[i] ^ 0x5a);
        auto [memory, store] = storeWith(bad);
        EXPECT_NE(errorCodeOf([&] { store.read(KEY); }), 0) << "flipped byte " << i;
    }
}

TEST(PartManifestDocument, FlippedByteInIndexIsDetectedByPartialRead)
{
    const String doc = PartManifestFormat::serialize(sampleManifest());
    auto footer = PartManifestFormat::parseFooter(doc.substr(doc.size() - PartManifestFormat::FOOTER_SIZE), doc.size());
    for (size_t i = footer.index_offset; i < doc.size() - PartManifestFormat::FOOTER_SIZE; ++i)
    {
        String bad = doc;
        bad[i] = static_cast<char>(bad[i] ^ 0x5a);
        auto [memory, store] = storeWith(bad);
        EXPECT_EQ(errorCodeOf([&] { store.readSmallFiles(KEY, {"count.txt"}); }), ErrorCodes::CORRUPTED_DATA) << "flipped byte " << i;
    }
}

TEST(PartManifestDocument, UnknownVersionIsReported)
{
    String doc = PartManifestFormat::serialize(sampleManifest());
    doc[4] = 2; /// The header version.
    auto [memory, store] = storeWith(doc);
    EXPECT_EQ(errorCodeOf([&] { store.read(KEY); }), ErrorCodes::UNKNOWN_FORMAT_VERSION);

    doc = PartManifestFormat::serialize(sampleManifest());
    doc[doc.size() - PartManifestFormat::FOOTER_SIZE + 28] = 2; /// The footer version.
    auto [memory2, store2] = storeWith(doc);
    EXPECT_EQ(errorCodeOf([&] { store2.readSmallFiles(KEY, {"count.txt"}); }), ErrorCodes::UNKNOWN_FORMAT_VERSION);
}

TEST(PartManifestDocument, GarbageIsRejected)
{
    auto [memory, store] = storeWith(String(500, 'x'));
    EXPECT_EQ(errorCodeOf([&] { store.read(KEY); }), ErrorCodes::CORRUPTED_DATA);
}
