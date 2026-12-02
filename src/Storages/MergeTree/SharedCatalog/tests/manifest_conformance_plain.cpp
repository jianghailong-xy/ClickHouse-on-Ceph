/// Runs the manifest conformance suite on the plain layout over two object stores (memory, and files created with
/// `O_EXCL` as `local_blob_storage` does), then the corruption cases that are specific to the footer index.

#include <Storages/MergeTree/SharedCatalog/PartManifestStorePlain.h>
#include <Storages/MergeTree/SharedCatalog/tests/manifest_conformance.h>

#include <fcntl.h>
#include <unistd.h>
#include <filesystem>
#include <fstream>
#include <map>
#include <sstream>

using namespace DB;
using namespace DB::SharedCatalog;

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
        return it == objects.end() ? std::nullopt : std::optional<String>(it->second);
    }
    String getRange(const String & key, UInt64 offset, UInt64 length) override
    {
        auto it = objects.find(key);
        if (it == objects.end())
            throw Exception(ErrorCodes::FILE_DOESNT_EXIST, "no object {}", key);
        if (offset > it->second.size() || length > it->second.size() - offset)
            throw Exception(ErrorCodes::CANNOT_READ_ALL_DATA, "range outside of {}", key);
        return it->second.substr(offset, length);
    }
    std::optional<UInt64> size(const String & key) override
    {
        auto it = objects.find(key);
        return it == objects.end() ? std::nullopt : std::optional<UInt64>(it->second.size());
    }
    bool remove(const String & key) override { return objects.erase(key) > 0; }
};

class FileObjectStore : public IPlainObjectStore
{
public:
    explicit FileObjectStore(std::filesystem::path root_) : root(std::move(root_)) { std::filesystem::create_directories(root); }

    bool putIfAbsent(const String & key, const String & bytes) override
    {
        auto path = pathOf(key);
        std::filesystem::create_directories(path.parent_path());
        int fd = ::open(path.c_str(), O_WRONLY | O_CREAT | O_EXCL, 0644);
        if (fd < 0)
            return false;
        size_t written = 0;
        while (written < bytes.size())
        {
            ssize_t n = ::write(fd, bytes.data() + written, bytes.size() - written);
            if (n <= 0)
                throw std::runtime_error("write failed");
            written += n;
        }
        ::fsync(fd);
        ::close(fd);
        return true;
    }
    std::optional<String> get(const String & key) override
    {
        std::ifstream in(pathOf(key), std::ios::binary);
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
            throw Exception(ErrorCodes::FILE_DOESNT_EXIST, "no object {}", key);
        if (offset > data->size() || length > data->size() - offset)
            throw Exception(ErrorCodes::CANNOT_READ_ALL_DATA, "range outside of {}", key);
        return data->substr(offset, length);
    }
    std::optional<UInt64> size(const String & key) override
    {
        std::error_code ec;
        auto s = std::filesystem::file_size(pathOf(key), ec);
        return ec ? std::nullopt : std::optional<UInt64>(s);
    }
    bool remove(const String & key) override { return std::filesystem::remove(pathOf(key)); }

private:
    std::filesystem::path pathOf(const String & key) const { return root / key; }
    std::filesystem::path root;
};

int corruptionCases()
{
    int failures = 0;
    auto expect = [&](bool ok, const char * what)
    {
        if (!ok)
        {
            ++failures;
            std::cout << "FAIL: " << what << std::endl;
        }
    };
    auto rejects = [](PartManifestStorePlain & store, const std::function<void()> & f, int code)
    {
        (void)store;
        try
        {
            f();
        }
        catch (const Exception & e)
        {
            return e.code() == code;
        }
        return false;
    };

    const String key = "m";
    const String doc = PartManifestFormat::serialize(Conformance::sampleManifest());

    auto fresh = [&](const String & bytes)
    {
        auto memory = std::make_shared<MemoryObjectStore>();
        memory->objects[key] = bytes;
        return std::make_pair(memory, PartManifestStorePlain(memory));
    };

    /// Every proper prefix of a document (an interrupted non-atomic writer) is rejected, never read as valid.
    bool all_prefixes_rejected = true;
    for (size_t n = 0; n < doc.size(); n += (n < 200 ? 1 : 13))
    {
        auto [memory, store] = fresh(doc.substr(0, n));
        try
        {
            store.read(key);
            all_prefixes_rejected = false;
        }
        catch (const Exception &)
        {
        }
        try
        {
            store.readSmallFiles(key, {"count.txt"});
            all_prefixes_rejected = false;
        }
        catch (const Exception &)
        {
        }
    }
    expect(all_prefixes_rejected, "every truncated prefix is rejected by read and by readSmallFiles");

    /// A flipped byte anywhere is detected by a full read.
    bool all_flips_detected = true;
    for (size_t i = 0; i < doc.size(); ++i)
    {
        String bad = doc;
        bad[i] = static_cast<char>(bad[i] ^ 0x5a);
        auto [memory, store] = fresh(bad);
        try
        {
            store.read(key);
            all_flips_detected = false;
            std::cout << "undetected flip at " << i << std::endl;
            break;
        }
        catch (const Exception &)
        {
        }
    }
    expect(all_flips_detected, "a flipped byte at any offset is detected by read");

    /// An unknown format version is reported as such.
    {
        String bad = doc;
        bad[4] = 2;
        auto [memory, store] = fresh(bad);
        expect(rejects(store, [&] { store.read(key); }, ErrorCodes::UNKNOWN_FORMAT_VERSION), "unknown header version");
    }
    /// Garbage is rejected.
    {
        auto [memory, store] = fresh(String(500, 'x'));
        expect(rejects(store, [&] { store.read(key); }, ErrorCodes::CORRUPTED_DATA), "garbage of sufficient size");
    }
    return failures;
}

}

int main()
{
    int failures = 0;
    failures += Conformance::runManifestConformance([] { return std::make_shared<PartManifestStorePlain>(std::make_shared<MemoryObjectStore>()); });

    auto root = std::filesystem::temp_directory_path() / ("manifest_conformance_" + std::to_string(::getpid()));
    int n = 0;
    failures += Conformance::runManifestConformance(
        [&] { return std::make_shared<PartManifestStorePlain>(std::make_shared<FileObjectStore>(root / std::to_string(n++))); });
    std::filesystem::remove_all(root);

    failures += corruptionCases();
    std::cout << (failures ? "FAILED" : "OK") << std::endl;
    return failures ? 1 : 0;
}
