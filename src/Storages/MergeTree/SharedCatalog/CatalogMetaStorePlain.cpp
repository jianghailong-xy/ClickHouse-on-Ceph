#include <Storages/MergeTree/SharedCatalog/ICatalogMetaStore.h>
#include <Common/FailPoint.h>
#include <Core/UUID.h>
#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage.h>
#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromFileBase.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>

namespace DB::ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int CANNOT_READ_ALL_DATA;
    extern const int CORRUPTED_DATA;
    extern const int FILE_ALREADY_EXISTS;
    extern const int FILE_DOESNT_EXIST;
    extern const int NOT_IMPLEMENTED;
    extern const int S3_ERROR;
    extern const int SUPPORT_IS_DISABLED;
}

namespace DB::FailPoints
{
    extern const char scmt_meta_store_pause_after_probe[];
}

namespace DB::SharedCatalog
{
namespace
{

class CatalogMetaStorePlain final : public ICatalogMetaStore
{
public:
    CatalogMetaStorePlain(ObjectStoragePtr storage_, String prefix_)
        : storage(std::move(storage_)), prefix(std::move(prefix_))
    {
        if (storage->getType() != ObjectStorageType::Local && storage->getType() != ObjectStorageType::S3)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Plain catalog metadata requires S3 or local blob storage");

        if (storage->getType() == ObjectStorageType::S3)
        {
            /// A process that is killed before `remove` leaves the probe: the orphan scan of GC deletes it.
            String probe = "probes/" + toString(UUIDHelpers::generateV4());
            const bool created = putIfAbsent(probe, "first");
            FailPointInjection::pauseFailPoint(FailPoints::scmt_meta_store_pause_after_probe);
            if (!created || putIfAbsent(probe, "second") || get(probe) != "first")
                throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "Catalog metadata requires exclusive S3 object creation");
            remove(probe);
        }
    }

    bool putIfAbsent(const String & key, const String & bytes) override
    {
        WriteSettings settings;
        settings.object_storage_write_if_none_match = "*";
        try
        {
            auto out = storage->writeObject(StoredObject(prefix + key), WriteMode::Rewrite, {}, DBMS_DEFAULT_BUFFER_SIZE, settings);
            out->write(bytes.data(), bytes.size());
            if (storage->getType() == ObjectStorageType::Local)
                out->sync();
            out->finalize();
            return true;
        }
        catch (const Exception & e)
        {
            if (e.code() == ErrorCodes::FILE_ALREADY_EXISTS || (e.code() == ErrorCodes::S3_ERROR && e.message().contains("PreconditionFailed")))
                return false;
            throw;
        }
    }

    std::optional<UInt64> size(const String & key) override
    {
        auto metadata = storage->tryGetObjectMetadata(prefix + key, false);
        if (!metadata)
            return {};
        if (!metadata->is_size_known)
            throw Exception(ErrorCodes::CANNOT_READ_ALL_DATA, "Unknown size of catalog object {}", key);
        return metadata->size_bytes;
    }

    std::optional<String> get(const String & key) override
    {
        auto length = size(key);
        if (!length)
            return {};
        return read(key, *length, 0, *length);
    }

    String getRange(const String & key, UInt64 offset, UInt64 length) override
    {
        auto object_size = size(key);
        if (!object_size)
            throw Exception(ErrorCodes::FILE_DOESNT_EXIST, "Missing catalog object {}", key);
        if (offset > *object_size || length > *object_size - offset)
            throw Exception(ErrorCodes::CANNOT_READ_ALL_DATA, "Range outside catalog object {}", key);
        return read(key, *object_size, offset, length);
    }

    bool remove(const String & key) override
    {
        if (!size(key))
            return false;
        storage->removeObjectIfExists(StoredObject(prefix + key));
        return true;
    }

    bool hasNativeMaps() const override { return false; }

    bool mapCreate(const String &, const CatalogMap &, const String &) override
    {
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Only the RADOS layout of the meta store supports the creation of maps");
    }

    void mapAppend(const String & key, const CatalogMap & entries) override
    {
        WriteBufferFromOwnString out;
        for (const auto & [name, value] : entries)
        {
            writeStringBinary(name, out);
            writeStringBinary(value, out);
        }
        if (!putIfAbsent(key + "/" + toString(UUIDHelpers::generateV4()), out.str()))
            throw Exception(ErrorCodes::FILE_ALREADY_EXISTS, "Journal chunk UUID collision under {}", key);
    }

    CatalogMap mapRead(const String & key, const std::optional<VectorWithMemoryTracking<String>> & keys) override
    {
        CatalogMap result;
        for (const auto & entry : list(key))
        {
            String chunk = entry->getPath().substr(prefix.size());
            auto bytes = get(chunk);
            if (!bytes)
                throw Exception(ErrorCodes::FILE_DOESNT_EXIST, "Missing journal chunk {}", chunk);
            ReadBufferFromString in(*bytes);
            while (!in.eof())
            {
                String name;
                String value;
                readStringBinary(name, in);
                readStringBinary(value, in);
                if (!keys || std::ranges::find(*keys, name) != keys->end())
                {
                    auto [it, inserted] = result.try_emplace(name, value);
                    if (!inserted && it->second != value)
                        throw Exception(ErrorCodes::CORRUPTED_DATA, "Conflicting journal entries for {}", name);
                }
            }
        }
        return result;
    }

    size_t mapRemove(const String & key) override
    {
        size_t removed = 0;
        for (const auto & entry : list(key))
        {
            storage->removeObjectIfExists(StoredObject(entry->getPath()));
            ++removed;
        }
        return removed;
    }

    VectorWithMemoryTracking<String> listKeys(const String & directory) override
    {
        VectorWithMemoryTracking<String> keys;
        for (const auto & entry : list(directory))
        {
            String key = entry->getPath().substr(prefix.size());
            /// `LocalObjectStorage` stages an object next to its place, in any directory below.
            if (storage->getType() == ObjectStorageType::Local && key.contains("/.tmp_"))
                continue;
            keys.push_back(std::move(key));
        }
        return keys;
    }

    ListedPage listPage(const String & directory, const String & cursor, size_t limit, bool /*with_time*/) override
    {
        /// The cursor is the last key.
        ListedPage page;
        page.objects = listObjectsAfter(storage, prefix + directory + "/", cursor.empty() ? "" : prefix + cursor, limit);
        for (auto & object : page.objects)
            object.key = object.key.substr(prefix.size());
        if (page.objects.size() >= limit)
            page.next = page.objects.back().key;
        page.walked = page.objects.size();
        return page;
    }

    void removeKeys(const VectorWithMemoryTracking<String> & keys) override
    {
        /// The limit of one delete request of S3.
        constexpr size_t batch = 1000;
        for (size_t begin = 0; begin < keys.size(); begin += batch)
        {
            StoredObjects objects;
            for (size_t i = begin; i < std::min(keys.size(), begin + batch); ++i)
                objects.emplace_back(prefix + keys[i]);
            storage->removeObjectsIfExist(objects);
        }
    }

    size_t removeDirectory(const String & directory) override
    {
        const auto keys = listKeys(directory);
        removeKeys(keys);
        return keys.size();
    }

    String identity() const override
    {
        return fmt::format("{}\n{}\n{}", storage->getName(), storage->getObjectsNamespace(), prefix);
    }

    void raiseMonotonic(const String & key, UInt64 value) override
    {
        /// Every value has its own object, and the largest one counts, so a late writer with a lower value changes nothing.
        putIfAbsent(fmt::format("{}/{:020}", key, value), "");
        const auto largest = readMonotonic(key);
        /// A listing of `Local` is not atomic: while others write larger values and remove lower ones, it can miss all of them.
        if (!largest)
            return;
        VectorWithMemoryTracking<String> lower;
        for (const auto & object_key : listKeys(key))
            if (object_key < fmt::format("{}/{:020}", key, *largest))
                lower.push_back(object_key);
        removeKeys(lower);
    }

    std::optional<UInt64> readMonotonic(const String & key) override
    {
        std::optional<UInt64> largest;
        for (const auto & entry : list(key))
        {
            auto name = entry->getPath().substr(prefix.size() + key.size() + 1);
            UInt64 value = 0;
            if (name.size() != 20 || !tryParse(value, name) || fmt::format("{:020}", value) != name)
                throw Exception(ErrorCodes::CORRUPTED_DATA, "Invalid generation in catalog object {}", entry->getPath());
            if (!largest || value > *largest)
                largest = value;
        }
        return largest;
    }

private:
    String read(const String & key, UInt64 object_size, UInt64 offset, UInt64 length) const
    {
        String bytes(length, '\0');
        if (length)
        {
            auto in = storage->readObject(StoredObject(prefix + key, "", object_size), {}, length);
            in->setReadUntilPosition(offset + length);
            in->seek(offset, SEEK_SET);
            in->readStrict(bytes.data(), length);
        }
        return bytes;
    }

    RelativePathsWithMetadata list(const String & key) const
    {
        RelativePathsWithMetadata entries;
        storage->listObjects(prefix + key + "/", entries, 0);
        if (storage->getType() == ObjectStorageType::Local)
        {
            /// Conditional publication by `LocalObjectStorage` stages sibling files under this reserved prefix.
            const auto temporary_prefix = prefix + key + "/.tmp_";
            std::erase_if(entries, [&](const auto & child) { return child->getPath().starts_with(temporary_prefix); });
        }
        return entries;
    }

    ObjectStoragePtr storage;
    String prefix;
};

}

std::shared_ptr<ICatalogMetaStore> createPlainCatalogMetaStore(ObjectStoragePtr storage, const String & catalog_root)
{
    String prefix = (std::filesystem::path(storage->getCommonKeyPrefix()) / catalog_root).lexically_normal();
    if (!prefix.empty() && !prefix.ends_with('/'))
        prefix += '/';
    return std::make_shared<CatalogMetaStorePlain>(std::move(storage), prefix + "meta/");
}

}
