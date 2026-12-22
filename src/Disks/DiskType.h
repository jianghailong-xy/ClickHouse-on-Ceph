#pragma once

#include <base/defines.h>
#include <base/types.h>

namespace DB
{

enum class DataSourceType : uint8_t
{
    Local,
    RAM,
    ObjectStorage,
};

enum class ObjectStorageType : uint8_t
{
    None = 0,
    S3 = 1,
    Azure = 2,
    HDFS = 3,
    Web = 4,
    Local = 5,
    GCS = 6,
    SFTP = 7,

    /// Native Ceph through librados (`RadosObjectStorage`). The value exists in every build; a `rados` disk can be
    /// created only in glibc builds with `USE_RADOS`, the others refuse it with `SUPPORT_IS_DISABLED`.
    Rados = 8,

    Max = 9,
};

enum class MetadataStorageType : uint8_t
{
    None,
    Local,
    Keeper,
    Plain,
    PlainRewritable,
    StaticWeb,
    WebIndex,
    Memory,
};

MetadataStorageType metadataTypeFromString(const String & type);

struct DataSourceDescription
{
    DataSourceType type{};
    ObjectStorageType object_storage_type = ObjectStorageType::None;
    MetadataStorageType metadata_type = MetadataStorageType::None;

    String description;

    bool is_encrypted = false;
    bool is_cached = false;

    String zookeeper_name;

    bool operator==(const DataSourceDescription & other) const;
    [[nodiscard]] bool sameKind(const DataSourceDescription & other) const;

    [[nodiscard]] String name() const;

    /// Returns a string with the name and all the fields of the DataSourceDescription
    [[nodiscard]] String toString() const;
};

class IDisk;
bool isDiskObjectStorage(std::shared_ptr<const IDisk> disk);

}
