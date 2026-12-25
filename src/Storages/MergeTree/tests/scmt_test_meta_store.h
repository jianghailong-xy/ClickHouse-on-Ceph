#pragma once

#include <Disks/DiskObjectStorage/ObjectStorages/Rados/RadosObjectStorage.h>
#include <Disks/tests/fake_rados.h>
#include <Storages/MergeTree/SharedCatalog/CatalogMetaStoreRados.h>
#include <Core/UUID.h>
#include <IO/WriteHelpers.h>
#include <base/clickhouseGetEnv.h>

#include <gtest/gtest.h>

/// Runs a test over both layouts of the meta store: a typed test suite of `MetaStoreTypes`, whose environment calls
/// `createTestMetaStore`.
namespace scmt_test
{

struct PlainMetaStore
{
    static constexpr bool on_rados = false;
};

struct RadosMetaStore
{
    static constexpr bool on_rados = true;
};

using MetaStoreTypes = ::testing::Types<PlainMetaStore, RadosMetaStore>;

struct MetaStoreTypeNames
{
    template <typename T>
    static std::string GetName(int) { return T::on_rados ? "Rados" : "Plain"; }
};

inline bool test_meta_store_on_rados = false;

template <typename Store>
class MetaStoreTest : public ::testing::Test
{
protected:
    MetaStoreTest() { test_meta_store_on_rados = Store::on_rados; }
    ~MetaStoreTest() override { test_meta_store_on_rados = false; }
};

inline String getTestVariable(const char * name)
{
    const char * value = clickhouseGetEnv(name);
    return value ? value : "";
}

/// The librados in memory. With the variable `CLICKHOUSE_TEST_CEPH_CONF` (a build with `ENABLE_RADOS`), the cluster of that
/// configuration, which names the keyring, and its pool `CLICKHOUSE_TEST_CEPH_META_POOL`; the tests leave their objects there.
inline std::shared_ptr<DB::RadosCluster> createTestRadosCluster()
{
    DB::RadosSettings settings;
    settings.ceph_conf = getTestVariable("CLICKHOUSE_TEST_CEPH_CONF");
    if (settings.ceph_conf.empty())
        return std::make_shared<DB::RadosCluster>(settings, DB::FakeRados::api());
    return std::make_shared<DB::RadosCluster>(settings);
}

inline std::shared_ptr<DB::SharedCatalog::ICatalogMetaStore> createTestRadosMetaStore(std::shared_ptr<DB::RadosCluster> cluster, bool read_only = false)
{
    DB::SharedCatalog::RadosCatalogMetaStoreSettings settings;
    settings.pool = getTestVariable("CLICKHOUSE_TEST_CEPH_META_POOL");
    if (settings.pool.empty())
        settings.pool = "meta";
    settings.nspace = "test/" + DB::toString(DB::UUIDHelpers::generateV4());
    settings.read_only = read_only;
    return DB::SharedCatalog::createRadosCatalogMetaStore(std::move(cluster), std::move(settings));
}

/// A new meta store of the layout under test. The plain one is in `storage`.
inline std::shared_ptr<DB::SharedCatalog::ICatalogMetaStore> createTestMetaStore(const DB::ObjectStoragePtr & storage)
{
    if (test_meta_store_on_rados)
        return createTestRadosMetaStore(createTestRadosCluster());
    return DB::SharedCatalog::createPlainCatalogMetaStore(storage, "scmt/");
}

}
