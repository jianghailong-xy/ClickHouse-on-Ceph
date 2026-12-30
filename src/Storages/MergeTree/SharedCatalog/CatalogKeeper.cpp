#include <Storages/MergeTree/SharedCatalog/CatalogKeeper.h>

#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/logger_useful.h>
#include <Core/Settings.h>
#include <Interpreters/Context.h>
#include <base/EnumReflection.h>

#include <fmt/format.h>
#include <fmt/ranges.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int SUPPORT_IS_DISABLED;
}

namespace Setting
{
    extern const SettingsFloat insert_keeper_fault_injection_probability;
    extern const SettingsUInt64 insert_keeper_fault_injection_seed;
    extern const SettingsFloat scmt_keeper_fault_injection_probability;
    extern const SettingsUInt64 scmt_keeper_fault_injection_seed;
}

namespace FailPoints
{
#define DECLARE_SCMT_WRITE_FP(ENUM_NAME, PROTO_NAME, FP_PREFIX) \
    extern const char FP_PREFIX##_before[]; \
    extern const char FP_PREFIX##_after[];
    APPLY_FOR_SCMT_PROTOCOL_WRITES(DECLARE_SCMT_WRITE_FP)
#undef DECLARE_SCMT_WRITE_FP
}

}

namespace DB::SharedCatalog
{

std::string_view catalogWriteName(CatalogWriteId write_id)
{
    switch (write_id)
    {
#define CASE_SCMT_WRITE_NAME(ENUM_NAME, PROTO_NAME, FP_PREFIX) \
        case CatalogWriteId::ENUM_NAME: \
            return PROTO_NAME;
        APPLY_FOR_SCMT_PROTOCOL_WRITES(CASE_SCMT_WRITE_NAME)
#undef CASE_SCMT_WRITE_NAME
    }
    throw Exception(ErrorCodes::LOGICAL_ERROR, "Unknown SharedCatalog write identifier {}", static_cast<UInt32>(write_id));
}

const char * catalogWriteBeforeFailPoint(CatalogWriteId write_id)
{
    switch (write_id)
    {
#define CASE_SCMT_BEFORE_FP(ENUM_NAME, PROTO_NAME, FP_PREFIX) \
        case CatalogWriteId::ENUM_NAME: \
            return FailPoints::FP_PREFIX##_before;
        APPLY_FOR_SCMT_PROTOCOL_WRITES(CASE_SCMT_BEFORE_FP)
#undef CASE_SCMT_BEFORE_FP
    }
    throw Exception(ErrorCodes::LOGICAL_ERROR, "Unknown SharedCatalog write identifier {}", static_cast<UInt32>(write_id));
}

const char * catalogWriteAfterFailPoint(CatalogWriteId write_id)
{
    switch (write_id)
    {
#define CASE_SCMT_AFTER_FP(ENUM_NAME, PROTO_NAME, FP_PREFIX) \
        case CatalogWriteId::ENUM_NAME: \
            return FailPoints::FP_PREFIX##_after;
        APPLY_FOR_SCMT_PROTOCOL_WRITES(CASE_SCMT_AFTER_FP)
#undef CASE_SCMT_AFTER_FP
    }
    throw Exception(ErrorCodes::LOGICAL_ERROR, "Unknown SharedCatalog write identifier {}", static_cast<UInt32>(write_id));
}

namespace
{

void injectBeforeWrite(CatalogWriteId write_id)
{
    const char * fp = catalogWriteBeforeFailPoint(write_id);
    fiu_do_on(fp,
    {
        throw zkutil::KeeperException::fromMessage(
            Coordination::Error::ZCONNECTIONLOSS,
            fmt::format("Injected before {} by failpoint `{}`", catalogWriteName(write_id), fp));
    });
}

void injectAfterWrite(CatalogWriteId write_id)
{
    const char * fp = catalogWriteAfterFailPoint(write_id);
    fiu_do_on(fp,
    {
        throw zkutil::KeeperException::fromMessage(
            Coordination::Error::ZOPERATIONTIMEOUT,
            fmt::format("Injected after {} by failpoint `{}`", catalogWriteName(write_id), fp));
    });
}

void checkKeeperFeatures(CatalogWriteId write_id, const ZooKeeperWithFaultInjection & zk, const Coordination::Requests & ops)
{
    if (const auto feature = findMissingKeeperFeature(zk, ops))
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "{}", missingKeeperFeatureMessage(catalogWriteName(write_id), *feature));
}

/// The optional feature that `request` needs, if any.
std::optional<KeeperFeatureFlag> requiredKeeperFeature(const Coordination::Request & request)
{
    if (const auto * create = dynamic_cast<const Coordination::CreateRequest *>(&request))
    {
        if (create->not_exists)
            return KeeperFeatureFlag::CREATE_IF_NOT_EXISTS;
    }
    else if (const auto * check = dynamic_cast<const Coordination::CheckRequest *>(&request))
    {
        if (check->not_exists)
            return KeeperFeatureFlag::CHECK_NOT_EXISTS;
        if (check->stat_to_check)
            return KeeperFeatureFlag::CHECK_STAT;
    }
    else if (const auto * remove = dynamic_cast<const Coordination::RemoveRequest *>(&request))
    {
        if (remove->try_remove)
            return KeeperFeatureFlag::TRY_REMOVE;
    }
    else if (dynamic_cast<const Coordination::RemoveRecursiveRequest *>(&request))
    {
        return KeeperFeatureFlag::REMOVE_RECURSIVE;
    }
    return std::nullopt;
}

}

void checkRequiredKeeperFeatures(const ZooKeeperWithFaultInjection & zk)
{
    /// All of them, so that the configuration of Keeper is changed once.
    Strings missing;
    for (const auto feature : REQUIRED_KEEPER_FEATURES)
        if (!zk.isFeatureEnabled(feature))
            missing.push_back(fmt::format("`{}`", magic_enum::enum_name(feature)));
    if (!missing.empty())
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
            "The engine `SharedCatalogMergeTree` cannot work without the Keeper features {}, which the connected Keeper does not support or has "
            "disabled; it requires ClickHouse Keeper with these feature flags enabled (`keeper_server.feature_flags`)",
            fmt::join(missing, ", "));
}

std::optional<KeeperFeatureFlag> findMissingKeeperFeature(const ZooKeeperWithFaultInjection & zk, const Coordination::Requests & ops)
{
    /// An injected fault dropped the session: the request fails with `ZSESSIONEXPIRED` and is not sent.
    if (zk.isNull())
        return std::nullopt;
    for (const auto & op : ops)
        if (const auto feature = requiredKeeperFeature(*op); feature && !zk.isFeatureEnabled(*feature))
            return feature;
    return std::nullopt;
}

String missingKeeperFeatureMessage(std::string_view operation, KeeperFeatureFlag feature)
{
    return fmt::format(
        "{} needs the Keeper feature `{}`, which the connected Keeper does not support or has disabled; "
        "it requires ClickHouse Keeper with this feature flag enabled (`keeper_server.feature_flags`)",
        operation, magic_enum::enum_name(feature));
}

Coordination::Error catalogTryMulti(
    CatalogWriteId write_id,
    ZooKeeperWithFaultInjection & zk,
    const Coordination::Requests & ops,
    Coordination::Responses & responses,
    bool check_session_valid)
{
    checkKeeperFeatures(write_id, zk, ops);
    injectBeforeWrite(write_id);
    const auto code = zk.tryMulti(ops, responses, check_session_valid);
    if (code == Coordination::Error::ZOK)
        injectAfterWrite(write_id);
    return code;
}

void sendLateCopy(
    CatalogWriteId write_id,
    ZooKeeperWithFaultInjection & zk,
    const Coordination::Requests & ops,
    const UUID & commit_id,
    LoggerPtr log)
{
    Coordination::Responses responses;
    const auto code = catalogTryMulti(write_id, zk, ops, responses);
    if (code == Coordination::Error::ZOK)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The late copy of the {} commit {} applied after the commit was resolved",
            catalogWriteName(write_id), commit_id);
    LOG_INFO(log, "The late copy of the {} commit {} failed as expected: {} on {}", catalogWriteName(write_id), commit_id, code,
        ops[zkutil::getFailedOpIndex(code, responses)]->getPath());
}

Coordination::Responses catalogMulti(
    CatalogWriteId write_id,
    ZooKeeperWithFaultInjection & zk,
    const Coordination::Requests & ops,
    bool check_session_valid)
{
    checkKeeperFeatures(write_id, zk, ops);
    injectBeforeWrite(write_id);
    auto responses = zk.multi(ops, check_session_valid);
    injectAfterWrite(write_id);
    return responses;
}

Coordination::Error catalogTryCreate(
    CatalogWriteId write_id,
    ZooKeeperWithFaultInjection & zk,
    const String & path,
    const String & data,
    int32_t mode)
{
    injectBeforeWrite(write_id);
    const auto code = zk.tryCreate(path, data, mode);
    if (code == Coordination::Error::ZOK)
        injectAfterWrite(write_id);
    return code;
}

Coordination::Error catalogTrySet(
    CatalogWriteId write_id,
    ZooKeeperWithFaultInjection & zk,
    const String & path,
    const String & data,
    int32_t version,
    Coordination::Stat * stat)
{
    injectBeforeWrite(write_id);
    const auto code = zk.trySet(path, data, version, stat);
    if (code == Coordination::Error::ZOK)
        injectAfterWrite(write_id);
    return code;
}

Coordination::Error catalogTryRemove(
    CatalogWriteId write_id,
    ZooKeeperWithFaultInjection & zk,
    const String & path,
    int32_t version)
{
    injectBeforeWrite(write_id);
    const auto code = zk.tryRemove(path, version);
    if (code == Coordination::Error::ZOK)
        injectAfterWrite(write_id);
    return code;
}

ZooKeeperWithFaultInjectionPtr makeCatalogZooKeeper(
    const ContextPtr & context,
    const zkutil::ZooKeeperPtr & raw_zk,
    const String & name,
    LoggerPtr logger,
    bool is_insert)
{
    if (!context)
        return std::make_shared<ZooKeeperWithFaultInjection>(raw_zk);

    const auto & settings = context->getSettingsRef();
    double probability = 0.0;
    UInt64 seed = 0;

    if (is_insert)
    {
        probability = static_cast<double>(settings[Setting::insert_keeper_fault_injection_probability]);
        seed = settings[Setting::insert_keeper_fault_injection_seed];
    }
    if (probability <= 0.0)
    {
        probability = static_cast<double>(settings[Setting::scmt_keeper_fault_injection_probability]);
        seed = settings[Setting::scmt_keeper_fault_injection_seed];
    }

    return ZooKeeperWithFaultInjection::createInstance(probability, seed, raw_zk, name, std::move(logger));
}

}
