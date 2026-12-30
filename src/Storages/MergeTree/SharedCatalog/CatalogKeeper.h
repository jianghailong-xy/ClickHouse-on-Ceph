#pragma once

#include <Storages/MergeTree/SharedCatalog/CatalogWriteId.h>

#include <Common/Logger.h>
#include <Common/ZooKeeper/KeeperFeatureFlags.h>
#include <Common/ZooKeeper/Types.h>
#include <Common/ZooKeeper/ZooKeeperWithFaultInjection.h>
#include <Interpreters/Context_fwd.h>

#include <array>
#include <optional>
#include <string_view>

namespace DB::SharedCatalog
{

/// The protocol identifier of `write_id` (for example `"M-INSERT"`).
std::string_view catalogWriteName(CatalogWriteId write_id);

/// The Class B (`_before`) failpoint name of `write_id` (for example `scmt_m_insert_before`).
const char * catalogWriteBeforeFailPoint(CatalogWriteId write_id);

/// The Class A (`_after`) failpoint name of `write_id` (for example `scmt_m_insert_after`).
const char * catalogWriteAfterFailPoint(CatalogWriteId write_id);

/// The optional Keeper features without which some write of the protocol has no correct path (protocol section 2 lists the
/// writes). A new request that needs another feature either has a path without it, or adds the feature here.
inline constexpr std::array REQUIRED_KEEPER_FEATURES{
    KeeperFeatureFlag::CHECK_NOT_EXISTS,
    KeeperFeatureFlag::CREATE_IF_NOT_EXISTS,
    KeeperFeatureFlag::CHECK_STAT,
};

/// Throws `SUPPORT_IS_DISABLED` naming the missing features unless Keeper has all of `REQUIRED_KEEPER_FEATURES`. A catalog node
/// does not start without them.
void checkRequiredKeeperFeatures(const ZooKeeperWithFaultInjection & zk);

/// The first optional Keeper feature that a request of `ops` needs and the Keeper of `zk` does not have. Keeper answers
/// such a request by dropping the session, which looks like an unknown outcome and would be retried.
std::optional<KeeperFeatureFlag> findMissingKeeperFeature(const ZooKeeperWithFaultInjection & zk, const Coordination::Requests & ops);

/// The message of the exception for `feature`, missing for `operation`.
String missingKeeperFeatureMessage(std::string_view operation, KeeperFeatureFlag feature);

/// Executes a catalog `multi` through `ZooKeeperWithFaultInjection` with automatic Class B (`scmt_{w}_before`)
/// and Class A (`scmt_{w}_after`) failpoints (design/fault-injection-test-plan.md section 1, work item `P1.21`).
///
/// `_before` throws `ZCONNECTIONLOSS` before the request reaches Keeper; `_after` throws `ZOPERATIONTIMEOUT` after
/// Keeper returned `ZOK` (applied with lost response).
///
/// Throws `SUPPORT_IS_DISABLED`, without sending anything, if `findMissingKeeperFeature` finds a missing feature.
Coordination::Error catalogTryMulti(
    CatalogWriteId write_id,
    ZooKeeperWithFaultInjection & zk,
    const Coordination::Requests & ops,
    Coordination::Responses & responses,
    bool check_session_valid = false);

/// Fault injection, class L (`scmt_{w}_late`, design/fault-injection-test-plan.md section 3.2): sends `ops`, a copy of the
/// `multi` of a commit that is resolved by now, as Keeper would apply a request that was lost before (K12). The one-shot guard
/// of the commit moved, so the copy must fail: raises a logical error if it applied.
void sendLateCopy(
    CatalogWriteId write_id,
    ZooKeeperWithFaultInjection & zk,
    const Coordination::Requests & ops,
    const UUID & commit_id,
    LoggerPtr log);

/// Throwing variant of `catalogTryMulti`: throws on non-`ZOK` Keeper errors as `zk.multi` does.
Coordination::Responses catalogMulti(
    CatalogWriteId write_id,
    ZooKeeperWithFaultInjection & zk,
    const Coordination::Requests & ops,
    bool check_session_valid = false);

/// Single-operation `create` write wrapper (for 1-op protocol writes such as `M-BUCKET-MAP-SHARED-CREATE`).
Coordination::Error catalogTryCreate(
    CatalogWriteId write_id,
    ZooKeeperWithFaultInjection & zk,
    const String & path,
    const String & data,
    int32_t mode);

/// Single-operation `set` write wrapper (for 1-op protocol writes such as `M-NODE-HEARTBEAT`, `M-NODE-START`, and `M-BUCKET-MAP`).
Coordination::Error catalogTrySet(
    CatalogWriteId write_id,
    ZooKeeperWithFaultInjection & zk,
    const String & path,
    const String & data,
    int32_t version = -1,
    Coordination::Stat * stat = nullptr);

/// Single-operation `remove` write wrapper (for 1-op protocol writes such as `M-READER-UNREGISTER`).
Coordination::Error catalogTryRemove(
    CatalogWriteId write_id,
    ZooKeeperWithFaultInjection & zk,
    const String & path,
    int32_t version = -1);

/// Creates a `ZooKeeperWithFaultInjection` configured from query/server fault-injection settings:
/// - for insert paths (`is_insert = true`), uses `insert_keeper_fault_injection_probability` / `_seed` (falling back
///   to `scmt_keeper_fault_injection_probability` / `_seed` if the insert probability is 0);
/// - for non-insert catalog paths (`is_insert = false`), uses `scmt_keeper_fault_injection_probability` / `_seed`.
ZooKeeperWithFaultInjectionPtr makeCatalogZooKeeper(
    const ContextPtr & context,
    const zkutil::ZooKeeperPtr & raw_zk,
    const String & name,
    LoggerPtr logger,
    bool is_insert = false);

}
