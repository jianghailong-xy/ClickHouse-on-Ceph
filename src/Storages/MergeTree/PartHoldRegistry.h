#pragma once

#include <memory>
#include <vector>
#include <base/types.h>

namespace DB
{

class IMergeTreeDataPart;

/// One live `shared_ptr` to a data part that is not the copy in the data-parts index.
/// The token does not own the part: it is destroyed while that `shared_ptr` still exists, and
/// `grabOldParts` reads the registry when it has to leave an outdated part in memory.
class PartHoldToken
{
public:
    PartHoldToken() noexcept = default;
    PartHoldToken(PartHoldToken &&) noexcept;
    PartHoldToken & operator=(PartHoldToken &&) noexcept;
    ~PartHoldToken();

    PartHoldToken(const PartHoldToken &) = delete;
    PartHoldToken & operator=(const PartHoldToken &) = delete;

private:
    friend class PartHoldTokens;
    struct State;
    explicit PartHoldToken(std::unique_ptr<State> state_) noexcept;

    std::unique_ptr<State> state;
};

class PartHoldTokens
{
public:
    PartHoldTokens() = default;
    PartHoldTokens(PartHoldTokens &&) noexcept = default;
    PartHoldTokens & operator=(PartHoldTokens &&) noexcept = default;
    ~PartHoldTokens() = default;

    PartHoldTokens(const PartHoldTokens &) = delete;
    PartHoldTokens & operator=(const PartHoldTokens &) = delete;

    /// `site` is a string literal naming the object that keeps the pointers (`"storage snapshot"`,
    /// `"system.parts"`, `"shared_parts_list"`, ...). The thread name and query id are those of the caller.
    void track(const std::vector<std::shared_ptr<const IMergeTreeDataPart>> & parts, const char * site);

    /// `DataPartPtr` is a `shared_ptr` to the concrete part, which does not bind to the vector of base pointers.
    template <typename PartPtr>
    void track(const std::vector<PartPtr> & parts, const char * site)
    {
        std::vector<std::shared_ptr<const IMergeTreeDataPart>> converted;
        converted.reserve(parts.size());
        for (const auto & part : parts)
            converted.push_back(part);
        track(converted, site);
    }

    void clear();

private:
    std::vector<PartHoldToken> tokens;
};

/// Holders currently registered for `part`. Empty when the only `shared_ptr` is the data-parts index,
/// or when the extra pointer was not registered.
String describePartHolds(const IMergeTreeDataPart & part);

}
