#pragma once

/// A stand-in for `base/types.h` (which needs clang `_BitInt`), used only by the standalone build of the
/// manifest conformance suite.
#include <cstdint>
#include <string>

using UInt8 = uint8_t;
using UInt32 = uint32_t;
using UInt64 = uint64_t;
using String = std::string;
