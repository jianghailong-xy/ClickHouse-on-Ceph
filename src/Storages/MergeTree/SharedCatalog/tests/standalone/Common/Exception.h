#pragma once

/// A stand-in for `Common/Exception.h`, used only by the standalone build of the manifest conformance suite
/// (`run_manifest_conformance.sh`), which does not link the server. It keeps the error code and formats `{}`.
#include <sstream>
#include <stdexcept>
#include <string>

namespace DB
{
namespace ErrorCodes
{
    constexpr int CORRUPTED_DATA = 246;
    constexpr int UNKNOWN_FORMAT_VERSION = 287;
    constexpr int FILE_DOESNT_EXIST = 107;
    constexpr int CANNOT_READ_ALL_DATA = 33;
}

class Exception : public std::runtime_error
{
public:
    template <typename... Args>
    Exception(int code_, const char * format, const Args &... args) : std::runtime_error(render(format, args...)), code_value(code_) {}
    int code() const { return code_value; }

private:
    template <typename T>
    static void put(std::string & out, const char *& format, const T & value)
    {
        std::string f(format);
        auto pos = f.find("{}");
        std::ostringstream stream;
        stream << value;
        if (pos == std::string::npos)
            return;
        out += f.substr(0, pos) + stream.str();
        format += pos + 2;
    }

    template <typename... Args>
    static std::string render(const char * format, const Args &... args)
    {
        std::string out;
        (put(out, format, args), ...);
        return out + format;
    }

    int code_value;
};
}
