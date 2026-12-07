#include <Disks/DiskObjectStorage/ObjectStorages/Rados/RadosObjectStorage.h>
#include <Disks/DiskObjectStorage/ObjectStorages/StoredObject.h>
#include <Disks/WriteMode.h>
#include <IO/ReadBufferFromFileBase.h>
#include <IO/WriteBufferFromFileBase.h>
#include <Common/Exception.h>
#include <Common/ThreadPool.h>
#include <base/scope_guard.h>

#include <Poco/AutoPtr.h>
#include <Poco/Util/XMLConfiguration.h>

#include <algorithm>
#include <cstdio>
#include <string_view>

using namespace DB;

int main(int argc, char ** argv)
try
{
    if (argc != 2)
    {
        std::fprintf(stderr, "Usage: %s <rados.xml with the single-host Ceph client paths>\n", argv[0]);
        return 2;
    }

    GlobalThreadPool::initialize(16, 4, 16, 0, 0);
    const Poco::AutoPtr<Poco::Util::XMLConfiguration> config = new Poco::Util::XMLConfiguration(argv[1]);
    auto settings = RadosSettings::fromConfig(*config, "storage_configuration.disks.rados_small_stripes");
    const size_t stripe_size = settings.stripe_size;
    const size_t object_size = 2 * stripe_size + 37;
    RadosObjectStorage storage("rados_small_stripes", std::move(settings));
    const StoredObject object("read-big-at-" + RadosStripedObjects::generateObjectID());

    String payload(object_size, '\0');
    for (size_t i = 0; i < payload.size(); ++i)
        payload[i] = static_cast<char>(i % 251);

    {
        auto writer = storage.writeObject(object, WriteMode::Rewrite);
        writer->write(payload.data(), payload.size());
        writer->finalize();
    }
    SCOPE_FAIL({
        try
        {
            storage.removeObjectIfExists(object);
        }
        catch (...)
        {
            tryLogCurrentException(__PRETTY_FUNCTION__);
        }
    });

    auto reader = storage.readObject(object, {});
    if (!reader->supportsReadAt())
    {
        std::fprintf(stderr, "rados_small_stripes reader does not support readBigAt\n");
        storage.removeObjectIfExists(object);
        return 1;
    }

    size_t failures = 0;
    auto check = [&](const char * label, size_t offset, size_t requested)
    {
        constexpr char untouched = '\xff';
        String actual(requested, untouched);
        const size_t expected_size = offset < payload.size() ? std::min(requested, payload.size() - offset) : 0;
        const auto expected = std::string_view(payload).substr(std::min(offset, payload.size()), expected_size);
        const size_t read = reader->readBigAt(actual.data(), requested, offset, {});
        const bool matches = std::string_view(actual).substr(0, expected_size) == expected;
        const bool tail_untouched = std::ranges::all_of(std::string_view(actual).substr(expected_size), [](char c) { return c == untouched; });
        const bool ok = read == expected_size && matches && tail_untouched;
        std::printf("%s: %s (offset %zu, requested %zu, expected %zu, read %zu, bytes %s, tail %s)\n",
            ok ? "PASS" : "FAIL", label, offset, requested, expected_size, read, matches ? "match" : "differ",
            tail_untouched ? "untouched" : "overwritten");
        failures += !ok;
    };

    check("within a stripe", 13, 31);
    check("across a stripe boundary", stripe_size - 13, 31);
    check("range extends past the object end", object_size - 13, 31);
    check("range begins past the object end", object_size + 1, 31);
    storage.removeObjectIfExists(object);
    return failures ? 1 : 0;
}
catch (...)
{
    DB::tryLogCurrentException(__PRETTY_FUNCTION__);
    std::fprintf(stderr, "%s\n", DB::getCurrentExceptionMessage(false).c_str());
    return 2;
}
