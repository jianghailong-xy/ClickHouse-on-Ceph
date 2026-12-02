#pragma once

/// The manifest conformance suite (design section 5.3). It takes a factory of fresh stores, so that the same cases run
/// against every layout: the plain layout here, the omap layout in `P1R.13`.
/// Each failed check is counted and printed; `runManifestConformance` returns the number of failures.

#include <Storages/MergeTree/SharedCatalog/IPartManifestStore.h>
#include <Common/Exception.h>

#include <functional>
#include <iostream>

namespace DB::SharedCatalog::Conformance
{

using StoreFactory = std::function<PartManifestStorePtr()>;

inline PartManifest sampleManifest(size_t files = 5)
{
    PartManifest m;
    for (size_t i = 0; i < files; ++i)
        m.files["col" + std::to_string(i) + ".bin"] = {"b1/rand" + std::to_string(i), i % 2 ? "tenantA" : "", 1000 + i};
    m.projection_files["proj1"]["data.bin"] = {"b1/proj", "", 7};
    m.projection_files["proj1"]["data.mrk3"] = {"b1/projm", "", 8};
    m.small_files["columns.txt"] = "columns format version: 1\n1 columns:\n`x` UInt64\n";
    m.small_files["count.txt"] = "100";
    m.small_files["checksums.txt"] = String("binary\0checksums\xff", 17);
    m.small_files["empty.txt"] = "";
    return m;
}

inline int runManifestConformance(const StoreFactory & factory)
{
    int failures = 0;
    int cases = 0;
    auto check = [&](bool ok, const char * what)
    {
        ++cases;
        if (!ok)
        {
            ++failures;
            std::cout << "FAIL: " << what << std::endl;
        }
    };
    auto throwsWith = [&](int code, const std::function<void()> & f)
    {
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
    const String key = "manifests/11111111-1111-1111-1111-111111111111/22222222-2222-2222-2222-222222222222";

    {
        auto s = factory();
        auto m = sampleManifest();
        check(!s->exists(key), "absent before create");
        check(s->create(key, m), "create returns true");
        check(s->exists(key), "exists after create");
        check(s->read(key) == m, "round trip of the whole manifest");
    }
    {
        auto s = factory();
        auto m = sampleManifest();
        auto other = sampleManifest(2);
        s->create(key, m);
        check(!s->create(key, other), "second create returns false");
        check(s->read(key) == m, "second create does not change the manifest (immutable)");
    }
    {
        auto s = factory();
        s->create(key, sampleManifest());
        auto small = s->readSmallFiles(key, {"count.txt", "columns.txt", "missing.txt", "empty.txt"});
        check(small.size() == 3, "readSmallFiles returns only the existing names");
        check(small["count.txt"] == "100" && small["empty.txt"].empty() && small.count("missing.txt") == 0,
            "readSmallFiles contents, empty file, absent name");
        check(small["columns.txt"] == sampleManifest().small_files["columns.txt"], "readSmallFiles columns.txt");
        auto all = s->readSmallFiles(key, {"checksums.txt"});
        check(all["checksums.txt"] == sampleManifest().small_files["checksums.txt"], "binary small file with NUL and 0xff bytes");
        check(s->readSmallFiles(key, {}).empty(), "readSmallFiles with no names");
    }
    {
        auto s = factory();
        auto m = sampleManifest();
        s->create(key, m);
        auto list = s->readFileList(key);
        check(list.files == m.files && list.projection_files == m.projection_files && list.small_files.empty(),
            "readFileList has files and projection files, no small files");
    }
    {
        auto s = factory();
        PartManifest empty;
        check(s->create(key, empty) && s->read(key) == empty, "empty manifest");
        PartManifest big;
        for (size_t i = 0; i < 5000; ++i)
            big.files["f" + std::to_string(i)] = {"k" + std::to_string(i), "", i};
        big.small_files["checksums.txt"] = String(3 << 20, 'z'); /// a large small-file, 3 MiB
        auto key2 = key + "-big";
        s->create(key2, big);
        check(s->read(key2) == big, "wide manifest with a large small file");
        check(s->readSmallFiles(key2, {"checksums.txt"})["checksums.txt"].size() == (3u << 20), "large small file by key");
        check(s->readFileList(key2).files.size() == 5000, "readFileList of a wide manifest");
    }
    {
        auto s = factory();
        check(throwsWith(ErrorCodes::FILE_DOESNT_EXIST, [&] { s->read(key); }), "read of a missing manifest throws FILE_DOESNT_EXIST");
        check(throwsWith(ErrorCodes::FILE_DOESNT_EXIST, [&] { s->readSmallFiles(key, {"a"}); }), "readSmallFiles of a missing manifest throws");
        check(throwsWith(ErrorCodes::FILE_DOESNT_EXIST, [&] { s->readFileList(key); }), "readFileList of a missing manifest throws");
        check(!s->remove(key), "remove of a missing manifest returns false");
    }
    {
        auto s = factory();
        s->create(key, sampleManifest());
        check(s->remove(key) && !s->exists(key), "remove");
        check(s->create(key, sampleManifest(1)) && s->read(key) == sampleManifest(1), "create after remove");
    }
    {
        auto s = factory();
        s->create(key, sampleManifest());
        s->create(key + "x", sampleManifest(1));
        check(s->read(key) == sampleManifest() && s->read(key + "x") == sampleManifest(1), "manifests under different keys are independent");
    }
    std::cout << "manifest conformance: " << (cases - failures) << "/" << cases << " checks passed" << std::endl;
    return failures;
}

}
