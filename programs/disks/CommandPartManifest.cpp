#include <Storages/MergeTree/SharedCatalog/ICatalogMetaStore.h>
#include <Storages/MergeTree/SharedCatalog/IPartManifestStore.h>
#include <Storages/MergeTree/SharedCatalog/PartManifestStorePlain.h>
#include <Storages/MergeTree/SharedCatalog/PartManifestStoreRados.h>
#include <Common/VectorWithMemoryTracking.h>

#include <Disks/IDisk.h>
#include <IO/ReadBufferFromFileDescriptor.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromFileDescriptor.h>
#include <IO/WriteHelpers.h>
#include <Common/Exception.h>
#include <DisksClient.h>
#include <ICommand.h>

#include <algorithm>
#include <array>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int TABLE_IS_READ_ONLY;
}

/// Part manifests of `SharedCatalogMergeTree` on a disk (design/clickhouse-on-ceph.md section 5.3): the plain layout on
/// `local_blob_storage` / `s3`, and the omap layout on a `rados` disk. Operators and the conformance suite use it.
class CommandPartManifest final : public ICommand
{
public:
    CommandPartManifest() : ICommand("CommandPartManifest")
    {
        command_name = "catalog-part-manifest";
        description = "Read or change the part manifests that `SharedCatalogMergeTree` keeps on the disk. Actions: "
                      "`create` (from `stdin`), `read`, `read-small-files`, `read-file-list`, `exists`, `remove`. "
                      "Changing the manifests of a live table can lose its data.";
        options_description.add_options()("action", po::value<String>(), "what to do (mandatory, positional)")(
            "key", po::value<String>(), "the key of the manifest (positional)")(
            "name", po::value<std::vector<String>>(), "for `read-small-files`: the small files to read");
        positional_options_description.add("action", 1).add("key", 1);
    }

    void executeImpl(const CommandLineOptions & options, DisksClient & client) override
    {
        const auto disk = client.getCurrentDisk();
        const auto action = getValueFromCommandLineOptionsThrow<String>(options, "action");
        constexpr std::array read_actions{"read", "read-small-files", "read-file-list", "exists"};
        if (disk->isReadOnly() && std::ranges::find(read_actions, action) == read_actions.end())
            throw Exception(ErrorCodes::TABLE_IS_READ_ONLY, "The disk {} is read-only", disk->getName());

        const auto meta = SharedCatalog::createCatalogMetaStore(disk->getObjectStorage(), "scmt/");
        SharedCatalog::PartManifestStorePtr store;
        if (meta->hasNativeMaps())
            store = std::make_shared<SharedCatalog::PartManifestStoreRados>(meta);
        else
            store = std::make_shared<SharedCatalog::PartManifestStorePlain>(meta);

        WriteBufferFromFileDescriptor out(STDOUT_FILENO);
        execute(*store, action, options, out);
        out.finalize();
    }

private:
    void execute(
        SharedCatalog::IPartManifestStore & store, const String & action, const CommandLineOptions & options, WriteBuffer & out)
    {
        const auto key = getValueFromCommandLineOptionsThrow<String>(options, "key");
        if (action == "create")
            writeLine(store.create(key, readManifest()), out);
        else if (action == "read")
            writeManifest(store.read(key), out, /*small_files=*/ true, /*files=*/ true);
        else if (action == "read-small-files")
        {
            VectorWithMemoryTracking<String> names;
            if (const auto wanted = getValueFromCommandLineOptionsWithOptional<std::vector<String>>(options, "name"))
                names.assign(wanted->begin(), wanted->end());
            SharedCatalog::PartManifest manifest;
            manifest.small_files = store.readSmallFiles(key, names);
            writeManifest(manifest, out, /*small_files=*/ true, /*files=*/ false);
        }
        else if (action == "read-file-list")
            writeManifest(store.readFileList(key), out, /*small_files=*/ false, /*files=*/ true);
        else if (action == "exists")
            writeLine(store.exists(key), out);
        else if (action == "remove")
            writeLine(store.remove(key), out);
        else
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unknown action `{}` of `catalog-part-manifest`", action);
    }

    template <typename T>
    static void writeLine(const T & value, WriteBuffer & out)
    {
        writeText(static_cast<UInt64>(value), out);
        writeChar('\n', out);
    }

    static SharedCatalog::PartManifest readManifest()
    {
        SharedCatalog::PartManifest manifest;
        ReadBufferFromFileDescriptor in(STDIN_FILENO);
        while (!in.eof())
        {
            String kind;
            readEscapedString(kind, in);
            assertChar('\t', in);
            if (kind == "f")
            {
                String name;
                SharedCatalog::ManifestBlobRef ref;
                readEscapedString(name, in);
                assertChar('\t', in);
                readEscapedString(ref.blob_key, in);
                assertChar('\t', in);
                readEscapedString(ref.blob_namespace, in);
                assertChar('\t', in);
                readText(ref.size, in);
                assertChar('\n', in);
                manifest.files.emplace(std::move(name), std::move(ref));
            }
            else if (kind == "p")
            {
                String projection;
                String name;
                SharedCatalog::ManifestBlobRef ref;
                readEscapedString(projection, in);
                assertChar('\t', in);
                readEscapedString(name, in);
                assertChar('\t', in);
                readEscapedString(ref.blob_key, in);
                assertChar('\t', in);
                readEscapedString(ref.blob_namespace, in);
                assertChar('\t', in);
                readText(ref.size, in);
                assertChar('\n', in);
                manifest.projection_files[projection].emplace(std::move(name), std::move(ref));
            }
            else if (kind == "s")
            {
                String name;
                UInt64 length = 0;
                readEscapedString(name, in);
                assertChar('\t', in);
                readText(length, in);
                assertChar('\n', in);
                String contents(length, '\0');
                in.readStrict(contents.data(), length);
                manifest.small_files.emplace(std::move(name), std::move(contents));
            }
            else
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unknown manifest record `{}`", kind);
        }
        return manifest;
    }

    static void writeRef(const String & kind, const String & prefix, const String & name, const SharedCatalog::ManifestBlobRef & ref, WriteBuffer & out)
    {
        writeEscapedString(kind, out);
        writeChar('\t', out);
        if (!prefix.empty())
        {
            writeEscapedString(prefix, out);
            writeChar('\t', out);
        }
        writeEscapedString(name, out);
        writeChar('\t', out);
        writeEscapedString(ref.blob_key, out);
        writeChar('\t', out);
        writeEscapedString(ref.blob_namespace, out);
        writeChar('\t', out);
        writeText(ref.size, out);
        writeChar('\n', out);
    }

    static void writeManifest(const SharedCatalog::PartManifest & manifest, WriteBuffer & out, bool small_files, bool files)
    {
        if (files)
        {
            for (const auto & [name, ref] : manifest.files)
                writeRef("f", "", name, ref, out);
            for (const auto & [projection, projection_files] : manifest.projection_files)
                for (const auto & [name, ref] : projection_files)
                    writeRef("p", projection, name, ref, out);
        }
        if (small_files)
        {
            for (const auto & [name, contents] : manifest.small_files)
            {
                writeEscapedString("s", out);
                writeChar('\t', out);
                writeEscapedString(name, out);
                writeChar('\t', out);
                writeText(contents.size(), out);
                writeChar('\n', out);
                out.write(contents.data(), contents.size());
            }
        }
    }
};

CommandPtr makeCommandPartManifest()
{
    return std::make_shared<CommandPartManifest>();
}

}
