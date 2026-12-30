#include <Storages/MergeTree/SharedCatalog/ICatalogMetaStore.h>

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
    extern const int FILE_DOESNT_EXIST;
    extern const int TABLE_IS_READ_ONLY;
}

/// The meta store of the catalog engine on a disk (design/clickhouse-on-ceph.md section 5.15), which is the same for the plain and
/// the RADOS layout, for operators and tests.
class CommandCatalogMetaStore final : public ICommand
{
public:
    CommandCatalogMetaStore() : ICommand("CommandCatalogMetaStore")
    {
        command_name = "catalog-meta-store";
        description = "Read or change the objects that `SharedCatalogMergeTree` keeps in the meta store of the disk. Actions: "
                      "`identity`; `list`, `remove-directory` (of a directory); `get`, `size`, `put` (from `stdin`), `remove`; `map-read`, "
                      "`map-create`, `map-append` (from `stdin`, a tab-separated name and value per line), `map-remove`; "
                      "`monotonic`, `raise` (with `value`). Changing the objects of a live table can lose its data.";
        options_description.add_options()("action", po::value<String>(), "what to do (mandatory, positional)")(
            "key", po::value<String>(), "the key of the object, or the directory (positional)")(
            "value", po::value<UInt64>(), "the number for `raise`")(
            "name", po::value<std::vector<String>>(), "for `map-read`: only the entries with these names")(
            "page-size", po::value<UInt64>(), "for `list`: list by pages of this size, as the orphan scan does");
        positional_options_description.add("action", 1).add("key", 1);
    }

    void executeImpl(const CommandLineOptions & options, DisksClient & client) override
    {
        const auto disk = client.getCurrentDisk();
        const auto action = getValueFromCommandLineOptionsThrow<String>(options, "action");
        /// The setting `read_only` of a disk is not known to its object storage.
        constexpr std::array read_actions{"identity", "list", "get", "size", "map-read", "monotonic"};
        if (disk->isReadOnly() && std::ranges::find(read_actions, action) == read_actions.end())
            throw Exception(ErrorCodes::TABLE_IS_READ_ONLY, "The disk {} is read-only", disk->getName());

        const auto store = SharedCatalog::createCatalogMetaStore(disk->getObjectStorage(), "scmt/", /*for_operator=*/ true);

        WriteBufferFromFileDescriptor out(STDOUT_FILENO);
        execute(*store, action, options, out);
        out.finalize();
    }

private:
    void execute(SharedCatalog::ICatalogMetaStore & store, const String & action, const CommandLineOptions & options, WriteBuffer & out)
    {
        if (action == "identity")
        {
            writeEscapedString(store.identity(), out);
            writeChar('\n', out);
            return;
        }

        const auto key = getValueFromCommandLineOptionsThrow<String>(options, "key");
        if (action == "list")
            list(store, key, getValueFromCommandLineOptionsWithOptional<UInt64>(options, "page-size"), out);
        else if (action == "remove-directory")
            writeLine(store.removeDirectory(key), out);
        else if (action == "get")
        {
            const auto bytes = store.get(key);
            if (!bytes)
                throw Exception(ErrorCodes::FILE_DOESNT_EXIST, "There is no catalog object `{}`", key);
            writeString(*bytes, out);
        }
        else if (action == "size")
        {
            const auto size = store.size(key);
            if (!size)
                throw Exception(ErrorCodes::FILE_DOESNT_EXIST, "There is no catalog object `{}`", key);
            writeLine(*size, out);
        }
        else if (action == "put")
        {
            String bytes;
            ReadBufferFromFileDescriptor in(STDIN_FILENO);
            readStringUntilEOF(bytes, in);
            writeLine(store.putIfAbsent(key, bytes), out);
        }
        else if (action == "remove")
            writeLine(store.remove(key), out);
        else if (action == "map-read")
        {
            std::optional<VectorWithMemoryTracking<String>> names;
            if (const auto wanted = getValueFromCommandLineOptionsWithOptional<std::vector<String>>(options, "name"))
                names.emplace(wanted->begin(), wanted->end());
            for (const auto & [name, value] : store.mapRead(key, names))
            {
                writeEscapedString(name, out);
                writeChar('\t', out);
                writeEscapedString(value, out);
                writeChar('\n', out);
            }
        }
        else if (action == "map-create")
            writeLine(store.mapCreate(key, readMap(), ""), out);
        else if (action == "map-append")
            store.mapAppend(key, readMap());
        else if (action == "map-remove")
            writeLine(store.mapRemove(key), out);
        else if (action == "monotonic")
        {
            if (const auto value = store.readMonotonic(key))
                writeLine(*value, out);
        }
        else if (action == "raise")
            store.raiseMonotonic(key, getValueFromCommandLineOptionsThrow<UInt64>(options, "value"));
        else
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unknown action `{}` of `catalog-meta-store`", action);
    }

    template <typename T>
    static void writeLine(const T & value, WriteBuffer & out)
    {
        writeText(static_cast<UInt64>(value), out);
        writeChar('\n', out);
    }

    static void list(SharedCatalog::ICatalogMetaStore & store, const String & directory, std::optional<UInt64> page_size, WriteBuffer & out)
    {
        const auto write = [&](const String & key)
        {
            writeEscapedString(key, out);
            writeChar('\n', out);
        };
        if (!page_size)
        {
            for (const auto & key : store.listKeys(directory))
                write(key);
            return;
        }
        String cursor;
        do
        {
            auto page = store.listPage(directory, cursor, *page_size, /*with_time=*/ false);
            for (const auto & object : page.objects)
                write(object.key);
            cursor = std::move(page.next);
        } while (!cursor.empty());
    }

    static SharedCatalog::CatalogMap readMap()
    {
        SharedCatalog::CatalogMap entries;
        ReadBufferFromFileDescriptor in(STDIN_FILENO);
        while (!in.eof())
        {
            String name;
            String value;
            readEscapedString(name, in);
            assertChar('\t', in);
            readEscapedString(value, in);
            assertChar('\n', in);
            entries.insert_or_assign(std::move(name), std::move(value));
        }
        return entries;
    }
};

CommandPtr makeCommandCatalogMetaStore()
{
    return std::make_shared<CommandCatalogMetaStore>();
}

}
