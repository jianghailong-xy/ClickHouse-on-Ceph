#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage.h>
#include <Disks/DiskObjectStorage/ObjectStorages/ObjectStorageIterator.h>
#include <Disks/DiskObjectStorage/ObjectStorages/Rados/RadosObjectStorage.h>
#include <Common/Exception.h>
#include <Common/VectorWithMemoryTracking.h>
#include <DisksClient.h>
#include <ICommand.h>

#include <iostream>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}

/// Lists the objects of the object storage of the current disk with `IObjectStorage::iterate` (plan item `P1R.7`), for the
/// object storage conformance suite (`P1R.9`). On a `rados` disk also one PG slice of the listing, and with `--raw`
/// every RADOS object, stripes included (design section 4.6), on which `P1R.10` builds the listing of objects that no
/// local metadata references. Objects come in the order of the storage: hash order on RADOS. A prefix is relative to the
/// common key prefix of the storage (the key of the endpoint on `s3`, the path on `local_blob_storage`, nothing on
/// `rados`, whose disk has a namespace of its own), so that a listing covers only the objects of the disk on every
/// storage; the keys are printed in full, as the metadata of the files records them. With `--file`, the objects that
/// the metadata of one file references, which the suite compares with the listing.
class CommandListObjects final : public ICommand
{
public:
    explicit CommandListObjects() : ICommand("CommandListObjects")
    {
        command_name = "list-objects";
        description = "List the objects of the object storage of the current disk";
        options_description.add_options()
            ("prefix", po::value<String>(), "list only the objects whose key starts with it (positional)")
            ("metadata", "print the size of every object after its key, from `getObjectMetadata`")
            ("slice", po::value<size_t>(), "rados: list only PG slice <slice> of <slices>")
            ("slices", po::value<size_t>(), "rados: the number of PG slices, with --slice")
            ("raw", "rados: every RADOS object of the namespace of the disk, stripes included")
            ("all-namespaces", "rados, with --raw: the objects of all namespaces of the pool, each after its namespace")
            ("batch-size", po::value<size_t>(), "objects per listing request (default: the storage's)")
            ("file", po::value<String>(), "instead of listing the storage, the objects that the metadata of this file references");
        positional_options_description.add("prefix", 1);
    }

    void executeImpl(const CommandLineOptions & options, DisksClient & client) override
    {
        const auto & disk = client.getCurrentDiskWithPath().getDisk();
        ObjectStoragePtr object_storage = disk->getObjectStorage();

        const String prefix
            = object_storage->getCommonKeyPrefix() + getValueFromCommandLineOptionsWithDefault<String>(options, "prefix", "");
        const bool with_metadata = options.contains("metadata");
        const size_t batch_size = getValueFromCommandLineOptionsWithDefault<size_t>(options, "batch-size", 0);
        const bool raw = options.contains("raw");
        const bool all_namespaces = options.contains("all-namespaces");
        const bool sliced = options.contains("slice") || options.contains("slices");

        if (all_namespaces && !raw)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "--all-namespaces needs --raw");
        if (sliced && !(options.contains("slice") && options.contains("slices")))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "--slice and --slices go together");

        if (options.contains("file"))
        {
            if (options.contains("prefix") || raw || all_namespaces || sliced || options.contains("batch-size"))
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "--file can be used only with --metadata");
            const String path = client.getCurrentDiskWithPath().getRelativeFromRoot(getValueFromCommandLineOptions<String>(options, "file"));
            for (const auto & object : disk->getStorageObjects(path))
            {
                std::cout << object.remote_path;
                if (with_metadata)
                    std::cout << '\t' << object_storage->getObjectMetadata(object.remote_path, /* with_tags= */ false).size_bytes;
                std::cout << '\n';
            }
            return;
        }

        const auto * rados = dynamic_cast<const RadosObjectStorage *>(object_storage.get());
        if ((raw || sliced) && !rados)
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "--raw, --slice and --slices need a rados disk, but the object storage of the disk {} is {}",
                disk->getName(), object_storage->getName());

        const size_t slice = sliced ? getValueFromCommandLineOptions<size_t>(options, "slice") : 0;
        const size_t slices = sliced ? getValueFromCommandLineOptions<size_t>(options, "slices") : 1;

        if (raw)
        {
            if (with_metadata)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "--metadata cannot be used with --raw: a stripe has no metadata");
            auto lister = rados->createLister(slice, slices, all_namespaces);
            VectorWithMemoryTracking<RadosListedObject> batch;
            while (lister->nextBatch(batch, batch_size ? batch_size : 1000))
            {
                for (const auto & object : batch)
                {
                    if (!object.key.starts_with(prefix))
                        continue;
                    if (all_namespaces)
                        std::cout << object.nspace << '\t';
                    std::cout << object.key << '\n';
                }
                batch.clear();
            }
            return;
        }

        ObjectStorageIteratorPtr it = sliced ? rados->iterateSlice(prefix, slice, slices, batch_size)
                                             : object_storage->iterate(prefix, batch_size, /* with_tags= */ false, std::nullopt);
        for (; it->isValid(); it->next())
        {
            const auto object = it->current();
            std::cout << object->getPath();
            if (with_metadata)
                std::cout << '\t' << object_storage->getObjectMetadata(object->getPath(), /* with_tags= */ false).size_bytes;
            std::cout << '\n';
        }
    }
};

CommandPtr makeCommandListObjects()
{
    return std::make_shared<DB::CommandListObjects>();
}

}
