#include <Disks/DiskObjectStorage/MetadataStorages/IMetadataStorage.h>
#include <Disks/DiskObjectStorage/ObjectStorages/Rados/RadosObjectStorage.h>
#include <Common/Exception.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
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

class CommandListUnreferencedObjects final : public ICommand
{
public:
    CommandListUnreferencedObjects() : ICommand("CommandListUnreferencedObjects")
    {
        command_name = "list-unreferenced-objects";
        description = "List raw RADOS objects unreferenced by local metadata. Stop writers and ensure the namespace belongs exclusively to this metadata root before using the listing for manual cleanup.";
    }

    void executeImpl(const CommandLineOptions &, DisksClient & client) override
    {
        const auto disk = client.getCurrentDisk();
        const auto object_storage = disk->getObjectStorage();
        const auto * rados = dynamic_cast<const RadosObjectStorage *>(object_storage.get());
        if (!rados)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "list-unreferenced-objects requires a rados disk");

        const auto metadata = disk->getMetadataStorage();
        if (metadata->getType() != MetadataStorageType::Local)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "list-unreferenced-objects requires local metadata");

        /// Finish reading all metadata before reporting any candidates. The logical sizes in the metadata describe
        /// every referenced stripe, even when the head is missing. Include hidden and hardlinked files.
        UnorderedSetWithMemoryTracking<String> referenced;
        VectorWithMemoryTracking<String> directories{String{}};
        while (!directories.empty())
        {
            String directory = std::move(directories.back());
            directories.pop_back();
            for (auto it = metadata->iterateDirectory(directory); it->isValid(); it->next())
            {
                const String path = it->path();
                if (metadata->existsDirectory(path))
                {
                    directories.push_back(path);
                    continue;
                }
                for (const auto & object : metadata->getStorageObjects(path))
                {
                    if (object.bytes_size == StoredObject::UnknownSize)
                        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unknown object size in metadata file {}", path);
                    const UInt64 count = rados->getStripedObjects().getStripeCount(object.bytes_size);
                    for (UInt64 index = 0; index < count; ++index)
                        referenced.insert(RadosStripedObjects::getStripeKey(object.remote_path, index));
                }
            }
        }

        auto lister = rados->createLister(0, 1, /* all_namespaces= */ false);
        VectorWithMemoryTracking<RadosListedObject> batch;
        while (lister->nextBatch(batch, 1000))
        {
            for (const auto & object : batch)
                if (object.key != ".ch.layout" && !referenced.contains(object.key))
                    std::cout << object.key << '\n';
            batch.clear();
        }
    }
};

CommandPtr makeCommandListUnreferencedObjects()
{
    return std::make_shared<CommandListUnreferencedObjects>();
}

}
