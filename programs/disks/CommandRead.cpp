#include <IO/ReadBufferFromFile.h>
#include <IO/WriteBufferFromFile.h>
#include <IO/copyData.h>
#include <Interpreters/Context.h>
#include <Common/Exception.h>
#include <Common/PODArray.h>
#include <Common/TerminalSize.h>
#include <ICommand.h>
#include <Common/logger_useful.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int CANNOT_READ_ALL_DATA;
}

class CommandRead final : public ICommand
{
public:
    CommandRead() : ICommand("CommandRead")
    {
        command_name = "read";
        description = "Read a file from `path-from` to `path-to`";
        options_description.add_options()("path-from", po::value<String>(), "file from which we are reading (mandatory, positional)")(
            "path-to", po::value<String>(), "file to which we are writing, defaults to `stdout`")(
            "offset", po::value<size_t>(), "start reading at this byte of the file, with a seek")(
            "length", po::value<size_t>(), "read at most this many bytes")(
            "read-at", "read the range with positional reads (`readBigAt`), as parallel readers do, instead of a seek");
        positional_options_description.add("path-from", 1);
    }

    void executeImpl(const CommandLineOptions & options, DisksClient & client) override
    {
        const auto & disk = client.getCurrentDiskWithPath();
        String path_from = disk.getRelativeFromRoot(getValueFromCommandLineOptionsThrow<String>(options, "path-from"));
        std::optional<String> path_to = getValueFromCommandLineOptionsWithOptional<String>(options, "path-to");

        /// A range of the file (for the object storage conformance suite, plan item `P1R.9`): from `offset`, at most
        /// `length` bytes, clamped to the end of the file.
        const size_t offset = getValueFromCommandLineOptionsWithDefault<size_t>(options, "offset", 0);
        const std::optional<size_t> length = getValueFromCommandLineOptionsWithOptional<size_t>(options, "length");
        const bool read_at = options.contains("read-at");
        const bool ranged = offset != 0 || length.has_value() || read_at;

        auto in = disk.getDisk()->readFile(path_from, getReadSettings());
        std::unique_ptr<WriteBufferFromFileBase> out = {};
        if (path_to.has_value())
        {
            String relative_path_to = disk.getRelativeFromRoot(path_to.value());
            out = disk.getDisk()->writeFile(relative_path_to);
            LOG_INFO(log, "Writing file from '{}' to '{}' at disk '{}'", path_from, path_to.value(), disk.getDisk()->getName());
        }
        else
        {
            out = std::make_unique<WriteBufferFromFileDescriptor>(STDOUT_FILENO);
            LOG_INFO(log, "Writing file from '{}' to 'stdout' at disk '{}'", path_from, disk.getDisk()->getName());
        }

        if (!ranged)
        {
            copyData(*in, *out);
        }
        else
        {
            const size_t file_size = disk.getDisk()->getFileSize(path_from);
            const size_t begin = std::min(offset, file_size);
            const size_t end = length ? begin + std::min(*length, file_size - begin) : file_size;

            if (read_at)
            {
                if (!in->supportsReadAt())
                    throw Exception(ErrorCodes::BAD_ARGUMENTS, "The read buffer of the disk {} does not support positional reads",
                        disk.getDisk()->getName());
                /// Chunks smaller than the stripes and parts of the storages, so that the ranges cross their boundaries.
                PODArray<char> chunk(64 * 1024 + 1);
                for (size_t pos = begin; pos < end;)
                {
                    const size_t want = std::min(chunk.size(), end - pos);
                    const size_t got = in->readBigAt(chunk.data(), want, pos, nullptr);
                    if (got == 0)
                        throw Exception(ErrorCodes::CANNOT_READ_ALL_DATA, "Positional read of {} at {} returned no data before byte {}",
                            path_from, pos, end);
                    out->write(chunk.data(), got);
                    pos += got;
                }
            }
            else
            {
                if (begin != 0)
                    in->seek(begin, SEEK_SET);
                copyData(*in, *out, end - begin);
            }
        }

        if (!path_to.has_value())
            out->write('\n');
        out->finalize();
    }
};

CommandPtr makeCommandRead()
{
    return std::make_shared<DB::CommandRead>();
}

}
