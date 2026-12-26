#include <Storages/MergeTree/SharedCatalog/BlobsetJournal.h>

#include <Common/ProfileEvents.h>
#include <Common/SetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <base/defines.h>

#include <algorithm>
#include <mutex>

namespace ProfileEvents
{
    extern const Event SharedCatalogJournalWrites;
    extern const Event SharedCatalogJournalKeys;
}

namespace DB::SharedCatalog
{

struct BlobsetJournal::State
{
    State(Blobset blobset_, std::shared_ptr<ICatalogMetaStore> store_)
        : blobset(std::move(blobset_)), store(std::move(store_))
    {
    }

    const Blobset blobset;
    const std::shared_ptr<ICatalogMetaStore> store;

    /// Held during an append: the other threads that need a key wait for the same block instead of recording one each.
    std::mutex mutex;
    /// In the journal, and not returned yet.
    VectorWithMemoryTracking<String> free_blob_keys TSA_GUARDED_BY(mutex);
    size_t next_block_size TSA_GUARDED_BY(mutex) = FIRST_BLOCK_SIZE;
    SetWithMemoryTracking<UUID> expected_manifests TSA_GUARDED_BY(mutex);
    SetWithMemoryTracking<UUID> recorded_manifests TSA_GUARDED_BY(mutex);

    /// Records `blob_keys` and the expected manifests. If it throws, some of them may be in the journal.
    void append(const VectorWithMemoryTracking<String> & blob_keys) TSA_REQUIRES(mutex)
    {
        /// The value tells the orphan scan (design section 5.6) which catalog root has the record of the blobset: several roots can
        /// share an object storage.
        CatalogMap entries;
        for (const auto & key : blob_keys)
            entries.emplace(key, blobset.catalogRoot());
        for (const auto & part : expected_manifests)
            entries.emplace(blobset.manifestKey(part), blobset.catalogRoot());

        store->mapAppend(blobset.journalKey(), entries);
        /// Does not allocate: what is in the journal is known as recorded.
        recorded_manifests.merge(expected_manifests);

        ProfileEvents::increment(ProfileEvents::SharedCatalogJournalWrites);
        ProfileEvents::increment(ProfileEvents::SharedCatalogJournalKeys, entries.size());
    }
};

BlobsetJournal::BlobsetJournal(Blobset blobset_, std::shared_ptr<ICatalogMetaStore> store_)
    : state(std::make_shared<State>(std::move(blobset_), std::move(store_)))
{
}

const Blobset & BlobsetJournal::blobset() const
{
    return state->blobset;
}

void BlobsetJournal::expectManifest(const UUID & part) const
{
    std::lock_guard lock(state->mutex);
    if (!state->recorded_manifests.contains(part))
        state->expected_manifests.insert(part);
}

String BlobsetJournal::allocateBlob() const
{
    std::lock_guard lock(state->mutex);
    if (state->free_blob_keys.empty())
    {
        VectorWithMemoryTracking<String> keys;
        keys.reserve(state->next_block_size);
        for (size_t i = 0; i < state->next_block_size; ++i)
            keys.push_back(state->blobset.newBlobKey());

        state->append(keys);
        state->free_blob_keys = std::move(keys);
        state->next_block_size = std::min(state->next_block_size * 2, MAX_BLOCK_SIZE);
    }

    String key = std::move(state->free_blob_keys.back());
    state->free_blob_keys.pop_back();
    return key;
}

String BlobsetJournal::recordManifest(const UUID & part) const
{
    String key = manifestKey(part);
    std::lock_guard lock(state->mutex);
    if (!state->recorded_manifests.contains(part))
    {
        state->expected_manifests.insert(part);
        state->append({});
    }
    return key;
}

}
