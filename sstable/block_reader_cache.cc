#include "sstable/block_reader_cache.h"

#include "common/thread_pool.h"
#include "sstable/block_reader.h"
#include "sstable/lru_block_item.h"
#include "sstable/lru_table_item.h"
#include "sstable/table_reader.h"
#include "sstable/table_reader_cache.h"

namespace {

// Offsets of blocks of an SST are far from being random (they are around
// multiples of block size), so all bits of sst id and block offset are mixed
// (finalizer of MurmurHash3) to spread blocks evenly over shards.
uint64_t HashBlock(std::pair<kvs::SSTId, kvs::BlockOffset> block_info) {
  uint64_t hash = block_info.first * 0x9E3779B97F4A7C15ULL + block_info.second;
  hash ^= hash >> 33;
  hash *= 0xFF51AFD7ED558CCDULL;
  hash ^= hash >> 33;
  hash *= 0xC4CEB9FE1A85EC53ULL;
  hash ^= hash >> 33;

  return hash;
}

} // namespace

namespace kvs {

namespace sstable {

BlockReaderCache::BlockReaderCache(int capacity,
                                   const kvs::ThreadPool *const thread_pool)
    : capacity_(capacity), thread_pool_(thread_pool), shutdown_(false) {
  bg_thread_done_ =
      thread_pool_->Enqueue(&BlockReaderCache::ExecuteBgThread, this);
}

BlockReaderCache::~BlockReaderCache() { Shutdown(); }

void BlockReaderCache::Shutdown() {
  {
    // shutdown_ MUST be changed while holding bg_mutex_. Otherwise background
    // thread, which has just checked it but hasn't started waiting yet, would
    // miss the notification below and sleep forever.
    std::scoped_lock lock_bg(bg_mutex_);
    shutdown_.store(true);
  }
  bg_cv_.notify_all();

  // Background thread is executed by thread pool and it uses data of this
  // object. So this object can only be destroyed after that thread has
  // finished.
  if (bg_thread_done_.valid()) {
    bg_thread_done_.wait();
  }
}

std::shared_ptr<LRUBlockItem> BlockReaderCache::GetLRUBlockItem(
    std::pair<SSTId, BlockOffset> block_info) const {
  std::shared_lock rlock(mutex_);
  auto iterator = block_reader_cache_.find(block_info);
  if (iterator == block_reader_cache_.end()) {
    return nullptr;
  }

  // Increase ref count
  iterator->second->IncRef();

  return iterator->second;
}

// NOT THREAD_SAFE
std::shared_ptr<LRUBlockItem> BlockReaderCache::AddNewBlockReaderThenGet(
    std::pair<SSTId, BlockOffset> block_info,
    std::shared_ptr<LRUBlockItem> lru_block_item, bool add_then_get) const {
  // Insert new block reader into cache
  std::scoped_lock rwlock(mutex_);

  if (block_reader_cache_.size() >= capacity_) {
    if (!Evict()) {
      return nullptr;
    }
  }

  bool success =
      block_reader_cache_.insert({block_info, std::move(lru_block_item)})
          .second;

  // Get block reader that MAYBE inserted
  auto iterator = block_reader_cache_.find(block_info);

  if (add_then_get) {
    // Increase ref count if need to get
    iterator->second->IncRef();
  }

  if (iterator->second->GetRefCount() < 1) {
    // This BlockReader should be put in free_list_
    AddToFreeList(block_info);
  }

  return iterator->second;
}

// NOT THREAD-SAFE
bool BlockReaderCache::Evict() const {
  while (!free_list_.empty() && !block_reader_cache_.empty()) {
    std::pair<SSTId, BlockOffset> block_info = free_list_.front();
    free_list_.pop_front();
    blocks_in_free_list_.erase(block_info);

    auto iterator = block_reader_cache_.find(block_info);
    if (iterator == block_reader_cache_.end() ||
        iterator->second->GetRefCount() >= 1) {
      // Stale entry: this block isn't in cache anymore, or it is in use
      // again. A block in use MUST stay in cache, it is added into free_list_
      // again when it is released.
      continue;
    }

    // Erase from cache
    block_reader_cache_.erase(iterator);
    return true;
  }

  return false;
}

void BlockReaderCache::AddVictim(
    std::pair<SSTId, BlockOffset> block_info) const {
  std::scoped_lock rwlock(mutex_);
  AddToFreeList(block_info);
}

// NOT THREAD-SAFE
void BlockReaderCache::AddToFreeList(
    std::pair<SSTId, BlockOffset> block_info) const {
  // A block is released after EACH operation that uses it (each read that
  // finds it in cache), while an entry of free_list_ is only removed when
  // cache is full. So only 1 entry is kept for each block, otherwise
  // free_list_ grows forever.
  if (blocks_in_free_list_.insert(block_info).second) {
    free_list_.push_back(block_info);
  }
}

size_t BlockReaderCache::GetFreeListSize() const {
  std::shared_lock rlock(mutex_);
  return free_list_.size();
}

void BlockReaderCache::ExecuteBgThread() const {
  while (!shutdown_) {
    {
      std::unique_lock rwlock_bg(bg_mutex_);
      bg_cv_.wait(rwlock_bg, [this]() {
        return this->shutdown_ || !this->item_cache_queue_.empty() ||
               !this->victim_queue_.empty();
      });

      if (this->shutdown_ && this->item_cache_queue_.empty() &&
          this->victim_queue_.empty()) {
        return;
      }

      while (!victim_queue_.empty()) {
        std::shared_ptr<LRUBlockItem> item = victim_queue_.front();
        victim_queue_.pop();

        item->Unref();
      }

      while (!item_cache_queue_.empty()) {
        ItemCache item = item_cache_queue_.front();
        item_cache_queue_.pop();

        AddNewBlockReaderThenGet(item.info, item.item, item.add_then_get);
      }
    }
  }
}

db::GetStatus
BlockReaderCache::GetValue(std::string_view key, TxnId txn_id,
                           std::pair<SSTId, BlockOffset> block_info,
                           uint64_t block_size,
                           const TableReader *const table_reader) const {
  assert(table_reader);
  db::GetStatus status;

  std::shared_ptr<LRUBlockItem> lru_block_item = GetLRUBlockItem(block_info);
  if (lru_block_item && lru_block_item->GetBlockReader()) {
    // tablereader had already been in cache
    status = lru_block_item->GetBlockReader()->GetValue(key, txn_id);
    {
      std::scoped_lock rwlock_bg(bg_mutex_);
      victim_queue_.push(lru_block_item);
      bg_cv_.notify_one();
    }

    return status;
  }

  // Create new tablereader
  std::unique_ptr<BlockReader> new_block_reader =
      table_reader->CreateAndSetupDataForBlockReader(block_info.second,
                                                     block_size);
  if (!new_block_reader) {
    status.type = db::ValueType::kTooManyOpenFiles;
    return status;
  }

  auto new_lru_block_item = std::make_shared<LRUBlockItem>(
      block_info, std::move(new_block_reader), this);
  status = new_lru_block_item->GetBlockReader()->GetValue(key, txn_id);

  {
    std::scoped_lock rwlock_bg(bg_mutex_);
    item_cache_queue_.push(
        {block_info, new_lru_block_item, false /*need_to_get*/});
    bg_cv_.notify_one();
  }

  return status;
}

const BlockReaderCache *GetBlockReaderCacheOfBlock(
    const std::vector<std::unique_ptr<BlockReaderCache>> &block_reader_caches,
    std::pair<SSTId, BlockOffset> block_info) {
  if (block_reader_caches.empty()) {
    return nullptr;
  }

  return block_reader_caches[HashBlock(block_info) % block_reader_caches.size()]
      .get();
}

} // namespace sstable

} // namespace kvs