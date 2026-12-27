#ifndef SSTABLE_BLOCK_READER_CACHE_H
#define SSTABLE_BLOCK_READER_CACHE_H

#include "common/macros.h"
#include "db/status.h"
#include "sstable/block_index.h"

// libC++
#include <cassert>
#include <condition_variable>
#include <functional>
#include <future>
#include <list>
#include <map>
#include <memory>
#include <mutex>
#include <queue>
#include <shared_mutex>
#include <string_view>
#include <thread>
#include <unordered_map>
#include <utility>
#include <vector>

namespace kvs {

class ThreadPool;

namespace sstable {

class BlockReader;
class LRUBlockItem;
class LRUTableItem;
class TableReaderCache;
class TableReader;

class BlockReaderCache {
public:
  BlockReaderCache(int capacity, const kvs::ThreadPool *const thread_pool);

  // Call Shutdown()
  ~BlockReaderCache();

  // No copy allowed
  BlockReaderCache(const BlockReaderCache &) = delete;
  BlockReaderCache &operator=(BlockReaderCache &) = delete;

  // Move constructor/assignment
  BlockReaderCache(BlockReaderCache &&) = delete;
  BlockReaderCache &operator=(BlockReaderCache &&) = delete;

  std::shared_ptr<LRUBlockItem>
  GetLRUBlockItem(std::pair<SSTId, BlockOffset> lock_info) const;

  std::shared_ptr<LRUBlockItem>
  AddNewBlockReaderThenGet(std::pair<SSTId, BlockOffset> block_info,
                           std::shared_ptr<LRUBlockItem> block_reader,
                           bool add_then_get) const;

  db::GetStatus GetValue(std::string_view key, TxnId txn_id,
                         std::pair<SSTId, BlockOffset> block_info,
                         uint64_t block_size,
                         const TableReader *const table_reader) const;

  void AddVictim(std::pair<SSTId, BlockOffset> block_info) const;

  // Stop background thread and wait until it has really finished. After this
  // method returns, no thread of thread pool touches this object anymore.
  // It is safe to call this method many times, but NOT concurrently.
  void Shutdown();

private:
  // NOT THREAD-SAFE
  bool Evict() const;

  // Background thread that
  // add LRUBlockItem into cache
  // or add LRUBlockItem into victim list
  void ExecuteBgThread() const;

  // Custom hash for pair<int, int>
  struct pair_hash {
    size_t operator()(const std::pair<SSTId, BlockOffset> &p) const noexcept {
      // Combine the hashes of both sst id and block offset
      return std::hash<uint64_t>()(p.first) ^
             (std::hash<uint64_t>()(p.second) << 1);
    }
  };

  struct pair_equal {
    bool operator()(const std::pair<SSTId, BlockOffset> &a,
                    const std::pair<SSTId, BlockOffset> &b) const noexcept {
      return a.first == b.first && a.second == b.second;
    }
  };

  mutable std::unordered_map<std::pair<SSTId, BlockOffset>,
                             std::shared_ptr<LRUBlockItem>, pair_hash,
                             pair_equal>
      block_reader_cache_;

  const int capacity_;

  mutable std::list<std::pair<SSTId, BlockOffset>> free_list_;

  struct ItemCache {
    std::pair<SSTId, BlockOffset> info;

    std::shared_ptr<LRUBlockItem> item;

    bool add_then_get;
  };

  mutable std::shared_mutex mutex_;

  mutable std::queue<std::shared_ptr<LRUBlockItem>> victim_queue_;

  mutable std::queue<ItemCache> item_cache_queue_;

  mutable std::mutex bg_mutex_;

  mutable std::condition_variable bg_cv_;

  std::atomic<bool> shutdown_;

  // kvs::ThreadPool *thread_pool_;
  const kvs::ThreadPool *const thread_pool_;

  // Become ready when background thread (ExecuteBgThread) has finished
  std::future<void> bg_thread_done_;
};

// Block cache is divided into many shards, each of them is a BlockReaderCache.
// Return the shard that is responsible for a block, or nullptr if block cache
// is disabled (there is no shard).
// The shard is chosen based on identity of the block, NOT on the key that is
// being looked up. So a block is always looked up in, and added into, the same
// shard, no matter which of its keys is needed.
const BlockReaderCache *GetBlockReaderCacheOfBlock(
    const std::vector<std::unique_ptr<BlockReaderCache>> &block_reader_caches,
    std::pair<SSTId, BlockOffset> block_info);

} // namespace sstable

} // namespace kvs

#endif // SSTABLE_BLOCK_READER_CACHE_H