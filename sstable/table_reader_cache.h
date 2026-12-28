#ifndef SSTABLE_TABLE_READER_CACHE_H
#define SSTABLE_TABLE_READER_CACHE_H

#include "common/macros.h"
#include "db/status.h"
#include "sstable/block_index.h"

// libC++
#include <atomic>
#include <condition_variable>
#include <future>
#include <list>
#include <memory>
#include <mutex>
#include <queue>
#include <shared_mutex>
#include <string_view>
#include <thread>
#include <unordered_map>
#include <unordered_set>

namespace kvs {

class ThreadPool;

namespace db {
class DBImpl;
} // namespace db

namespace sstable {

class BlockReaderCache;
class LRUTableItem;
class TableReader;

class TableReaderCache {
public:
  TableReaderCache(const db::DBImpl *db,
                   const kvs::ThreadPool *const thread_pool);

  // Call Shutdown()
  ~TableReaderCache();

  // No copy allowed
  TableReaderCache(const TableReaderCache &) = delete;
  TableReaderCache &operator=(TableReaderCache &) = delete;

  // Move constructor/assignment
  TableReaderCache(TableReaderCache &&) = delete;
  TableReaderCache &operator=(TableReaderCache &&) = delete;

  // block_reader_caches are all shards of block cache (empty if block cache
  // is disabled)
  db::GetStatus GetValue(std::string_view key, TxnId txn_id, SSTId table_id,
                         uint64_t file_size,
                         const std::vector<std::unique_ptr<BlockReaderCache>>
                             &block_reader_caches) const;

  std::shared_ptr<LRUTableItem>
  AddNewTableReaderThenGet(SSTId table_id,
                           std::shared_ptr<LRUTableItem> lru_table_item,
                           bool add_then_get) const;

  std::shared_ptr<LRUTableItem> GetLRUTableItem(SSTId table_id) const;

  void AddVictim(SSTId table_id) const;

  // Stop background thread and wait until it has really finished. After this
  // method returns, no thread of thread pool touches this object anymore.
  // It is safe to call this method many times, but NOT concurrently.
  void Shutdown();

  // For testing
  size_t GetFreeListSize() const;

private:
  // NOT THREAD-SAFE
  // Remove a table that nobody uses from cache. Return false if there is no
  // such table.
  bool Evict() const;

  // NOT THREAD-SAFE
  // Add table into free_list_, if it hasn't been there yet
  void AddToFreeList(SSTId table_id) const;

  void ExecuteBgThread() const;

  const int capacity_;

  mutable std::unordered_map<SSTId, std::shared_ptr<LRUTableItem>>
      table_readers_cache_;

  // Tables that are candidates of eviction. Each table has at most 1 entry.
  // An entry can be stale (table is in use again or isn't in cache anymore),
  // Evict() takes care of it.
  mutable std::list<SSTId> free_list_;

  // Tables that have an entry in free_list_
  mutable std::unordered_set<SSTId> tables_in_free_list_;

  mutable std::shared_mutex mutex_;

  mutable std::mutex bg_mutex_;

  mutable std::condition_variable bg_cv_;

  struct ItemCache {
    SSTId table_id;

    std::shared_ptr<LRUTableItem> item;

    bool add_then_get;
  };

  mutable std::queue<std::shared_ptr<LRUTableItem>> victim_queue_;

  mutable std::queue<ItemCache> item_cache_queue_;

  std::atomic<bool> shutdown_;

  const db::DBImpl *const db_;

  const ThreadPool *const thread_pool_;

  // Become ready when background thread (ExecuteBgThread) has finished
  std::future<void> bg_thread_done_;
};

} // namespace sstable

} // namespace kvs

#endif // SSTABLE_TABLE_READER_CACHE_H