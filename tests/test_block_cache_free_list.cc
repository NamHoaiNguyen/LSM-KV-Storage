#include <gtest/gtest.h>

#include "common/thread_pool.h"
#include "db/config.h"
#include "db/db_impl.h"
#include "db/status.h"
#include "db/version.h"
#include "db/version_manager.h"
#include "sstable/block_reader.h"
#include "sstable/block_reader_cache.h"
#include "sstable/lru_block_item.h"

// libC++
#include <chrono>
#include <filesystem>
#include <fstream>
#include <functional>
#include <iterator>
#include <memory>
#include <string>
#include <thread>
#include <utility>
#include <vector>

namespace fs = std::filesystem;

namespace kvs {

namespace {

constexpr std::chrono::seconds kWaitTimeout{60};

using BlockInfo = std::pair<SSTId, BlockOffset>;

std::string DbDirectory(const std::string &db_name) {
  db::Config config(true /*is_testing*/);
  return config.GetSavedDataPath() + db_name + "/";
}

bool WaitUntil(const std::function<bool()> &predicate) {
  const auto deadline = std::chrono::steady_clock::now() + kWaitTimeout;
  while (std::chrono::steady_clock::now() < deadline) {
    if (predicate()) {
      return true;
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(20));
  }
  return predicate();
}

// The manifest is appended (and fsynced) each time a flush finishes
size_t ManifestSize(const std::string &db_name) {
  std::ifstream manifest(DbDirectory(db_name) + "MANIFEST", std::ios::binary);
  return std::string(std::istreambuf_iterator<char>(manifest),
                     std::istreambuf_iterator<char>())
      .size();
}

std::string Key(int index) { return "key" + std::to_string(100000 + index); }

std::string Value(int index) {
  return "value_" + std::to_string(index) + std::string(100, 'v');
}

// The cache only looks at identity and ref count of a block, so tests of the
// cache itself don't need real blocks.
// Return nullptr if the cache is full and it isn't able to evict any block.
std::shared_ptr<sstable::LRUBlockItem>
AddBlock(const sstable::BlockReaderCache &cache, BlockInfo block_info) {
  return cache.AddNewBlockReaderThenGet(
      block_info,
      std::make_shared<sstable::LRUBlockItem>(block_info,
                                              nullptr /*block_reader*/, &cache),
      false /*add_then_get*/);
}

// Same as what a read does with a block that is in cache
void UseBlock(const sstable::BlockReaderCache &cache, BlockInfo block_info) {
  std::shared_ptr<sstable::LRUBlockItem> item =
      cache.GetLRUBlockItem(block_info);
  ASSERT_TRUE(item) << "Block at offset " << block_info.second
                    << " isn't in cache";
  item->Unref();
}

bool IsInCache(const sstable::BlockReaderCache &cache, BlockInfo block_info) {
  std::shared_ptr<sstable::LRUBlockItem> item =
      cache.GetLRUBlockItem(block_info);
  if (!item) {
    return false;
  }

  // GetLRUBlockItem() took a reference
  item->Unref();
  return true;
}

size_t TotalFreeListSize(
    const std::vector<std::unique_ptr<sstable::BlockReaderCache>> &caches) {
  size_t total = 0;
  for (const auto &cache : caches) {
    total += cache->GetFreeListSize();
  }
  return total;
}

// Blocks are added into cache and released by background threads. Wait until
// those threads have nothing more to do (at least 1 block is in free list and
// nothing changed in a while), then return total size of free lists.
size_t WaitForFreeListsToSettle(
    const std::vector<std::unique_ptr<sstable::BlockReaderCache>> &caches) {
  size_t last_size = 0;
  int num_unchanged_polls = 0;
  EXPECT_TRUE(WaitUntil([&]() {
    const size_t size = TotalFreeListSize(caches);
    num_unchanged_polls = (size == last_size) ? num_unchanged_polls + 1 : 0;
    last_size = size;
    return size >= 1 && num_unchanged_polls >= 10;
  })) << "Free lists didn't settle";

  return last_size;
}

} // namespace

// Regression test: a block was appended to free list EACH time it was released
// (after each read that found it in cache), and an entry of free list is only
// removed when cache is full. A shard is able to keep 20000 blocks, so it is
// almost never full and its free list grew forever.
TEST(BlockCacheFreeListTest, FreeListKeepsOneEntryForEachBlock) {
  ThreadPool thread_pool(1);
  sstable::BlockReaderCache cache(100 /*capacity*/, &thread_pool);

  const int num_blocks = 3;
  for (int i = 0; i < num_blocks; i++) {
    ASSERT_TRUE(AddBlock(cache, {1 /*table_id*/, i * 4096}));
  }
  // Nobody uses those blocks, so all of them are candidates of eviction
  EXPECT_EQ(cache.GetFreeListSize(), num_blocks);

  for (int round = 0; round < 1000; round++) {
    for (int i = 0; i < num_blocks; i++) {
      UseBlock(cache, {1 /*table_id*/, i * 4096});
    }
  }
  EXPECT_EQ(cache.GetFreeListSize(), num_blocks);

  // Two readers didn't find a block in cache at the same time, both of them
  // add it
  ASSERT_TRUE(AddBlock(cache, {1 /*table_id*/, 0}));
  EXPECT_EQ(cache.GetFreeListSize(), num_blocks);
}

// Regression test: when all candidates of eviction were in use, eviction
// removed the last one of them from cache anyway.
TEST(BlockCacheFreeListTest, BlockInUseIsNotEvicted) {
  ThreadPool thread_pool(1);
  sstable::BlockReaderCache cache(3 /*capacity*/, &thread_pool);

  const BlockInfo block_a = {1 /*table_id*/, 0};
  const BlockInfo block_b = {1 /*table_id*/, 4096};
  const BlockInfo block_c = {1 /*table_id*/, 8192};
  const BlockInfo block_d = {1 /*table_id*/, 12288};

  // Cache is full
  ASSERT_TRUE(AddBlock(cache, block_a));
  ASSERT_TRUE(AddBlock(cache, block_b));
  ASSERT_TRUE(AddBlock(cache, block_c));
  EXPECT_EQ(cache.GetFreeListSize(), 3);

  // All blocks have an entry in free list since they were added. Now they are
  // in use again.
  std::shared_ptr<sstable::LRUBlockItem> item_a =
      cache.GetLRUBlockItem(block_a);
  std::shared_ptr<sstable::LRUBlockItem> item_b =
      cache.GetLRUBlockItem(block_b);
  std::shared_ptr<sstable::LRUBlockItem> item_c =
      cache.GetLRUBlockItem(block_c);
  ASSERT_TRUE(item_a && item_b && item_c);

  // There is no block to evict, so the new block isn't added
  EXPECT_FALSE(AddBlock(cache, block_d));
  EXPECT_TRUE(IsInCache(cache, block_a));
  EXPECT_TRUE(IsInCache(cache, block_b));
  EXPECT_TRUE(IsInCache(cache, block_c));
  EXPECT_FALSE(IsInCache(cache, block_d));
  // Their entries were removed because those blocks were in use
  EXPECT_EQ(cache.GetFreeListSize(), 0);

  // Blocks are released, so they must be in free list again
  item_a->Unref();
  item_b->Unref();
  item_c->Unref();
  EXPECT_EQ(cache.GetFreeListSize(), 3);

  // Now there is room for the new block: only 1 block is evicted, the one
  // that was released first
  EXPECT_TRUE(AddBlock(cache, block_d));
  EXPECT_FALSE(IsInCache(cache, block_a));
  EXPECT_TRUE(IsInCache(cache, block_b));
  EXPECT_TRUE(IsInCache(cache, block_c));
  EXPECT_TRUE(IsInCache(cache, block_d));
  EXPECT_EQ(cache.GetFreeListSize(), 3);
}

// Same as the first test, but with a real DB: the same key is read again and
// again, so all reads are served by 1 block
TEST(BlockCacheFreeListTest, FreeListDoesNotGrowWhenSameKeyIsReadAgain) {
  const std::string db_name = "test_block_cache_free_list";
  fs::remove_all(DbDirectory(db_name));

  auto db = std::make_unique<db::DBImpl>(true /*is_testing*/);
  ASSERT_TRUE(db->LoadDB(db_name));

  const int num_keys = 200;
  for (int i = 0; i < num_keys; i++) {
    db->Put(Key(i), Value(i));
  }

  const size_t manifest_size_before_flush = ManifestSize(db_name);
  db->ForceFlushMemTable();
  ASSERT_TRUE(WaitUntil([&]() {
    return ManifestSize(db_name) > manifest_size_before_flush;
  })) << "Flush didn't finish";
  ASSERT_TRUE(WaitUntil([&]() { return db->GetImmutableMemTables().empty(); }))
      << "Immutable memtables weren't released";

  const std::vector<std::unique_ptr<sstable::BlockReaderCache>> &caches =
      db->GetBlockReaderCache();
  ASSERT_FALSE(caches.empty());
  EXPECT_EQ(TotalFreeListSize(caches), 0);

  const std::string key = Key(num_keys / 2);
  const std::string value = Value(num_keys / 2);
  auto read_key = [&](int num_reads) {
    for (int i = 0; i < num_reads; i++) {
      db::GetStatus status = db->Get(key);
      ASSERT_EQ(status.type, db::ValueType::PUT);
      ASSERT_TRUE(status.value.has_value());
      ASSERT_EQ(status.value.value(), value);
    }
  };

  // Only 1 block is in cache, so there is only 1 candidate of eviction, no
  // matter how many times that block is used
  read_key(1000);
  EXPECT_EQ(WaitForFreeListsToSettle(caches), 1) << "after 1000 reads";

  read_key(3000);
  EXPECT_EQ(WaitForFreeListsToSettle(caches), 1) << "after 4000 reads";

  db.reset();
  fs::remove_all(DbDirectory(db_name));
}

} // namespace kvs
