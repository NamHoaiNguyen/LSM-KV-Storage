#include <gtest/gtest.h>

#include "db/config.h"
#include "db/db_impl.h"
#include "db/status.h"
#include "db/version.h"
#include "db/version_manager.h"
#include "sstable/block_index.h"
#include "sstable/block_reader_cache.h"
#include "sstable/lru_block_item.h"
#include "sstable/table_reader.h"

// libC++
#include <chrono>
#include <filesystem>
#include <fstream>
#include <functional>
#include <iterator>
#include <memory>
#include <string>
#include <thread>
#include <vector>

namespace fs = std::filesystem;

namespace kvs {

namespace {

// Blocks are added into cache by background threads. It takes them a few
// milliseconds when the cache is big enough, and they never finish when it
// isn't.
constexpr std::chrono::seconds kWaitTimeout{20};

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

// Number of blocks of an SST that are in cache right now (in any shard)
size_t CountCachedBlocks(
    const std::vector<std::unique_ptr<sstable::BlockReaderCache>> &caches,
    SSTId table_id, const std::vector<sstable::BlockIndex> &block_index) {
  size_t num_cached_blocks = 0;
  for (const auto &block : block_index) {
    for (const auto &cache : caches) {
      std::shared_ptr<sstable::LRUBlockItem> item =
          cache->GetLRUBlockItem({table_id, block.GetBlockStartOffset()});
      if (item) {
        // GetLRUBlockItem() took a reference
        item->Unref();
        num_cached_blocks++;
        break;
      }
    }
  }

  return num_cached_blocks;
}

} // namespace

// Regression test: each shard of block cache was created with the NUMBER OF
// SHARDS (TOTAL_BLOCKS_CACHE) as its capacity instead of
// TOTAL_BLOCKS_EACH_CACHE. So the whole block cache was only able to keep
// (number of shards)^2 blocks, 25 blocks (~100KB) with default config.
TEST(BlockCacheCapacityTest, CacheKeepsAllBlocksThatFitInConfiguredCapacity) {
  const std::string db_name = "test_block_cache_capacity";
  fs::remove_all(DbDirectory(db_name));

  auto db = std::make_unique<db::DBImpl>(true /*is_testing*/);
  ASSERT_TRUE(db->LoadDB(db_name));

  const int num_keys = 4000;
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

  // All keys are in 1 SST
  const std::vector<std::vector<std::shared_ptr<db::SSTMetadata>>>
      sst_metadata = db->GetVersionManager()
                         ->GetLatestVersion()
                         ->GetImmutableSSTMetadata();
  ASSERT_EQ(sst_metadata[0].size(), 1);
  const SSTId table_id = sst_metadata[0][0]->table_id;
  std::unique_ptr<sstable::TableReader> table_reader =
      sstable::CreateAndSetupDataForTableReader(
          db->GetDBPath() + std::to_string(table_id) + ".sst", table_id,
          sst_metadata[0][0]->file_size);
  ASSERT_TRUE(table_reader);
  const std::vector<sstable::BlockIndex> &block_index =
      table_reader->GetBlockIndex();

  const std::vector<std::unique_ptr<sstable::BlockReaderCache>> &caches =
      db->GetBlockReaderCache();
  const size_t num_shards = db->GetConfig()->GetTotalBlocksCache();
  const size_t capacity_each_shard = db->GetConfig()->GetTotalBlocksEachCache();
  ASSERT_EQ(caches.size(), num_shards);

  // The SST has more blocks than the cache was able to keep before the fix,
  // and all of them fit in any single shard
  ASSERT_GT(block_index.size(), num_shards * num_shards);
  ASSERT_LE(block_index.size(), capacity_each_shard);

  // Read every key, so every block is loaded from SST and then added into
  // cache
  for (int i = 0; i < num_keys; i++) {
    db::GetStatus status = db->Get(Key(i));
    ASSERT_EQ(status.type, db::ValueType::PUT) << Key(i);
    ASSERT_TRUE(status.value.has_value()) << Key(i);
    ASSERT_EQ(status.value.value(), Value(i)) << Key(i);
  }

  // Nothing needs to be evicted, so all blocks stay in cache
  EXPECT_TRUE(WaitUntil([&]() {
    return CountCachedBlocks(caches, table_id, block_index) ==
           block_index.size();
  })) << "Only "
      << CountCachedBlocks(caches, table_id, block_index) << " of "
      << block_index.size() << " blocks are in cache. " << num_shards
      << " shards, each one should be able to keep " << capacity_each_shard
      << " blocks";

  db.reset();
  fs::remove_all(DbDirectory(db_name));
}

} // namespace kvs
