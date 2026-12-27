#include <gtest/gtest.h>

#include "common/thread_pool.h"
#include "db/config.h"
#include "db/db_impl.h"
#include "db/status.h"
#include "db/version.h"
#include "db/version_manager.h"
#include "sstable/block_index.h"
#include "sstable/block_reader_cache.h"
#include "sstable/lru_block_item.h"
#include "sstable/lru_table_item.h"
#include "sstable/table_reader.h"
#include "sstable/table_reader_iterator.h"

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

// With each block of an SST, count the shards of block cache that keep it
// right now
std::vector<int> CountShardsOfEachBlock(
    const std::vector<std::unique_ptr<sstable::BlockReaderCache>> &caches,
    SSTId table_id, const std::vector<sstable::BlockIndex> &block_index) {
  std::vector<int> num_shards_each_block;
  for (const auto &block : block_index) {
    int num_shards = 0;
    for (const auto &cache : caches) {
      std::shared_ptr<sstable::LRUBlockItem> item =
          cache->GetLRUBlockItem({table_id, block.GetBlockStartOffset()});
      if (item) {
        // GetLRUBlockItem() took a reference
        item->Unref();
        num_shards++;
      }
    }
    num_shards_each_block.push_back(num_shards);
  }

  return num_shards_each_block;
}

} // namespace

TEST(BlockCacheShardTest, NoShardWhenBlockCacheIsDisabled) {
  std::vector<std::unique_ptr<sstable::BlockReaderCache>> caches;
  EXPECT_EQ(sstable::GetBlockReaderCacheOfBlock(caches, {1, 0}), nullptr);
}

TEST(BlockCacheShardTest, ShardOnlyDependsOnBlockAndBlocksAreSpread) {
  // Number of shards is a power of 2 and offsets of blocks are multiples of
  // block size. It is the worst case of a shard selection that only uses low
  // bits of offset.
  const int num_shards = 8;
  const int num_tables = 4;
  const int num_blocks_each_table = 1000;
  const uint64_t block_size = 4096;

  ThreadPool thread_pool(num_shards);
  std::vector<std::unique_ptr<sstable::BlockReaderCache>> caches;
  for (int i = 0; i < num_shards; i++) {
    caches.push_back(std::make_unique<sstable::BlockReaderCache>(
        16 /*capacity*/, &thread_pool));
  }

  std::vector<int> num_blocks_each_shard(num_shards, 0);
  for (SSTId table_id = 1; table_id <= num_tables; table_id++) {
    for (int i = 0; i < num_blocks_each_table; i++) {
      const BlockOffset block_offset = i * block_size;
      const sstable::BlockReaderCache *shard =
          sstable::GetBlockReaderCacheOfBlock(caches, {table_id, block_offset});
      ASSERT_NE(shard, nullptr);
      // Always the same shard
      ASSERT_EQ(shard, sstable::GetBlockReaderCacheOfBlock(
                           caches, {table_id, block_offset}));

      for (int j = 0; j < num_shards; j++) {
        if (caches[j].get() == shard) {
          num_blocks_each_shard[j]++;
        }
      }
    }
  }

  // Blocks are spread evenly: each shard is responsible for at least half and
  // at most twice of its fair share
  const int fair_share = num_tables * num_blocks_each_table / num_shards;
  for (int j = 0; j < num_shards; j++) {
    EXPECT_GT(num_blocks_each_shard[j], fair_share / 2) << "shard " << j;
    EXPECT_LT(num_blocks_each_shard[j], fair_share * 2) << "shard " << j;
  }
}

// Regression test: shard of block cache was chosen based on the KEY that was
// being looked up, while a shard identifies its blocks by (sst id, block
// offset). Keys of the same block were spread over all shards, so the block
// was loaded from disk and cached by each of those shards.
TEST(BlockCacheShardTest, BlockIsCachedByOnlyOneShard) {
  const std::string db_name = "test_block_cache_shard";
  fs::remove_all(DbDirectory(db_name));

  auto db = std::make_unique<db::DBImpl>(true /*is_testing*/);
  ASSERT_TRUE(db->LoadDB(db_name));

  const int num_keys = 70;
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
  ASSERT_GE(caches.size(), 2);

  // The SST only has a few blocks (each of them has many keys). So no shard
  // needs to evict a block, whatever its capacity is.
  ASSERT_GE(block_index.size(), 2);
  ASSERT_LE(block_index.size(), 4);

  // Read every key, so each block is looked up by many different keys
  for (int i = 0; i < num_keys; i++) {
    db::GetStatus status = db->Get(Key(i));
    ASSERT_EQ(status.type, db::ValueType::PUT) << Key(i);
    ASSERT_TRUE(status.value.has_value()) << Key(i);
    ASSERT_EQ(status.value.value(), Value(i)) << Key(i);
  }

  // Blocks are added into cache by background threads. Wait until all blocks
  // are in cache and those threads have nothing more to add (nothing changed
  // in a while).
  std::vector<int> num_shards_each_block;
  int num_unchanged_polls = 0;
  ASSERT_TRUE(WaitUntil([&]() {
    std::vector<int> current =
        CountShardsOfEachBlock(caches, table_id, block_index);
    num_unchanged_polls =
        (current == num_shards_each_block) ? num_unchanged_polls + 1 : 0;
    num_shards_each_block = std::move(current);

    for (int num_shards : num_shards_each_block) {
      if (num_shards == 0) {
        return false;
      }
    }
    return num_unchanged_polls >= 10;
  })) << "Blocks weren't added into cache";

  for (size_t i = 0; i < num_shards_each_block.size(); i++) {
    EXPECT_EQ(num_shards_each_block[i], 1)
        << "Block " << i << " (offset " << block_index[i].GetBlockStartOffset()
        << ") is cached by " << num_shards_each_block[i] << " shards";

    // And it is the shard that is responsible for the block
    const std::pair<SSTId, BlockOffset> block_info = {
        table_id, block_index[i].GetBlockStartOffset()};
    std::shared_ptr<sstable::LRUBlockItem> item =
        sstable::GetBlockReaderCacheOfBlock(caches, block_info)
            ->GetLRUBlockItem(block_info);
    EXPECT_TRUE(item) << "Block " << i << " isn't in its shard";
    if (item) {
      item->Unref();
    }
  }

  db.reset();
  fs::remove_all(DbDirectory(db_name));
}

// An iterator of a table (compaction) only asks the shard that is responsible
// for a block. It must still find blocks that are in cache.
TEST(BlockCacheShardTest, TableReaderIteratorUsesCachedBlocks) {
  const std::string db_name = "test_block_cache_shard_iterator";
  fs::remove_all(DbDirectory(db_name));

  auto db = std::make_unique<db::DBImpl>(true /*is_testing*/);
  ASSERT_TRUE(db->LoadDB(db_name));

  const int num_keys = 70;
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
  // Offsets are copied, table reader is given to the iterator below
  std::vector<BlockOffset> block_offsets;
  for (const sstable::BlockIndex &block_index : table_reader->GetBlockIndex()) {
    block_offsets.push_back(block_index.GetBlockStartOffset());
  }
  ASSERT_GE(block_offsets.size(), 2);

  const std::vector<std::unique_ptr<sstable::BlockReaderCache>> &caches =
      db->GetBlockReaderCache();

  // Ref count of a block that is in cache, not counting the reference that
  // this function takes. Return -1 if the block isn't in cache.
  auto ref_count_of_block = [&](size_t index) -> int64_t {
    const std::pair<SSTId, BlockOffset> block_info = {table_id,
                                                      block_offsets[index]};
    std::shared_ptr<sstable::LRUBlockItem> item =
        sstable::GetBlockReaderCacheOfBlock(caches, block_info)
            ->GetLRUBlockItem(block_info);
    if (!item) {
      return -1;
    }

    const int64_t ref_count = item->GetRefCount() - 1;
    item->Unref();
    return ref_count;
  };
  auto all_blocks_are_cached_and_unused = [&]() {
    for (size_t i = 0; i < block_offsets.size(); i++) {
      if (ref_count_of_block(i) != 0) {
        return false;
      }
    }
    return true;
  };

  // Read every key, so all blocks are in cache. They are added and released
  // by background threads.
  for (int i = 0; i < num_keys; i++) {
    ASSERT_EQ(db->Get(Key(i)).type, db::ValueType::PUT) << Key(i);
  }
  ASSERT_TRUE(WaitUntil(all_blocks_are_cached_and_unused));

  {
    auto lru_table_item = std::make_shared<sstable::LRUTableItem>(
        table_id, std::move(table_reader), db->GetTableReaderCache());
    // Hold a reference as the cache would do, the iterator releases it
    lru_table_item->IncRef();
    sstable::TableReaderIterator iterator(caches, lru_table_item);

    // The iterator uses the block that is in cache (and holds a reference to
    // it) instead of loading its own copy from disk
    iterator.SeekToFirst();
    ASSERT_TRUE(iterator.IsValid());
    EXPECT_EQ(iterator.GetKey(), Key(0));
    EXPECT_EQ(ref_count_of_block(0), 1);
    EXPECT_EQ(ref_count_of_block(1), 0);

    iterator.SeekToLast();
    ASSERT_TRUE(iterator.IsValid());
    EXPECT_EQ(iterator.GetKey(), Key(num_keys - 1));
    EXPECT_EQ(ref_count_of_block(0), 0);
    EXPECT_EQ(ref_count_of_block(block_offsets.size() - 1), 1);

    // All keys are still found through the iterator
    int num_keys_found = 0;
    for (iterator.SeekToFirst(); iterator.IsValid(); iterator.Next()) {
      EXPECT_EQ(iterator.GetKey(), Key(num_keys_found));
      EXPECT_EQ(iterator.GetValue(), Value(num_keys_found));
      num_keys_found++;
    }
    EXPECT_EQ(num_keys_found, num_keys);
  }
  // The iterator released its blocks
  EXPECT_TRUE(all_blocks_are_cached_and_unused());

  db.reset();
  fs::remove_all(DbDirectory(db_name));
}

} // namespace kvs
