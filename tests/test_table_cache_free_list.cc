#include <gtest/gtest.h>

#include "common/thread_pool.h"
#include "db/config.h"
#include "db/db_impl.h"
#include "db/status.h"
#include "db/version.h"
#include "db/version_manager.h"
#include "sstable/lru_table_item.h"
#include "sstable/table_reader.h"
#include "sstable/table_reader_cache.h"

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

constexpr std::chrono::seconds kWaitTimeout{60};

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

// The cache only looks at id and ref count of a table, so tests of the cache
// itself don't need real SST files
void AddTable(const sstable::TableReaderCache &cache, SSTId table_id) {
  cache.AddNewTableReaderThenGet(
      table_id,
      std::make_shared<sstable::LRUTableItem>(table_id,
                                              nullptr /*table_reader*/, &cache),
      false /*add_then_get*/);
}

// Same as what a read does with a table that is in cache
void UseTable(const sstable::TableReaderCache &cache, SSTId table_id) {
  std::shared_ptr<sstable::LRUTableItem> item = cache.GetLRUTableItem(table_id);
  ASSERT_TRUE(item) << "Table " << table_id << " isn't in cache";
  item->Unref();
}

bool IsInCache(const sstable::TableReaderCache &cache, SSTId table_id) {
  std::shared_ptr<sstable::LRUTableItem> item = cache.GetLRUTableItem(table_id);
  if (!item) {
    return false;
  }

  // GetLRUTableItem() took a reference
  item->Unref();
  return true;
}

// Number of tables that are in cache, among tables first_id..last_id
SSTId CountTablesInCache(const sstable::TableReaderCache &cache,
                         SSTId first_id, SSTId last_id) {
  SSTId count = 0;
  for (SSTId table_id = first_id; table_id <= last_id; table_id++) {
    if (IsInCache(cache, table_id)) {
      count++;
    }
  }
  return count;
}

} // namespace

// Regression test: id of a table was appended to free list EACH time the table
// was released (after each read), and entries of free list are only removed
// when cache is full. With less tables than capacity of cache, free list grew
// forever.
TEST(TableCacheFreeListTest, FreeListKeepsOneEntryForEachTable) {
  // TableReaderCache only needs config of DB
  auto db = std::make_unique<db::DBImpl>(true /*is_testing*/);
  ThreadPool thread_pool(1);
  sstable::TableReaderCache cache(db.get(), &thread_pool);

  const int num_tables = 3;
  ASSERT_LT(num_tables, db->GetConfig()->GetTotalTablesCache());

  for (SSTId table_id = 1; table_id <= num_tables; table_id++) {
    AddTable(cache, table_id);
  }
  // Nobody uses those tables, so all of them are candidates of eviction
  EXPECT_EQ(cache.GetFreeListSize(), num_tables);

  for (int round = 0; round < 1000; round++) {
    for (SSTId table_id = 1; table_id <= num_tables; table_id++) {
      UseTable(cache, table_id);
    }
  }
  EXPECT_EQ(cache.GetFreeListSize(), num_tables);

  // Two readers didn't find a table in cache at the same time, both of them
  // add it
  AddTable(cache, 1 /*table_id*/);
  EXPECT_EQ(cache.GetFreeListSize(), num_tables);
}

// Entries of free list aren't removed when a table is used again. Eviction
// must skip those tables, and they must become candidates of eviction again
// after they are released.
TEST(TableCacheFreeListTest, TableInUseIsNotEvictedUntilItIsReleased) {
  auto db = std::make_unique<db::DBImpl>(true /*is_testing*/);
  ThreadPool thread_pool(1);
  sstable::TableReaderCache cache(db.get(), &thread_pool);

  const SSTId capacity = db->GetConfig()->GetTotalTablesCache();
  ASSERT_GE(capacity, 4);

  // Cache is full
  for (SSTId table_id = 1; table_id <= capacity; table_id++) {
    AddTable(cache, table_id);
  }
  EXPECT_EQ(cache.GetFreeListSize(), capacity);

  // Table 1 has the oldest entry of free list (since it was added). Now it
  // is in use again.
  std::shared_ptr<sstable::LRUTableItem> table_in_use =
      cache.GetLRUTableItem(1 /*table_id*/);
  ASSERT_TRUE(table_in_use);

  // Adding a table into a full cache evicts the oldest table that nobody
  // uses: table 2
  SSTId next_table_id = capacity + 1;
  AddTable(cache, next_table_id++);
  EXPECT_TRUE(IsInCache(cache, 1 /*table_id*/));
  EXPECT_FALSE(IsInCache(cache, 2 /*table_id*/));
  // Entries of table 1 (in use) and table 2 (evicted) were removed, entry of
  // the new table was added
  EXPECT_EQ(cache.GetFreeListSize(), capacity - 1);

  // Table 1 is released, so it must be in free list again
  table_in_use->Unref();
  table_in_use.reset();
  EXPECT_EQ(cache.GetFreeListSize(), capacity);

  // Releasing it many more times doesn't add more entries
  for (int i = 0; i < 100; i++) {
    UseTable(cache, 1 /*table_id*/);
  }
  EXPECT_EQ(cache.GetFreeListSize(), capacity);

  // Entry of table 1 is the newest one now. So table 1 is evicted after all
  // other tables that were in cache when it was released
  for (SSTId i = 0; i < capacity - 1; i++) {
    AddTable(cache, next_table_id++);
  }
  EXPECT_TRUE(IsInCache(cache, 1 /*table_id*/));

  AddTable(cache, next_table_id++);
  EXPECT_FALSE(IsInCache(cache, 1 /*table_id*/));
  EXPECT_EQ(cache.GetFreeListSize(), capacity);
}

// Regression test: when cache was full, eviction removed ALL tables that
// nobody used instead of the only one that had to leave. So the cache was
// almost empty after each eviction, and those tables had to be opened again.
TEST(TableCacheFreeListTest, EvictionRemovesOnlyOneTable) {
  auto db = std::make_unique<db::DBImpl>(true /*is_testing*/);
  ThreadPool thread_pool(1);
  sstable::TableReaderCache cache(db.get(), &thread_pool);

  const SSTId capacity = db->GetConfig()->GetTotalTablesCache();
  ASSERT_GE(capacity, 4);

  // Cache is full and nobody uses its tables
  for (SSTId table_id = 1; table_id <= capacity; table_id++) {
    AddTable(cache, table_id);
  }
  EXPECT_EQ(CountTablesInCache(cache, 1, capacity), capacity);

  // Only the oldest table leaves
  AddTable(cache, capacity + 1);
  EXPECT_FALSE(IsInCache(cache, 1 /*table_id*/));
  EXPECT_EQ(CountTablesInCache(cache, 1, capacity + 1), capacity);
  EXPECT_EQ(cache.GetFreeListSize(), capacity);

  // Then the next one
  AddTable(cache, capacity + 2);
  EXPECT_FALSE(IsInCache(cache, 2 /*table_id*/));
  EXPECT_TRUE(IsInCache(cache, 3 /*table_id*/));
  EXPECT_EQ(CountTablesInCache(cache, 1, capacity + 2), capacity);
  EXPECT_EQ(cache.GetFreeListSize(), capacity);
}

// Tables in use can't be evicted, so the cache can get over its capacity.
// It must go back to its capacity when those tables are released.
TEST(TableCacheFreeListTest, CacheOverCapacityShrinksBackToCapacity) {
  auto db = std::make_unique<db::DBImpl>(true /*is_testing*/);
  ThreadPool thread_pool(1);
  sstable::TableReaderCache cache(db.get(), &thread_pool);

  const SSTId capacity = db->GetConfig()->GetTotalTablesCache();
  const SSTId num_extra_tables = 5;

  // Cache is full and all of its tables are in use, like tables of a
  // compaction
  std::vector<std::shared_ptr<sstable::LRUTableItem>> tables_in_use;
  for (SSTId table_id = 1; table_id <= capacity + num_extra_tables;
       table_id++) {
    tables_in_use.push_back(cache.AddNewTableReaderThenGet(
        table_id,
        std::make_shared<sstable::LRUTableItem>(
            table_id, nullptr /*table_reader*/, &cache),
        true /*add_then_get*/));
    ASSERT_TRUE(tables_in_use.back());
  }
  EXPECT_EQ(CountTablesInCache(cache, 1, capacity + num_extra_tables),
            capacity + num_extra_tables);
  EXPECT_EQ(cache.GetFreeListSize(), 0);

  for (const auto &table : tables_in_use) {
    table->Unref();
  }
  tables_in_use.clear();
  EXPECT_EQ(cache.GetFreeListSize(), capacity + num_extra_tables);

  // Enough tables leave to have room for the new one
  AddTable(cache, capacity + num_extra_tables + 1);
  EXPECT_EQ(CountTablesInCache(cache, 1, capacity + num_extra_tables + 1),
            capacity);
  EXPECT_EQ(cache.GetFreeListSize(), capacity);
}

// Same as the first test, but with a real DB: all reads are served by 1 SST
TEST(TableCacheFreeListTest, FreeListDoesNotGrowWithReadsOfDb) {
  const std::string db_name = "test_table_cache_free_list";
  fs::remove_all(DbDirectory(db_name));

  auto db = std::make_unique<db::DBImpl>(true /*is_testing*/);
  ASSERT_TRUE(db->LoadDB(db_name));

  const int num_keys = 2000;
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
  ASSERT_EQ(
      db->GetVersionManager()->GetLatestVersion()->GetNumberSSTFilesAtLevel(0),
      1);

  // The table is released by background thread of the cache after each read.
  // It works while this test is reading, so free list is checked many times.
  const sstable::TableReaderCache *cache = db->GetTableReaderCache();
  for (int round = 0; round < 5; round++) {
    for (int i = 0; i < num_keys; i++) {
      db::GetStatus status = db->Get(Key(i));
      ASSERT_EQ(status.type, db::ValueType::PUT) << Key(i);
      ASSERT_TRUE(status.value.has_value()) << Key(i);
      ASSERT_EQ(status.value.value(), Value(i)) << Key(i);
    }

    // There is only 1 table
    ASSERT_LE(cache->GetFreeListSize(), 1) << "round " << round;
  }

  // Background thread has added the table into cache and has released it
  EXPECT_TRUE(WaitUntil([&]() { return cache->GetFreeListSize() == 1; }));

  db.reset();
  fs::remove_all(DbDirectory(db_name));
}

} // namespace kvs
