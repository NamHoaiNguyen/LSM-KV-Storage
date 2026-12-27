#include <gtest/gtest.h>

#include "common/thread_pool.h"
#include "db/config.h"
#include "db/db_impl.h"
#include "db/status.h"
#include "db/version.h"
#include "db/version_manager.h"
#include "sstable/block_reader_cache.h"
#include "sstable/table_reader_cache.h"

// libC++
#include <atomic>
#include <chrono>
#include <filesystem>
#include <fstream>
#include <functional>
#include <future>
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

std::unique_ptr<db::DBImpl> OpenDb(const std::string &db_name) {
  auto db = std::make_unique<db::DBImpl>(true /*is_testing*/);
  EXPECT_TRUE(db->LoadDB(db_name));
  return db;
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

// The manifest is appended (and fsynced) each time a flush or a compaction
// finishes, so it can be observed from the test without touching any state
// owned by background threads.
std::string ReadManifest(const std::string &db_name) {
  std::ifstream manifest(DbDirectory(db_name) + "MANIFEST", std::ios::binary);
  return std::string(std::istreambuf_iterator<char>(manifest),
                     std::istreambuf_iterator<char>());
}

size_t CountSstFiles(const std::string &db_name) {
  size_t count = 0;
  std::error_code error;
  for (const auto &entry :
       fs::directory_iterator(DbDirectory(db_name), error)) {
    if (entry.path().extension() == ".sst") {
      count++;
    }
  }
  return count;
}

std::string Key(int round, int index) {
  return "round" + std::to_string(100 + round) + "_key" +
         std::to_string(100000 + index);
}

std::string Value(int round, int index) {
  return "value_" + std::to_string(round) + "_" + std::to_string(index) +
         std::string(100, 'v');
}

void ExpectPut(const db::GetStatus &status, const std::string &value,
               const std::string &context) {
  EXPECT_EQ(status.type, db::ValueType::PUT) << context;
  ASSERT_TRUE(status.value.has_value()) << context;
  EXPECT_EQ(status.value.value(), value) << context;
}

} // namespace

// ================================ Caches ================================

// Regression test: background thread of a cache is executed by a thread pool
// that lives longer than the cache. Destructor of the cache used to return
// while that thread was still using the cache (heap-use-after-free).
TEST(DbShutdownTest, BlockReaderCacheStopsItsThreadBeforeBeingDestroyed) {
  // Only 1 worker: it is occupied by background thread of the cache as long
  // as the cache is alive
  ThreadPool thread_pool(1);

  for (int i = 0; i < 300; i++) {
    {
      sstable::BlockReaderCache cache(16 /*capacity*/, &thread_pool);
    }

    // Background thread of the cache must have finished, so the only worker is
    // able to execute another job
    std::future<int> result = thread_pool.Enqueue([i]() { return i; });
    ASSERT_EQ(result.wait_for(kWaitTimeout), std::future_status::ready)
        << "Background thread of cache " << i << " is still alive";
    EXPECT_EQ(result.get(), i);
  }
}

TEST(DbShutdownTest, TableReaderCacheStopsItsThreadBeforeBeingDestroyed) {
  // TableReaderCache only needs config of DB
  auto db = std::make_unique<db::DBImpl>(true /*is_testing*/);
  ThreadPool thread_pool(1);

  for (int i = 0; i < 300; i++) {
    {
      sstable::TableReaderCache cache(db.get(), &thread_pool);
    }

    std::future<int> result = thread_pool.Enqueue([i]() { return i; });
    ASSERT_EQ(result.wait_for(kWaitTimeout), std::future_status::ready)
        << "Background thread of cache " << i << " is still alive";
    EXPECT_EQ(result.get(), i);
  }
}

TEST(DbShutdownTest, ManyCachesShareOneThreadPool) {
  const int num_caches = 8;
  ThreadPool thread_pool(num_caches);

  for (int i = 0; i < 50; i++) {
    std::vector<std::unique_ptr<sstable::BlockReaderCache>> caches;
    for (int j = 0; j < num_caches; j++) {
      caches.push_back(std::make_unique<sstable::BlockReaderCache>(
          16 /*capacity*/, &thread_pool));
    }
    caches.clear();
  }

  // All workers are free again
  std::vector<std::future<void>> results;
  for (int j = 0; j < num_caches; j++) {
    results.push_back(thread_pool.Enqueue([]() {}));
  }
  for (auto &result : results) {
    ASSERT_EQ(result.wait_for(kWaitTimeout), std::future_status::ready);
  }
}

// ================================== DB ==================================

TEST(DbShutdownTest, CloseWithoutLoadingDb) {
  for (int i = 0; i < 30; i++) {
    auto db = std::make_unique<db::DBImpl>(true /*is_testing*/);
    db.reset();
  }
}

TEST(DbShutdownTest, OpenAndCloseRepeatedly) {
  const std::string db_name = "test_db_shutdown_open_close";
  fs::remove_all(DbDirectory(db_name));

  for (int i = 0; i < 30; i++) {
    std::unique_ptr<db::DBImpl> db = OpenDb(db_name);
    db.reset();
  }

  fs::remove_all(DbDirectory(db_name));
}

TEST(DbShutdownTest, CloseRightAfterWrites) {
  const std::string db_name = "test_db_shutdown_after_writes";
  fs::remove_all(DbDirectory(db_name));

  for (int cycle = 0; cycle < 20; cycle++) {
    std::unique_ptr<db::DBImpl> db = OpenDb(db_name);
    for (int i = 0; i < 500; i++) {
      db->Put(Key(cycle, i), Value(cycle, i));
    }
    ExpectPut(db->Get(Key(cycle, 0)), Value(cycle, 0), Key(cycle, 0));
    db.reset();
  }

  fs::remove_all(DbDirectory(db_name));
}

// Regression test: flush job is executed by background threads. Destructor of
// DB used to destroy memtables/caches/versions while that job was still
// running (crash, heap-use-after-free), and the job wasn't able to finish its
// work because thread pool refused its sub jobs.
// Now destructor waits for it, so everything that was asked to be flushed is
// readable when DB is opened again.
TEST(DbShutdownTest, CloseRightAfterForceFlushKeepsFlushedData) {
  const std::string db_name = "test_db_shutdown_after_flush";
  fs::remove_all(DbDirectory(db_name));

  // Stay below the trigger of compaction, this test is only about flush
  const int num_cycles = 4;
  const int num_keys_each_cycle = 2000;
  {
    db::Config config(true /*is_testing*/);
    ASSERT_TRUE(config.LoadConfig());
    ASSERT_GT(config.GetLvl0SSTCompactionTrigger(), num_cycles);
  }

  for (int cycle = 0; cycle < num_cycles; cycle++) {
    std::unique_ptr<db::DBImpl> db = OpenDb(db_name);

    // Data of previous cycles was flushed right before DB was closed
    for (int previous = 0; previous < cycle; previous++) {
      for (int i = 0; i < num_keys_each_cycle; i++) {
        ExpectPut(db->Get(Key(previous, i)), Value(previous, i),
                  Key(previous, i));
      }
    }

    for (int i = 0; i < num_keys_each_cycle; i++) {
      db->Put(Key(cycle, i), Value(cycle, i));
    }
    db->ForceFlushMemTable();
    // Close immediately, flush job is very likely still running
    db.reset();

    // Flush is finished and persisted when destructor returns
    EXPECT_EQ(CountSstFiles(db_name), static_cast<size_t>(cycle + 1));
  }

  std::unique_ptr<db::DBImpl> db = OpenDb(db_name);
  EXPECT_EQ(
      db->GetVersionManager()->GetLatestVersion()->GetNumberSSTFilesAtLevel(0),
      static_cast<size_t>(num_cycles));
  for (int cycle = 0; cycle < num_cycles; cycle++) {
    for (int i = 0; i < num_keys_each_cycle; i++) {
      ExpectPut(db->Get(Key(cycle, i)), Value(cycle, i), Key(cycle, i));
    }
  }
  db.reset();

  fs::remove_all(DbDirectory(db_name));
}

// Regression test: this is the scenario that crashed most of the time. A flush
// and a compaction are running in background when DB is closed.
TEST(DbShutdownTest, CloseWhileFlushAndCompactionAreRunning) {
  const std::string db_name = "test_db_shutdown_busy";
  const int num_keys_each_round = 1500;

  for (int attempt = 0; attempt < 5; attempt++) {
    fs::remove_all(DbDirectory(db_name));

    std::unique_ptr<db::DBImpl> db = OpenDb(db_name);
    const int compaction_trigger =
        db->GetConfig()->GetLvl0SSTCompactionTrigger();

    // Each round has its own keys and is flushed to its own level-0 SST.
    // NOTE: a flush is only started after the previous one persisted its SST.
    // Flushes that overlap each other have their own problem (a flush job
    // keeps references to elements of the list of immutable memtables while
    // that list is being changed), which isn't what this test is about.
    for (int round = 0; round < compaction_trigger; round++) {
      for (int i = 0; i < num_keys_each_round; i++) {
        db->Put(Key(round, i), Value(round, i));
      }

      const size_t manifest_size_before_flush = ReadManifest(db_name).size();
      db->ForceFlushMemTable();
      ASSERT_TRUE(WaitUntil([&]() {
        return ReadManifest(db_name).size() > manifest_size_before_flush;
      })) << "Flush didn't finish";
    }
    // Number of level-0 SSTs has just reached the trigger, so the last flush
    // job is scheduling a compaction right now.

    // One more flush, without waiting for it
    const int last_round = compaction_trigger;
    for (int i = 0; i < num_keys_each_round; i++) {
      db->Put(Key(last_round, i), Value(last_round, i));
    }
    db->ForceFlushMemTable();

    // Close immediately. The last flush and the compaction are very likely
    // still running.
    db.reset();

    // Both of them finished their work before destructor returned, so nothing
    // is lost when DB is opened again
    db = OpenDb(db_name);
    for (int round = 0; round <= last_round; round++) {
      for (int i = 0; i < num_keys_each_round; i++) {
        ExpectPut(db->Get(Key(round, i)), Value(round, i), Key(round, i));
      }
    }
    // Close right after a lot of reads, caches are busy
    db.reset();
  }

  fs::remove_all(DbDirectory(db_name));
}

// Background threads of caches are busy (adding new items, releasing victims)
// right after reads
TEST(DbShutdownTest, CloseRightAfterConcurrentReads) {
  const std::string db_name = "test_db_shutdown_after_reads";
  const int num_keys = 3000;
  const int num_readers = 4;

  for (int cycle = 0; cycle < 5; cycle++) {
    fs::remove_all(DbDirectory(db_name));

    std::unique_ptr<db::DBImpl> db = OpenDb(db_name);
    for (int i = 0; i < num_keys; i++) {
      db->Put(Key(cycle, i), Value(cycle, i));
    }

    const size_t manifest_size_before_flush = ReadManifest(db_name).size();
    db->ForceFlushMemTable();
    ASSERT_TRUE(WaitUntil([&]() {
      return ReadManifest(db_name).size() > manifest_size_before_flush;
    })) << "Flush didn't finish";
    ASSERT_TRUE(
        WaitUntil([&]() { return db->GetImmutableMemTables().empty(); }))
        << "Immutable memtables weren't released";

    // All reads are served by SST (table reader cache + block reader cache)
    std::atomic<int> num_mismatches{0};
    std::vector<std::thread> readers;
    for (int reader = 0; reader < num_readers; reader++) {
      readers.emplace_back([&, reader]() {
        for (int i = reader; i < num_keys; i += num_readers) {
          db::GetStatus status = db->Get(Key(cycle, i));
          if (status.type != db::ValueType::PUT || !status.value.has_value() ||
              status.value.value() != Value(cycle, i)) {
            num_mismatches.fetch_add(1);
          }
        }
      });
    }
    for (auto &reader : readers) {
      reader.join();
    }
    EXPECT_EQ(num_mismatches.load(), 0);

    db.reset();
  }

  fs::remove_all(DbDirectory(db_name));
}

} // namespace kvs
