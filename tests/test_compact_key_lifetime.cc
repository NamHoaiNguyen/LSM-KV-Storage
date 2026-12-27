#include <gtest/gtest.h>

#include "db/config.h"
#include "db/db_impl.h"
#include "db/status.h"
#include "db/version.h"
#include "db/version_edit.h"
#include "db/version_manager.h"
#include "sstable/block_index.h"
#include "sstable/block_reader.h"
#include "sstable/block_reader_iterator.h"
#include "sstable/lru_block_item.h"
#include "sstable/table_reader.h"

// libC++
#include <chrono>
#include <cstdio>
#include <filesystem>
#include <fstream>
#include <functional>
#include <iterator>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <system_error>
#include <thread>
#include <vector>

namespace fs = std::filesystem;

namespace kvs {

namespace db {

namespace {

// Enough keys and large enough values so that every SST is made of many
// blocks. The regression covered here only shows up when the merge iterator
// crosses a block boundary.
constexpr int kNumKeys = 3000;

constexpr size_t kValuePadding = 200;

constexpr std::chrono::seconds kWaitTimeout{60};

struct Entry {
  std::string key;
  std::string value;
  ValueType type;
  TxnId txn_id;
};

std::string DbDirectory(const std::string &db_name) {
  Config config(true /*is_testing*/);
  return config.GetSavedDataPath() + db_name + "/";
}

std::string MakeKey(int index) {
  char buffer[16];
  std::snprintf(buffer, sizeof(buffer), "key%06d", index);
  return std::string(buffer);
}

std::string MakeValue(int round, int index) {
  return "round" + std::to_string(round) + "_" + std::to_string(index) + "_" +
         std::string(kValuePadding, 'x');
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
std::string ReadManifest(const DBImpl *db) {
  std::ifstream manifest(db->GetDBPath() + "MANIFEST", std::ios::binary);
  return std::string(std::istreambuf_iterator<char>(manifest),
                     std::istreambuf_iterator<char>());
}

size_t CountSstFiles(const DBImpl *db) {
  size_t count = 0;
  std::error_code error;
  for (const auto &entry : fs::directory_iterator(db->GetDBPath(), error)) {
    if (entry.path().extension() == ".sst") {
      count++;
    }
  }
  return count;
}

// Read every entry stored in an SST, block after block, in file order
std::vector<Entry> ReadAllEntries(const SSTMetadata &sst, size_t *num_blocks) {
  std::vector<Entry> entries;
  std::unique_ptr<sstable::TableReader> table_reader =
      sstable::CreateAndSetupDataForTableReader(std::string(sst.filename),
                                                sst.table_id, sst.file_size);
  EXPECT_TRUE(table_reader);
  if (!table_reader) {
    return entries;
  }

  const std::vector<sstable::BlockIndex> &block_index =
      table_reader->GetBlockIndex();
  *num_blocks += block_index.size();

  for (const auto &block : block_index) {
    std::unique_ptr<sstable::BlockReader> block_reader =
        table_reader->CreateAndSetupDataForBlockReader(
            block.GetBlockStartOffset(), block.GetBlockSize());
    EXPECT_TRUE(block_reader);
    if (!block_reader) {
      return entries;
    }

    auto lru_block_item = std::make_shared<sstable::LRUBlockItem>(
        std::make_pair(sst.table_id, block.GetBlockStartOffset()),
        std::move(block_reader), nullptr /*BlockReaderCache*/);
    // Hold a reference as a cache would do, the iterator releases it
    lru_block_item->IncRef();
    sstable::BlockReaderIterator iterator(lru_block_item);

    for (iterator.SeekToFirst(); iterator.IsValid(); iterator.Next()) {
      entries.push_back({std::string(iterator.GetKey()),
                         std::string(iterator.GetValue()), iterator.GetType(),
                         iterator.GetTransactionId()});
    }
  }

  return entries;
}

} // namespace

// Every key is rewritten (PUT or DELETE) in each level-0 SST, so the L0 -> L1
// compaction sees several versions of the same key coming from different
// tables and different blocks. Exactly the newest version must survive.
//
// Before the fix, Compact::DoCompactJob() remembered the previous key as a
// std::string_view pointing into a block that could already be freed
// (heap-use-after-free reported by AddressSanitizer in ShouldKeepEntry()).
TEST(CompactKeyLifetimeTest, NewestVersionSurvivesAcrossBlockBoundaries) {
  const std::string db_name = "test_compact_key_lifetime";
  fs::remove_all(DbDirectory(db_name));

  auto db = std::make_unique<DBImpl>(true /*is_testing*/);
  ASSERT_TRUE(db->LoadDB(db_name));

  const int num_rounds = db->GetConfig()->GetLvl0SSTCompactionTrigger();
  ASSERT_GE(num_rounds, 2);

  // Final state of each key. std::nullopt means that key is deleted
  std::map<std::string, std::optional<std::string>> expected;

  for (int round = 0; round < num_rounds; round++) {
    const std::string manifest_before_flush = ReadManifest(db.get());

    for (int i = 0; i < kNumKeys; i++) {
      const std::string key = MakeKey(i);
      if (round > 0 && (i + round) % 5 == 0) {
        db->Delete(key);
        expected[key] = std::nullopt;
      } else {
        const std::string value = MakeValue(round, i);
        db->Put(key, value);
        expected[key] = value;
      }
    }

    // Each round becomes its own level-0 SST
    db->ForceFlushMemTable();
    ASSERT_TRUE(WaitUntil([&]() {
      return ReadManifest(db.get()).size() > manifest_before_flush.size();
    })) << "Flush of round " << round << " didn't finish";
  }

  // Number of level-0 SSTs reached the trigger, compaction must happen. It is
  // done when its changes are in the manifest and input files are removed.
  ASSERT_TRUE(WaitUntil([&]() {
    return ReadManifest(db.get()).find("delete_files") != std::string::npos &&
           CountSstFiles(db.get()) < static_cast<size_t>(num_rounds);
  })) << "Compaction didn't finish";

  // 1. Reading through the DB returns the newest version of every key
  for (const auto &[key, value] : expected) {
    GetStatus status = db->Get(key);
    if (value) {
      ASSERT_EQ(status.type, ValueType::PUT) << key;
      ASSERT_TRUE(status.value.has_value()) << key;
      EXPECT_EQ(status.value.value(), value.value()) << key;
    } else {
      EXPECT_FALSE(status.value.has_value()) << key;
      EXPECT_NE(status.type, ValueType::PUT) << key;
    }
  }

  // 2. Files produced by compaction contain each key at most once
  const std::vector<std::vector<std::shared_ptr<SSTMetadata>>> sst_metadata =
      db->GetVersionManager()->GetLatestVersion()->GetImmutableSSTMetadata();
  ASSERT_GE(sst_metadata.size(), 2);
  EXPECT_TRUE(sst_metadata[0].empty());
  ASSERT_FALSE(sst_metadata[1].empty());

  size_t num_blocks = 0;
  size_t num_puts = 0;
  std::string previous_key;
  for (const auto &sst : sst_metadata[1]) {
    for (const Entry &entry : ReadAllEntries(*sst, &num_blocks)) {
      // Strictly increasing keys means no duplicated key was kept
      EXPECT_LT(previous_key, entry.key);
      previous_key = entry.key;

      auto iterator = expected.find(entry.key);
      ASSERT_NE(iterator, expected.end()) << entry.key;
      if (entry.type == ValueType::PUT) {
        ASSERT_TRUE(iterator->second.has_value()) << entry.key;
        EXPECT_EQ(entry.value, iterator->second.value()) << entry.key;
        num_puts++;
      } else {
        // Only a tombstone of a deleted key is allowed to be kept
        EXPECT_EQ(entry.type, ValueType::DELETED) << entry.key;
        EXPECT_FALSE(iterator->second.has_value()) << entry.key;
      }
    }
  }

  // The scenario is only meaningful if tables are made of several blocks
  EXPECT_GT(num_blocks, 1);

  size_t num_expected_puts = 0;
  for (const auto &[key, value] : expected) {
    num_expected_puts += value.has_value() ? 1 : 0;
  }
  EXPECT_EQ(num_puts, num_expected_puts);

  // Background jobs of compaction (removing obsolete version and files, ...)
  // can still be running for a short time after new version is visible. Let
  // them finish before closing DB.
  std::this_thread::sleep_for(std::chrono::milliseconds(500));
  db.reset();
  fs::remove_all(DbDirectory(db_name));
}

} // namespace db

} // namespace kvs
