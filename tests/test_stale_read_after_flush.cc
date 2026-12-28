#include <gtest/gtest.h>

#include "common/macros.h"
#include "db/config.h"
#include "db/db_impl.h"
#include "db/status.h"
#include "db/version.h"
#include "db/version_edit.h"
#include "db/version_manager.h"
#include "sstable/block_builder.h"
#include "sstable/block_reader.h"
#include "sstable/block_reader_cache.h"
#include "sstable/table_reader.h"

// libC++
#include <algorithm>
#include <chrono>
#include <cstdio>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <functional>
#include <iterator>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <thread>
#include <vector>

namespace fs = std::filesystem;

namespace kvs {

namespace {

constexpr std::chrono::seconds kWaitTimeout{60};

// Build a BlockReader from data that was added to a BlockBuilder, the same way
// TableReader does when it loads a block from disk
std::unique_ptr<sstable::BlockReader>
BuildBlockReader(sstable::BlockBuilder *block_builder) {
  block_builder->EncodeExtraInfo();
  std::span<const Byte> data = block_builder->GetDataView();
  std::span<const Byte> offset = block_builder->GetOffsetView();
  std::span<const Byte> extra = block_builder->GetExtraView();

  auto block_reader_data = std::make_unique<sstable::BlockReaderData>(
      data.size() + offset.size() + extra.size());
  auto position = std::copy(data.begin(), data.end(),
                            block_reader_data->buffer.begin());
  position = std::copy(offset.begin(), offset.end(), position);
  std::copy(extra.begin(), extra.end(), position);

  block_reader_data->total_data_entries = block_builder->GetNumEntries();
  block_reader_data->offset_section = data.size();
  for (uint64_t i = 0; i < block_builder->GetNumEntries(); i++) {
    // Each offset entry = starting offset(8B) + size(8B) of a data entry
    uint64_t data_entry_offset = 0;
    std::memcpy(&data_entry_offset, &offset[i * 2 * sizeof(uint64_t)],
                sizeof(uint64_t));
    block_reader_data->data_entries_offset_info.push_back(data_entry_offset);
  }

  return std::make_unique<sstable::BlockReader>(std::move(block_reader_data));
}

std::string DbDirectory(const std::string &db_name) {
  db::Config config(true /*is_testing*/);
  return config.GetSavedDataPath() + db_name + "/";
}

std::string MakeKey(int index) {
  char buffer[16];
  std::snprintf(buffer, sizeof(buffer), "key%06d", index);
  return std::string(buffer);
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

size_t ManifestSize(const db::DBImpl *db) {
  std::ifstream manifest(db->GetDBPath() + "MANIFEST", std::ios::binary);
  return std::string(std::istreambuf_iterator<char>(manifest),
                     std::istreambuf_iterator<char>())
      .size();
}

// Move everything that is in memtable to a new level-0 SST and wait until it
// is done, so that following reads can only be served by SST files
void FlushAndWait(db::DBImpl *db) {
  const size_t manifest_size_before_flush = ManifestSize(db);
  db->ForceFlushMemTable();
  // Manifest is appended when new SST is persisted ...
  ASSERT_TRUE(WaitUntil(
      [&]() { return ManifestSize(db) > manifest_size_before_flush; }))
      << "Flush didn't finish";
  // ... and immutable memtables are dropped right after that
  ASSERT_TRUE(WaitUntil([&]() { return db->GetImmutableMemTables().empty(); }))
      << "Immutable memtables weren't released";
}

// Look up a key directly in SST files of level 0, from newest file to oldest
// file, without going through DB (memtables, caches)
db::GetStatus GetFromLevel0Files(const db::DBImpl *db, std::string_view key) {
  std::vector<std::shared_ptr<db::SSTMetadata>> files =
      db->GetVersionManager()->GetLatestVersion()->GetImmutableSSTMetadata()[0];
  std::sort(files.begin(), files.end(), [](const auto &a, const auto &b) {
    return a->table_id > b->table_id;
  });

  db::GetStatus status;
  for (const auto &file : files) {
    if (key < file->smallest_key || key > file->largest_key) {
      continue;
    }

    std::unique_ptr<sstable::TableReader> table_reader =
        sstable::CreateAndSetupDataForTableReader(
            std::string(file->filename), file->table_id, file->file_size);
    EXPECT_TRUE(table_reader);
    if (!table_reader) {
      return status;
    }

    status = table_reader->GetValue(key, 0 /*txn_id*/,
                                    {} /*block_reader_caches*/,
                                    table_reader.get());
    if (status.type == db::ValueType::PUT ||
        status.type == db::ValueType::DELETED) {
      return status;
    }
  }

  return status;
}

} // namespace

// ============================ BlockReader level ============================

// Data entries of a key in a block are sorted from newest to oldest. No matter
// how many versions there are (so no matter where binary search lands first),
// the newest one must be returned.
TEST(StaleReadAfterFlushTest, BlockReaderReturnsNewestVersion) {
  const int max_versions = 40;

  for (int num_versions = 1; num_versions <= max_versions; num_versions++) {
    for (bool with_neighbours : {false, true}) {
      auto block_builder = std::make_unique<sstable::BlockBuilder>();

      if (with_neighbours) {
        block_builder->AddEntry("a", "value_a", 1000, db::ValueType::PUT);
        block_builder->AddEntry("b", "value_b", 1001, db::ValueType::PUT);
      }
      // Newest version (highest transaction id) is written first
      for (int version = num_versions; version >= 1; version--) {
        block_builder->AddEntry("k", "v" + std::to_string(version), version,
                                db::ValueType::PUT);
      }
      if (with_neighbours) {
        block_builder->AddEntry("y", "value_y", 1002, db::ValueType::PUT);
        block_builder->AddEntry("z", "value_z", 1003, db::ValueType::PUT);
      }

      auto block_reader = BuildBlockReader(block_builder.get());

      db::GetStatus status = block_reader->GetValue("k", 0 /*txn_id*/);
      ASSERT_EQ(status.type, db::ValueType::PUT)
          << "num_versions = " << num_versions;
      ASSERT_TRUE(status.value.has_value());
      EXPECT_EQ(status.value.value(), "v" + std::to_string(num_versions))
          << "num_versions = " << num_versions
          << ", with_neighbours = " << with_neighbours;

      if (with_neighbours) {
        EXPECT_EQ(block_reader->GetValue("a", 0).value, "value_a");
        EXPECT_EQ(block_reader->GetValue("b", 0).value, "value_b");
        EXPECT_EQ(block_reader->GetValue("y", 0).value, "value_y");
        EXPECT_EQ(block_reader->GetValue("z", 0).value, "value_z");
      }
    }
  }
}

TEST(StaleReadAfterFlushTest, BlockReaderNewestVersionIsTombstone) {
  auto block_builder = std::make_unique<sstable::BlockBuilder>();
  block_builder->AddEntry("a", "value_a", 10, db::ValueType::PUT);
  // Put v1 -> Put v2 -> Delete
  block_builder->AddEntry("k", std::string_view{}, 3, db::ValueType::DELETED);
  block_builder->AddEntry("k", "v2", 2, db::ValueType::PUT);
  block_builder->AddEntry("k", "v1", 1, db::ValueType::PUT);
  block_builder->AddEntry("z", "value_z", 11, db::ValueType::PUT);

  auto block_reader = BuildBlockReader(block_builder.get());

  db::GetStatus status = block_reader->GetValue("k", 0 /*txn_id*/);
  EXPECT_EQ(status.type, db::ValueType::DELETED);
  EXPECT_FALSE(status.value.has_value());
}

TEST(StaleReadAfterFlushTest, BlockReaderNewestVersionIsPutAfterTombstone) {
  auto block_builder = std::make_unique<sstable::BlockBuilder>();
  block_builder->AddEntry("a", "value_a", 10, db::ValueType::PUT);
  // Put v1 -> Delete -> Put v3
  block_builder->AddEntry("k", "v3", 3, db::ValueType::PUT);
  block_builder->AddEntry("k", std::string_view{}, 2, db::ValueType::DELETED);
  block_builder->AddEntry("k", "v1", 1, db::ValueType::PUT);
  block_builder->AddEntry("z", "value_z", 11, db::ValueType::PUT);

  auto block_reader = BuildBlockReader(block_builder.get());

  db::GetStatus status = block_reader->GetValue("k", 0 /*txn_id*/);
  ASSERT_EQ(status.type, db::ValueType::PUT);
  ASSERT_TRUE(status.value.has_value());
  EXPECT_EQ(status.value.value(), "v3");
}

TEST(StaleReadAfterFlushTest, BlockReaderManyKeysWithManyVersions) {
  const int num_keys = 200;
  auto block_builder = std::make_unique<sstable::BlockBuilder>();
  TxnId txn_id = 1;

  // Only even indexes are in block, each key has from 1 to 7 versions
  for (int i = 0; i < num_keys; i += 2) {
    const int num_versions = (i / 2) % 7 + 1;
    for (int version = num_versions; version >= 1; version--) {
      block_builder->AddEntry(MakeKey(i),
                              MakeKey(i) + "_v" + std::to_string(version),
                              txn_id++, db::ValueType::PUT);
    }
  }

  auto block_reader = BuildBlockReader(block_builder.get());

  for (int i = 0; i < num_keys; i++) {
    db::GetStatus status = block_reader->GetValue(MakeKey(i), 0 /*txn_id*/);
    if (i % 2 == 1) {
      // Keys that are between 2 keys in block
      EXPECT_EQ(status.type, db::ValueType::NOT_FOUND) << MakeKey(i);
      EXPECT_FALSE(status.value.has_value()) << MakeKey(i);
      continue;
    }

    const int num_versions = (i / 2) % 7 + 1;
    ASSERT_EQ(status.type, db::ValueType::PUT) << MakeKey(i);
    ASSERT_TRUE(status.value.has_value()) << MakeKey(i);
    EXPECT_EQ(status.value.value(),
              MakeKey(i) + "_v" + std::to_string(num_versions));
  }

  // Keys that are smaller/larger than all keys in block
  EXPECT_EQ(block_reader->GetValue("a", 0).type, db::ValueType::NOT_FOUND);
  EXPECT_EQ(block_reader->GetValue("zzz", 0).type, db::ValueType::NOT_FOUND);
  EXPECT_EQ(block_reader->GetValue("", 0).type, db::ValueType::NOT_FOUND);
}

TEST(StaleReadAfterFlushTest, BlockReaderSingleEntry) {
  auto block_builder = std::make_unique<sstable::BlockBuilder>();
  block_builder->AddEntry("k", "v", 1, db::ValueType::PUT);
  auto block_reader = BuildBlockReader(block_builder.get());

  EXPECT_EQ(block_reader->GetValue("k", 0).value, "v");
  EXPECT_EQ(block_reader->GetValue("j", 0).type, db::ValueType::NOT_FOUND);
  EXPECT_EQ(block_reader->GetValue("l", 0).type, db::ValueType::NOT_FOUND);
}

// ================================ DB level ================================

// All DB level tests share one DB (each of them uses its own keys), so DB is
// only opened and closed once.
class StaleReadAfterFlushDbTest : public ::testing::Test {
protected:
  static void SetUpTestSuite() {
    fs::remove_all(DbDirectory(kDbName));

    db_ = std::make_unique<db::DBImpl>(true /*is_testing*/);
    ASSERT_TRUE(db_->LoadDB(kDbName));
  }

  static void TearDownTestSuite() {
    // Background jobs of the last flush (removing obsolete version, ...) can
    // still be running for a short time after new SST is visible. Let them
    // finish before closing DB.
    std::this_thread::sleep_for(std::chrono::milliseconds(500));

    db_.reset();
    fs::remove_all(DbDirectory(kDbName));
  }

  static size_t NumLevel0Files() {
    return db_->GetVersionManager()
        ->GetLatestVersion()
        ->GetNumberSSTFilesAtLevel(0);
  }

  static db::GetStatus Get(std::string_view key, bool read_sst_directly) {
    return read_sst_directly ? GetFromLevel0Files(db_.get(), key)
                             : db_->Get(key);
  }

  static constexpr const char *kDbName = "test_stale_read_after_flush";

  static std::unique_ptr<db::DBImpl> db_;
};

std::unique_ptr<db::DBImpl> StaleReadAfterFlushDbTest::db_;

// Regression test: Put k=v1, Put k=v2, Put k=v3 then flush used to make Get(k)
// return v2
TEST_F(StaleReadAfterFlushDbTest, OverwrittenKeyIsReadFromSst) {
  db_->Put("overwritten", "v1");
  db_->Put("overwritten", "v2");
  db_->Put("overwritten", "v3");
  EXPECT_EQ(db_->Get("overwritten").value, "v3");

  FlushAndWait(db_.get());

  for (bool read_sst_directly : {false, true}) {
    db::GetStatus status = Get("overwritten", read_sst_directly);
    ASSERT_EQ(status.type, db::ValueType::PUT);
    EXPECT_EQ(status.value, "v3");
  }
}

TEST_F(StaleReadAfterFlushDbTest, DeleteAndPutOrderIsKeptAfterFlush) {
  // Newest operation is DELETE
  db_->Put("order_deleted", "v1");
  db_->Put("order_deleted", "v2");
  db_->Delete("order_deleted");

  // Newest operation is PUT
  db_->Put("order_revived", "v1");
  db_->Delete("order_revived");
  db_->Put("order_revived", "v3");

  // Untouched neighbours
  db_->Put("order_a", "value_a");
  db_->Put("order_z", "value_z");

  FlushAndWait(db_.get());

  for (bool read_sst_directly : {false, true}) {
    db::GetStatus status = Get("order_deleted", read_sst_directly);
    EXPECT_EQ(status.type, db::ValueType::DELETED);
    EXPECT_FALSE(status.value.has_value());

    status = Get("order_revived", read_sst_directly);
    ASSERT_EQ(status.type, db::ValueType::PUT);
    EXPECT_EQ(status.value, "v3");

    EXPECT_EQ(Get("order_a", read_sst_directly).value, "value_a");
    EXPECT_EQ(Get("order_z", read_sst_directly).value, "value_z");
  }
}

// Many keys with different number of versions, large enough to be stored in
// many blocks so that versions of a key can also be split between 2 blocks
TEST_F(StaleReadAfterFlushDbTest, ManyOverwritesSpanningManyBlocks) {
  const int num_keys = 3000;
  const std::string padding(100, 'x');
  // Final state of each key. std::nullopt means that key is deleted
  std::map<std::string, std::optional<std::string>> expected;

  for (int i = 0; i < num_keys; i++) {
    const std::string key = MakeKey(i);
    const int num_versions = i % 6 + 1;
    for (int version = 1; version <= num_versions; version++) {
      const std::string value = key + "_v" + std::to_string(version) + padding;
      db_->Put(key, value);
      expected[key] = value;
    }

    if (i % 11 == 0) {
      db_->Delete(key);
      expected[key] = std::nullopt;
    }
    if (i % 33 == 0) {
      const std::string value = key + "_revived" + padding;
      db_->Put(key, value);
      expected[key] = value;
    }
  }

  const size_t num_level0_files_before_flush = NumLevel0Files();
  FlushAndWait(db_.get());

  const db::Version *latest_version =
      db_->GetVersionManager()->GetLatestVersion();
  std::vector<std::shared_ptr<db::SSTMetadata>> level0_files =
      latest_version->GetImmutableSSTMetadata()[0];
  ASSERT_EQ(level0_files.size(), num_level0_files_before_flush + 1);
  // SST that has just been created must be made of many blocks
  const auto newest_file = std::max_element(
      level0_files.begin(), level0_files.end(),
      [](const auto &a, const auto &b) { return a->table_id < b->table_id; });
  EXPECT_GT((*newest_file)->file_size,
            10 * db_->GetConfig()->GetSSTBlockSize());

  for (bool read_sst_directly : {false, true}) {
    for (const auto &[key, value] : expected) {
      db::GetStatus status = Get(key, read_sst_directly);
      if (value) {
        ASSERT_EQ(status.type, db::ValueType::PUT) << key;
        ASSERT_TRUE(status.value.has_value()) << key;
        EXPECT_EQ(status.value.value(), value.value()) << key;
      } else {
        EXPECT_EQ(status.type, db::ValueType::DELETED) << key;
        EXPECT_FALSE(status.value.has_value()) << key;
      }
    }
  }
}

// Versions of a key are spread over 2 SST files, and each file also holds
// many versions of that key
TEST_F(StaleReadAfterFlushDbTest, OverwritesAcrossTwoFlushes) {
  const size_t num_level0_files_before_flush = NumLevel0Files();

  db_->Put("two_flushes", "v1");
  db_->Put("two_flushes", "v2");
  db_->Put("two_flushes", "v3");
  db_->Put("two_flushes_only_in_first_sst", "first_1");
  db_->Put("two_flushes_only_in_first_sst", "first_2");
  FlushAndWait(db_.get());

  db_->Put("two_flushes", "v4");
  db_->Put("two_flushes", "v5");
  db_->Put("two_flushes", "v6");
  FlushAndWait(db_.get());

  EXPECT_EQ(NumLevel0Files(), num_level0_files_before_flush + 2);

  for (bool read_sst_directly : {false, true}) {
    EXPECT_EQ(Get("two_flushes", read_sst_directly).value, "v6");
    EXPECT_EQ(Get("two_flushes_only_in_first_sst", read_sst_directly).value,
              "first_2");
    EXPECT_EQ(Get("two_flushes_missing", read_sst_directly).type,
              db::ValueType::NOT_FOUND);
  }
}

} // namespace kvs
