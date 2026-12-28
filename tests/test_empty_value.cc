#include <gtest/gtest.h>

#include "common/macros.h"
#include "db/config.h"
#include "db/db_impl.h"
#include "db/memtable.h"
#include "db/memtable_iterator.h"
#include "db/skiplist.h"
#include "db/skiplist_iterator.h"
#include "db/status.h"
#include "db/version.h"
#include "db/version_edit.h"
#include "db/version_manager.h"
#include "sstable/block_builder.h"
#include "sstable/block_reader.h"
#include "sstable/block_reader_cache.h"
#include "sstable/block_reader_iterator.h"
#include "sstable/lru_block_item.h"
#include "sstable/table_reader.h"

// libC++
#include <algorithm>
#include <chrono>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <functional>
#include <iterator>
#include <memory>
#include <span>
#include <string>
#include <thread>
#include <vector>

namespace fs = std::filesystem;

namespace kvs {

namespace {

constexpr std::chrono::seconds kWaitTimeout{60};

// A PUT whose value is empty: the key exists and its value is ""
void ExpectEmptyPut(const db::GetStatus &status, std::string_view context) {
  EXPECT_EQ(status.type, db::ValueType::PUT) << context;
  ASSERT_TRUE(status.value.has_value()) << context;
  EXPECT_TRUE(status.value.value().empty()) << context;
}

void ExpectPut(const db::GetStatus &status, std::string_view value,
               std::string_view context) {
  EXPECT_EQ(status.type, db::ValueType::PUT) << context;
  ASSERT_TRUE(status.value.has_value()) << context;
  EXPECT_EQ(status.value.value(), value) << context;
}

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
std::string ReadManifest(const db::DBImpl *db) {
  std::ifstream manifest(db->GetDBPath() + "MANIFEST", std::ios::binary);
  return std::string(std::istreambuf_iterator<char>(manifest),
                     std::istreambuf_iterator<char>());
}

size_t CountSstFiles(const db::DBImpl *db) {
  size_t count = 0;
  std::error_code error;
  for (const auto &entry : fs::directory_iterator(db->GetDBPath(), error)) {
    if (entry.path().extension() == ".sst") {
      count++;
    }
  }
  return count;
}

// Move everything that is in memtable to a new level-0 SST and wait until it
// is done, so that following reads can only be served by SST files
void FlushAndWait(db::DBImpl *db) {
  const size_t manifest_size_before_flush = ReadManifest(db).size();
  db->ForceFlushMemTable();
  // Manifest is appended when new SST is persisted ...
  ASSERT_TRUE(WaitUntil([&]() {
    return ReadManifest(db).size() > manifest_size_before_flush;
  })) << "Flush didn't finish";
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

// ============================== Block level ==============================

// A PUT entry always has value part, including when value is given as a
// default-constructed std::string_view (data() == nullptr)
TEST(EmptyValueTest, BlockBuilderEncodesEmptyValueOfPutEntry) {
  const std::vector<Byte> data_encoded = {
      0,                      // value_type = 0 (PUT)
      1, 0, 0, 0,             // key_len = 1
      'k',                    // key
      0, 0, 0, 0,             // value_len = 0
                              // value is empty
      5, 0, 0, 0, 0, 0, 0, 0, // transaction_id = 5
  };

  for (std::string_view empty_value :
       {std::string_view{}, std::string_view{""}}) {
    auto block_builder = std::make_unique<sstable::BlockBuilder>();
    block_builder->AddEntry("k", empty_value, 5 /*txn_id*/,
                            db::ValueType::PUT);

    EXPECT_TRUE(std::ranges::equal(block_builder->GetDataView(), data_encoded));
    EXPECT_EQ(block_builder->GetNumEntries(), 1);
  }
}

// A DELETE entry never has value part
TEST(EmptyValueTest, BlockBuilderEncodesDeleteEntryWithoutValue) {
  const std::vector<Byte> data_encoded = {
      1,                      // value_type = 1 (DELETED)
      1, 0, 0, 0,             // key_len = 1
      'k',                    // key
      5, 0, 0, 0, 0, 0, 0, 0, // transaction_id = 5
  };

  for (std::string_view value : {std::string_view{}, std::string_view{""}}) {
    auto block_builder = std::make_unique<sstable::BlockBuilder>();
    block_builder->AddEntry("k", value, 5 /*txn_id*/, db::ValueType::DELETED);

    EXPECT_TRUE(std::ranges::equal(block_builder->GetDataView(), data_encoded));
  }
}

// Regression test: transaction id of a PUT entry having empty value used to
// be decoded at wrong offset (its value_len wasn't skipped)
TEST(EmptyValueTest, BlockReaderDecodesEntriesHavingEmptyValue) {
  struct Entry {
    std::string key;
    std::string value;
    TxnId txn_id;
    db::ValueType type;
  };
  const std::vector<Entry> entries = {
      {"a", "", 7, db::ValueType::PUT},
      {"b", "value_b", 8, db::ValueType::PUT},
      {"c", "", 9, db::ValueType::DELETED},
      {"d", "", 0x1122334455667788, db::ValueType::PUT},
      {"e", "value_e", 11, db::ValueType::PUT},
  };

  auto block_builder = std::make_unique<sstable::BlockBuilder>();
  for (const auto &entry : entries) {
    block_builder->AddEntry(entry.key,
                            entry.type == db::ValueType::PUT
                                ? std::string_view(entry.value)
                                : std::string_view{},
                            entry.txn_id, entry.type);
  }
  std::unique_ptr<sstable::BlockReader> block_reader =
      BuildBlockReader(block_builder.get());

  // Point lookup
  ExpectEmptyPut(block_reader->GetValue("a", 0 /*txn_id*/), "a");
  ExpectPut(block_reader->GetValue("b", 0), "value_b", "b");
  EXPECT_EQ(block_reader->GetValue("c", 0).type, db::ValueType::DELETED);
  EXPECT_FALSE(block_reader->GetValue("c", 0).value.has_value());
  ExpectEmptyPut(block_reader->GetValue("d", 0), "d");
  ExpectPut(block_reader->GetValue("e", 0), "value_e", "e");

  // Iterating
  auto lru_block_item = std::make_shared<sstable::LRUBlockItem>(
      std::make_pair(SSTId{1}, BlockOffset{0}), std::move(block_reader),
      nullptr /*BlockReaderCache*/);
  // Hold a reference as a cache would do, the iterator releases it
  lru_block_item->IncRef();
  sstable::BlockReaderIterator iterator(lru_block_item);

  size_t index = 0;
  for (iterator.SeekToFirst(); iterator.IsValid(); iterator.Next()) {
    ASSERT_LT(index, entries.size());
    EXPECT_EQ(iterator.GetKey(), entries[index].key);
    EXPECT_EQ(iterator.GetValue(), entries[index].value);
    EXPECT_EQ(iterator.GetType(), entries[index].type);
    EXPECT_EQ(iterator.GetTransactionId(), entries[index].txn_id)
        << "key = " << entries[index].key;
    index++;
  }
  EXPECT_EQ(index, entries.size());
}

// ============================= Memtable level =============================

TEST(EmptyValueTest, SkipListAndMemTableKeepEmptyValue) {
  auto skip_list = std::make_unique<db::SkipList>();
  skip_list->Put("k", "", 1 /*txn_id*/);
  ExpectEmptyPut(skip_list->Get("k", 0), "skiplist");

  auto memtable = std::make_unique<db::MemTable>(1 /*memtable_version*/);
  memtable->Put("empty", "", 1 /*txn_id*/);
  memtable->Delete("deleted", 2 /*txn_id*/);
  ExpectEmptyPut(memtable->Get("empty", 0), "memtable");
  EXPECT_EQ(memtable->Get("deleted", 0).type, db::ValueType::DELETED);

  // What flush reads from memtable
  db::MemTableIterator iterator(memtable.get());
  iterator.SeekToFirst();
  ASSERT_TRUE(iterator.IsValid());
  EXPECT_EQ(iterator.GetKey(), "deleted");
  EXPECT_EQ(iterator.GetType(), db::ValueType::DELETED);
  iterator.Next();
  ASSERT_TRUE(iterator.IsValid());
  EXPECT_EQ(iterator.GetKey(), "empty");
  EXPECT_EQ(iterator.GetType(), db::ValueType::PUT);
  EXPECT_TRUE(iterator.GetValue().empty());
}

// ================================ DB level ================================

// These tests share one DB (each of them uses its own keys), so DB is only
// opened and closed once.
class EmptyValueDbTest : public ::testing::Test {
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

  static constexpr const char *kDbName = "test_empty_value";

  static std::unique_ptr<db::DBImpl> db_;
};

std::unique_ptr<db::DBImpl> EmptyValueDbTest::db_;

// Regression test: Put(key, "") used to be turned into Delete(key)
TEST_F(EmptyValueDbTest, PutEmptyValueIsNotDelete) {
  db_->Put("put_literal", "");
  db_->Put("put_string", std::string());
  db_->Put("put_string_view", std::string_view{});

  ExpectEmptyPut(db_->Get("put_literal"), "put_literal");
  ExpectEmptyPut(db_->Get("put_string"), "put_string");
  ExpectEmptyPut(db_->Get("put_string_view"), "put_string_view");

  // Still different from a key that is deleted or never written
  db_->Delete("put_deleted");
  EXPECT_EQ(db_->Get("put_deleted").type, db::ValueType::DELETED);
  EXPECT_FALSE(db_->Get("put_deleted").value.has_value());
  EXPECT_EQ(db_->Get("put_missing").type, db::ValueType::NOT_FOUND);
  EXPECT_FALSE(db_->Get("put_missing").value.has_value());
}

TEST_F(EmptyValueDbTest, EmptyValueOverwritesAndIsOverwritten) {
  // value -> empty
  db_->Put("overwrite_k1", "value");
  db_->Put("overwrite_k1", "");
  ExpectEmptyPut(db_->Get("overwrite_k1"), "overwrite_k1");

  // empty -> value
  db_->Put("overwrite_k2", "");
  db_->Put("overwrite_k2", "value");
  ExpectPut(db_->Get("overwrite_k2"), "value", "overwrite_k2");

  // empty -> delete
  db_->Put("overwrite_k3", "");
  db_->Delete("overwrite_k3");
  EXPECT_EQ(db_->Get("overwrite_k3").type, db::ValueType::DELETED);
  EXPECT_FALSE(db_->Get("overwrite_k3").value.has_value());

  // delete -> empty
  db_->Put("overwrite_k4", "value");
  db_->Delete("overwrite_k4");
  db_->Put("overwrite_k4", "");
  ExpectEmptyPut(db_->Get("overwrite_k4"), "overwrite_k4");
}

TEST_F(EmptyValueDbTest, EmptyValueSurvivesFlush) {
  const int num_keys = 500;
  const std::string padding(100, 'x');
  for (int i = 0; i < num_keys; i++) {
    const std::string index = std::to_string(1000 + i);
    db_->Put("flush_empty_" + index, "");
    db_->Put("flush_full_" + index, "value_" + index + padding);
    db_->Delete("flush_deleted_" + index);
  }

  const size_t num_level0_files_before_flush =
      db_->GetVersionManager()->GetLatestVersion()->GetNumberSSTFilesAtLevel(
          0);
  FlushAndWait(db_.get());
  ASSERT_EQ(
      db_->GetVersionManager()->GetLatestVersion()->GetNumberSSTFilesAtLevel(0),
      num_level0_files_before_flush + 1);

  for (bool read_sst_directly : {false, true}) {
    auto get = [&](const std::string &key) {
      return read_sst_directly ? GetFromLevel0Files(db_.get(), key)
                               : db_->Get(key);
    };

    for (int i = 0; i < num_keys; i++) {
      const std::string index = std::to_string(1000 + i);
      ExpectEmptyPut(get("flush_empty_" + index), "flush_empty_" + index);
      ExpectPut(get("flush_full_" + index), "value_" + index + padding,
                "flush_full_" + index);

      db::GetStatus status = get("flush_deleted_" + index);
      EXPECT_EQ(status.type, db::ValueType::DELETED)
          << "flush_deleted_" << index;
      EXPECT_FALSE(status.value.has_value()) << "flush_deleted_" << index;
    }
  }
}

// Compaction orders versions of a key by transaction id that is decoded from
// SST. So it also checks that transaction id of entries having empty value is
// decoded correctly.
// NOTE: This test needs to control number of level-0 SSTs, so it has its own
// DB.
TEST(EmptyValueTest, EmptyValueSurvivesCompaction) {
  const std::string db_name = "test_empty_value_compaction";
  fs::remove_all(DbDirectory(db_name));

  auto db = std::make_unique<db::DBImpl>(true /*is_testing*/);
  ASSERT_TRUE(db->LoadDB(db_name));

  const int num_rounds = db->GetConfig()->GetLvl0SSTCompactionTrigger();
  ASSERT_GE(num_rounds, 6);
  const int last_round = num_rounds - 1;
  const int num_keys_each_round = 200;
  const std::string padding(100, 'x');

  // Each round is flushed to its own level-0 SST. A key is written at most
  // once in a round.
  for (int round = 0; round < num_rounds; round++) {
    const std::string prefix = "round" + std::to_string(round) + "_";
    for (int i = 0; i < num_keys_each_round; i++) {
      const std::string index = std::to_string(1000 + i);
      db->Put(prefix + "empty_" + index, "");
      db->Put(prefix + "full_" + index, "value_" + index + padding);
    }

    // Keys that have versions in many SSTs
    if (round == last_round) {
      db->Put("shared_empty_is_newest", "");
    } else {
      db->Put("shared_empty_is_newest", "old_" + std::to_string(round));
    }

    if (round == 0) {
      db->Put("shared_empty_is_oldest", "");
    } else if (round == last_round) {
      db->Put("shared_empty_is_oldest", "final");
    }

    if (round == 1) {
      db->Put("shared_deleted_after_empty", "");
    } else if (round == 4) {
      db->Delete("shared_deleted_after_empty");
    }

    if (round == 0) {
      db->Put("shared_empty_after_delete", "value");
    } else if (round == 2) {
      db->Delete("shared_empty_after_delete");
    } else if (round == last_round) {
      db->Put("shared_empty_after_delete", "");
    }

    FlushAndWait(db.get());
  }

  // Number of level-0 SSTs reached the trigger, compaction must happen. It is
  // done when its changes are in the manifest and input files are removed.
  ASSERT_TRUE(WaitUntil([&]() {
    return ReadManifest(db.get()).find("delete_files") != std::string::npos &&
           CountSstFiles(db.get()) < static_cast<size_t>(num_rounds);
  })) << "Compaction didn't finish";

  const db::Version *version = db->GetVersionManager()->GetLatestVersion();
  EXPECT_EQ(version->GetNumberSSTFilesAtLevel(0), 0);
  EXPECT_GE(version->GetNumberSSTFilesAtLevel(1), 1);

  for (int round = 0; round < num_rounds; round++) {
    const std::string prefix = "round" + std::to_string(round) + "_";
    for (int i = 0; i < num_keys_each_round; i++) {
      const std::string index = std::to_string(1000 + i);
      ExpectEmptyPut(db->Get(prefix + "empty_" + index),
                     prefix + "empty_" + index);
      ExpectPut(db->Get(prefix + "full_" + index), "value_" + index + padding,
                prefix + "full_" + index);
    }
  }

  ExpectEmptyPut(db->Get("shared_empty_is_newest"), "shared_empty_is_newest");
  ExpectPut(db->Get("shared_empty_is_oldest"), "final",
            "shared_empty_is_oldest");
  ExpectEmptyPut(db->Get("shared_empty_after_delete"),
                 "shared_empty_after_delete");

  db::GetStatus status = db->Get("shared_deleted_after_empty");
  EXPECT_NE(status.type, db::ValueType::PUT);
  EXPECT_FALSE(status.value.has_value());

  // Background jobs of compaction (removing obsolete version and files, ...)
  // can still be running for a short time after new version is visible. Let
  // them finish before closing DB.
  std::this_thread::sleep_for(std::chrono::milliseconds(500));
  db.reset();
  fs::remove_all(DbDirectory(db_name));
}

} // namespace kvs
