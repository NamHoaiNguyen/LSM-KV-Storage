#include <gtest/gtest.h>

#include "common/macros.h"
#include "db/config.h"
#include "db/db_impl.h"
#include "db/status.h"
#include "db/version.h"
#include "db/version_edit.h"
#include "db/version_manager.h"
#include "io/linux_file.h"
#include "sstable/block_builder.h"
#include "sstable/block_index.h"
#include "sstable/table_builder.h"

// libC++
#include <chrono>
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
#include <utility>
#include <vector>

namespace fs = std::filesystem;

namespace kvs {

namespace db {

namespace {

constexpr std::chrono::seconds kWaitTimeout{60};

struct FileRange {
  SSTId table_id;
  std::string smallest_key;
  std::string largest_key;
};

std::string DbDirectory(const std::string &db_name) {
  Config config(true /*is_testing*/);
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

// Write entries (they MUST be sorted by key) to a new SST of the DB and record
// that SST at "level" in version_edit. Each entry gets the next transaction id.
void BuildSst(DBImpl *db, int level,
              const std::vector<std::pair<std::string, std::string>> &entries,
              TxnId *last_txn_id, VersionEdit *version_edit) {
  const uint64_t sst_id = db->GetNextSSTId();
  std::string filename = db->GetDBPath() + std::to_string(sst_id) + ".sst";

  sstable::TableBuilder table_builder(std::string(filename), db->GetConfig());
  ASSERT_TRUE(table_builder.Open());
  for (const auto &[key, value] : entries) {
    table_builder.AddEntry(key, value, ++(*last_txn_id), ValueType::PUT);
  }
  table_builder.Finish();

  version_edit->AddNewFiles(sst_id, level, table_builder.GetFileSize(),
                            table_builder.GetSmallestKey(),
                            table_builder.GetLargestKey(), std::move(filename));
}

// Turn the current memtable into a new level-0 SST and wait until it is
// recorded in the manifest
void FlushToNewSst(DBImpl *db) {
  const size_t manifest_size = ReadManifest(db).size();
  db->ForceFlushMemTable();
  ASSERT_TRUE(WaitUntil([&]() {
    return ReadManifest(db).size() > manifest_size;
  })) << "Flush didn't finish";
}

// Only call this when no flush or compaction is running
std::vector<FileRange> FilesAtLevel(const DBImpl *db, int level) {
  std::vector<FileRange> files;
  const Version *version = db->GetVersionManager()->GetLatestVersion();
  if (!version) {
    return files;
  }

  version->IncreaseRefCount();
  for (const auto &sst : version->GetImmutableSSTMetadata()[level]) {
    files.push_back({sst->table_id, sst->smallest_key, sst->largest_key});
  }
  version->DecreaseRefCount();

  return files;
}

} // namespace

// Level 2 has a file [k3, k7]. Keys k3, k5 and k7 are deleted and those
// deletions are compacted from level 0 to level 1. Level 2 is not part of that
// compaction and still stores old values of these keys, so their tombstones
// MUST be kept at level 1. Tombstone of a key that isn't covered by any file
// of deeper levels (z1) can be dropped.
//
// Before the fix, Compact::IsBaseLevelForKey() compared the key against
// smallest key of a file twice instead of [smallest key, largest key]. Only
// the tombstone of k3 (smallest key of the file) was kept, so k5 and k7 came
// back with their old values after compaction.
TEST(CompactBaseLevelTest, KeepsTombstoneOfKeyStoredAtDeeperLevel) {
  const std::string db_name = "test_compact_base_level";
  fs::remove_all(DbDirectory(db_name));

  // Only L0 -> L1 compaction is supported, so no file reaches level 2 by
  // itself. To get one, a level-2 SST is built directly and recorded in the
  // manifest, as a compaction would have done. Then DB is reopened.
  {
    auto db = std::make_unique<DBImpl>(true /*is_testing*/);
    ASSERT_TRUE(db->LoadDB(db_name));
    ASSERT_GE(db->GetConfig()->GetSSTNumLvels(), 3);

    VersionEdit version_edit(db->GetConfig()->GetSSTNumLvels());
    TxnId last_txn_id = 0;
    ASSERT_NO_FATAL_FAILURE(
        BuildSst(db.get(), 2 /*level*/,
                 {{"k3", "l2_k3"}, {"k5", "l2_k5"}, {"k7", "l2_k7"}},
                 &last_txn_id, &version_edit));
    version_edit.SetNextTableId(db->GetNextSSTId());
    // Writes coming after reopening must be newer than above entries
    version_edit.SetSequenceNumber(last_txn_id);
    ASSERT_TRUE(db->AddChangesToManifest(&version_edit));
  }

  auto db = std::make_unique<DBImpl>(true /*is_testing*/);
  ASSERT_TRUE(db->LoadDB(db_name));

  const int compaction_trigger = db->GetConfig()->GetLvl0SSTCompactionTrigger();

  // The scenario is only meaningful with this starting state
  ASSERT_TRUE(FilesAtLevel(db.get(), 0).empty());
  ASSERT_TRUE(FilesAtLevel(db.get(), 1).empty());
  const std::vector<FileRange> lvl2_files = FilesAtLevel(db.get(), 2);
  ASSERT_EQ(lvl2_files.size(), 1);
  ASSERT_EQ(lvl2_files[0].smallest_key, "k3");
  ASSERT_EQ(lvl2_files[0].largest_key, "k7");
  for (const std::string key : {"k3", "k5", "k7"}) {
    ASSERT_EQ(db->Get(key).value, "l2_" + key);
  }

  // Oldest level-0 SST: [a1, z1]. Compaction starts from this one. The first
  // key that compaction meets is always kept, so tombstones must come after
  // another key (a1) to let compaction decide to keep or drop them.
  db->Put("a1", "l0_a1");
  db->Delete("k3"); // smallest key of level-2 file
  db->Delete("k5"); // inside range of level-2 file
  db->Delete("k7"); // largest key of level-2 file
  db->Delete("z1"); // outside range of level-2 file
  ASSERT_NO_FATAL_FAILURE(FlushToNewSst(db.get()));

  // Other level-0 SSTs are only needed to reach the compaction trigger. They
  // overlap with [a1, z1], so all of them are compacted together.
  for (int i = 1; i < compaction_trigger; i++) {
    const std::string key = "b" + std::to_string(i);
    db->Put(key, "l0_" + key);
    ASSERT_NO_FATAL_FAILURE(FlushToNewSst(db.get()));
  }

  // Number of level-0 SSTs reached the trigger, compaction must happen. It is
  // done when all level-0 SSTs are removed: only the level-2 SST and the SST
  // created by compaction are left.
  ASSERT_TRUE(WaitUntil([&]() {
    return ReadManifest(db.get()).find("delete_files") != std::string::npos &&
           CountSstFiles(db.get()) == 2;
  })) << "Compaction didn't finish";

  ASSERT_TRUE(FilesAtLevel(db.get(), 0).empty());
  ASSERT_EQ(FilesAtLevel(db.get(), 1).size(), 1);
  ASSERT_EQ(FilesAtLevel(db.get(), 2).size(), 1);

  // 1. Keys stored at level 2 stay deleted: their tombstones are at level 1
  for (const std::string key : {"k3", "k5", "k7"}) {
    GetStatus status = db->Get(key);
    EXPECT_EQ(status.type, ValueType::DELETED)
        << key << " must stay deleted, but its tombstone was dropped";
    EXPECT_FALSE(status.value.has_value())
        << key << " came back with value " << status.value.value_or("");
  }

  // 2. No deeper level has z1, its tombstone isn't needed anymore
  EXPECT_EQ(db->Get("z1").type, ValueType::NOT_FOUND);

  // 3. Other keys are not affected
  EXPECT_EQ(db->Get("a1").value, "l0_a1");
  for (int i = 1; i < compaction_trigger; i++) {
    const std::string key = "b" + std::to_string(i);
    EXPECT_EQ(db->Get(key).value, "l0_" + key) << key;
  }

  db.reset();
  fs::remove_all(DbDirectory(db_name));
}

} // namespace db

} // namespace kvs
