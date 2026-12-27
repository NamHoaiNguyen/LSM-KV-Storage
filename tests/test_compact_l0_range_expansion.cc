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

// The oldest level-0 SST is [m1, p1]. Other level-0 SSTs extend that range
// towards smaller keys in TWO steps:
//   [h1, n1] overlaps [m1, p1]                  => range becomes [h1, p1]
//   [c1, i1] overlaps [h1, p1] but not [m1, p1] => range becomes [c1, p1]
// Level 1 has a file [b1, f1] that overlaps only the final range [c1, p1].
//
// Before the fix, Compact::GetOverlappingSSTLvl0() returned the range after
// the first step ([h1, p1]), so file [b1, f1] was not picked for compaction
// although level-0 files covering [c1, i1] were. The file created by that
// compaction then overlapped [b1, f1] at level 1, where files must NOT
// overlap, and lookups went to the wrong file: a deleted key came back, an
// updated key returned its old value and a new key was not found.
TEST(CompactL0RangeExpansionTest, PicksLevel1FilesOfFullyExpandedRange) {
  const std::string db_name = "test_compact_l0_range_expansion";
  fs::remove_all(DbDirectory(db_name));

  // Level 1 only gets more than one file when a compaction writes more data
  // than the size limit of a memtable (megabytes). To keep this test small,
  // two level-1 SSTs are built directly and recorded in the manifest, as
  // earlier compactions would have done. Then DB is reopened.
  {
    auto db = std::make_unique<DBImpl>(true /*is_testing*/);
    ASSERT_TRUE(db->LoadDB(db_name));

    VersionEdit version_edit(db->GetConfig()->GetSSTNumLvels());
    TxnId last_txn_id = 0;
    ASSERT_NO_FATAL_FAILURE(BuildSst(
        db.get(), 1 /*level*/,
        {{"b1", "l1_b1"}, {"d1", "l1_d1"}, {"e1", "l1_e1"}, {"f1", "l1_f1"}},
        &last_txn_id, &version_edit));
    ASSERT_NO_FATAL_FAILURE(BuildSst(db.get(), 1 /*level*/,
                                     {{"q1", "l1_q1"}, {"r1", "l1_r1"}},
                                     &last_txn_id, &version_edit));
    version_edit.SetNextTableId(db->GetNextSSTId());
    // Writes coming after reopening must be newer than above entries
    version_edit.SetSequenceNumber(last_txn_id);
    ASSERT_TRUE(db->AddChangesToManifest(&version_edit));
  }

  auto db = std::make_unique<DBImpl>(true /*is_testing*/);
  ASSERT_TRUE(db->LoadDB(db_name));

  const int compaction_trigger = db->GetConfig()->GetLvl0SSTCompactionTrigger();
  // Three SSTs for the chain described above and at least one more that
  // doesn't take part in compaction
  ASSERT_GE(compaction_trigger, 4);

  // The scenario is only meaningful with this starting state
  ASSERT_TRUE(FilesAtLevel(db.get(), 0).empty());
  std::vector<FileRange> lvl1_files = FilesAtLevel(db.get(), 1);
  ASSERT_EQ(lvl1_files.size(), 2);
  ASSERT_EQ(lvl1_files[0].smallest_key, "b1");
  ASSERT_EQ(lvl1_files[0].largest_key, "f1");
  ASSERT_EQ(lvl1_files[1].smallest_key, "q1");
  ASSERT_EQ(lvl1_files[1].largest_key, "r1");
  ASSERT_EQ(db->Get("d1").value, "l1_d1");

  // Final state of each key. std::nullopt means that key is deleted
  std::map<std::string, std::optional<std::string>> expected = {
      {"b1", "l1_b1"}, {"d1", "l1_d1"}, {"e1", "l1_e1"},
      {"f1", "l1_f1"}, {"q1", "l1_q1"}, {"r1", "l1_r1"}};
  auto put = [&](const std::string &key) {
    const std::string value = "l0_" + key;
    db->Put(key, value);
    expected[key] = value;
  };

  // Oldest level-0 SST: [m1, p1]. Compaction starts from this one.
  put("m1");
  put("p1");
  ASSERT_NO_FATAL_FAILURE(FlushToNewSst(db.get()));

  // [h1, n1]: first expansion towards smaller keys
  put("h1");
  put("n1");
  ASSERT_NO_FATAL_FAILURE(FlushToNewSst(db.get()));

  // [c1, i1]: second expansion towards smaller keys. It also changes keys
  // that are stored in level-1 file [b1, f1].
  put("c1");
  db->Delete("d1");
  expected["d1"] = std::nullopt;
  put("e1");
  put("i1");
  ASSERT_NO_FATAL_FAILURE(FlushToNewSst(db.get()));

  // Remaining level-0 SSTs don't overlap with anything above. They are only
  // needed to reach the compaction trigger and stay at level 0.
  const int num_untouched_ssts = compaction_trigger - 3;
  for (int i = 0; i < num_untouched_ssts; i++) {
    put("w" + std::to_string(i));
    ASSERT_NO_FATAL_FAILURE(FlushToNewSst(db.get()));
  }

  // Number of level-0 SSTs reached the trigger, compaction must happen. Files
  // that were compacted are removed only after the new version is visible:
  // 3 level-0 files and at least the last level-1 file.
  const size_t num_ssts_before_compaction = 2 + compaction_trigger;
  ASSERT_TRUE(WaitUntil([&]() {
    return ReadManifest(db.get()).find("delete_files") != std::string::npos &&
           CountSstFiles(db.get()) <= num_ssts_before_compaction + 1 - 4;
  })) << "Compaction didn't finish";

  // 1. Only SSTs that don't overlap with compacted ones stay at level 0
  EXPECT_EQ(FilesAtLevel(db.get(), 0).size(), num_untouched_ssts);

  // 2. Files of level 1 are sorted and do NOT overlap with each other
  lvl1_files = FilesAtLevel(db.get(), 1);
  ASSERT_FALSE(lvl1_files.empty());
  for (size_t i = 0; i < lvl1_files.size(); i++) {
    EXPECT_LE(lvl1_files[i].smallest_key, lvl1_files[i].largest_key);
    if (i + 1 < lvl1_files.size()) {
      EXPECT_LT(lvl1_files[i].largest_key, lvl1_files[i + 1].smallest_key)
          << "Level-1 SST " << lvl1_files[i].table_id << " ["
          << lvl1_files[i].smallest_key << ", " << lvl1_files[i].largest_key
          << "] overlaps with SST " << lvl1_files[i + 1].table_id << " ["
          << lvl1_files[i + 1].smallest_key << ", "
          << lvl1_files[i + 1].largest_key << "]";
    }
  }

  // 3. Every key has its newest state
  for (const auto &[key, value] : expected) {
    GetStatus status = db->Get(key);
    if (value) {
      EXPECT_EQ(status.type, ValueType::PUT) << key;
      EXPECT_EQ(status.value, value) << key;
    } else {
      EXPECT_NE(status.type, ValueType::PUT) << key << " must stay deleted";
      EXPECT_FALSE(status.value.has_value()) << key;
    }
  }

  db.reset();
  fs::remove_all(DbDirectory(db_name));
}

} // namespace db

} // namespace kvs
