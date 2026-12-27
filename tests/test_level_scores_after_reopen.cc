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

// Copy of the data of latest version that this test looks at
struct VersionState {
  // Number of SST files of each level
  std::vector<size_t> num_files;

  std::vector<double> levels_score;

  std::optional<int> level_to_compact;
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
VersionState GetVersionState(const DBImpl *db) {
  VersionState state;
  const Version *version = db->GetVersionManager()->GetLatestVersion();
  if (!version) {
    return state;
  }

  version->IncreaseRefCount();
  for (const auto &ssts : version->GetImmutableSSTMetadata()) {
    state.num_files.push_back(ssts.size());
  }
  state.levels_score = version->GetImmutableLevelsScore();
  state.level_to_compact = version->GetLevelToCompact();
  version->DecreaseRefCount();

  return state;
}

} // namespace

// DB is closed while level 0 has as many SSTs as the compaction trigger and
// level 1 has a file, then it is opened again.
//
// Before the fix, VersionManager::InitVersionWhenLoadingDb() gave the score of
// level 0 to EVERY level. So right after opening, Version::GetLevelToCompact()
// returned the deepest level, which can't be compacted. Later versions keep
// score of levels that have files, so level 1 kept that wrong score (>= 1)
// forever: DB always thought that a compaction was needed, background thread
// retried every 200ms without doing anything, and level 0 was compacted only
// when its score was higher than that stale score.
TEST(LevelScoresAfterReopenTest, OnlyLevel0HasScore) {
  const std::string db_name = "test_level_scores_after_reopen";
  fs::remove_all(DbDirectory(db_name));

  // Closing DB exactly when level 0 is full depends on timing of background
  // threads. To get that state deterministically, SSTs are built directly and
  // recorded in the manifest, as flushes and a compaction would have done.
  // Then DB is reopened.
  int compaction_trigger = 0;
  {
    auto db = std::make_unique<DBImpl>(true /*is_testing*/);
    ASSERT_TRUE(db->LoadDB(db_name));
    ASSERT_GE(db->GetConfig()->GetSSTNumLvels(), 2);
    compaction_trigger = db->GetConfig()->GetLvl0SSTCompactionTrigger();

    VersionEdit version_edit(db->GetConfig()->GetSSTNumLvels());
    TxnId last_txn_id = 0;
    ASSERT_NO_FATAL_FAILURE(BuildSst(db.get(), 1 /*level*/,
                                     {{"k1", "l1_k1"}, {"k9", "l1_k9"}},
                                     &last_txn_id, &version_edit));
    // All level-0 SSTs have the same key range, so they are compacted together
    for (int i = 0; i < compaction_trigger; i++) {
      const std::string suffix = "_" + std::to_string(i);
      ASSERT_NO_FATAL_FAILURE(
          BuildSst(db.get(), 0 /*level*/,
                   {{"k1", "l0_k1" + suffix}, {"k9", "l0_k9" + suffix}},
                   &last_txn_id, &version_edit));
    }
    version_edit.SetNextTableId(db->GetNextSSTId());
    // Writes coming after reopening must be newer than above entries
    version_edit.SetSequenceNumber(last_txn_id);
    ASSERT_TRUE(db->AddChangesToManifest(&version_edit));
  }

  auto db = std::make_unique<DBImpl>(true /*is_testing*/);
  ASSERT_TRUE(db->LoadDB(db_name));
  const int num_levels = db->GetConfig()->GetSSTNumLvels();

  // 1. Right after opening DB: only level 0 has a score and it is the level
  // to compact
  VersionState state = GetVersionState(db.get());
  ASSERT_EQ(state.num_files.size(), num_levels);
  ASSERT_EQ(state.levels_score.size(), num_levels);
  ASSERT_EQ(state.num_files[0], compaction_trigger);
  ASSERT_EQ(state.num_files[1], 1);

  EXPECT_DOUBLE_EQ(state.levels_score[0], 1.0);
  for (int level = 1; level < num_levels; level++) {
    EXPECT_DOUBLE_EQ(state.levels_score[level], 0.0)
        << "Level " << level << " has " << state.num_files[level]
        << " files but got the score of level 0";
  }
  EXPECT_TRUE(db->GetVersionManager()->NeedSSTCompaction());
  ASSERT_TRUE(state.level_to_compact.has_value());
  EXPECT_EQ(state.level_to_compact.value(), 0);

  // 2. One more flush schedules compaction. All level-0 SSTs and the level-1
  // SST overlap, so they are merged into one level-1 SST. Compaction is done
  // when that SST is the only one left.
  db->Put("k5", "new_k5");
  db->Put("k9", "new_k9");
  ASSERT_NO_FATAL_FAILURE(FlushToNewSst(db.get()));
  ASSERT_TRUE(WaitUntil([&]() {
    return ReadManifest(db.get()).find("delete_files") != std::string::npos &&
           CountSstFiles(db.get()) == 1;
  })) << "Compaction didn't finish";

  state = GetVersionState(db.get());
  ASSERT_EQ(state.num_files.size(), num_levels);
  EXPECT_EQ(state.num_files[0], 0);
  EXPECT_EQ(state.num_files[1], 1);

  // Level 0 is empty, nothing is left to compact
  for (int level = 0; level < num_levels; level++) {
    EXPECT_DOUBLE_EQ(state.levels_score[level], 0.0) << "Level " << level;
  }
  EXPECT_FALSE(db->GetVersionManager()->NeedSSTCompaction())
      << "Compaction is still needed although level 0 is empty";

  // Data is not affected
  EXPECT_EQ(db->Get("k1").value,
            "l0_k1_" + std::to_string(compaction_trigger - 1));
  EXPECT_EQ(db->Get("k5").value, "new_k5");
  EXPECT_EQ(db->Get("k9").value, "new_k9");

  db.reset();
  fs::remove_all(DbDirectory(db_name));
}

// Same starting state, but level 0 has more SSTs than the compaction trigger
// and they don't overlap, so each compaction takes only one of them. Key
// range of the level-1 SST covers keys of all level-0 SSTs, so that SST is
// part of every compaction. Level 0 must be compacted until it is below the
// trigger.
//
// Before the fix, the first compaction brought score of level 0 down to the
// stale score of level 1. From there level 1 was always picked, nothing was
// compacted anymore and level 0 stayed above the trigger.
TEST(LevelScoresAfterReopenTest, Level0IsCompactedBelowTrigger) {
  const std::string db_name = "test_level_scores_after_reopen_lvl0";
  fs::remove_all(DbDirectory(db_name));

  // Keys of level-0 SSTs: k10, k11, ... All of them are inside [k00, k99],
  // the key range of the level-1 SST.
  auto make_key = [](int index) { return "k" + std::to_string(10 + index); };

  int compaction_trigger = 0;
  int num_lvl0_ssts = 0;
  {
    auto db = std::make_unique<DBImpl>(true /*is_testing*/);
    ASSERT_TRUE(db->LoadDB(db_name));
    ASSERT_GE(db->GetConfig()->GetSSTNumLvels(), 2);
    compaction_trigger = db->GetConfig()->GetLvl0SSTCompactionTrigger();
    num_lvl0_ssts = compaction_trigger + 2;

    VersionEdit version_edit(db->GetConfig()->GetSSTNumLvels());
    TxnId last_txn_id = 0;
    ASSERT_NO_FATAL_FAILURE(BuildSst(db.get(), 1 /*level*/,
                                     {{"k00", "l1_k00"}, {"k99", "l1_k99"}},
                                     &last_txn_id, &version_edit));
    for (int i = 0; i < num_lvl0_ssts; i++) {
      const std::string key = make_key(i);
      ASSERT_NO_FATAL_FAILURE(BuildSst(db.get(), 0 /*level*/,
                                       {{key, "l0_" + key}}, &last_txn_id,
                                       &version_edit));
    }
    version_edit.SetNextTableId(db->GetNextSSTId());
    // Writes coming after reopening must be newer than above entries
    version_edit.SetSequenceNumber(last_txn_id);
    ASSERT_TRUE(db->AddChangesToManifest(&version_edit));
  }

  auto db = std::make_unique<DBImpl>(true /*is_testing*/);
  ASSERT_TRUE(db->LoadDB(db_name));

  VersionState state = GetVersionState(db.get());
  ASSERT_GE(state.num_files.size(), 2);
  ASSERT_EQ(state.num_files[0], num_lvl0_ssts);
  ASSERT_EQ(state.num_files[1], 1);

  // One more flush schedules compaction
  const std::string new_key = make_key(num_lvl0_ssts);
  db->Put(new_key, "l0_" + new_key);
  ASSERT_NO_FATAL_FAILURE(FlushToNewSst(db.get()));

  // Each compaction merges the oldest level-0 SST and the level-1 SST, which
  // overlaps with it, into one level-1 SST. So DB has one SST less after each
  // of them. Compaction goes on until level 0 is below the trigger:
  // "trigger - 1" level-0 SSTs and 1 level-1 SST are left.
  const size_t num_ssts_expected = compaction_trigger;
  EXPECT_TRUE(WaitUntil([&]() {
    return CountSstFiles(db.get()) == num_ssts_expected;
  })) << "Level 0 is still above the compaction trigger, DB has "
      << CountSstFiles(db.get()) << " SSTs instead of " << num_ssts_expected;

  state = GetVersionState(db.get());
  ASSERT_GE(state.num_files.size(), 2);
  EXPECT_EQ(state.num_files[0], compaction_trigger - 1);
  EXPECT_EQ(state.num_files[1], 1);
  EXPECT_FALSE(db->GetVersionManager()->NeedSSTCompaction());

  // Data is not affected
  EXPECT_EQ(db->Get("k00").value, "l1_k00");
  EXPECT_EQ(db->Get("k99").value, "l1_k99");
  for (int i = 0; i <= num_lvl0_ssts; i++) {
    const std::string key = make_key(i);
    EXPECT_EQ(db->Get(key).value, "l0_" + key) << key;
  }

  db.reset();
  fs::remove_all(DbDirectory(db_name));
}

} // namespace db

} // namespace kvs
