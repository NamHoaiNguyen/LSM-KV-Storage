#include <gtest/gtest.h>

#include "db/config.h"
#include "db/db_impl.h"
#include "db/skiplist.h"
#include "db/skiplist_iterator.h"
#include "db/status.h"

// libC++
#include <algorithm>
#include <chrono>
#include <csignal>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <functional>
#include <iostream>
#include <iterator>
#include <memory>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

// posix
#include <sys/resource.h>

// Tests in this file reproduce known bugs. Each of them describes the
// behaviour that is expected from a correct DB.
//
// Tests of bugs that are NOT fixed yet fail (or crash) with the current code.
// They are disabled to keep CI green. To see a bug, run its test alone:
//
//   ./test_known_bugs --gtest_also_run_disabled_tests \
//       --gtest_filter='*CloseKeepsDataOfMemTable'
//
// The fix of a bug should remove prefix DISABLED_ of its test.
//
// NOTE: tests that make writing MANIFEST fail limit the size of every file
// that this process writes (RLIMIT_FSIZE). Don't redirect output of this
// binary to a file when running them, use a pipe instead. A core dump is a
// file too: when one of those tests aborts, attach a debugger instead of
// reading its core dump.

namespace fs = std::filesystem;

namespace kvs {

namespace {

constexpr std::chrono::seconds kWaitTimeout{60};

// Each record of MANIFEST starts with this field
constexpr std::string_view kManifestRecordPrefix = "{\"next_table_id\"";

std::string DbDirectory(const std::string &db_name) {
  db::Config config(true /*is_testing*/);
  return config.GetSavedDataPath() + db_name + "/";
}

std::string ManifestPath(const std::string &db_name) {
  return DbDirectory(db_name) + "MANIFEST";
}

std::unique_ptr<db::DBImpl> OpenDb(const std::string &db_name) {
  auto db = std::make_unique<db::DBImpl>(true /*is_testing*/);
  if (!db->LoadDB(db_name)) {
    ADD_FAILURE() << "Can't open DB " << db_name;
    return nullptr;
  }
  return db;
}

bool WaitUntil(const std::function<bool()> &predicate,
               std::chrono::seconds timeout = kWaitTimeout) {
  const auto deadline = std::chrono::steady_clock::now() + timeout;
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
  std::ifstream manifest(ManifestPath(db_name), std::ios::binary);
  return std::string(std::istreambuf_iterator<char>(manifest),
                     std::istreambuf_iterator<char>());
}

// Offset of each record in MANIFEST
std::vector<size_t> ManifestRecordOffsets(const std::string &db_name) {
  const std::string manifest = ReadManifest(db_name);

  std::vector<size_t> offsets;
  size_t offset = manifest.find(kManifestRecordPrefix);
  while (offset != std::string::npos) {
    offsets.push_back(offset);
    offset = manifest.find(kManifestRecordPrefix, offset + 1);
  }
  return offsets;
}

size_t CountManifestRecords(const std::string &db_name) {
  return ManifestRecordOffsets(db_name).size();
}

// Records of MANIFEST are JSON documents, white spaces between them are
// skipped when MANIFEST is parsed. Padding makes MANIFEST much bigger than any
// SST file that is created by these tests. So a limit of file size, which is
// equal to size of MANIFEST, only makes writing MANIFEST fail.
void PadManifest(const std::string &db_name) {
  std::ofstream manifest(ManifestPath(db_name),
                         std::ios::binary | std::ios::app);
  manifest << std::string(64 * 1024, '\n');
  manifest.flush();
  ASSERT_TRUE(manifest.good());
}

// Total size of all SST files of a DB.
// NOTE: while a compaction is running, its input files and its output files
// are both counted.
uint64_t SizeOfSstFiles(const std::string &db_name) {
  uint64_t total_size = 0;
  std::error_code error;
  for (const auto &entry :
       fs::directory_iterator(DbDirectory(db_name), error)) {
    if (entry.path().extension() != ".sst") {
      continue;
    }

    // A file can be deleted (compaction) while the directory is being listed
    std::error_code size_error;
    const uintmax_t file_size = fs::file_size(entry.path(), size_error);
    if (!size_error) {
      total_size += file_size;
    }
  }
  return total_size;
}

std::vector<fs::path> ListSstFiles(const std::string &db_name) {
  std::vector<fs::path> files;
  std::error_code error;
  for (const auto &entry :
       fs::directory_iterator(DbDirectory(db_name), error)) {
    if (entry.path().extension() == ".sst") {
      files.push_back(entry.path());
    }
  }
  std::sort(files.begin(), files.end());
  return files;
}

// Number of records that were written to MANIFEST by flush jobs (records of
// compaction have "delete_files")
size_t CountFlushRecords(const std::string &db_name) {
  const std::string manifest = ReadManifest(db_name);

  size_t count = 0;
  size_t offset = manifest.find(kManifestRecordPrefix);
  while (offset != std::string::npos) {
    const size_t next = manifest.find(kManifestRecordPrefix, offset + 1);
    const std::string_view record =
        std::string_view(manifest).substr(offset, next - offset);
    if (record.find("delete_files") == std::string_view::npos) {
      count++;
    }
    offset = next;
  }
  return count;
}

// As long as an object of this class is alive, each write of this process
// that would make a file bigger than limit fails (EFBIG).
class ScopedFileSizeLimit {
public:
  explicit ScopedFileSizeLimit(uint64_t limit) {
    // Kernel also sends SIGXFSZ, default action of which is terminating the
    // process
    old_handler_ = std::signal(SIGXFSZ, SIG_IGN);

    if (getrlimit(RLIMIT_FSIZE, &old_limit_) != 0) {
      return;
    }
    struct rlimit new_limit = old_limit_;
    new_limit.rlim_cur = static_cast<rlim_t>(limit);
    active_ = (setrlimit(RLIMIT_FSIZE, &new_limit) == 0);
  }

  ~ScopedFileSizeLimit() { Release(); }

  ScopedFileSizeLimit(const ScopedFileSizeLimit &) = delete;
  ScopedFileSizeLimit &operator=(const ScopedFileSizeLimit &) = delete;

  bool IsActive() const { return active_; }

  void Release() {
    if (active_) {
      setrlimit(RLIMIT_FSIZE, &old_limit_);
      active_ = false;
    }
    if (old_handler_ != SIG_ERR) {
      std::signal(SIGXFSZ, old_handler_);
      old_handler_ = SIG_ERR;
    }
  }

private:
  struct rlimit old_limit_ {};
  void (*old_handler_)(int){SIG_ERR};
  bool active_{false};
};

std::string Key(int index) { return "key" + std::to_string(100 + index); }

std::string Value(int index) { return "value" + std::to_string(100 + index); }

void ExpectPut(const db::GetStatus &status, const std::string &value,
               const std::string &context) {
  EXPECT_EQ(status.type, db::ValueType::PUT) << context;
  ASSERT_TRUE(status.value.has_value()) << context;
  EXPECT_EQ(status.value.value(), value) << context;
}

// Flush memtable then wait until that flush is recorded in MANIFEST
void FlushAndWait(db::DBImpl *db, const std::string &db_name,
                  size_t expected_records) {
  db->ForceFlushMemTable();
  ASSERT_TRUE(WaitUntil([&db_name, expected_records]() {
    return CountManifestRecords(db_name) >= expected_records;
  })) << "Flush number " << expected_records << " isn't in MANIFEST";
}

} // namespace

// ============================== SkipList ==============================

// BUG: SkipListIterator::SeekToLast() dereferences the first node without
// checking that it exists (db/skiplist_iterator.cc). SeekToFirst() works with
// an empty list, SeekToLast() crashes (null pointer dereference).
TEST(KnownBugsTest, DISABLED_SeekToLastOnEmptySkipList) {
  db::SkipList skiplist;
  db::SkipListIterator iterator(&skiplist);

  iterator.SeekToFirst();
  EXPECT_FALSE(iterator.IsValid());

  iterator.SeekToLast();
  EXPECT_FALSE(iterator.IsValid());
}

// ============================== Close DB ==============================

// BUG: there is no WAL and destructor of DB doesn't flush memtables
// (DBImpl::~DBImpl in db/db_impl.cc). Everything that is still in memory is
// lost when DB is closed NORMALLY (not a crash).
TEST(KnownBugsTest, DISABLED_CloseKeepsDataOfMemTable) {
  const std::string db_name = "test_known_bugs_close_put";
  fs::remove_all(DbDirectory(db_name));

  {
    std::unique_ptr<db::DBImpl> db = OpenDb(db_name);
    ASSERT_NE(db, nullptr);
    db->Put("key", "value");
    ExpectPut(db->Get("key"), "value", "before closing");
  }

  {
    std::unique_ptr<db::DBImpl> db = OpenDb(db_name);
    ASSERT_NE(db, nullptr);
    ExpectPut(db->Get("key"), "value", "after reopening");
  }

  fs::remove_all(DbDirectory(db_name));
}

// Same bug, seen from the other side: a key, that was deleted before DB is
// closed, comes back when DB is opened again.
TEST(KnownBugsTest, DISABLED_CloseKeepsDeleteOfMemTable) {
  const std::string db_name = "test_known_bugs_close_delete";
  fs::remove_all(DbDirectory(db_name));

  {
    std::unique_ptr<db::DBImpl> db = OpenDb(db_name);
    ASSERT_NE(db, nullptr);
    db->Put("key", "value");
    ASSERT_NO_FATAL_FAILURE(
        FlushAndWait(db.get(), db_name, 1 /*expected_records*/));

    db->Delete("key");
    EXPECT_NE(db->Get("key").type, db::ValueType::PUT) << "before closing";
  }

  {
    std::unique_ptr<db::DBImpl> db = OpenDb(db_name);
    ASSERT_NE(db, nullptr);
    EXPECT_NE(db->Get("key").type, db::ValueType::PUT) << "after reopening";
  }

  fs::remove_all(DbDirectory(db_name));
}

// ============================== Write path ==============================

// FIXED BUG (regression test): DBImpl::FlushMemTableJob used to give each
// DBImpl::CreateNewSST job a REFERENCE to an element of immutable_memtables_
// (std::cref), then release mutex_. While those jobs were waiting or running,
// Put_ appended a new immutable memtable (the vector reallocates its buffer)
// and another flush erased elements (elements are shifted). The reference
// then pointed to freed memory or to another memtable: crash (CreateNewSST
// read a null memtable), or a memtable that was flushed twice while another
// one was never flushed.
//
// Only 1 thread is needed: it just writes, nothing else.
//
// NOTE: this test depends on timing, the bug didn't crash each time (19 of 20
// runs). A run that passes doesn't prove that the bug is gone, run it with
// --gtest_repeat=20.
// NOTE: reads of this test run while flush and compaction are running, so
// they can also hit the race on ref count of Version (DBImpl::Get), which is
// another bug.
TEST(KnownBugsTest, FlushSurvivesWritesThatAddImmutableMemTables) {
  const std::string db_name = "test_known_bugs_flush_reference";
  fs::remove_all(DbDirectory(db_name));

  uint64_t memtable_size_limit = 0;
  uint64_t max_immutable_memtables = 0;
  {
    db::Config config(true /*is_testing*/);
    ASSERT_TRUE(config.LoadConfig());
    memtable_size_limit = config.GetPerMemTableSizeLimit();
    max_immutable_memtables = config.GetMaxImmuMemTablesInMem();
  }

  // 32 Puts fill a memtable, 4 flushes are triggered
  const std::string value(memtable_size_limit / 32, 'v');
  const int num_keys = static_cast<int>(32 * 4 * max_immutable_memtables);

  std::unique_ptr<db::DBImpl> db = OpenDb(db_name);
  ASSERT_NE(db, nullptr);
  for (int i = 0; i < num_keys; i++) {
    db->Put(Key(i), value);
  }

  for (int i = 0; i < num_keys; i++) {
    ExpectPut(db->Get(Key(i)), value, Key(i));
  }

  // The bug doesn't always crash: a memtable can be flushed twice while
  // another one is never flushed. That is only visible in SSTs, so flush
  // everything (destructor waits for flush jobs) and read from a new DB.
  db->ForceFlushMemTable();
  db.reset();

  db = OpenDb(db_name);
  ASSERT_NE(db, nullptr);
  for (int i = 0; i < num_keys; i++) {
    ExpectPut(db->Get(Key(i)), value, Key(i) + " after reopening");
  }

  db.reset();
  fs::remove_all(DbDirectory(db_name));
}

// BUG: DBImpl::Put_ never waits for flush. When writing is faster than
// flushing, immutable memtables pile up in memory without any limit
// (MAX_IMMUTABLE_MEMTABLES_IN_MEMORY is only the trigger of flush).
//
// The test writes as fast as it can and watches how much data is in memory
// only: (bytes that were written) - (total size of SST files). A SST file is
// counted as soon as it has some bytes, and input and output files of a
// running compaction are both counted. So that number can be underestimated
// but never overestimated: the test can pass by mistake, it can't fail by
// mistake.
//
// NOTE: this test depends on timing: it fails only if writing is really
// faster than flushing on the machine that runs it. A run that passes proves
// nothing.
TEST(KnownBugsTest, DISABLED_WritesAreSlowedDownWhenFlushIsBehind) {
  const std::string db_name = "test_known_bugs_backpressure";
  fs::remove_all(DbDirectory(db_name));

  uint64_t memtable_size_limit = 0;
  uint64_t max_immutable_memtables = 0;
  {
    db::Config config(true /*is_testing*/);
    ASSERT_TRUE(config.LoadConfig());
    memtable_size_limit = config.GetPerMemTableSizeLimit();
    max_immutable_memtables = config.GetMaxImmuMemTablesInMem();
  }

  // Memtables of 1 flush that is running + memtables of the flush that waits
  // for it + the mutable memtable. A DB that slows writers down never needs
  // more than that.
  const uint64_t allowed_bytes_in_memory =
      (2 * max_immutable_memtables + 1) * memtable_size_limit;
  // Enough data to go far beyond that limit if nothing stops writers
  const uint64_t total_bytes =
      std::min<uint64_t>(16 * max_immutable_memtables * memtable_size_limit,
                         512 * 1024 * 1024);

  // 32 Puts fill a memtable
  const std::string value(memtable_size_limit / 32, 'v');

  std::unique_ptr<db::DBImpl> db = OpenDb(db_name);
  ASSERT_NE(db, nullptr);

  uint64_t written_bytes = 0;
  uint64_t next_check = memtable_size_limit;
  uint64_t max_bytes_in_memory = 0;
  for (int i = 0; written_bytes < total_bytes; i++) {
    const std::string key = Key(i);
    db->Put(key, value);
    written_bytes += key.size() + value.size();

    // Listing files is slow, it would slow writing down if it was done after
    // each Put. Once each memtable is enough.
    if (written_bytes < next_check) {
      continue;
    }
    next_check += memtable_size_limit;

    const uint64_t flushed_bytes = SizeOfSstFiles(db_name);
    if (written_bytes > flushed_bytes) {
      max_bytes_in_memory =
          std::max(max_bytes_in_memory, written_bytes - flushed_bytes);
    }

    if (max_bytes_in_memory > allowed_bytes_in_memory) {
      // The bug is proved, don't use more memory
      break;
    }
  }

  std::cout << "Max bytes in memory only: " << max_bytes_in_memory << " ("
            << max_bytes_in_memory / memtable_size_limit << " memtables)"
            << std::endl;
  EXPECT_LE(max_bytes_in_memory, allowed_bytes_in_memory)
      << "Size of 1 memtable: " << memtable_size_limit
      << ", flush is triggered by " << max_immutable_memtables
      << " immutable memtables, bytes written: " << written_bytes;

  db.reset();
  fs::remove_all(DbDirectory(db_name));
}

// ============================== MANIFEST ==============================

// FIXED BUG (regression test): when writing MANIFEST failed,
// DBImpl::FlushMemTableJob scheduled a retry but didn't return. It went on:
// new version was applied and memtables were removed from memory, although
// their SST files weren't in MANIFEST. The retry found no memtable to flush
// and waited forever on its latch. Results:
// - SST files of that flush never got into MANIFEST, their data was lost when
//   DB was opened next time.
// - 1 background thread was blocked forever, so destructor of DB never
//   returned.
TEST(KnownBugsTest, FlushIsRetriedAfterManifestWriteFailure) {
  const std::string db_name = "test_known_bugs_flush_manifest";
  fs::remove_all(DbDirectory(db_name));

  std::unique_ptr<db::DBImpl> db = OpenDb(db_name);
  ASSERT_NE(db, nullptr);
  ASSERT_NO_FATAL_FAILURE(PadManifest(db_name));

  db->Put(Key(1), Value(1));
  ASSERT_NO_FATAL_FAILURE(
      FlushAndWait(db.get(), db_name, 1 /*expected_records*/));

  const uint64_t manifest_size = fs::file_size(ManifestPath(db_name));
  std::vector<fs::path> ssts_while_failing;
  {
    // MANIFEST can't grow anymore: each write to it fails
    ScopedFileSizeLimit limit(manifest_size);
    ASSERT_TRUE(limit.IsActive());

    db->Put(Key(2), Value(2));
    db->ForceFlushMemTable();

    // Flush writes MANIFEST right after it has created its SST. Wait for that
    // SST first, otherwise a slow machine could lift the limit before the
    // write, and the test would pass without having seen any failure.
    ASSERT_TRUE(WaitUntil(
        [&db_name]() { return ListSstFiles(db_name).size() >= 2; }));
    std::this_thread::sleep_for(std::chrono::seconds(1));

    // Data is still readable, from memtable or from SST
    ExpectPut(db->Get(Key(2)), Value(2), "while MANIFEST can't be written");
    EXPECT_EQ(fs::file_size(ManifestPath(db_name)), manifest_size);

    ssts_while_failing = ListSstFiles(db_name);
  }

  // MANIFEST is writable again. The flush that failed must be retried until
  // its SST file is recorded in MANIFEST.
  const bool is_flush_recorded = WaitUntil(
      [&db_name]() { return CountManifestRecords(db_name) >= 2; },
      std::chrono::seconds(10));
  EXPECT_TRUE(is_flush_recorded)
      << "Flush, whose write to MANIFEST failed, was never recorded";
  if (!is_flush_recorded) {
    // Destructor of DB would never return (see description of the bug), leak
    // DB on purpose to let the test finish. Its threads and its files stay
    // open until the process ends, and its directory isn't removed (it is
    // removed when the test starts).
    (void)db.release();
    return;
  }

  db.reset();

  // Only writing MANIFEST is retried: SST of the flush is the one that was
  // created before the failure. It MUST NOT be removed and created again,
  // because a write to MANIFEST that fails (fsync) may have appended its
  // record, and that record refers to this SST.
  EXPECT_EQ(ListSstFiles(db_name), ssts_while_failing);
  EXPECT_EQ(ssts_while_failing.size(), 2u);

  db = OpenDb(db_name);
  ASSERT_NE(db, nullptr);
  ExpectPut(db->Get(Key(1)), Value(1), "after reopening");
  ExpectPut(db->Get(Key(2)), Value(2), "after reopening");
  db.reset();

  fs::remove_all(DbDirectory(db_name));
}

// FIXED BUG (regression test): when writing a SST failed during flush,
// - TableBuilder::Finish() throws. DBImpl::CreateNewSST left without counting
//   its latch down, so DBImpl::FlushMemTableJob waited forever (and so did
//   destructor of DB).
// - If the SST couldn't even be opened, FlushMemTableJob didn't notice that a
//   SST was missing (number of memtables was compared with number of levels
//   instead of number of new SSTs). Memtable was removed from memory without
//   being flushed.
TEST(KnownBugsTest, FlushIsRetriedAfterSstWriteFailure) {
  const std::string db_name = "test_known_bugs_flush_sst";
  fs::remove_all(DbDirectory(db_name));

  std::unique_ptr<db::DBImpl> db = OpenDb(db_name);
  ASSERT_NE(db, nullptr);

  db->Put(Key(1), Value(1));
  ASSERT_NO_FATAL_FAILURE(
      FlushAndWait(db.get(), db_name, 1 /*expected_records*/));

  {
    // Nothing can be written to any file
    ScopedFileSizeLimit limit(0);
    ASSERT_TRUE(limit.IsActive());

    db->Put(Key(2), Value(2));
    db->ForceFlushMemTable();

    // Let the flush fail some times (it is retried each 100ms)
    std::this_thread::sleep_for(std::chrono::seconds(1));

    // Memtable that couldn't be flushed must still be in memory
    ExpectPut(db->Get(Key(2)), Value(2), "while SST can't be written");
    EXPECT_EQ(CountManifestRecords(db_name), 1u);
  }

  // Files are writable again, the flush must succeed now
  const bool is_flush_recorded = WaitUntil(
      [&db_name]() { return CountManifestRecords(db_name) >= 2; },
      std::chrono::seconds(10));
  EXPECT_TRUE(is_flush_recorded)
      << "Flush, whose SST couldn't be written, was never recorded";
  if (!is_flush_recorded) {
    // Destructor of DB would never return (see description of the bug), leak
    // DB on purpose to let the test finish. Its threads and its files stay
    // open until the process ends, and its directory isn't removed (it is
    // removed when the test starts).
    (void)db.release();
    return;
  }

  db.reset();

  // Only SSTs that are in MANIFEST are left: 1 for each flush. SSTs of tries
  // that failed were removed.
  EXPECT_EQ(ListSstFiles(db_name).size(), 2u);

  db = OpenDb(db_name);
  ASSERT_NE(db, nullptr);
  ExpectPut(db->Get(Key(1)), Value(1), "after reopening");
  ExpectPut(db->Get(Key(2)), Value(2), "after reopening");
  db.reset();

  fs::remove_all(DbDirectory(db_name));
}

// Files of a flush that fails are removed by a background thread. That
// thread stops as soon as DB starts closing, while flush jobs are still
// running. Files of a flush that fails at that moment must be removed too:
// they aren't in MANIFEST, so nobody knows them when DB is opened next time.
TEST(KnownBugsTest, CloseRemovesFilesOfFlushThatFailed) {
  const std::string db_name = "test_known_bugs_close_flush_failed";
  fs::remove_all(DbDirectory(db_name));

  std::unique_ptr<db::DBImpl> db = OpenDb(db_name);
  ASSERT_NE(db, nullptr);

  db->Put(Key(1), Value(1));
  ASSERT_NO_FATAL_FAILURE(
      FlushAndWait(db.get(), db_name, 1 /*expected_records*/));
  ASSERT_EQ(ListSstFiles(db_name).size(), 1u);

  {
    // Nothing can be written to any file
    ScopedFileSizeLimit limit(0);
    ASSERT_TRUE(limit.IsActive());

    db->Put(Key(2), Value(2));
    db->ForceFlushMemTable();
    // Close immediately: flush job fails while DB is closing, and it gives up
    db.reset();
  }

  // Only SST of the first flush is left
  EXPECT_EQ(ListSstFiles(db_name).size(), 1u);

  db = OpenDb(db_name);
  ASSERT_NE(db, nullptr);
  ExpectPut(db->Get(Key(1)), Value(1), "after reopening");
  db.reset();

  fs::remove_all(DbDirectory(db_name));
}

// FIXED BUG (regression test): flush jobs of different versions ran at the
// same time, and nothing made them finish in the order of their versions.
// When a newer flush finished before an older one:
// - memtables of the newer flush were removed while memtables of the older one
// were still in memory. DBImpl::Get looks at memtables before SSTs, so it
// returned the OLD value of a key whose new value was already in a SST.
// - SST of the newer flush could get a smaller id than SST of the older one.
// SSTs of level 0 are searched from the biggest id, so the old value was
// returned until compaction, even after DB was opened again.
// Now versions are flushed one after another, oldest first.
TEST(KnownBugsTest, ReadsSeeNewestValueWhileOlderFlushIsRunning) {
  const std::string db_name = "test_known_bugs_flush_order";
  fs::remove_all(DbDirectory(db_name));

  uint64_t memtable_size_limit = 0;
  {
    db::Config config(true /*is_testing*/);
    ASSERT_TRUE(config.LoadConfig());
    memtable_size_limit = config.GetPerMemTableSizeLimit();
  }

  std::unique_ptr<db::DBImpl> db = OpenDb(db_name);
  ASSERT_NE(db, nullptr);

  const std::string key = "a_key_that_is_written_twice";

  // First flush: old value of the key and many other keys, which make this
  // flush slow. They fill half of a memtable, so no flush starts by itself.
  db->Put(key, "old");
  const std::string filler(64, 'f');
  const uint64_t num_fillers =
      (memtable_size_limit / 2) / (Key(0).size() + filler.size());
  for (uint64_t i = 0; i < num_fillers; i++) {
    db->Put(Key(static_cast<int>(i)), filler);
  }
  db->ForceFlushMemTable();

  // Second flush: only new value of the key, it is very fast
  db->Put(key, "new");
  db->ForceFlushMemTable();

  // Read the key until both flushes are finished. Each read MUST return the
  // new value.
  uint64_t num_reads = 0;
  uint64_t num_stale_reads = 0;
  const auto deadline =
      std::chrono::steady_clock::now() + std::chrono::seconds(60);
  bool is_all_flushed = false;
  while (!is_all_flushed && std::chrono::steady_clock::now() < deadline) {
    is_all_flushed = (CountFlushRecords(db_name) >= 2);

    const db::GetStatus status = db->Get(key);
    num_reads++;
    if (status.type != db::ValueType::PUT || status.value != "new") {
      num_stale_reads++;
    }
  }
  ASSERT_TRUE(is_all_flushed) << "Flushes didn't finish";
  EXPECT_EQ(num_stale_reads, 0u)
      << num_stale_reads << " of " << num_reads
      << " reads didn't return the newest value of the key";

  ExpectPut(db->Get(key), "new", "after both flushes");
  db.reset();

  db = OpenDb(db_name);
  ASSERT_NE(db, nullptr);
  ExpectPut(db->Get(key), "new", "after reopening");
  db.reset();

  fs::remove_all(DbDirectory(db_name));
}

// FIXED BUG (regression test): same bug as above, seen from another side. A
// few keys are written again and again, each memtable has a newer value of
// all of them. When flushes ran at the same time, ids of their SSTs were
// mixed, and a SST with an old value could have a bigger id than the SST with
// the newest one.
TEST(KnownBugsTest, NewestValueWinsAfterManyFlushes) {
  const std::string db_name = "test_known_bugs_flush_ids";
  fs::remove_all(DbDirectory(db_name));

  uint64_t memtable_size_limit = 0;
  uint64_t max_immutable_memtables = 0;
  {
    db::Config config(true /*is_testing*/);
    ASSERT_TRUE(config.LoadConfig());
    memtable_size_limit = config.GetPerMemTableSizeLimit();
    max_immutable_memtables = config.GetMaxImmuMemTablesInMem();
  }

  // Each round writes all keys and fills exactly 1 memtable
  const int num_keys = 4;
  const uint64_t num_flushes = 10;
  const uint64_t num_rounds = num_flushes * max_immutable_memtables;
  if (num_rounds * memtable_size_limit > 1024ull * 1024 * 1024) {
    GTEST_SKIP() << "Memtables are too big, this test would need "
                 << num_rounds * memtable_size_limit << " bytes of memory";
  }

  const auto value_of_round = [memtable_size_limit, num_keys](uint64_t round) {
    std::string value = "round_" + std::to_string(round) + "_";
    value.resize(memtable_size_limit / num_keys, 'v');
    return value;
  };

  std::unique_ptr<db::DBImpl> db = OpenDb(db_name);
  ASSERT_NE(db, nullptr);

  for (uint64_t round = 0; round < num_rounds; round++) {
    const std::string value = value_of_round(round);
    for (int i = 0; i < num_keys; i++) {
      db->Put(Key(i), value);
    }
  }

  const bool is_all_flushed = WaitUntil(
      [&db_name, num_flushes]() {
        return CountFlushRecords(db_name) >= num_flushes;
      },
      std::chrono::seconds(60));
  EXPECT_TRUE(is_all_flushed)
      << "Only " << CountFlushRecords(db_name) << " of " << num_flushes
      << " flushes finished";
  if (!is_all_flushed) {
    // Destructor of DB may never return, leak DB on purpose to let the test
    // finish.
    (void)db.release();
    return;
  }

  // Compare the beginning of values only, to keep messages readable
  const std::string newest = value_of_round(num_rounds - 1).substr(0, 16);
  for (int i = 0; i < num_keys; i++) {
    const db::GetStatus status = db->Get(Key(i));
    ASSERT_TRUE(status.value.has_value()) << Key(i);
    EXPECT_EQ(status.value.value().substr(0, 16), newest) << Key(i);
  }
  db.reset();

  db = OpenDb(db_name);
  ASSERT_NE(db, nullptr);
  for (int i = 0; i < num_keys; i++) {
    const db::GetStatus status = db->Get(Key(i));
    ASSERT_TRUE(status.value.has_value()) << Key(i) << " after reopening";
    EXPECT_EQ(status.value.value().substr(0, 16), newest)
        << Key(i) << " after reopening";
  }
  db.reset();

  fs::remove_all(DbDirectory(db_name));
}

// FIXED BUG (regression test): FlushMemTableJob occupied a thread of the
// thread pool while it waited for its CreateNewSST jobs, which were executed
// by threads of the SAME pool (1 FIFO queue, fixed number of threads). When
// writing was much faster than flushing, flush jobs piled up in the queue in
// front of CreateNewSST jobs. As soon as every thread executed a flush job,
// nobody was left to execute CreateNewSST jobs: all flushes waited forever,
// and so did destructor of DB.
// Now only 1 flush job exists. It creates SSTs itself, other jobs of the pool
// only help it when a thread is free.
//
// NOTE: writers are still never slowed down (see
// DISABLED_WritesAreSlowedDownWhenFlushIsBehind), so this test keeps up to
// (number of threads + 8) x 4 memtables in memory.
TEST(KnownBugsTest, FlushJobsDontBlockAllBackgroundThreads) {
  const std::string db_name = "test_known_bugs_flush_threads";
  fs::remove_all(DbDirectory(db_name));

  uint64_t memtable_size_limit = 0;
  uint64_t max_immutable_memtables = 0;
  uint64_t num_threads = 0;
  {
    db::Config config(true /*is_testing*/);
    ASSERT_TRUE(config.LoadConfig());
    memtable_size_limit = config.GetPerMemTableSizeLimit();
    max_immutable_memtables = config.GetMaxImmuMemTablesInMem();
    num_threads = config.GetTotalBackGroundThreads();
  }

  // More flush jobs than threads. 4 Puts fill a memtable.
  const uint64_t num_flushes = num_threads + 8;
  const uint64_t num_keys = 4 * max_immutable_memtables * num_flushes;
  const std::string value(memtable_size_limit / 4, 'v');
  if (num_keys * value.size() > 1024ull * 1024 * 1024) {
    GTEST_SKIP() << "Memtables are too big, this test would need "
                 << num_keys * value.size() << " bytes of memory";
  }

  std::unique_ptr<db::DBImpl> db = OpenDb(db_name);
  ASSERT_NE(db, nullptr);

  for (uint64_t i = 0; i < num_keys; i++) {
    db->Put(Key(static_cast<int>(i)), value);
  }

  // Each flush must finish
  const bool is_all_flushed = WaitUntil(
      [&db_name, num_flushes]() {
        return CountFlushRecords(db_name) >= num_flushes;
      },
      std::chrono::seconds(60));
  EXPECT_TRUE(is_all_flushed)
      << "Only " << CountFlushRecords(db_name) << " of " << num_flushes
      << " flushes finished";
  if (!is_all_flushed) {
    // Destructor of DB would never return (see description of the bug), leak
    // DB on purpose to let the test finish.
    (void)db.release();
    return;
  }

  db.reset();
  fs::remove_all(DbDirectory(db_name));
}

// BUG: when writing MANIFEST fails, DBImpl::ExecuteBackgroundCompaction
// decreases ref count of the version that it compacted a second time
// (db/db_impl.cc). That version is the latest one, its ref count becomes 0
// while it is still being used. Next time its ref count is decreased (next
// round of compaction, or next version that replaces it):
// - debug build: assert(ref_count_ >= 1) in Version::DecreaseRefCount fails.
// - release build: counter wraps around. That version is never removed, so
//   SST files that only it refers to (input files of compaction) are never
//   deleted.
//
// To make ONLY the write of compaction fail, limit of file size must be
// exactly the size of MANIFEST right after the last flush. That size is
// measured with a first DB that does the same work without any failure
// (content of MANIFEST is deterministic, name of both DBs have same length).
TEST(KnownBugsTest, DISABLED_CompactionSurvivesManifestWriteFailure) {
  const std::string reference_db_name = "test_known_bugs_compact_manifest_a";
  const std::string db_name = "test_known_bugs_compact_manifest_b";
  fs::remove_all(DbDirectory(reference_db_name));
  fs::remove_all(DbDirectory(db_name));

  int num_flushes = 0;
  {
    db::Config config(true /*is_testing*/);
    ASSERT_TRUE(config.LoadConfig());
    // Compaction starts right after this number of flushes
    num_flushes = config.GetLvl0SSTCompactionTrigger();
  }
  ASSERT_GE(num_flushes, 2);

  // 1. Measure size of MANIFEST before and after the last flush
  uint64_t size_before_last_flush = 0;
  uint64_t size_after_last_flush = 0;
  {
    std::unique_ptr<db::DBImpl> db = OpenDb(reference_db_name);
    ASSERT_NE(db, nullptr);
    ASSERT_NO_FATAL_FAILURE(PadManifest(reference_db_name));

    for (int i = 0; i < num_flushes; i++) {
      db->Put(Key(i), Value(i));
      ASSERT_NO_FATAL_FAILURE(FlushAndWait(db.get(), reference_db_name,
                                           i + 1 /*expected_records*/));
    }

    // Record of compaction is right behind records of flushes
    ASSERT_TRUE(WaitUntil([&reference_db_name]() {
      return ReadManifest(reference_db_name).find("delete_files") !=
             std::string::npos;
    })) << "Compaction didn't run";

    const std::vector<size_t> offsets =
        ManifestRecordOffsets(reference_db_name);
    ASSERT_GT(offsets.size(), static_cast<size_t>(num_flushes));
    size_before_last_flush = offsets[num_flushes - 1];
    size_after_last_flush = offsets[num_flushes];
  }
  fs::remove_all(DbDirectory(reference_db_name));

  // 2. Same work, but MANIFEST can't grow after the last flush
  std::unique_ptr<db::DBImpl> db = OpenDb(db_name);
  ASSERT_NE(db, nullptr);
  ASSERT_NO_FATAL_FAILURE(PadManifest(db_name));

  for (int i = 0; i < num_flushes - 1; i++) {
    db->Put(Key(i), Value(i));
    ASSERT_NO_FATAL_FAILURE(
        FlushAndWait(db.get(), db_name, i + 1 /*expected_records*/));
  }
  ASSERT_EQ(fs::file_size(ManifestPath(db_name)), size_before_last_flush)
      << "MANIFEST of both DBs must have the same size";

  // All of these files are input files of the compaction
  const std::vector<fs::path> input_files = ListSstFiles(db_name);
  ASSERT_EQ(input_files.size(), static_cast<size_t>(num_flushes - 1));

  {
    // Record of the last flush fits exactly, record of compaction doesn't
    ScopedFileSizeLimit limit(size_after_last_flush);
    ASSERT_TRUE(limit.IsActive());

    db->Put(Key(num_flushes - 1), Value(num_flushes - 1));
    ASSERT_NO_FATAL_FAILURE(
        FlushAndWait(db.get(), db_name, num_flushes /*expected_records*/));

    // Compaction is retried each 200ms, let it fail some times.
    // NOTE: a debug build with the bug aborts during this sleep (second round
    // of compaction), nothing below is executed.
    std::this_thread::sleep_for(std::chrono::seconds(2));

    // DB must still work
    for (int i = 0; i < num_flushes; i++) {
      ExpectPut(db->Get(Key(i)), Value(i), "while MANIFEST can't be written");
    }
    EXPECT_EQ(fs::file_size(ManifestPath(db_name)), size_after_last_flush);
  }

  // MANIFEST is writable again, compaction must succeed now
  EXPECT_TRUE(WaitUntil(
      [&db_name]() {
        return ReadManifest(db_name).find("delete_files") != std::string::npos;
      },
      std::chrono::seconds(10)))
      << "Compaction, whose write to MANIFEST failed, never succeeded";
  for (int i = 0; i < num_flushes; i++) {
    ExpectPut(db->Get(Key(i)), Value(i), "after compaction");
  }

  // Version that was compacted is obsolete now. It must be removed, and input
  // files of compaction with it. This is what catches the bug in a release
  // build (no assert).
  EXPECT_TRUE(WaitUntil(
      [&input_files]() {
        return std::none_of(
            input_files.begin(), input_files.end(),
            [](const fs::path &file) { return fs::exists(file); });
      },
      std::chrono::seconds(10)))
      << "Input files of compaction were never deleted";
  db.reset();

  db = OpenDb(db_name);
  ASSERT_NE(db, nullptr);
  for (int i = 0; i < num_flushes; i++) {
    ExpectPut(db->Get(Key(i)), Value(i), "after reopening");
  }
  db.reset();

  fs::remove_all(DbDirectory(db_name));
}

} // namespace kvs
