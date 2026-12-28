#include "db/db_impl.h"

#include "common/base_iterator.h"
#include "common/macros.h"
#include "common/thread_pool.h"
#include "db/compact.h"
#include "db/config.h"
#include "db/memtable.h"
#include "db/memtable_iterator.h"
#include "db/skiplist.h"
#include "db/skiplist_iterator.h"
#include "db/status.h"
#include "db/version.h"
#include "db/version_edit.h"
#include "db/version_manager.h"
#include "io/base_file.h"
#include "io/linux_file.h"
#include "mvcc/transaction.h"
#include "mvcc/transaction_manager.h"
#include "rapidjson/document.h"
#include "rapidjson/filereadstream.h"
#include "rapidjson/stringbuffer.h"
#include "rapidjson/writer.h"
#include "sstable/block_builder.h"
#include "sstable/block_reader.h"
#include "sstable/block_reader_cache.h"
#include "sstable/lru_block_item.h"
#include "sstable/lru_table_item.h"
#include "sstable/table_builder.h"
#include "sstable/table_reader.h"
#include "sstable/table_reader_cache.h"

// libC++
#include <algorithm>
#include <cassert>
#include <cmath>
#include <exception>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <numeric>
#include <ranges>

namespace fs = std::filesystem;

namespace {
constexpr std::string kManifestFileName = "MANIFEST";

constexpr int kDefaultParseManifestBufferSize = 8192; // 8KB buffer
} // namespace

namespace kvs {

namespace db {

DBImpl::DBImpl(bool is_testing)
    : next_sstable_id_(1), memtable_version_(1), sequence_number_(0),
      memtable_(std::make_unique<MemTable>(memtable_version_)),
      txn_manager_(std::make_unique<mvcc::TransactionManager>(this)),
      config_(std::make_unique<Config>(is_testing)),
      background_compaction_scheduled_(false),
      thread_pool_(std::make_unique<kvs::ThreadPool>(
          config_->GetTotalBackGroundThreads())),
      table_reader_cache_(std::make_unique<sstable::TableReaderCache>(
          this, thread_pool_.get())),
      block_cache_thread_pool_(
          std::make_unique<kvs::ThreadPool>(config_->GetTotalBlocksCache())),
      version_manager_(
          std::make_unique<VersionManager>(this, thread_pool_.get())) {
  // Block cache is divided into GetTotalBlocksCache() shards, each of them is
  // able to keep GetTotalBlocksEachCache() blocks
  for (int i = 0; i < config_->GetTotalBlocksCache(); i++) {
    block_reader_cache_.emplace_back(
        std::make_unique<sstable::BlockReaderCache>(
            config_->GetTotalBlocksEachCache(),
            block_cache_thread_pool_.get()));
  }

  thread_pool_->Enqueue(&DBImpl::CleanupTrashFiles, this);
}

DBImpl::~DBImpl() {
  // Background jobs (flush, compaction, cleanup, caches) are executed by
  // threads of thread pools and they use data of this object (memtables,
  // versions, caches, manifest, mutexes, ...). So ALL of them must be finished
  // BEFORE any of that data is destroyed.

  // 1. Don't schedule new background works anymore and wake up the thread that
  // cleans trash files. shutdown_ MUST be changed while holding
  // trash_files_mutex_. Otherwise that thread, which has just checked it but
  // hasn't started waiting yet, would miss the notification and sleep forever.
  {
    std::scoped_lock lock(trash_files_mutex_);
    shutdown_.store(true);
  }
  trash_files_cv_.notify_all();

  // 2. Background thread of table reader cache is executed by thread_pool_,
  // stop it to let thread_pool_ be able to shut down. Jobs that are still
  // running can keep using the cache (look up/add victim), they just don't get
  // help from its background thread.
  table_reader_cache_->Shutdown();

  // 3. Wait until all remaining jobs (flush, compaction, removing obsolete
  // versions/files, ... including jobs that are enqueued by those jobs) are
  // finished, then stop all threads. Block reader caches are still fully
  // working at this point.
  thread_pool_->Shutdown();

  // Thread that cleans trash files stopped at step 1, but jobs that were
  // still running after that (a flush that failed, ...) could add files.
  // Nobody would ever remove them: files that aren't in MANIFEST are unknown
  // when DB is opened next time.
  {
    std::scoped_lock lock(trash_files_mutex_);
    RemoveTrashFiles();
  }

  // 4. Nobody uses block reader caches anymore, stop their background threads
  for (auto &block_reader_cache : block_reader_cache_) {
    block_reader_cache->Shutdown();
  }
  block_cache_thread_pool_->Shutdown();

  // 5. No background thread is alive from now on, it is safe to destroy
  // everything
  block_reader_cache_.clear();
  table_reader_cache_.reset();
}

bool DBImpl::LoadDB(std::string_view dbname) {
  // Load config
  db_path_ = config_->GetSavedDataPath() + std::string(dbname) + "/";
  fs::path db_path_fs(db_path_);
  if (!fs::exists(db_path_fs)) {
    if (!fs::create_directories(db_path_fs)) {
      return false;
    }
  }

  // Load MANIFEST
  std::string manifest_path = db_path_ + kManifestFileName;
  manifest_write_object_ =
      std::make_unique<io::LinuxAppendOnlyFile>(manifest_path);
  if (!manifest_write_object_->Open()) {
    return false;
  }

  // Recover
  std::unique_ptr<VersionEdit> version_edit = Recover(manifest_path);
  if (!version_edit) {
    return false;
  }

  // Apply version edit to create new version
  version_manager_->ApplyNewChanges(std::move(version_edit));

  return true;
}

std::unique_ptr<VersionEdit> DBImpl::Recover(std::string_view manifest_path) {
  if (manifest_path.empty()) {
    return nullptr;
  }

  FILE *fp = fopen(manifest_path.data(), "r");
  if (!fp) {
    return nullptr;
  }

  char buffer[kDefaultParseManifestBufferSize];
  rapidjson::FileReadStream is(fp, buffer, sizeof(buffer));
  rapidjson::Document doc;

  auto version_edit = std::make_unique<VersionEdit>(config_->GetSSTNumLvels());
  uint64_t table_id = 0, file_size = 0;
  int level = 0;
  std::string smallest_key, largest_key, filename;

  // In MANIFEST file, there are many SST files that was added before then are
  // deleted when needing no more. These files, therefore, shouldn't be added in
  // list to recheck when parsing "delete_files". When meeting a table id in
  // delete_files, and that table id also is in this map, remove it from this
  // map. So this table won't be added into VersionEdit.
  std::unordered_map<SSTId, std::shared_ptr<SSTMetadata>> filter_add_files;

  while (true) {
    doc.ParseStream<rapidjson::kParseStopWhenDoneFlag>(is);
    if (doc.HasParseError()) {
      if (feof(fp)) {
        break; // reached EOF cleanly
      }
      return nullptr;
    }

    // Parse next_table_id
    if (doc.HasMember("next_table_id") && doc["next_table_id"].IsInt64()) {
      // Update next id used for new table
      if (doc["next_table_id"].GetInt64() > next_sstable_id_) {
        next_sstable_id_ = doc["next_table_id"].GetInt64();
      }
    }

    // Parse sequence_number
    if (doc.HasMember("sequence_number") && doc["sequence_number"].IsInt64()) {
      // Update next id used for new table
      if (doc["sequence_number"].GetInt64() > sequence_number_) {
        sequence_number_ = doc["sequence_number"].GetInt64();
      }
    }

    // Parse new_files array
    if (doc.HasMember("new_files") && doc["new_files"].IsArray()) {
      for (auto &file : doc["new_files"].GetArray()) {
        table_id = file["id"].GetInt64();
        level = file["level"].GetInt();
        file_size = file["size"].GetInt64();
        smallest_key = file["smallest_key"].GetString();
        largest_key = file["largest_key"].GetString();
        // Build filename
        filename = db_path_ + std::to_string(table_id) + ".sst";

        auto sst_metadata = std::make_shared<SSTMetadata>(
            table_id, level, file_size, smallest_key, largest_key,
            std::move(filename));
        filter_add_files.insert({table_id, sst_metadata});
      }
    }

    // Parse delete_files array
    if (doc.HasMember("delete_files") && doc["delete_files"].IsArray()) {
      for (auto &file : doc["delete_files"].GetArray()) {
        table_id = file["id"].GetInt64();
        level = file["level"].GetInt();

        auto iterator = filter_add_files.find(table_id);
        if (iterator != filter_add_files.end()) {
          // If found in map
          filter_add_files.erase(iterator);
        }

        version_edit->RemoveFiles(table_id, level);
      }
    }
  }

  // Close
  fclose(fp);

  // Push all data from filter_add_files into VersionEdit
  for (const auto &sst_metadata : filter_add_files) {
    version_edit->AddNewFiles(sst_metadata.second);
  }

  // Clear map when finishing
  filter_add_files.clear();

  return version_edit;
}

void DBImpl::RemoveTrashFiles() {
  while (!trash_files_.empty()) {
    fs::path file_path(trash_files_.front());
    trash_files_.pop();

    std::error_code error;
    if (fs::exists(file_path, error) &&
        fs::is_regular_file(file_path, error)) {
      fs::remove(file_path, error);
    }
  }
}

void DBImpl::CleanupTrashFiles() {
  while (!shutdown_) {
    {
      std::unique_lock rwlock(trash_files_mutex_);
      trash_files_cv_.wait(rwlock, [this]() {
        return this->shutdown_ || !this->trash_files_.empty();
      });

      if (this->shutdown_) {
        return;
      }

      RemoveTrashFiles();
    }
  }
}

void DBImpl::WakeupBgThreadToCleanupFiles(std::string_view filename) const {
  std::string file_name = std::string(filename);
  std::scoped_lock rwlock(trash_files_mutex_);
  trash_files_.push(std::move(file_name));
  trash_files_cv_.notify_one();
}

GetStatus DBImpl::Get(std::string_view key, TxnId txn_id) {
  GetStatus status;

  {
    std::shared_lock rlock(mutex_);

    // Find data from Memtable
    status = memtable_->Get(key, txn_id);
    if (status.type == ValueType::PUT || status.type == ValueType::DELETED) {
      return status;
    }

    // If key is not found, continue finding from immutable memtables
    for (const auto &immu_memtable :
         immutable_memtables_ | std::views::reverse) {
      status = immu_memtable->Get(key, txn_id);
      if (status.type == ValueType::PUT || status.type == ValueType::DELETED) {
        return status;
      }
    }
  }

  // TODO(nanmh) : Does it need to acquire lock when looking up key in SSTs?
  const Version *version = version_manager_->GetLatestVersion();
  if (!version) {
    return status;
  }

  version->IncreaseRefCount();
  status = version->Get(key, txn_id);
  version->DecreaseRefCount();

  return status;
}

void DBImpl::Put(std::string_view key, std::string_view value, TxnId txn_id) {
  // TODO(namnh) : // Change when transaction is supported
  sequence_number_++;
  Put_(key, value, sequence_number_.load(), ValueType::PUT);
}

void DBImpl::Delete(std::string_view key, TxnId txn_id) {
  // TODO(namnh) : // Change when transaction is supported
  sequence_number_++;
  Put_(key, std::string_view{}, sequence_number_.load(), ValueType::DELETED);
}

void DBImpl::Put_(std::string_view key, std::string_view value, TxnId txn_id,
                  ValueType value_type) {
  std::scoped_lock rwlock(mutex_);
  if (value_type == ValueType::DELETED) {
    memtable_->Delete(key, txn_id);
  } else {
    memtable_->Put(key, value, txn_id);
  }

  if (memtable_->GetMemTableSize() >= config_->GetPerMemTableSizeLimit()) {
    immutable_memtables_.push_back(std::move(memtable_));

    // immutable_memtables_.size() >= config_->GetMaxImmuMemTablesInMem()
    int num_flush_memtables =
        std::count_if(immutable_memtables_.begin(), immutable_memtables_.end(),
                      [version = memtable_version_.load()](const auto &elem) {
                        return elem->GetVersion() == version;
                      });

    if (num_flush_memtables >= config_->GetMaxImmuMemTablesInMem()) {
      // Flush thread to flush memtable to disk
      ScheduleFlush(memtable_version_.load());
      memtable_version_.fetch_add(1);
    }

    // Create new empty mutable memtable
    memtable_ = std::make_unique<MemTable>(memtable_version_);
  }
}

// Just for testing
void DBImpl::ForceFlushMemTable() {
  std::scoped_lock lock(mutex_);
  if (memtable_->GetMemTableSize() != 0) {
    immutable_memtables_.push_back(std::move(memtable_));
  }
  ScheduleFlush(memtable_version_.load());
  memtable_version_.fetch_add(1);

  // Create new memtable
  memtable_ = std::make_unique<MemTable>(memtable_version_.load());
}

// Work that is shared by the flush job and its helpers: creating 1 SST for
// each memtable of a flush
struct DBImpl::FlushTask {
  // Memtables to flush, oldest first. They are owned by DBImpl and stay alive
  // until the flush job has finished.
  std::vector<const BaseMemTable *> memtables;

  // Id of the SST of each memtable. Ids are in ascending order, so a newer
  // memtable gets a bigger id.
  std::vector<uint64_t> sst_ids;

  // Owned by the flush job
  VersionEdit *version_edit{nullptr};

  // Index of the next memtable that nobody works on yet
  std::atomic<size_t> next{0};

  // Protect version_edit and num_done
  std::mutex mutex;

  std::condition_variable cv;

  // Number of memtables that are done (SST was created or failed)
  size_t num_done{0};
};

void DBImpl::ScheduleFlush(uint64_t version) {
  std::scoped_lock lock(flush_mutex_);
  if (!is_flush_job_scheduled_) {
    // NOTE: Enqueue() throws if thread pool has been shut down. State is only
    // changed after it succeeded, otherwise it would say that a flush job
    // exists while there is none. The new job can't see that state too early:
    // it needs flush_mutex_ first.
    thread_pool_->Enqueue(&DBImpl::FlushMemTableJob, this);
    is_flush_job_scheduled_ = true;
  }
  flush_versions_.push_back(version);
}

void DBImpl::FlushMemTableJob() {
  // NOTE: Only 1 flush job exists at a time, and it flushes versions one after
  // another, oldest first. A version MUST NOT be flushed before all versions
  // that are older, because reading relies on that order:
  // - Get() looks at memtables before SSTs. If memtables of a newer version
  // were removed while memtables of an older one were still in memory, Get()
  // would return an old value of a key whose newest value is in a SST.
  // - SSTs of level 0 are searched from the biggest id to the smallest one, so
  // SSTs of an older version must get their ids first.
  while (true) {
    uint64_t version = 0;
    {
      std::scoped_lock lock(flush_mutex_);
      if (flush_versions_.empty()) {
        is_flush_job_scheduled_ = false;
        return;
      }
      version = flush_versions_.front();
    }

    // Versions that are newer have to wait until this one is flushed.
    // Time between 2 tries grows (up to a limit): each try that fails writes
    // SSTs and removes them again, which is a lot of work for a disk that is
    // probably full.
    auto retry_delay = std::chrono::milliseconds(100);
    const auto max_retry_delay = std::chrono::milliseconds(1600);
    while (true) {
      bool is_flushed = false;
      try {
        is_flushed = FlushMemTables(version);
      } catch (...) {
        // NOTE: An exception MUST NOT end this job. It is the only flush job,
        // and is_flush_job_scheduled_ would stay true: nothing would ever be
        // flushed again, and nobody would notice. It is handled as a flush
        // that failed.
        // If it was thrown after MANIFEST was written, the next try writes
        // the same data to new SSTs (with bigger ids) and to MANIFEST again.
        // Data is duplicated until compaction, results of reading are right.
      }
      if (is_flushed) {
        break;
      }

      if (shutdown_) {
        // DB is closing. Give up instead of retrying forever, otherwise DB
        // would never be able to close. Versions that are still waiting
        // aren't flushed either, to keep the order.
        return;
      }

      std::this_thread::sleep_for(retry_delay);
      retry_delay = std::min(retry_delay * 2, max_retry_delay);
    }

    {
      std::scoped_lock lock(flush_mutex_);
      flush_versions_.pop_front();
    }
  }
}

bool DBImpl::FlushMemTables(uint64_t version) {
  // Find memtables that need to be flushed.
  // NOTE: Pointers to memtables are used, NOT references to elements of
  // immutable_memtables_. SSTs are created without holding mutex_. Meanwhile
  // immutable_memtables_ can be changed: a writer appends a new immutable
  // memtable and buffer of vector is reallocated. A reference to an element
  // would then point to freed memory.
  // Memtables themselves stay alive: they are only erased by the flush job,
  // which is the caller of this method.
  std::vector<const BaseMemTable *> memtables;
  {
    std::scoped_lock rwlock(mutex_);
    for (const auto &immutable_memtable : immutable_memtables_) {
      if (immutable_memtable->GetVersion() == version) {
        memtables.push_back(immutable_memtable.get());
      }
    }
  }

  if (memtables.empty()) {
    // Nothing to flush (flush was forced while memtable was empty). Don't
    // write an empty record to MANIFEST and don't create a version that is
    // the same as the latest one.
    return true;
  }

  // Create new SSTs.
  // NOTE: Ids of SSTs are taken here, in the order of memtables (oldest
  // first), NOT when each SST is created: SSTs are created at the same time,
  // and SSTs of level 0 are searched from the biggest id to the smallest one.
  auto version_edit = std::make_unique<VersionEdit>(config_->GetSSTNumLvels());
  auto task = std::make_shared<FlushTask>();
  task->memtables = memtables;
  task->version_edit = version_edit.get();
  for (size_t i = 0; i < memtables.size(); i++) {
    task->sst_ids.push_back(GetNextSSTId());
  }

  // NOTE: This job MUST NOT just hand its work to other jobs of thread_pool_
  // and wait for them: it occupies a thread of the pool, and those jobs are at
  // the end of the queue of the same pool. If no thread is free to execute
  // them, this job waits forever. So this job does the work itself, and jobs
  // it enqueues are only helpers: each of them takes memtables that nobody
  // works on yet, if there is any left when it starts. This job only waits
  // for memtables that a helper is really working on.
  // NOTE: Nothing is allowed to throw between enqueueing the first helper and
  // the end of the wait below. Otherwise version_edit would be destroyed
  // while a helper is still adding a SST to it.
  try {
    for (size_t i = 1; i < memtables.size(); i++) {
      thread_pool_->Enqueue(&DBImpl::CreateSSTsOfFlush, this, task);
    }
  } catch (...) {
    // Helpers are only a help, this job is able to do everything alone
  }
  CreateSSTsOfFlush(task);
  {
    std::unique_lock lock(task->mutex);
    task->cv.wait(lock, [&task]() {
      return task->num_done == task->memtables.size();
    });
  }

  // Each memtable must have its SST (all of them are at level 0)
  if (version_edit->GetImmutableNewFiles()[0].size() != memtables.size()) {
    // At least 1 SST couldn't be created. Memtables MUST stay in memory and
    // new version MUST NOT be created. SSTs of this try aren't in MANIFEST and
    // no version refers to them, remove them. Caller tries again from the
    // start.
    for (const auto &sst : version_edit->GetImmutableNewFiles()[0]) {
      WakeupBgThreadToCleanupFiles(sst->filename);
    }
    return false;
  }

  version_edit->SetNextTableId(GetNextSSTId());
  version_edit->SetSequenceNumber(sequence_number_);

  // Apply versionEdit to manifest and fsync to persist data.
  // NOTE: When that fails, ONLY writing MANIFEST is retried, with the same
  // record. SSTs MUST NOT be removed or created again: a failure doesn't tell
  // whether the record reached MANIFEST (it can be appended, then fsync
  // fails). If it did, MANIFEST refers to these SSTs and DB needs them when
  // it is opened next time. Having the same record twice in MANIFEST is
  // harmless, Recover() ignores a table id that it already knows.
  // That only holds because the record is never written again after its
  // version was applied: until then no compaction can choose these SSTs, so
  // no record that deletes them can be between two copies of this record.
  // Until MANIFEST is written, memtables stay in memory and new version isn't
  // created.
  // Time between 2 tries grows (up to a limit), otherwise MANIFEST would get
  // a copy of the record each 100ms for as long as fsync fails.
  auto retry_delay = std::chrono::milliseconds(100);
  const auto max_retry_delay = std::chrono::milliseconds(1600);
  while (!AddChangesToManifest(version_edit.get())) {
    if (shutdown_) {
      // DB is closing. Give up instead of retrying forever, otherwise DB
      // would never be able to close. SSTs are left on disk (see above).
      return false;
    }

    std::this_thread::sleep_for(retry_delay);
    retry_delay = std::min(retry_delay * 2, max_retry_delay);
  }

  // Not until this point that latest version is visible
  version_manager_->ApplyNewChanges(std::move(version_edit));

  // Notify to let writing continues.
  // NOTE: new writes are only allowed after new version is VISIBLE
  // NOTE: memtables are only moved out of immutable_memtables_ while holding
  // mutex_. They are destroyed after mutex_ is released, because freeing a
  // memtable takes time and nobody is able to read or write meanwhile.
  std::vector<std::unique_ptr<BaseMemTable>> flushed_memtables;
  // Moving memtables below must not throw in the middle
  flushed_memtables.reserve(memtables.size());
  {
    std::scoped_lock rwlock(mutex_);
    auto first_flushed = std::stable_partition(
        immutable_memtables_.begin(), immutable_memtables_.end(),
        [version](const auto &elem) { return elem->GetVersion() != version; });
    std::move(first_flushed, immutable_memtables_.end(),
              std::back_inserter(flushed_memtables));
    immutable_memtables_.erase(first_flushed, immutable_memtables_.end());
  }
  flushed_memtables.clear();

  MaybeScheduleCompaction();

  return true;
}

void DBImpl::CreateSSTsOfFlush(std::shared_ptr<FlushTask> task) {
  assert(task);

  while (true) {
    const size_t index = task->next.fetch_add(1);
    if (index >= task->memtables.size()) {
      // Nothing left to do. A helper that starts after the flush job has
      // finished ends here too, without touching memtables or version_edit,
      // which may not exist anymore.
      return;
    }

    try {
      CreateNewSST(task.get(), index);
    } catch (...) {
      // SST of this memtable is missing, flush job sees it
    }

    // NOTE: It MUST be counted no matter how creating SST ended, the flush job
    // waits for it
    {
      std::scoped_lock lock(task->mutex);
      task->num_done++;
    }
    task->cv.notify_all();
  }
}

void DBImpl::CreateNewSST(FlushTask *task, size_t index) {
  assert(task && index < task->memtables.size());

  const uint64_t sst_id = task->sst_ids[index];
  const std::string filename = db_path_ + std::to_string(sst_id) + ".sst";

  bool is_sst_created = false;
  try {
    sstable::TableBuilder new_sst(std::string(filename), config_.get());

    if (new_sst.Open()) {
      auto iterator =
          std::make_unique<MemTableIterator>(task->memtables[index]);
      // Iterate through all key/value pairs to add them to sst
      for (iterator->SeekToFirst(); iterator->IsValid(); iterator->Next()) {
        new_sst.AddEntry(iterator->GetKey(), iterator->GetValue(),
                         iterator->GetTransactionId(), iterator->GetType());
      }

      // All of key/value pairs had been written to sst. SST should be flushed
      // to disk
      new_sst.Finish();

      {
        std::scoped_lock lock(task->mutex);
        task->version_edit->AddNewFiles(
            sst_id, 0 /*level*/, new_sst.GetFileSize(),
            new_sst.GetSmallestKey(), new_sst.GetLargestKey(),
            std::string(filename));
      }
      is_sst_created = true;
    }
  } catch (...) {
    // Finish() throws when writing to disk fails. Flush job sees that SST of
    // this memtable is missing and retries.
  }

  if (!is_sst_created) {
    // File is closed at this point (TableBuilder is destroyed)
    WakeupBgThreadToCleanupFiles(filename);
  }
}

bool DBImpl::AddChangesToManifest(const VersionEdit *version_edit) {
  rapidjson::Document doc;
  doc.SetObject();

  rapidjson::Document::AllocatorType &allocator = doc.GetAllocator();

  // Encode next table id
  doc.AddMember("next_table_id", version_edit->GetNextTableId(), allocator);

  // Encode sequence number
  doc.AddMember("sequence_number", version_edit->GetSequenceNumber(),
                allocator);

  // List of new files created
  rapidjson::Value new_files_array(rapidjson::kArrayType);
  // List of delete files
  rapidjson::Value delete_files_array(rapidjson::kArrayType);

  const std::vector<std::vector<std::shared_ptr<SSTMetadata>>> &new_files_list =
      version_edit->GetImmutableNewFiles();
  const std::set<std::pair<SSTId, int>> &delete_files_list =
      version_edit->GetImmutableDeletedFiles();

  for (int level = 0; level < new_files_list.size(); level++) {
    for (const auto &new_file : new_files_list[level]) {
      rapidjson::Value new_file_obj(rapidjson::kObjectType);

      // Encode table id
      new_file_obj.AddMember("id", new_file->table_id, allocator);

      // Encode file level
      new_file_obj.AddMember("level", new_file->level, allocator);

      // Encode file size
      new_file_obj.AddMember("size", new_file->file_size, allocator);

      // Encode smallest key
      rapidjson::Value smallest_key_value;
      smallest_key_value.SetString(
          new_file->smallest_key.data(),
          static_cast<rapidjson::SizeType>(new_file->smallest_key.size()),
          allocator);
      new_file_obj.AddMember("smallest_key", smallest_key_value, allocator);

      // Encode largest key
      rapidjson::Value largest_key_value;
      largest_key_value.SetString(
          new_file->largest_key.data(),
          static_cast<rapidjson::SizeType>(new_file->largest_key.size()),
          allocator);
      new_file_obj.AddMember("largest_key", largest_key_value, allocator);

      // Add file object to array
      new_files_array.PushBack(new_file_obj, allocator);
    }
  }

  for (const auto &delete_file : delete_files_list) {
    rapidjson::Value delete_file_obj(rapidjson::kObjectType);

    // Encode table id
    delete_file_obj.AddMember("id", delete_file.first, allocator);
    // Encode file level
    delete_file_obj.AddMember("level", delete_file.second, allocator);

    // Add file object to array
    delete_files_array.PushBack(delete_file_obj, allocator);
  }

  // Add new_files_array to root
  if (!new_files_array.Empty()) {
    doc.AddMember("new_files", new_files_array, allocator);
  }

  if (!delete_files_array.Empty()) {
    // Add delete_files_array to root
    doc.AddMember("delete_files", delete_files_array, allocator);
  }

  // Serialize to string
  rapidjson::StringBuffer buffer;
  rapidjson::Writer<rapidjson::StringBuffer> writer(buffer);
  doc.Accept(writer);

  std::span<const Byte> bytes(
      reinterpret_cast<const uint8_t *>(buffer.GetString()), buffer.GetSize());

  // TODO(namnh, IMPORTANT) : What if append fail ?
  if (manifest_write_object_->Append(bytes) == -1) {
    return false;
  }

  return manifest_write_object_->Flush();
}

void DBImpl::MaybeScheduleCompaction() {
  if (shutdown_) {
    // DB is closing, don't start new compaction. Compaction that is running
    // (if any) is waited by destructor.
    return;
  }

  if (background_compaction_scheduled_.load()) {
    // only 1 compaction happens at a moment. This condition is highest
    // privilege
    return;
  }

  if (!version_manager_->NeedSSTCompaction()) {
    return;
  }

  if (!background_compaction_scheduled_.exchange(true)) {
    thread_pool_->Enqueue(&DBImpl::ExecuteBackgroundCompaction, this);
  }
}

void DBImpl::ExecuteBackgroundCompaction() {
  const Version *version = version_manager_->GetLatestVersion();
  if (!version) {
    return;
  }

  version->IncreaseRefCount();
  auto version_edit = std::make_unique<VersionEdit>(config_->GetSSTNumLvels());
  auto compact =
      std::make_unique<Compact>(block_reader_cache_, table_reader_cache_.get(),
                                version, version_edit.get(), this);
  bool compact_success = compact->PickCompact();
  if (!compact_success) {
    version->DecreaseRefCount();

    background_compaction_scheduled_.store(false);
    std::this_thread::sleep_for(std::chrono::milliseconds(200));
    MaybeScheduleCompaction();

    return;
  }

  version->DecreaseRefCount();

  version_edit->SetNextTableId(GetNextSSTId());
  version_edit->SetSequenceNumber(sequence_number_);

  // Apply versionEdit to manifest and fsync to persist data
  if (!AddChangesToManifest(version_edit.get())) {
    version->DecreaseRefCount();

    background_compaction_scheduled_.store(false);
    std::this_thread::sleep_for(std::chrono::milliseconds(200));
    MaybeScheduleCompaction();

    return;
  }

  // Apply compact version edit(changes) to create new version
  version_manager_->ApplyNewChanges(std::move(version_edit));

  // Compaction can create many files, so maybe we need another compaction
  // round
  background_compaction_scheduled_.store(false);
  MaybeScheduleCompaction();
}

uint64_t DBImpl::GetNextSSTId() { return next_sstable_id_.fetch_add(1); }

const Config *DBImpl::GetConfig() const { return config_.get(); }

const VersionManager *DBImpl::GetVersionManager() const {
  return version_manager_.get();
}

std::string DBImpl::GetDBPath() const { return db_path_; }

const BaseMemTable *DBImpl::GetCurrentMemtable() { return memtable_.get(); }

const std::vector<std::unique_ptr<BaseMemTable>> &
DBImpl::GetImmutableMemTables() {
  return immutable_memtables_;
}

const std::vector<std::unique_ptr<sstable::BlockReaderCache>> &
DBImpl::GetBlockReaderCache() const {
  return block_reader_cache_;
}

const sstable::TableReaderCache *DBImpl::GetTableReaderCache() const {
  return table_reader_cache_.get();
}

} // namespace db

} // namespace kvs