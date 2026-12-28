#include <gtest/gtest.h>

#include "db/memtable.h"
#include "db/memtable_iterator.h"
#include "db/skiplist.h"
#include "db/skiplist_iterator.h"
#include "db/status.h"

// libC++
#include <memory>
#include <random>
#include <set>
#include <string>
#include <vector>

namespace kvs {

namespace db {

namespace {

// Build a skiplist that contains keys "a", "c" and "e"
std::unique_ptr<SkipList> BuildSparseSkipList() {
  auto skip_list = std::make_unique<SkipList>();
  skip_list->Put("a", "value_a", 1 /*txn_id*/);
  skip_list->Put("c", "value_c", 2 /*txn_id*/);
  skip_list->Put("e", "value_e", 3 /*txn_id*/);
  return skip_list;
}

std::string RandomKey(std::mt19937 &generator) {
  static const std::string characters = "abcdefghijklmnopqrstuvwxyz";
  std::uniform_int_distribution<size_t> length_dist(1, 6);
  std::uniform_int_distribution<size_t> char_dist(0, characters.size() - 1);

  std::string key;
  const size_t length = length_dist(generator);
  for (size_t i = 0; i < length; i++) {
    key += characters[char_dist(generator)];
  }
  return key;
}

} // namespace

TEST(SkipListIteratorSeekTest, SeekExistingKey) {
  auto skip_list = BuildSparseSkipList();
  SkipListIterator iterator(skip_list.get());

  iterator.Seek("a");
  ASSERT_TRUE(iterator.IsValid());
  EXPECT_EQ(iterator.GetKey(), "a");
  EXPECT_EQ(iterator.GetValue(), "value_a");
  EXPECT_EQ(iterator.GetType(), ValueType::PUT);
  EXPECT_EQ(iterator.GetTransactionId(), 1);

  iterator.Seek("c");
  ASSERT_TRUE(iterator.IsValid());
  EXPECT_EQ(iterator.GetKey(), "c");
  EXPECT_EQ(iterator.GetValue(), "value_c");

  iterator.Seek("e");
  ASSERT_TRUE(iterator.IsValid());
  EXPECT_EQ(iterator.GetKey(), "e");
  EXPECT_EQ(iterator.GetValue(), "value_e");
}

// Regression test: Seek() to a key that doesn't exist used to skip the first
// key that is greater than target key (Seek("b") returned "e" instead of "c")
TEST(SkipListIteratorSeekTest, SeekMissingKeyLandsOnNextGreaterKey) {
  auto skip_list = BuildSparseSkipList();
  SkipListIterator iterator(skip_list.get());

  iterator.Seek("b");
  ASSERT_TRUE(iterator.IsValid());
  EXPECT_EQ(iterator.GetKey(), "c");
  EXPECT_EQ(iterator.GetValue(), "value_c");
  EXPECT_EQ(iterator.GetTransactionId(), 2);

  iterator.Seek("d");
  ASSERT_TRUE(iterator.IsValid());
  EXPECT_EQ(iterator.GetKey(), "e");
  EXPECT_EQ(iterator.GetValue(), "value_e");
  EXPECT_EQ(iterator.GetTransactionId(), 3);
}

TEST(SkipListIteratorSeekTest, SeekBeforeFirstKeyLandsOnFirstKey) {
  auto skip_list = BuildSparseSkipList();
  SkipListIterator iterator(skip_list.get());

  iterator.Seek("");
  ASSERT_TRUE(iterator.IsValid());
  EXPECT_EQ(iterator.GetKey(), "a");

  iterator.Seek("A");
  ASSERT_TRUE(iterator.IsValid());
  EXPECT_EQ(iterator.GetKey(), "a");
}

// Regression test: Seek() past the last key used to dereference a null node
TEST(SkipListIteratorSeekTest, SeekPastLastKeyInvalidatesIterator) {
  auto skip_list = BuildSparseSkipList();
  SkipListIterator iterator(skip_list.get());

  iterator.Seek("f");
  EXPECT_FALSE(iterator.IsValid());

  iterator.Seek("ea");
  EXPECT_FALSE(iterator.IsValid());

  // Iterator can be reused after becoming invalid
  iterator.Seek("e");
  ASSERT_TRUE(iterator.IsValid());
  EXPECT_EQ(iterator.GetKey(), "e");
}

TEST(SkipListIteratorSeekTest, SeekOnEmptySkipList) {
  auto skip_list = std::make_unique<SkipList>();
  SkipListIterator iterator(skip_list.get());

  iterator.Seek("a");
  EXPECT_FALSE(iterator.IsValid());

  iterator.Seek("");
  EXPECT_FALSE(iterator.IsValid());
}

TEST(SkipListIteratorSeekTest, SeekThenIterateForward) {
  auto skip_list = BuildSparseSkipList();
  SkipListIterator iterator(skip_list.get());

  // Range scan starting at a key that doesn't exist
  std::vector<std::string> keys;
  for (iterator.Seek("b"); iterator.IsValid(); iterator.Next()) {
    keys.emplace_back(iterator.GetKey());
  }
  EXPECT_EQ(keys, (std::vector<std::string>{"c", "e"}));

  // Range scan starting at a key that exists
  keys.clear();
  for (iterator.Seek("a"); iterator.IsValid(); iterator.Next()) {
    keys.emplace_back(iterator.GetKey());
  }
  EXPECT_EQ(keys, (std::vector<std::string>{"a", "c", "e"}));
}

TEST(SkipListIteratorSeekTest, SeekKeyWithCommonPrefix) {
  auto skip_list = std::make_unique<SkipList>();
  skip_list->Put("key1", "v1", 1);
  skip_list->Put("key10", "v10", 2);
  skip_list->Put("key2", "v2", 3);
  SkipListIterator iterator(skip_list.get());

  iterator.Seek("key1");
  ASSERT_TRUE(iterator.IsValid());
  EXPECT_EQ(iterator.GetKey(), "key1");

  iterator.Seek("key11");
  ASSERT_TRUE(iterator.IsValid());
  EXPECT_EQ(iterator.GetKey(), "key2");

  iterator.Seek("key");
  ASSERT_TRUE(iterator.IsValid());
  EXPECT_EQ(iterator.GetKey(), "key1");

  iterator.Seek("key3");
  EXPECT_FALSE(iterator.IsValid());
}

// A key that is written many times has many nodes in skiplist. Seek() must
// stop at the newest one
TEST(SkipListIteratorSeekTest, SeekLandsOnNewestVersionOfKey) {
  auto skip_list = std::make_unique<SkipList>();
  skip_list->Put("a", "a1", 1);
  skip_list->Put("k", "v1", 2);
  skip_list->Put("k", "v2", 3);
  skip_list->Put("k", "v3", 4);
  skip_list->Put("z", "z1", 5);
  SkipListIterator iterator(skip_list.get());

  iterator.Seek("k");
  ASSERT_TRUE(iterator.IsValid());
  EXPECT_EQ(iterator.GetKey(), "k");
  EXPECT_EQ(iterator.GetValue(), "v3");
  EXPECT_EQ(iterator.GetTransactionId(), 4);

  // Seek to a missing key that is right before a key having many versions
  iterator.Seek("b");
  ASSERT_TRUE(iterator.IsValid());
  EXPECT_EQ(iterator.GetKey(), "k");
  EXPECT_EQ(iterator.GetValue(), "v3");
  EXPECT_EQ(iterator.GetTransactionId(), 4);
}

TEST(SkipListIteratorSeekTest, SeekDeletedKey) {
  auto skip_list = BuildSparseSkipList();
  skip_list->Delete("c", 4 /*txn_id*/);
  SkipListIterator iterator(skip_list.get());

  // Tombstone is still a node of skiplist
  iterator.Seek("c");
  ASSERT_TRUE(iterator.IsValid());
  EXPECT_EQ(iterator.GetKey(), "c");
  EXPECT_EQ(iterator.GetType(), ValueType::DELETED);
  EXPECT_EQ(iterator.GetTransactionId(), 4);

  iterator.Seek("b");
  ASSERT_TRUE(iterator.IsValid());
  EXPECT_EQ(iterator.GetKey(), "c");
  EXPECT_EQ(iterator.GetType(), ValueType::DELETED);
}

// Compare Seek() with std::set::lower_bound() on random data
TEST(SkipListIteratorSeekTest, SeekMatchesLowerBoundOnRandomKeys) {
  std::mt19937 generator(20251116 /*fixed seed*/);
  auto skip_list = std::make_unique<SkipList>();
  std::set<std::string> keys;

  const int num_keys = 2000;
  for (int i = 0; i < num_keys; i++) {
    std::string key = RandomKey(generator);
    if (keys.insert(key).second) {
      skip_list->Put(key, "value_" + key, i);
    }
  }

  SkipListIterator iterator(skip_list.get());
  const int num_probes = 5000;
  for (int i = 0; i < num_probes; i++) {
    const std::string target = RandomKey(generator);
    auto expected = keys.lower_bound(target);

    iterator.Seek(target);
    if (expected == keys.end()) {
      EXPECT_FALSE(iterator.IsValid()) << "target = " << target;
      continue;
    }

    ASSERT_TRUE(iterator.IsValid()) << "target = " << target;
    EXPECT_EQ(iterator.GetKey(), *expected) << "target = " << target;
    EXPECT_EQ(iterator.GetValue(), "value_" + *expected)
        << "target = " << target;
  }
}

// MemTableIterator just forwards to SkipListIterator
TEST(SkipListIteratorSeekTest, MemTableIteratorSeek) {
  auto memtable = std::make_unique<MemTable>(1 /*memtable_version*/);
  memtable->Put("a", "value_a", 1);
  memtable->Put("c", "value_c", 2);
  memtable->Put("e", "value_e", 3);
  MemTableIterator iterator(memtable.get());

  iterator.Seek("c");
  ASSERT_TRUE(iterator.IsValid());
  EXPECT_EQ(iterator.GetKey(), "c");
  EXPECT_EQ(iterator.GetValue(), "value_c");

  iterator.Seek("b");
  ASSERT_TRUE(iterator.IsValid());
  EXPECT_EQ(iterator.GetKey(), "c");
  EXPECT_EQ(iterator.GetValue(), "value_c");

  iterator.Seek("d");
  ASSERT_TRUE(iterator.IsValid());
  EXPECT_EQ(iterator.GetKey(), "e");

  iterator.Seek("f");
  EXPECT_FALSE(iterator.IsValid());
}

} // namespace db

} // namespace kvs
