#include "skiplist_iterator.h"

#include "skiplist.h"
#include "skiplist_node.h"

namespace kvs {

namespace db {

SkipListIterator::SkipListIterator(const SkipList *skiplist)
    : skiplist_(skiplist) {}

SkipListIterator::~SkipListIterator() = default;

std::string_view SkipListIterator::GetKey() {
  if (!node_) {
    return std::string_view{};
  }

  return node_->key_;
}

std::string_view SkipListIterator::GetValue() {
  if (!node_ || !node_->value_) {
    return std::string_view{};
  }

  return std::string_view(node_->value_.value());
}

ValueType SkipListIterator::GetType() {
  if (!node_) {
    return ValueType::NOT_FOUND;
  }
  return node_->value_type_;
}

TxnId SkipListIterator::GetTransactionId() {
  if (!node_) {
    return INVALID_TXN_ID;
  }

  return node_->txn_id_;
}

bool SkipListIterator::IsValid() { return node_ != nullptr; }

void SkipListIterator::Next() { node_ = node_->forward_[0]; }

void SkipListIterator::Prev() { node_ = node_->backward_[0].lock(); }

void SkipListIterator::Seek(std::string_view key) {
  if (!skiplist_) {
    return;
  }

  // FindLowerBoundNode() already returns the first node whose key is greater
  // than or equal to "key" (or nullptr if there is no such node, which leaves
  // the iterator invalid). Moving forward once more would skip that node.
  node_ = skiplist_->FindLowerBoundNode(key);
}

void SkipListIterator::SeekToFirst() {
  if (!skiplist_) {
    return;
  }
  node_ = skiplist_->head_->forward_[0];
}

void SkipListIterator::SeekToLast() {
  if (!skiplist_) {
    return;
  }

  node_ = skiplist_->head_->forward_[0];
  while (node_->forward_[0]) {
    node_ = node_->forward_[0];
  }
}

} // namespace db

} // namespace kvs