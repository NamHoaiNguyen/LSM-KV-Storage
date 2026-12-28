#include "sstable/block_reader.h"

#include "io/buffer.h"
#include "io/linux_file.h"
#include "sstable/lru_block_item.h"

#include <cassert>

namespace kvs {

namespace sstable {

BlockReader::BlockReader(std::unique_ptr<BlockReaderData> block_reader_data)
    : total_data_entries_(block_reader_data->total_data_entries),
      offset_section_(block_reader_data->offset_section),
      data_entries_offset_info_(
          std::move(block_reader_data->data_entries_offset_info)),
      buffer_(std::move(block_reader_data->buffer)) {}

db::GetStatus BlockReader::GetValue(std::string_view key, TxnId txn_id) const {
  db::GetStatus status;

  // A key can show up many times in a block (one data entry for each time it
  // was written), and data entries having the same key are sorted from newest
  // to oldest. So the entry to return is the FIRST one whose key is equal to
  // "key". Look for the first data entry whose key is >= "key" (lower bound)
  // instead of stopping at whichever entry binary search meets first,
  // otherwise an older value of key can be returned.
  int64_t left = 0;
  int64_t right = static_cast<int64_t>(total_data_entries_);
  while (left < right) {
    int64_t mid = left + (right - left) / 2;
    if (GetKeyFromDataEntry(data_entries_offset_info_[mid]) < key) {
      left = mid + 1;
    } else {
      right = mid;
    }
  }

  if (left >= static_cast<int64_t>(total_data_entries_)) {
    // All keys in block are smaller than key
    return status;
  }

  uint64_t data_entry_offset = data_entries_offset_info_[left];
  if (GetKeyFromDataEntry(data_entry_offset) != key) {
    return status;
  }

  // Get value type of data entry
  db::ValueType value_type = GetValueTypeFromDataEntry(data_entry_offset);
  assert(value_type == db::ValueType::PUT ||
         value_type == db::ValueType::DELETED);

  status.type = value_type;
  if (status.type == db::ValueType::DELETED) {
    // entry is deleted, value of entry is empty
    status.value = std::nullopt;
    return status;
  }

  status.value = GetValueFromDataEntry(data_entry_offset);
  return status;
}

db::ValueType
BlockReader::GetValueTypeFromDataEntry(uint64_t data_entry_offset) const {
  assert(data_entry_offset < buffer_.size());

  Byte value_type_byte = buffer_[data_entry_offset];
  db::ValueType value_type =
      *reinterpret_cast<const db::ValueType *>(&value_type_byte);

  return value_type;
}

std::string_view
BlockReader::GetKeyFromDataEntry(uint64_t data_entry_offset) const {
  const uint32_t key_len = *reinterpret_cast<const uint32_t *>(
      &buffer_[data_entry_offset + sizeof(uint8_t)]);

  uint64_t start_offset_key =
      data_entry_offset + sizeof(uint8_t) + sizeof(uint32_t);

  std::string_view key(
      reinterpret_cast<const char *>(&buffer_[start_offset_key]), key_len);

  return key;
}

std::string_view
BlockReader::GetValueFromDataEntry(uint64_t data_entry_offset) const {
  if (GetValueTypeFromDataEntry(data_entry_offset) == db::ValueType::DELETED) {
    return std::string_view{};
  }

  std::string_view key = GetKeyFromDataEntry(data_entry_offset);

  uint64_t start_offset_value_len =
      data_entry_offset + sizeof(uint8_t) + sizeof(uint32_t) + key.size();
  const uint32_t value_len =
      *reinterpret_cast<const uint32_t *>(&buffer_[start_offset_value_len]);

  uint64_t start_offset_value = start_offset_value_len + sizeof(uint32_t);
  std::string_view value(
      reinterpret_cast<const char *>(&buffer_[start_offset_value]), value_len);

  return value;
}

TxnId BlockReader::GetTransactionIdFromDataEntry(
    uint64_t data_entry_offset) const {
  std::string_view key = GetKeyFromDataEntry(data_entry_offset);

  uint64_t start_txnid_offset =
      data_entry_offset + sizeof(uint8_t) + sizeof(uint32_t) + key.size();
  if (GetValueTypeFromDataEntry(data_entry_offset) == db::ValueType::PUT) {
    // A PUT entry always has value part (value_len + value), even if value is
    // empty. Skipping it must depend on type of entry, not on value's length.
    std::string_view value = GetValueFromDataEntry(data_entry_offset);
    start_txnid_offset += sizeof(uint32_t) + value.size();
  }

  return *reinterpret_cast<const TxnId *>(&buffer_[start_txnid_offset]);
}

} // namespace sstable

} // namespace kvs