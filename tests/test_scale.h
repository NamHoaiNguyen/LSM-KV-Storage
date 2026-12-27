#ifndef TESTS_TEST_SCALE_H
#define TESTS_TEST_SCALE_H

// libC++
#include <cstdlib>
#include <string_view>

namespace kvs {

namespace test {

// Tests run with 1/kScaleDownFactor of their full data set by default, so that
// the whole test suite is fast enough to be executed for each change. The size
// of memtable in tests/test_config.toml is reduced by the same factor, so
// number of flushes, SST files and compactions stays the same.
constexpr int kScaleDownFactor = 8;

// Full data set and config (tests/test_stress_config.toml) are used when env
// KVS_STRESS_TEST = 1.
// NOTE: db/config.cc reads the same env to pick config file.
inline bool IsStressTest() {
  const char *value = std::getenv("KVS_STRESS_TEST");
  return value && std::string_view(value) == "1";
}

// Return number of elements that a test should use, based on number of
// elements of its full data set
inline int Scaled(int full_size) {
  return IsStressTest() ? full_size : full_size / kScaleDownFactor;
}

} // namespace test

} // namespace kvs

#endif // TESTS_TEST_SCALE_H
