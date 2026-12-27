#include <gtest/gtest.h>

#include <string>

#include "deduphistory.h"
#include "uuidhelper.h"

using namespace Wisp;

namespace {

// A distinct 16-byte id per index.
std::string idAt(unsigned int index) {
  std::string id(16, '\1');
  for (int i = 0; i < 4; ++i) {
    id[i] = static_cast<char>((index >> (i * 8)) & 0xff);
  }
  return id;
}

}  // namespace

TEST(DedupHistoryTest, AnIdIsNewOnlyOnce) {
  DedupHistory history;
  EXPECT_TRUE(history.remember(idAt(1)));
  EXPECT_FALSE(history.remember(idAt(1)));
  EXPECT_TRUE(history.remember(idAt(2)));
}

TEST(DedupHistoryTest, TextIdsAreToldApart) {
  DedupHistory history;
  const std::string uuid = generateUUID();
  EXPECT_TRUE(history.remember(uuid));
  EXPECT_FALSE(history.remember(uuid));
  EXPECT_TRUE(history.remember(generateUUID()));
}

// All zeroes is how an unused slot looks.
TEST(DedupHistoryTest, AnAllZeroIdIsRemembered) {
  DedupHistory history;
  EXPECT_TRUE(history.remember(std::string(16, '\0')));
  EXPECT_FALSE(history.remember(std::string(16, '\0')));
}

TEST(DedupHistoryTest, RemembersAtLeastOneWindowAndAtMostTwo) {
  constexpr unsigned int WINDOW = 100;
  DedupHistory history(WINDOW);
  for (unsigned int i = 0; i < WINDOW * 2; ++i) {
    ASSERT_TRUE(history.remember(idAt(i)));
    // The oldest id still guaranteed to be known.
    ASSERT_FALSE(history.remember(idAt(i < WINDOW ? 0 : i - WINDOW + 1))) << "forgotten too early, after " << i;
  }
  EXPECT_TRUE(history.remember(idAt(0))) << "the older window was never let go";
}

TEST(DedupHistoryTest, KeepsWorkingOverManyWindows) {
  DedupHistory history(8);
  for (unsigned int i = 0; i < 10000; ++i) {
    ASSERT_TRUE(history.remember(idAt(i)));
    ASSERT_FALSE(history.remember(idAt(i)));
  }
}
