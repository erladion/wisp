#include <gtest/gtest.h>

#include <string>
#include <vector>

#include "callbackregistry.h"
#include "messagekeys.h"

using namespace Wisp;

using Removal = CallbackRegistry::Removal;

class CallbackRegistryTest : public ::testing::Test {
protected:
  // Registers a callback that writes `name` down when it is triggered.
  void add(const std::string& topic, const std::string& name, void* instance = nullptr, Origin scope = Origin::Any) {
    m_registry.add(topic, [this, name](const std::string&) { m_triggered.push_back(name); }, instance, scope);
  }

  std::vector<std::string> trigger(const CallbackRegistry::Matches& matches, bool isLocal = true) {
    m_triggered.clear();
    matches.forEach(isLocal, [](const CallbackRegistry::Callback& callback) { callback("payload"); });
    return m_triggered;
  }

  std::vector<std::string> trigger(const std::string& topic, bool isLocal = true) { return trigger(m_registry.match(topic), isLocal); }

  using Names = std::vector<std::string>;

  CallbackRegistry m_registry;
  std::vector<std::string> m_triggered;
  int m_owner = 0;
  int m_otherOwner = 0;
};

TEST_F(CallbackRegistryTest, AMessageTriggersItsTopicThenTheWildcard) {
  add(Keys::WILDCARD_TOPIC, "wildcard");
  add("t", "first");
  add("t", "second");
  add("u", "other");

  EXPECT_EQ(trigger("t"), (Names{"first", "second", "wildcard"}));
  EXPECT_EQ(trigger("unregistered"), (Names{"wildcard"}));
  EXPECT_EQ(trigger(Keys::WILDCARD_TOPIC), (Names{"wildcard"})) << "a message on \"*\" itself was delivered twice";
}

TEST_F(CallbackRegistryTest, NothingMatchesAnUnknownTopic) {
  add("t", "callback");
  EXPECT_TRUE(m_registry.match("u").empty());
  EXPECT_FALSE(m_registry.match("t").empty());
}

TEST_F(CallbackRegistryTest, EachCallbackKeepsToItsOwnScope) {
  add("t", "local", nullptr, Origin::Local);
  add("t", "mesh", nullptr, Origin::Mesh);
  add("t", "any");

  EXPECT_EQ(trigger("t", true), (Names{"local", "any"}));
  EXPECT_EQ(trigger("t", false), (Names{"mesh", "any"}));
}

TEST_F(CallbackRegistryTest, TheBrokerIsAskedForWhatAllCallbacksWantTogether) {
  EXPECT_EQ(m_registry.scopeOf("t"), Origin::Any);
  add("t", "local", nullptr, Origin::Local);
  EXPECT_EQ(m_registry.scopeOf("t"), Origin::Local);
  add("t", "mesh", nullptr, Origin::Mesh);
  EXPECT_EQ(m_registry.scopeOf("t"), Origin::Any);
}

TEST_F(CallbackRegistryTest, RemovalSaysWhatTheBrokerHasToKnow) {
  add("t", "local", &m_owner, Origin::Local);
  add("t", "any", &m_otherOwner);
  add("t", "any-too", nullptr);

  EXPECT_EQ(m_registry.remove("unregistered", &m_owner), Removal::Nothing);
  EXPECT_EQ(m_registry.remove("t", &m_registry), Removal::Nothing) << "nothing was registered under that instance";
  EXPECT_EQ(m_registry.remove("t", nullptr), Removal::Nothing) << "another callback still wants everything";
  EXPECT_EQ(m_registry.remove("t", &m_otherOwner), Removal::ScopeChanged);
  EXPECT_EQ(m_registry.scopeOf("t"), Origin::Local);
  EXPECT_EQ(m_registry.remove("t", &m_owner), Removal::TopicDropped);
  EXPECT_EQ(m_registry.remove("t", &m_owner), Removal::Nothing);
  EXPECT_TRUE(m_registry.match("t").empty());
}

TEST_F(CallbackRegistryTest, RemovalTakesEveryCallbackOfThatInstance) {
  add("t", "one", &m_owner);
  add("t", "two", &m_owner);
  add("t", "kept", &m_otherOwner);
  m_registry.remove("t", &m_owner);

  EXPECT_EQ(trigger("t"), (Names{"kept"}));
}

TEST_F(CallbackRegistryTest, ScopedCallbacksAreCounted) {
  add("t", "any", &m_owner);
  EXPECT_FALSE(m_registry.hasScoped());
  add("t", "local", &m_owner, Origin::Local);
  add("u", "mesh", &m_owner, Origin::Mesh);
  EXPECT_TRUE(m_registry.hasScoped());

  m_registry.remove("t", &m_owner);
  EXPECT_TRUE(m_registry.hasScoped());
  m_registry.remove("u", &m_owner);
  EXPECT_FALSE(m_registry.hasScoped());
}

// A dispatch runs without the lock, so a callback may change the registry while
// the message it belongs to is still being delivered.
TEST_F(CallbackRegistryTest, MatchesAreUnaffectedByLaterChanges) {
  add("t", "before", &m_owner);
  const CallbackRegistry::Matches matches = m_registry.match("t");
  add("t", "after", &m_otherOwner);
  m_registry.remove("t", &m_owner);

  EXPECT_EQ(trigger(matches), (Names{"before"}));
  EXPECT_EQ(trigger("t"), (Names{"after"}));
}

TEST_F(CallbackRegistryTest, EveryTopicIsListedOnce) {
  add("a", "one");
  add("a", "two");
  add("b", "three");
  Names topics;
  m_registry.forEachTopic([&](const std::string& topic) { topics.push_back(topic); });

  EXPECT_EQ(topics, (Names{"a", "b"}));
}
