#include <gtest/gtest.h>

#include <map>
#include <string>

#include "meshinterest.h"
#include "messagekeys.h"
#include "subscriptionregistry.h"

using namespace Wisp;

/* The interest rules on their own, with no sockets, threads or timing: what a
   broker tells each link, and when. mesh_interest_test.cpp covers the same
   rules across real brokers. */

namespace {

const std::string kInbound = "BrokerLink-aaaaaaaa-1";
const std::string kOtherInbound = "BrokerLink-bbbbbbbb-1";

// Holds what each far broker would believe after everything sent so far.
class FakeSink : public InterestSink {
public:
  bool subscribe(const std::string& peerKey, const std::string& topic, int distance) override {
    return deliver([&] { m_told[peerKey][topic] = distance; });
  }

  bool unsubscribe(const std::string& peerKey, const std::string& topic) override {
    return deliver([&] { m_told[peerKey].erase(topic); });
  }

  bool advertise(const std::string& clientId, Interest::Kind kind, const InterestMap& topics) override {
    return deliver([&] {
      InterestMap& told = m_told[clientId];
      if (kind == Interest::Kind::Snapshot) {
        told.clear();
      }
      for (const auto& [topic, distance] : topics) {
        told[topic] = distance;
      }
    });
  }

  const InterestMap& told(const std::string& link) { return m_told[link]; }
  int sent() const { return m_sent; }
  void setRefusing(bool isRefusing) { m_isRefusing = isRefusing; }

private:
  template <typename Apply>
  bool deliver(Apply apply) {
    if (m_isRefusing) {
      return false;
    }
    m_sent++;
    apply();
    return true;
  }

private:
  std::map<std::string, InterestMap> m_told;
  int m_sent = 0;
  bool m_isRefusing = false;
};

}  // namespace

class MeshInterestUnitTest : public ::testing::Test {
protected:
  void dial(const std::string& peerKey) {
    m_interest.addDialed(peerKey);
    m_interest.applyNews({}, m_sink);
  }

  void hear(const std::string& peerKey, const std::string& remoteId, const InterestMap& topics) {
    LinkNews news;
    news.snapshot = true;
    news.heard = topics;
    news.remoteId = remoteId;
    m_interest.applyNews({{peerKey, news}}, m_sink);
  }

  void subscribe(const std::string& clientId, const std::string& topic, Origin scope = Origin::Any) {
    m_subscriptions.subscribe(clientId, topic, scope);
    m_interest.noteChange(topic, m_sink);
  }

  void unsubscribe(const std::string& clientId, const std::string& topic) {
    m_subscriptions.unsubscribe(clientId, topic);
    m_interest.noteChange(topic, m_sink);
  }

  void subscribeLink(const std::string& linkId, const std::string& topic, int distance) {
    m_subscriptions.subscribe(linkId, topic);
    m_interest.noteSubscribed(linkId, topic, distance);
    m_interest.noteChange(topic, m_sink);
  }

  SubscriptionRegistry m_subscriptions;
  MeshInterest m_interest{m_subscriptions};
  FakeSink m_sink;
};

TEST_F(MeshInterestUnitTest, ALocalSubscriptionIsToldToBothKindsOfLink) {
  dial("peer");
  m_interest.greetInbound(kInbound, m_sink);
  subscribe("client", "t");

  const InterestMap expected{{"t", 1}};
  EXPECT_EQ(m_sink.told("peer"), expected);
  EXPECT_EQ(m_sink.told(kInbound), expected);
}

TEST_F(MeshInterestUnitTest, ANewLinkIsToldWhatWasAlreadyWanted) {
  subscribe("client", "t");
  dial("peer");
  m_interest.greetInbound(kInbound, m_sink);

  const InterestMap expected{{"t", 1}};
  EXPECT_EQ(m_sink.told("peer"), expected);
  EXPECT_EQ(m_sink.told(kInbound), expected);
}

TEST_F(MeshInterestUnitTest, WhatTheMeshNeedNotCarryIsNotTold) {
  dial("peer");
  subscribe("client", "local-only", Origin::Local);
  subscribe("client", Keys::SYS_STATS);
  m_interest.settle(m_sink);

  EXPECT_EQ(m_sink.sent(), 0);
}

// Gaining a subscriber cannot wait, or a request outruns its reply topic.
// Losing one can.
TEST_F(MeshInterestUnitTest, OnlyLossesWaitToBeSettled) {
  dial("peer");
  m_interest.greetInbound(kInbound, m_sink);
  subscribe("client", "t");
  unsubscribe("client", "t");
  EXPECT_EQ(m_sink.told("peer").count("t"), 1u);
  EXPECT_EQ(m_sink.told(kInbound).count("t"), 1u);

  m_interest.settle(m_sink);
  EXPECT_TRUE(m_sink.told("peer").empty());
  EXPECT_TRUE(m_sink.told(kInbound).empty());
}

TEST_F(MeshInterestUnitTest, InterestIsRelayedOneLinkFurtherButNotBack) {
  dial("peer");
  dial("other-peer");
  m_interest.greetInbound(kInbound, m_sink);
  hear("peer", "cccccccc-broker", {{"t", 3}});

  EXPECT_EQ(m_sink.told("other-peer"), (InterestMap{{"t", 4}}));
  EXPECT_EQ(m_sink.told(kInbound), (InterestMap{{"t", 4}}));
  EXPECT_TRUE(m_sink.told("peer").empty()) << "a broker was told its own interest";
}

// Two brokers that dialed each other share two links, recognized by their tag.
TEST_F(MeshInterestUnitTest, InterestDoesNotReturnOverTheOtherLinkToTheSameBroker) {
  dial("peer");
  hear("peer", "aaaaaaaa-broker", {});
  m_interest.greetInbound(kInbound, m_sink);
  m_interest.greetInbound(kOtherInbound, m_sink);
  subscribeLink(kInbound, "t", 1);

  EXPECT_TRUE(m_sink.told("peer").empty());
  EXPECT_TRUE(m_sink.told(kInbound).empty());
  EXPECT_EQ(m_sink.told(kOtherInbound), (InterestMap{{"t", 2}}));
}

// What ends interest that only circulates: every pass adds to the distance.
TEST_F(MeshInterestUnitTest, InterestPastTheLargestDistanceIsDropped) {
  dial("peer");
  m_interest.greetInbound(kInbound, m_sink);
  hear("peer", "cccccccc-broker", {{"near", MAX_INTEREST_DISTANCE - 1}, {"far", MAX_INTEREST_DISTANCE}});

  EXPECT_EQ(m_sink.told(kInbound), (InterestMap{{"near", MAX_INTEREST_DISTANCE}}));
}

TEST_F(MeshInterestUnitTest, TheNearestSubscriberCounts) {
  dial("peer");
  m_interest.greetInbound(kInbound, m_sink);
  subscribeLink(kInbound, "t", 5);
  EXPECT_EQ(m_sink.told("peer"), (InterestMap{{"t", 6}}));

  subscribe("client", "t");
  EXPECT_EQ(m_sink.told("peer"), (InterestMap{{"t", 1}}));

  unsubscribe("client", "t");
  m_interest.settle(m_sink);
  EXPECT_EQ(m_sink.told("peer"), (InterestMap{{"t", 6}}));
}

TEST_F(MeshInterestUnitTest, ForwardingFollowsWhatTheFarSideWants) {
  EXPECT_FALSE(m_interest.isWantedBy("peer", "t"));
  dial("peer");
  EXPECT_TRUE(m_interest.isWantedBy("peer", "t")) << "a broker that never advertised is sent everything";

  hear("peer", "cccccccc-broker", {{"t", 1}});
  EXPECT_TRUE(m_interest.isWantedBy("peer", "t"));
  EXPECT_FALSE(m_interest.isWantedBy("peer", "u"));

  hear("peer", "cccccccc-broker", {{Keys::WILDCARD_TOPIC, 1}});
  EXPECT_TRUE(m_interest.isWantedBy("peer", "u"));
}

TEST_F(MeshInterestUnitTest, ALostPeersInterestIsWithdrawnFromTheRest) {
  dial("peer");
  m_interest.greetInbound(kInbound, m_sink);
  hear("peer", "cccccccc-broker", {{"t", 1}});
  ASSERT_EQ(m_sink.told(kInbound).count("t"), 1u);

  m_interest.removeDialed("peer");
  m_interest.settle(m_sink);
  EXPECT_TRUE(m_sink.told(kInbound).empty());
}

TEST_F(MeshInterestUnitTest, AResetLinkIsToldEverythingAgain) {
  subscribe("client", "t");
  dial("peer");
  const int before = m_sink.sent();

  LinkNews news;
  news.reset = true;
  m_interest.applyNews({{"peer", news}}, m_sink);
  EXPECT_EQ(m_sink.sent(), before + 1);
  EXPECT_TRUE(m_interest.isWantedBy("peer", "anything")) << "what it wants is unknown until it says so";
}

TEST_F(MeshInterestUnitTest, ARefusedMessageIsMadeUpFor) {
  dial("peer");
  m_interest.greetInbound(kInbound, m_sink);
  m_sink.setRefusing(true);
  subscribe("client", "t");
  m_sink.setRefusing(false);
  m_interest.settle(m_sink);

  const InterestMap expected{{"t", 1}};
  EXPECT_EQ(m_sink.told("peer"), expected);
  EXPECT_EQ(m_sink.told(kInbound), expected);
}

// Saturation starts above the limit and only ends at half of it, so a count
// near either does not flap.
TEST_F(MeshInterestUnitTest, TooManyTopicsBecomeTheWildcardUntilTheyHalve) {
  dial("peer");
  m_interest.greetInbound(kInbound, m_sink);
  const auto topicAt = [](std::size_t index) { return "t" + std::to_string(index); };
  const auto wildcards = [&] { return m_sink.told("peer").count(Keys::WILDCARD_TOPIC) + m_sink.told(kInbound).count(Keys::WILDCARD_TOPIC); };

  constexpr std::size_t MAX_TOPICS = MeshInterest::MaxTopics;
  for (std::size_t i = 0; i < MAX_TOPICS; ++i) {
    subscribe("client", topicAt(i));
  }
  EXPECT_EQ(wildcards(), 0u);
  subscribe("client", topicAt(MAX_TOPICS));
  EXPECT_EQ(wildcards(), 2u);

  std::size_t held = MAX_TOPICS + 1;
  while (held > MAX_TOPICS / 2 + 1) {
    unsubscribe("client", topicAt(--held));
  }
  m_interest.settle(m_sink);
  EXPECT_EQ(wildcards(), 2u);

  unsubscribe("client", topicAt(--held));
  m_interest.settle(m_sink);
  EXPECT_EQ(wildcards(), 0u);
  EXPECT_EQ(m_sink.told("peer").size(), held);
  EXPECT_EQ(m_sink.told(kInbound).size(), held);
}
