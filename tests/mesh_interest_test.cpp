#include <gtest/gtest.h>

#include <unistd.h>

#include <chrono>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include <zmq.hpp>

#include "broker.h"
#include "config.h"
#include "messagekeys.h"
#include "safequeue.h"
#include "wireframe.h"
#include "zmqframes.h"
#include "zmqworker.h"

#include "support/test_helpers.h"

using namespace Wisp;

using namespace std::chrono_literals;
using TestSupport::popWithTimeout;
using TestSupport::subscribe;

namespace {

constexpr int BASE_PORT = 25611;
const std::string TOPIC = "mesh/wanted";
const std::string UNWANTED = "mesh/unwanted";

// Long enough for links to come up and interest to cross every hop used here.
constexpr auto SETTLE = 1000ms;

std::string addressOf(int index) {
  return "tcp://127.0.0.1:" + std::to_string(BASE_PORT + index);
}

std::string tapOf(int index) {
  return "ipc:///tmp/wisp_mesh_interest_" + std::to_string(::getpid()) + "_" + std::to_string(index) + ".sock";
}

class Client {
public:
  Client(int broker, std::string id, const std::vector<std::string>& topics = {}) : m_id(std::move(id)) {
    ConnectionConfig config;
    config.address = addressOf(broker);
    config.clientId = m_id;
    m_pWorker = std::make_unique<ZmqWorker>(config, &m_inbound, nullptr);
    m_pWorker->start();
    for (const std::string& topic : topics) {
      subscribe(*m_pWorker, m_id, topic);
    }
    m_pWorker->sync(3000ms);
  }

  ~Client() { m_pWorker->stop(); }

  void send(const std::string& topic, const std::string& payload, const std::string& replyTopic = "") {
    Envelope env;
    env.header.set_handler_key(topic);
    env.header.set_sender_id(m_id);
    env.header.set_topic(topic);
    env.header.set_reply_topic(replyTopic);
    env.payload = payload;
    m_pWorker->writeMessage(std::move(env));
  }

  void unsubscribe(const std::string& topic) {
    m_pWorker->writeControlMessage(Wire::makeControl(Keys::UNSUBSCRIBE, m_id, topic));
    m_pWorker->sync(3000ms);
  }

  void want(const std::string& topic) { subscribe(*m_pWorker, m_id, topic); }

  bool sync() { return m_pWorker->sync(3000ms); }

  bool receive(const std::string& topic, const std::string& payload, std::chrono::milliseconds timeout = 2000ms) {
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    Envelope env;
    while (std::chrono::steady_clock::now() < deadline) {
      if (popWithTimeout(m_inbound, env, 50ms) && env.header.topic() == topic && env.payload == payload) {
        m_last = env;
        return true;
      }
    }
    return false;
  }

  const Envelope& last() const { return m_last; }

private:
  std::string m_id;
  SafeQueue<Envelope> m_inbound;
  std::unique_ptr<ZmqWorker> m_pWorker;
  Envelope m_last;
};

// Counts what a broker processes, which is what tells "not delivered" apart
// from "never carried".
class Tap {
public:
  explicit Tap(int broker) : m_context(1), m_socket(m_context, ZMQ_SUB) {
    m_socket.set(zmq::sockopt::rcvtimeo, 50);
    m_socket.connect(tapOf(broker));
    m_socket.set(zmq::sockopt::subscribe, "");
    std::this_thread::sleep_for(200ms);
  }

  int count(const std::string& topic, std::chrono::milliseconds window = 700ms) {
    int seen = 0;
    const auto deadline = std::chrono::steady_clock::now() + window;
    Envelope env;
    while (std::chrono::steady_clock::now() < deadline) {
      if (Wire::recv(m_socket, env, zmq::recv_flags::none) && env.header.handler_key() == topic) {
        seen++;
      }
    }
    return seen;
  }

private:
  zmq::context_t m_context;
  zmq::socket_t m_socket;
};

}  // namespace

class MeshInterestTest : public ::testing::Test {
protected:
  void startBrokers(int count) {
    for (int i = 0; i < count; ++i) {
      m_brokers.push_back(nullptr);
      startBroker(i);
    }
  }

  void startBroker(int index) {
    auto broker = std::make_unique<Broker>();
    broker->setInspectorEndpoint(tapOf(index));
    broker->start({addressOf(index)});
    m_brokers[static_cast<std::size_t>(index)] = std::move(broker);
  }

  void stopBroker(int index) { m_brokers[static_cast<std::size_t>(index)].reset(); }

  void dial(int from, int to) { m_brokers[static_cast<std::size_t>(from)]->connectToPeer(addressOf(to)); }

  void TearDown() override {
    for (auto& broker : m_brokers) {
      if (broker) {
        broker->stop();
      }
    }
  }

  std::vector<std::unique_ptr<Broker>> m_brokers;
};

// WISP_PEERS set on the hub alone: neither leaf has any link of its own, so the
// hub has to learn what each wants and ask the other for it.
TEST_F(MeshInterestTest, AHubThatDialsItsLeavesConnectsThem) {
  startBrokers(3);
  dial(0, 1);
  dial(0, 2);
  Client left(1, "left", {TOPIC});
  Client right(2, "right", {TOPIC});
  std::this_thread::sleep_for(SETTLE);

  left.send(TOPIC, "from-left");
  EXPECT_TRUE(right.receive(TOPIC, "from-left"));
  right.send(TOPIC, "from-right");
  EXPECT_TRUE(left.receive(TOPIC, "from-right"));
}

// The same, further than one hop from the broker that dialed: 1 <- 0 -> 2 -> 3.
TEST_F(MeshInterestTest, InterestCrossesSeveralHopsInBothDialDirections) {
  startBrokers(4);
  dial(0, 1);
  dial(0, 2);
  dial(2, 3);
  Client near(1, "near", {TOPIC});
  Client far(3, "far", {TOPIC});
  std::this_thread::sleep_for(SETTLE);

  near.send(TOPIC, "outward");
  EXPECT_TRUE(far.receive(TOPIC, "outward"));
  far.send(TOPIC, "inward");
  EXPECT_TRUE(near.receive(TOPIC, "inward"));
}

TEST_F(MeshInterestTest, ADialingBrokerDoesNotSendWhatTheOtherSideDoesNotWant) {
  startBrokers(2);
  dial(0, 1);
  Client subscriber(1, "subscriber", {TOPIC});
  Client publisher(0, "publisher");
  std::this_thread::sleep_for(SETTLE);

  Tap tap(1);
  publisher.send(UNWANTED, "x");
  publisher.send(TOPIC, "y");
  EXPECT_TRUE(subscriber.receive(TOPIC, "y")) << "the link carries nothing, so the silence below proves nothing";
  EXPECT_EQ(tap.count(UNWANTED), 0);
}

// Each side holds the other's interest; neither may mistake it for its own.
TEST_F(MeshInterestTest, MutuallyDialedBrokersForgetATopicNobodyWants) {
  startBrokers(2);
  dial(0, 1);
  dial(1, 0);
  Client subscriber(0, "subscriber", {TOPIC});
  Client publisher(1, "publisher");
  std::this_thread::sleep_for(SETTLE);
  publisher.send(TOPIC, "before");
  ASSERT_TRUE(subscriber.receive(TOPIC, "before"));

  subscriber.unsubscribe(TOPIC);
  std::this_thread::sleep_for(SETTLE);
  Tap tap(0);
  publisher.send(TOPIC, "after");
  EXPECT_EQ(tap.count(TOPIC), 0);
}

/* A full mesh is what discovery builds, and it is full of loops: every broker
   hears of a topic from all the others, so once the real subscriber leaves they
   could go on assuring each other that someone still wants it. */
TEST_F(MeshInterestTest, AFullMeshForgetsATopicNobodyWants) {
  startBrokers(4);
  for (int from = 0; from < 4; ++from) {
    for (int to = from + 1; to < 4; ++to) {
      dial(from, to);
    }
  }
  Client subscriber(0, "subscriber", {TOPIC});
  Client publisher(3, "publisher");
  std::this_thread::sleep_for(SETTLE);
  publisher.send(TOPIC, "before");
  ASSERT_TRUE(subscriber.receive(TOPIC, "before"));

  subscriber.unsubscribe(TOPIC);
  std::this_thread::sleep_for(6s);  // longer than a dead topic can circulate
  Tap first(0);
  Tap second(1);
  publisher.send(TOPIC, "after");
  EXPECT_EQ(first.count(TOPIC), 0);
  EXPECT_EQ(second.count(TOPIC), 0);
}

// Interest has to be ahead of the request it belongs to on every hop, or the
// answer comes back before anyone knows it is wanted.
TEST_F(MeshInterestTest, AReplyFindsItsWayBackOnTheFirstAttempt) {
  startBrokers(3);
  dial(0, 1);
  dial(0, 2);
  Client responder(1, "responder", {TOPIC});
  Client requester(2, "requester");
  std::this_thread::sleep_for(SETTLE);

  for (int i = 0; i < 20; ++i) {
    const std::string replyTopic = "mesh/reply." + std::to_string(i);
    const std::string body = std::to_string(i);
    requester.want(replyTopic);
    requester.send(TOPIC, body, replyTopic);
    ASSERT_TRUE(responder.receive(TOPIC, body)) << "request " << i;
    responder.send(responder.last().header.reply_topic(), "answer-" + body);
    ASSERT_TRUE(requester.receive(replyTopic, "answer-" + body)) << "reply " << i;
  }
}

TEST_F(MeshInterestTest, ARestartedLeafIsLearnedAgain) {
  startBrokers(3);
  dial(0, 1);
  dial(0, 2);
  Client publisher(1, "publisher");
  {
    Client before(2, "before", {TOPIC});
    std::this_thread::sleep_for(SETTLE);
    publisher.send(TOPIC, "first");
    ASSERT_TRUE(before.receive(TOPIC, "first"));
  }

  stopBroker(2);
  std::this_thread::sleep_for(500ms);
  startBroker(2);
  Client after(2, "after", {TOPIC});

  bool delivered = false;
  for (int attempt = 0; attempt < 20 && !delivered; ++attempt) {
    publisher.send(TOPIC, "second");
    delivered = after.receive(TOPIC, "second", 500ms);
  }
  EXPECT_TRUE(delivered);
}

// More topics than a link will name one by one: it falls back to asking for
// everything, and every topic still has to arrive.
TEST_F(MeshInterestTest, ALinkPastTheTopicLimitStillDeliversEverything) {
  startBrokers(3);
  dial(0, 1);
  dial(0, 2);
  std::vector<std::string> topics;
  for (int i = 0; i < 1500; ++i) {
    topics.push_back("mesh/many/" + std::to_string(i));
  }
  Client subscriber(2, "subscriber", topics);
  Client publisher(1, "publisher");
  std::this_thread::sleep_for(SETTLE);

  for (const std::size_t i : {std::size_t{0}, std::size_t{700}, std::size_t{1499}}) {
    publisher.send(topics[i], "x");
    EXPECT_TRUE(subscriber.receive(topics[i], "x")) << topics[i];
  }
}

TEST(InterestPayloadTest, RoundTrips) {
  const InterestMap sent{{"a", 1}, {std::string(MAX_TOPIC_LENGTH_BYTES, 't'), MAX_INTEREST_DISTANCE}, {"*", 3}};
  Interest::Kind kind = Interest::Kind::Snapshot;
  InterestMap received;
  ASSERT_TRUE(Interest::decode(Interest::encode(Interest::Kind::Addition, sent), kind, received));
  EXPECT_EQ(kind, Interest::Kind::Addition);
  EXPECT_EQ(received, sent);

  // Wanting nothing is worth saying, and is not the same as saying nothing.
  ASSERT_TRUE(Interest::decode(Interest::encode(Interest::Kind::Snapshot, {}), kind, received));
  EXPECT_EQ(kind, Interest::Kind::Snapshot);
  EXPECT_TRUE(received.empty());
}

TEST(InterestPayloadTest, RefusesMalformedPayloads) {
  const std::string valid = Interest::encode(Interest::Kind::Snapshot, {{"topic", 2}});
  Interest::Kind kind = Interest::Kind::Snapshot;
  InterestMap received;
  EXPECT_FALSE(Interest::decode("", kind, received));
  EXPECT_FALSE(Interest::decode("?" + valid.substr(1), kind, received));
  for (std::size_t length = 2; length < valid.size(); ++length) {
    EXPECT_FALSE(Interest::decode(valid.substr(0, length), kind, received)) << "cut to " << length;
  }
  std::string tooFar = valid;
  tooFar[1] = static_cast<char>(MAX_INTEREST_DISTANCE + 1);
  EXPECT_FALSE(Interest::decode(tooFar, kind, received));
}
