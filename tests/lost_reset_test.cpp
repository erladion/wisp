#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <string>
#include <thread>

#include <zmq.hpp>

#include "brokersession.h"
#include "config.h"
#include "connectionmanager.h"
#include "messagekeys.h"
#include "wireframe.h"
#include "zmqframes.h"

using namespace Wisp;

using namespace std::chrono_literals;

/* A __RESET__ says the broker has lost this client's subscriptions, and is only
   sent once. A client too busy to take in more messages must still act on it, or
   it stays online and never receives anything again. */

namespace {

const std::string kRouterAddress = "tcp://127.0.0.1:25593";
const std::string kTopic = "lost-reset";

// Past the depth of a client's inbound queue, so what follows finds it full.
constexpr int FLOOD_COUNT = 5010;

// Plays the broker for one client, on the calling thread.
class FakeBroker {
public:
  FakeBroker() : m_context(1), m_socket(m_context, ZMQ_ROUTER) {
    m_socket.set(zmq::sockopt::linger, 0);
    m_socket.set(zmq::sockopt::router_mandatory, 1);  // wait for room rather than drop
    m_socket.bind(kRouterAddress);
  }

  // Answers heartbeats until the client subscribes to kTopic. False if it has
  // not by the timeout.
  bool waitForSubscribe(std::chrono::milliseconds timeout) {
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    while (std::chrono::steady_clock::now() < deadline) {
      zmq::pollitem_t items[] = {{m_socket.handle(), 0, ZMQ_POLLIN, 0}};
      zmq::poll(items, 1, 20ms);
      if (!(items[0].revents & ZMQ_POLLIN)) {
        continue;
      }
      zmq::message_t identity;
      Envelope received;
      if (!m_socket.recv(identity, zmq::recv_flags::none) || !Wire::recv(m_socket, received, zmq::recv_flags::none)) {
        continue;
      }
      m_client = identity.to_string();
      if (received.header.handler_key() == Keys::HEARTBEAT) {
        send(Wire::makeControlHeader(Keys::HEARTBEAT_ACK, "fake-broker"));
      } else if (received.header.handler_key() == Keys::SUBSCRIBE && received.header.topic() == kTopic) {
        return true;
      }
    }
    return false;
  }

  void floodThenReset() {
    broker::MessageHeader header;
    header.set_handler_key(kTopic);
    header.set_topic(kTopic);
    for (int i = 0; i < FLOOD_COUNT; ++i) {
      send(header);
    }
    send(Wire::makeControlHeader(Keys::RESET, "fake-broker"));
  }

private:
  void send(const broker::MessageHeader& header) {
    m_socket.send(zmq::buffer(m_client), zmq::send_flags::sndmore);
    m_socket.send(zmq::buffer(Wire::encodeHeader(header)), zmq::send_flags::none);
  }

  zmq::context_t m_context;
  zmq::socket_t m_socket;
  std::string m_client;
};

}  // namespace

TEST(LostResetTest, AClientStuckInACallbackStillResubscribes) {
  FakeBroker broker;
  std::atomic<bool> isReleased{false};

  ConnectionConfig config;
  config.address = kRouterAddress;
  config.clientId = "lost-reset-client";
  ConnectionManager::init(config);
  ConnectionManager::registerCallback(kTopic, [&](const std::string&) {
    while (!isReleased) {
      std::this_thread::sleep_for(5ms);
    }
  });
  const bool isSubscribed = broker.waitForSubscribe(5000ms);
  EXPECT_TRUE(isSubscribed);

  if (isSubscribed) {
    // Whatever was sent twice on the way online is not an answer to the reset.
    while (broker.waitForSubscribe(200ms)) {
    }
    broker.floodThenReset();
    EXPECT_TRUE(broker.waitForSubscribe(4000ms)) << "the reset was lost, or had to wait for the callback";
  }

  isReleased = true;
  ConnectionManager::shutdown();
}

// wisp-cli keeps its own session on the same worker.
TEST(LostResetTest, ACliSessionThatIsNotReadingStillResubscribes) {
  FakeBroker broker;
  WispCli::BrokerSession session;
  std::string error;
  ASSERT_TRUE(session.open(kRouterAddress, "lost-reset-cli", error)) << error;
  ASSERT_TRUE(session.subscribe(kTopic));
  ASSERT_TRUE(broker.waitForSubscribe(5000ms));

  // Lets the first heartbeat be answered, which is what puts the session online.
  EXPECT_FALSE(broker.waitForSubscribe(300ms));
  broker.floodThenReset();

  EXPECT_TRUE(broker.waitForSubscribe(4000ms)) << "the reset was lost to a full queue";
}
