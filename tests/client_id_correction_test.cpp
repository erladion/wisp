#include <gtest/gtest.h>

#include <chrono>
#include <functional>
#include <memory>
#include <mutex>
#include <string>

#include <google/protobuf/any.pb.h>

#include "broker.pb.h"
#include "connectionapi.h"
#include "connectionmanager.h"
#include "logger.h"
#include "messagekeys.h"
#include "safequeue.h"
#include "wireframe.h"
#include "broker.h"
#include "zmqworker.h"

#include "support/test_helpers.h"

using namespace Wisp;

using namespace std::chrono_literals;
using TestSupport::completeHandshake;
using TestSupport::popWithTimeout;
using TestSupport::subscribe;

namespace {
// Dedicated port so this suite can't collide with the others.
const std::string kBrokerAddress = "tcp://127.0.0.1:25780";
}  // namespace

// ConnectionManager corrects a client id ZeroMQ would reject (empty, or over the
// 255-byte routing-id limit) in its constructor. The corrected id is the DEALER
// routing id, so it shows up as the connected client's id in the broker's
// SYS_STATS - which is how these tests observe it.
class ClientIdCorrectionTest : public ::testing::Test {
protected:
  void SetUp() override {
    m_broker.start({kBrokerAddress});

    // A separate observer subscribes to stats; the ConnectionManager client under
    // test is a different client, so it appears in the broadcast's client list.
    ConnectionConfig observerCfg;
    observerCfg.address = kBrokerAddress;
    observerCfg.clientId = "stats-observer";
    m_pObserver = std::make_unique<ZmqWorker>(observerCfg, &m_statsInbound, nullptr);
    m_pObserver->start();
    completeHandshake(*m_pObserver, observerCfg.clientId);
    subscribe(*m_pObserver, observerCfg.clientId, std::string(Keys::SYS_STATS));
  }

  void TearDown() override {
    ConnectionManager::shutdown();
    if (m_pObserver) {
      m_pObserver->stop();
    }
    m_broker.stop();
  }

  // Blocks until a SYS_STATS broadcast lists a connected client whose id
  // satisfies `pred`, or the deadline passes.
  bool waitForClientId(const std::function<bool(const std::string&)>& pred) {
    const auto deadline = std::chrono::steady_clock::now() + 5s;
    Envelope env;
    while (std::chrono::steady_clock::now() < deadline) {
      if (!popWithTimeout(m_statsInbound, env, 250ms) || env.header.handler_key() != Keys::SYS_STATS) {
        continue;
      }
      google::protobuf::Any any;
      broker::SystemStats stats;
      if (any.ParseFromString(env.payload) && any.UnpackTo(&stats)) {
        for (const auto& client : stats.connected_clients()) {
          if (pred(client.id())) {
            return true;
          }
        }
      }
    }
    return false;
  }

  Broker m_broker;
  SafeQueue<Envelope> m_statsInbound;
  std::unique_ptr<ZmqWorker> m_pObserver;
};

TEST_F(ClientIdCorrectionTest, EmptyClientIdBecomesGenerated) {
  ConnectionConfig cfg;
  cfg.address = kBrokerAddress;
  cfg.clientId = "";  // ZeroMQ rejects an empty routing id; the ctor generates one
  ConnectionManager::init(cfg);
  ASSERT_TRUE(ConnectionManager::waitForConnection(5000)) << "empty-id client never connected";

  EXPECT_TRUE(waitForClientId([](const std::string& id) { return id.rfind("wisp-", 0) == 0; }))
      << "an empty clientId should have been replaced with a generated 'wisp-...' id";
}

TEST_F(ClientIdCorrectionTest, OverlongClientIdIsTruncated) {
  const std::string longId(300, 'z');  // over ZeroMQ's 255-byte routing-id limit
  ConnectionConfig cfg;
  cfg.address = kBrokerAddress;
  cfg.clientId = longId;
  ConnectionManager::init(cfg);
  // Without the truncation the worker would throw setting a >255-byte routing id
  // and never connect, so a successful connection already proves the fix.
  ASSERT_TRUE(ConnectionManager::waitForConnection(5000)) << "overlong-id client never connected";

  EXPECT_TRUE(waitForClientId([&](const std::string& id) { return id.size() == 255 && id == longId.substr(0, 255); }))
      << "a clientId over 255 bytes should have been truncated to 255";
}

// A shared default would leave every C client but the first unable to connect.
TEST_F(ClientIdCorrectionTest, TheCApiGeneratesAnIdWhenNoneIsGiven) {
  Connection_Config config = CONNECTION_CONFIG_DEFAULT;
  config.address = kBrokerAddress.c_str();
  ASSERT_EQ(initConnection(&config), SUCCESS);
  EXPECT_TRUE(waitForClientId([](const std::string& id) { return id.rfind("wisp-", 0) == 0; }));
}

// ZeroMQ ignores the second of two clients sharing an id without telling
// either, so the log is the only place it can find out why.
TEST_F(ClientIdCorrectionTest, ADuplicateIdIsHintedAt) {
  std::mutex mutex;
  std::string hint;
  Logger::setMinLevel(Logger::Warning);
  Logger::setHandler([&](Logger::Level, const std::string& message) {
    std::lock_guard<std::mutex> lock(mutex);
    if (message.find("same client id") != std::string::npos) {
      hint = message;
    }
  });

  ConnectionConfig config;
  config.address = kBrokerAddress;
  config.clientId = "taken-id";
  ZmqWorker first(config, nullptr, nullptr);
  first.start();
  ASSERT_TRUE(first.sync(3000ms));
  ZmqWorker second(config, nullptr, nullptr);
  second.start();

  const bool hinted = TestSupport::waitFor(
      [&] {
        std::lock_guard<std::mutex> lock(mutex);
        return !hint.empty();
      },
      8s);
  second.stop();
  first.stop();
  Logger::setHandler(Logger::Handler());

  ASSERT_TRUE(hinted);
  EXPECT_NE(hint.find("taken-id"), std::string::npos);
}
