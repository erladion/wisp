#include <gtest/gtest.h>

#include <unistd.h>

#include <chrono>
#include <string>
#include <vector>

#include <zmq.hpp>

#include "broker.h"
#include "peerlinks.h"
#include "safequeue.h"
#include "wireframe.h"
#include "zmqworker.h"

#include "support/test_helpers.h"

using namespace Wisp;

using namespace std::chrono_literals;
using TestSupport::popWithTimeout;
using TestSupport::subscribe;

namespace {

// Nothing listens on these; a link keeps trying.
const std::string NOWHERE = "tcp://127.0.0.1:25595";
const std::string ELSEWHERE = "tcp://127.0.0.1:25596";

const std::string LOCAL = "tcp://127.0.0.1:25597";
const std::string REMOTE = "tcp://127.0.0.1:25598";

std::string tapOf(const std::string& name) {
  return "ipc:///tmp/wisp_peer_links_" + name + "_" + std::to_string(::getpid()) + ".sock";
}

}  // namespace

class PeerLinksTest : public ::testing::Test {
protected:
  // The changes since the last call, as "+key" and "-key".
  std::vector<std::string> changes() {
    PeerLinks::News news;
    std::vector<std::string> out;
    if (m_links.takeNews(news)) {
      for (const PeerLinks::Change& change : news.changes) {
        out.push_back((change.isAdded ? "+" : "-") + change.key);
      }
    }
    return out;
  }

  using Changes = std::vector<std::string>;

  zmq::context_t m_context;
  PeerLinks m_links{m_context, "11111111-broker"};
};

// Told out of order, the broker would forget a link that is there.
TEST_F(PeerLinksTest, ChangesAreReportedOnceAndInOrder) {
  EXPECT_EQ(changes(), Changes());
  m_links.add("a", NOWHERE);
  m_links.remove("a");
  m_links.add("a", NOWHERE);
  EXPECT_EQ(changes(), (Changes{"+a", "-a", "+a"}));
  EXPECT_EQ(changes(), Changes());
  EXPECT_EQ(m_links.size(), 1u);
}

TEST_F(PeerLinksTest, AKeyOrAddressIsLinkedOnce) {
  m_links.add("a", NOWHERE);
  m_links.add("a", ELSEWHERE);
  m_links.add("b", NOWHERE);
  EXPECT_EQ(changes(), Changes{"+a"});
  EXPECT_EQ(m_links.size(), 1u);

  m_links.add("b", ELSEWHERE);
  EXPECT_EQ(changes(), Changes{"+b"});
  EXPECT_EQ(m_links.size(), 2u);
}

TEST_F(PeerLinksTest, RemovingAnUnknownLinkIsNotAChange) {
  m_links.remove("a");
  EXPECT_EQ(changes(), Changes());
}

TEST_F(PeerLinksTest, RemovingAllReportsEach) {
  m_links.add("a", NOWHERE);
  m_links.add("b", ELSEWHERE);
  (void)changes();
  m_links.removeAll();
  EXPECT_EQ(changes().size(), 2u);
  EXPECT_EQ(m_links.size(), 0u);
  EXPECT_FALSE(m_links.sendControl("a", Keys::SUBSCRIBE, "topic", ""));
}

// The broker thread learns of a new link from its news, which it might not have
// looked at by the time the next message arrives.
TEST(PeerLinksBrokerTest, AMessageSentRightAfterDialingCrossesTheLink) {
  Broker remote;
  remote.setInspectorEndpoint(tapOf("remote"));
  remote.start({REMOTE});
  Broker local;
  local.setInspectorEndpoint(tapOf("local"));
  local.start({LOCAL});

  SafeQueue<Envelope> inbound;
  ConnectionConfig config;
  config.address = REMOTE;
  config.clientId = "peer-links-subscriber";
  ZmqWorker subscriber(config, &inbound, nullptr);
  subscriber.start();
  subscribe(subscriber, config.clientId, "peer-links");
  ASSERT_TRUE(subscriber.sync(5000ms));

  config.address = LOCAL;
  config.clientId = "peer-links-publisher";
  ZmqWorker publisher(config, nullptr, nullptr);
  publisher.start();
  ASSERT_TRUE(publisher.sync(5000ms));

  local.connectToPeer(REMOTE);
  Envelope message;
  message.header.set_handler_key("peer-links");
  message.header.set_sender_id(config.clientId);
  message.header.set_topic("peer-links");
  message.payload = "first";
  ASSERT_TRUE(publisher.writeMessage(std::move(message)));

  Envelope received;
  ASSERT_TRUE(popWithTimeout(inbound, received, 5000ms));
  EXPECT_EQ(received.payload, "first");

  publisher.stop();
  subscriber.stop();
}
