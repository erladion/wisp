#include <gtest/gtest.h>

#include <unistd.h>

#include <chrono>
#include <cstdint>
#include <string>

#include "beacon.h"
#include "broker.h"

using namespace Wisp;

using namespace std::chrono_literals;

namespace {

constexpr std::uint16_t DISCOVERY_PORT = 25993;

// Whether a beacon from `cluster` is heard within `timeout`.
bool hears(Beacon::UdpSocket& socket, const std::string& cluster, std::chrono::milliseconds timeout) {
  const auto deadline = std::chrono::steady_clock::now() + timeout;
  while (std::chrono::steady_clock::now() < deadline) {
    char buffer[Beacon::MAX_DATAGRAM_SIZE];
    std::string sender;
    const std::size_t size = socket.receive(buffer, sizeof(buffer), 100, sender);
    Beacon::Beacon heard;
    if (size > 0 && Beacon::decode(buffer, size, heard) && heard.cluster == cluster) {
      return true;
    }
  }
  return false;
}

}  // namespace

TEST(LocalOnlyTest, OnlyANetworkAddressHasANetworkPort) {
  using Detail::networkPort;
  EXPECT_EQ(networkPort({"tcp://*:5555"}), 5555);
  EXPECT_EQ(networkPort({"tcp://0.0.0.0:5555"}), 5555);
  EXPECT_EQ(networkPort({"tcp://192.168.1.4:5555"}), 5555);
  EXPECT_EQ(networkPort({"tcp://[::]:5555"}), 5555);
  EXPECT_EQ(networkPort({"tcp://eth0:5555"}), 5555);

  EXPECT_EQ(networkPort({"tcp://127.0.0.1:5555"}), 0);
  EXPECT_EQ(networkPort({"tcp://127.1.2.3:5555"}), 0);
  EXPECT_EQ(networkPort({"tcp://localhost:5555"}), 0);
  EXPECT_EQ(networkPort({"tcp://[::1]:5555"}), 0);
  EXPECT_EQ(networkPort({"tcp://lo:5555"}), 0);
  EXPECT_EQ(networkPort({"ipc:///tmp/broker.sock"}), 0);
  EXPECT_EQ(networkPort({"tcp://", "tcp://*"}), 0);
  EXPECT_EQ(networkPort({}), 0);

  // The port peers are told is one they can reach, whatever is listed first.
  EXPECT_EQ(networkPort({"tcp://127.0.0.1:5555", "ipc:///tmp/broker.sock", "tcp://*:6666"}), 6666);
}

// Announcing itself, or dialing a broker that does, would put its clients'
// messages on the network it is being kept off.
TEST(LocalOnlyTest, ABrokerOnLocalhostDoesNotAnnounceItself) {
  Beacon::UdpSocket socket;
  ASSERT_TRUE(socket.open(DISCOVERY_PORT, "test"));
  socket.broadcast(Beacon::encode("probe", "probe-uuid", 1, 0), DISCOVERY_PORT);
  if (!hears(socket, "probe", 1000ms)) {
    GTEST_SKIP() << "broadcasts do not come back on this machine";
  }

  const auto isAnnounced = [&socket](const std::string& address, const std::string& cluster) {
    Broker broker;
    broker.setInspectorEndpoint("ipc:///tmp/wisp_local_only_" + std::to_string(::getpid()) + ".sock");
    broker.enableDiscovery(cluster, DISCOVERY_PORT);
    broker.start({address});
    return hears(socket, cluster, 2500ms);
  };
  EXPECT_TRUE(isAnnounced("tcp://*:25594", "on-network"));
  EXPECT_FALSE(isAnnounced("tcp://127.0.0.1:25594", "on-localhost"));
}
