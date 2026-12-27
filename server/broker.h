#ifndef BROKER_H
#define BROKER_H

#include <zmq.hpp>

#include <map>
#include <string>
#include <thread>
#include <unordered_map>
#include <atomic>
#include <memory>
#include <mutex>
#include <vector>

#include "config.h"
#include "logger.h"
#include "zmqworker.h"
#include "safequeue.h"
#include "deduphistory.h"
#include "subscriptionregistry.h"
#include "discovery.h"
#include "meshinterest.h"
#include "wireframe.h"

#include "broker.pb.h"

namespace Wisp {

struct ClientState {
  std::chrono::steady_clock::time_point lastSeen;
  // Deliveries this client refused (full pipe / unroutable) since it
  // connected; surfaced in SystemStats so a lagging client is visible.
  uint64_t droppedMessages = 0;
};

// One link to a peer broker: the dialing worker, the address it dialed, and the
// identity it presents there (which is what its subscriptions are made under).
struct PeerLink {
  std::string address;
  std::string linkId;
  std::unique_ptr<ZmqWorker> worker;
  std::shared_ptr<LinkInbox> inbox;
};

namespace Detail {

/* The ZMQ routing id a peer link presents on the remote's ROUTER.

   Derived from the peer key, not just this broker's id: the same remote can be
   linked under two keys (dialed manually by address, then discovered by uuid),
   and two links claiming one identity make the remote's ROUTER drop one of the
   colliding sessions. Deriving it per link also means a redialed peer reclaims
   its own session rather than adding a second one.

   Declared here so it can be tested directly; it is not part of the broker's
   public surface. */
std::string peerLinkId(const std::string& brokerId, const std::string& key);

/* The TCP port other machines can reach a broker with these bind addresses on,
   which is what its beacons advertise. 0 if it only listens on this machine. */
std::uint16_t networkPort(const std::vector<std::string>& bindAddresses);

}  // namespace Detail

class Broker {
  // Max envelopes drained from the client socket per poll wakeup, so a
  // sustained burst can't starve zombie cleanup and stats.
  static constexpr int MaxMessagesPerWake = 1000;
  // Max clients dropped per zombie sweep. Forgetting one costs ~8 ms at
  // MAX_SUBSCRIPTIONS_PER_CLIENT, and a partition expires the whole population
  // at once - clearing a hundred in one pass would stall routing for most of a
  // second. The rest are already timed out, so they can wait a sweep.
  static constexpr int MaxRemovalsPerSweep = 16;
  // How often topics that are no longer wanted, or only further away, are
  // passed on. Batched, as every request/reply leaves a topic behind.
  static constexpr std::chrono::milliseconds InterestSettleInterval{250};
  // How often inbound links are told everything again, in case a dropped
  // connection took an update with it.
  static constexpr std::chrono::seconds InterestRefreshInterval{5};

  // Subscriptions listed per client in SystemStats. Every stats broadcast
  // serializes these, once a second, for every connected client - listing a
  // client's full set (up to MAX_SUBSCRIPTIONS_PER_CLIENT) would make the
  // stats message itself the broker's biggest recurring cost. The true total
  // travels alongside as ClientInfo::subscription_count.
  static constexpr size_t MaxListedSubscriptions = 64;
  // How often reports to the inspector tap list the clients. Building the list
  // stalls routing - ~12 ms for 1000 clients at the cap above - so only a
  // __SYS_STATS__ subscriber gets it every second.
  static constexpr std::chrono::seconds TapClientListInterval{5};

public:
  // clientTimeout: silence after which a client is forgotten (its next message
  // is then treated as an unknown session). Injectable so tests can run the
  // zombie/recovery cycle in milliseconds instead of the 10 s default.
  explicit Broker(std::chrono::milliseconds clientTimeout = std::chrono::seconds(10));
  ~Broker();

  void start(const std::vector<std::string> &bindAddresses);
  void stop();

  void connectToPeer(const std::string& peerAddress);

  /* Drop a link dialed by connectToPeer. The counterpart of it, and the only
     way to take a mesh apart without stopping a broker: discovery drops links
     on its own when beacons stop, but a link seeded by address has nothing to
     time it out.

     Harmless if no such link exists. A remote that dialed *this* broker is not
     affected - the two ends of a link are not symmetric (see PROTOCOL.md). */
  void disconnectFromPeer(const std::string& peerAddress);

  // Enable automatic LAN peer discovery (UDP broadcast beacons). Brokers sharing
  // a cluster name auto-mesh. Has no effect on a broker that only listens on
  // this machine (loopback or ipc://). Call before start().
  void enableDiscovery(const std::string& clusterName, std::uint16_t discoveryPort = BrokerDiscovery::DefaultPort);

  // Additionally expose the inspector tap on tcp://*:port so tools elsewhere
  // on the network can attach, and advertise the port in this broker's
  // beacons. Off by default: the tap carries every message, payloads
  // included, and binding it to TCP makes that readable by anyone who can
  // reach the port. The local ipc:// tap is always available. Call before
  // start().
  void enableRemoteInspector(std::uint16_t port);

  // Where the local inspector tap is bound (default
  // "ipc:///tmp/broker_inspector.sock"). Give each broker on a host its own
  // path: ZeroMQ's ipc bind takes over an existing path instead of failing, so
  // brokers sharing one silently steal the tap from each other. Call before
  // start().
  void setInspectorEndpoint(const std::string& endpoint);

private:
  void run(const std::vector<std::string>& addresses);
  // Add/remove a peer link under `key` (a remote uuid for discovered peers, the
  // address for manual ones). Adding is idempotent per key.
  void addPeer(const std::string& key, const std::string& peerAddress);
  void removePeer(const std::string& key);
  // `payload` is the received payload frame (empty message when there was
  // none); recipients share its bytes via zmq reference counting rather than
  // copying it per send.
  void processMessage(zmq::socket_t &socket, zmq::socket_t &inspectorSocket, broker::MessageHeader &header, zmq::message_t &payload, const std::string &senderId, bool isFromPeer);

  /* The session and control-plane half of processMessage, for messages from
     local clients only: keep-alive bookkeeping, the unknown-session RESET, and
     the (un)subscribe / disconnect / cluster-swap keys.

     Returns true when the message was fully handled and must not be routed
     onward; false leaves it to the delivery path. */
  bool handleClientMessage(zmq::socket_t& socket, const broker::MessageHeader& header, zmq::message_t& payload, const std::string& senderId);

  // Fan `headerBytes`/`payload` out to this broker's own subscribers - exact
  // topic matches plus wildcard subscribers, each served once.
  void deliverToSubscribers(zmq::socket_t& socket, const broker::MessageHeader& header, const std::string& headerBytes, zmq::message_t& payload,
                            const std::string& senderId, bool isFromPeer);

  // Forward an already-encoded message over every dialed link whose far side
  // wants it. Inbound links are subscribers, served by deliverToSubscribers.
  void forwardToPeers(const std::string& topic, const std::string& headerBytes, zmq::message_t& payload);

  // Record a delivery this client refused, against both the client and the
  // broker-wide total.
  void noteDroppedTo(const std::string& clientId);

  // Record a message a peer link refused, and report periodically (see
  // LogThrottle).
  void notePeerDrop(const std::string& peerKey);

  /* Tell the brokers that dialed this one to stop, and forget them.

     Used when leaving a cluster: those links are ordinary client sessions here,
     so the only way to end them promptly is to say so. Without it they linger
     until the remote misses enough beacons, carrying traffic across the mesh
     boundary the whole time. */
  void unlinkInboundPeers(zmq::socket_t& socket, const std::string& leftCluster);

  /* Whether to ignore a message because its sender is a link told to unlink.

     Without this the link's next heartbeat, coming from a session just
     forgotten, would draw a RESET - and the remote would subscribe again. */
  bool refuseUnlinked(zmq::socket_t& socket, const broker::MessageHeader& header, const std::string& senderId);

  /* Whether `topic` may be added to `clientId`'s subscriptions.

     A topic the client already holds always passes: re-subscribing is
     idempotent, and a client sitting at the cap must not start losing
     subscriptions when a RESET makes it re-send them all. Only genuinely new
     topics are counted against MAX_SUBSCRIPTIONS_PER_CLIENT. */
  bool canSubscribe(const std::string& clientId, const std::string& topic) const;

  // Count a refused SUBSCRIBE and report periodically (see LogThrottle).
  void noteRejectedSubscription(const std::string& clientId, const std::string& reason);

  // Run MeshInterest against this broker's links: pass on a change in who wants
  // `topic`, and what was put off until now.
  void noteInterest(zmq::socket_t& socket, const std::string& topic);
  void settleInterest(zmq::socket_t& socket);

  // A link that dialed this broker has (re)started its session.
  void greetInboundLink(zmq::socket_t& socket, const std::string& clientId);

  // Take in what the dialed links have heard since the last call.
  void applyLinkNews(zmq::socket_t& socket);

  // Whether this report is one that lists the clients.
  bool isClientListDue(zmq::socket_t& inspectorSocket, std::chrono::steady_clock::time_point now);

  void broadcastStats(zmq::socket_t &socket, zmq::socket_t &inspectorSocket);

  // `clientId` by value, not by reference: the zombie sweep passes `it->first`,
  // a reference into the very node the erase inside destroys.
  void removeClient(std::string clientId, const std::string& reason);

private:
  std::atomic<bool> m_running;
  std::thread m_brokerThread;
  zmq::context_t m_context;

  // Zombie detection: clients silent longer than m_clientTimeout are dropped,
  // checked every m_cleanupInterval (derived from the timeout in the ctor).
  const std::chrono::milliseconds m_clientTimeout;
  const std::chrono::milliseconds m_cleanupInterval;

  std::string m_brokerId;

  // Client, subscription, dedup, and stats state is owned exclusively by the
  // broker thread (run() and its callees) and intentionally unsynchronized.
  // Other threads talk to it only through m_peerInboundQueue.
  std::unordered_map<std::string, ClientState> m_clients;

  SubscriptionRegistry m_subscriptions;

  // Links told to unlink, by client id, with the cluster they were left in.
  std::unordered_map<std::string, std::string> m_unlinkedPeers;

  // Set by other threads when some dialed link has news for the broker thread.
  std::atomic<bool> m_linkNews;

  // Exception: peers can be added/removed by the owning thread (connectToPeer)
  // or the discovery thread while the broker thread floods messages to them,
  // hence the dedicated mutex. Keyed by peer uuid (discovered) or address
  // (manual) so a link can be torn down individually; the address is kept
  // alongside so the same remote reached under two keys is only linked once.
  std::mutex m_peersMutex;
  std::unordered_map<std::string, PeerLink> m_peers;
  // Shares the mutex, as adding and removing peers changes it.
  MeshInterest m_interest;

  SafeQueue<Envelope> m_peerInboundQueue;

  // Optional LAN auto-discovery (set up by enableDiscovery, launched in start).
  std::unique_ptr<BrokerDiscovery> m_discovery;
  bool m_discoveryEnabled;
  std::string m_clusterName;
  std::uint16_t m_discoveryPort;

  // 0 = no TCP inspector tap (the local tap below is always bound).
  std::uint16_t m_inspectorTcpPort;
  std::string m_inspectorEndpoint;

  DedupHistory m_dedupHistory;

  // Stats
  std::chrono::steady_clock::time_point m_startTime;
  std::chrono::steady_clock::time_point m_lastStatsTime;
  std::chrono::steady_clock::time_point m_lastClientListTime;
  // Subscriptions held on the inspector tap; none means nobody is attached.
  int m_tapSubscriptions;

  uint64_t m_totalMessages;
  uint64_t m_totalDropped;
  LogThrottle m_peerDropThrottle;

  // SUBSCRIBEs refused for exceeding the caps in config.h. Surfaced in
  // SystemStats: a rejected subscription is otherwise invisible to the
  // client, which would just stop receiving a topic it thinks it has.
  uint64_t m_rejectedSubscriptions;
  LogThrottle m_subRejectThrottle;

  // Interval counters (reset every second)
  uint64_t m_msgsInterval;
  uint64_t m_bytesInterval;
};

}  // namespace Wisp

#endif
