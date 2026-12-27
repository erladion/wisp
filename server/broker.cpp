#include "broker.h"

#include "config.h"
#include "logger.h"
#include "messagekeys.h"
#include "threadsignals.h"
#include "uuidhelper.h"
#include "wireframe.h"
#include "zmqframes.h"

#include <sys/socket.h>
#include <sys/un.h>
#include <unistd.h>

#include <algorithm>
#include <cstring>
#include <deque>
#include <map>

#include <google/protobuf/any.pb.h>

namespace Wisp {

namespace {

// Peer workers ping this inproc endpoint after queueing into the inbound queue,
// so a peer message interrupts the broker poll instead of waiting out its
// timeout. Per-context namespace, so multiple brokers in one process don't clash.
constexpr const char* PEER_WAKE_ENDPOINT = "inproc://peer_wake";

// How long a peer worker waits for room in the broker's inbound queue before
// dropping. Bounded on purpose - see the message callback in addPeer().
constexpr std::chrono::milliseconds PEER_INBOUND_WAIT{100};

// Binary uuids map directly onto the 128-bit dedup id; any other shape (e.g. a
// 36-char text uuid from an older peer) is hashed down with two independent
// FNV-1a streams.
MessageId messageIdFrom(const std::string& uuid) {
  MessageId id;
  if (uuid.size() == 16) {
    std::memcpy(&id.hi, uuid.data(), 8);
    std::memcpy(&id.lo, uuid.data() + 8, 8);
    return id;
  }

  std::uint64_t h1 = 14695981039346656037ULL;
  std::uint64_t h2 = 0x2545f4914f6cdd1dULL;
  for (const unsigned char c : uuid) {
    h1 = (h1 ^ c) * 1099511628211ULL;
    h2 = (h2 ^ c) * 0x9e3779b97f4a7c15ULL;
  }
  id.hi = h1;
  id.lo = h2;
  return id;
}

/* Whether a topic is one a broker carries interest in to its peers.

   Not the reserved namespace, which is never routed as application traffic:
   interest in __SYS_STATS__ would drag every broker's statistics across the
   mesh. */
bool isPropagatableTopic(const std::string& topic) {
  return !topic.empty() && !Keys::isReservedKey(topic);
}

const std::string LINK_ID_PREFIX = "BrokerLink-";
constexpr std::size_t BROKER_TAG_LENGTH = 8;

bool isPeerLinkId(const std::string& clientId) {
  return clientId.rfind(LINK_ID_PREFIX, 0) == 0;
}

// The part of a broker's id that its links carry in theirs, which is what lets
// both directions of a pair of links be recognized as the same broker.
std::string brokerTag(const std::string& brokerId) {
  return brokerId.substr(0, BROKER_TAG_LENGTH);
}

std::string tagOfLink(const std::string& linkId) {
  return linkId.substr(LINK_ID_PREFIX.size(), BROKER_TAG_LENGTH);
}

int distanceIn(const InterestMap& topics, const std::string& topic) {
  auto it = topics.find(topic);
  return it != topics.end() ? it->second : 0;
}

bool isCloser(int distance, int known) {
  return distance != 0 && (known == 0 || distance < known);
}

bool subscribeLink(PeerLink& peer, const std::string& topic, int distance) {
  Envelope env = Wire::makeControl(Keys::SUBSCRIBE, peer.linkId, topic);
  env.payload = {static_cast<char>(Origin::Any), static_cast<char>(distance)};
  return peer.worker->writeControlMessage(std::move(env));
}

bool unsubscribeLink(PeerLink& peer, const std::string& topic) {
  return peer.worker->writeControlMessage(Wire::makeControl(Keys::UNSUBSCRIBE, peer.linkId, topic));
}

// Queue a DISCONNECT through a peer link before stopping it, so the remote
// broker forgets the link immediately instead of waiting out its zombie
// timeout. The worker's shutdown drain sends it as the socket closes.
void disconnectPeerLink(ZmqWorker& link, const std::string& brokerId) {
  link.writeControlMessage(Wire::makeControl(Keys::DISCONNECT, brokerId));
}

/* True when some other process is already serving this ipc endpoint.

   ZeroMQ's ipc bind does not fail on a path that is already in use - it
   unlinks it and takes it over - so a second broker silently steals the first
   one's inspector tap. The victim keeps logging that its tap is active while
   nothing can reach it. A plain connect() tells us whether anyone is
   listening, so at least the takeover is announced. */
bool ipcEndpointIsServed(const std::string& endpoint) {
  const std::string prefix = "ipc://";
  if (endpoint.rfind(prefix, 0) != 0) {
    return false;
  }
  const std::string path = endpoint.substr(prefix.size());
  if (path.empty() || path.size() >= sizeof(sockaddr_un::sun_path)) {
    return false;
  }

  const int fd = ::socket(AF_UNIX, SOCK_STREAM, 0);
  if (fd < 0) {
    return false;
  }
  sockaddr_un addr{};
  addr.sun_family = AF_UNIX;
  std::memcpy(addr.sun_path, path.c_str(), path.size());
  const bool served = ::connect(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) == 0;
  ::close(fd);
  return served;
}

// Best-effort extraction of the TCP port a broker binds, to advertise in beacons.
std::uint16_t parseTcpPort(const std::vector<std::string>& addresses) {
  for (const auto& addr : addresses) {
    if (addr.rfind("tcp://", 0) != 0) {
      continue;
    }
    const auto colon = addr.rfind(':');
    if (colon == std::string::npos) {
      continue;
    }
    std::uint16_t port = 0;
    if (parsePort(addr.substr(colon + 1), false, port)) {
      return port;
    }
  }
  return 0;
}

}  // namespace

namespace Detail {

std::string peerLinkId(const std::string& brokerId, const std::string& key) {
  std::uint64_t hash = 14695981039346656037ULL;
  for (const unsigned char c : key) {
    hash = (hash ^ c) * 1099511628211ULL;
  }

  static const char hexChars[] = "0123456789abcdef";
  std::string suffix(8, '0');
  for (int i = 0; i < 8; ++i) {
    suffix[i] = hexChars[(hash >> (60 - i * 4)) & 0xf];
  }
  return LINK_ID_PREFIX + brokerTag(brokerId) + "-" + suffix;
}

}  // namespace Detail

Broker::Broker(std::chrono::milliseconds clientTimeout)
    : m_running(false),
      m_context(1),
      m_clientTimeout(clientTimeout),
      m_cleanupInterval(std::min<std::chrono::milliseconds>(std::chrono::seconds(2), clientTimeout / 2)),
      m_brokerId(generateUUID()),
      m_linkNews(false),
      m_discoveryEnabled(false),
      m_discoveryPort(BrokerDiscovery::DefaultPort),
      m_inspectorTcpPort(0),
      m_inspectorEndpoint("ipc:///tmp/broker_inspector.sock"),
      m_seenCurrent(DedupSetCapacity),
      m_seenPrevious(DedupSetCapacity),
      m_tapSubscriptions(0),
      m_totalMessages(0),
      m_totalDropped(0),
      m_peerDropThrottle(),
      m_rejectedSubscriptions(0),
      m_subRejectThrottle(),
      m_msgsInterval(0),
      m_bytesInterval(0) {}

Broker::~Broker() {
  stop();
}

void Broker::start(const std::vector<std::string>& bindAddresses) {
  // Starting twice would assign over a joinable std::thread - std::terminate.
  if (m_brokerThread.joinable()) {
    Logger::Log(Logger::Warning, "Broker::start() called while already running - ignored");
    return;
  }

  // Reopen the peer queue: stop() closes it to unwedge blocked peer workers,
  // which would otherwise leave a restarted broker deaf to its peers.
  m_peerInboundQueue.reset();

  m_running = true;
  m_startTime = std::chrono::steady_clock::now();
  m_lastStatsTime = std::chrono::steady_clock::now();

  // Discovery is set up before the broker thread exists, so m_discovery is
  // never written while that thread might read it (SET_CLUSTER handling).
  // Peers dialed this early just retry until the ROUTER binds.
  if (m_discoveryEnabled) {
    const std::uint16_t routerPort = parseTcpPort(bindAddresses);
    if (routerPort == 0) {
      Logger::Log(Logger::Warning, "Discovery enabled but no tcp:// bind address found; auto-mesh disabled");
    } else {
      m_discovery = std::make_unique<BrokerDiscovery>(
          m_clusterName, m_brokerId, routerPort, m_inspectorTcpPort, m_discoveryPort,
          [this](const std::string& uuid, const std::string& address) { addPeer(uuid, address); },
          [this](const std::string& uuid) { removePeer(uuid); });
      m_discovery->start();
    }
  }

  m_brokerThread = std::thread(&Broker::run, this, bindAddresses);
}

void Broker::stop() {
  m_running = false;

  // Stop discovery first so it can't dial or drop peers while we tear down.
  if (m_discovery) {
    m_discovery->stop();
  }

  // Wake any peer worker blocked pushing into the inbound queue; without
  // this, the peer joins below can wait forever on a thread wedged in the
  // message callback once the broker thread is no longer draining.
  m_peerInboundQueue.stop();

  if (m_brokerThread.joinable()) {
    m_brokerThread.join();
  }

  std::unordered_map<std::string, PeerLink> peers;
  {
    std::lock_guard<std::mutex> lock(m_peersMutex);
    peers.swap(m_peers);
  }
  for (auto& [key, peer] : peers) {
    disconnectPeerLink(*peer.worker, m_brokerId);
    peer.worker->stop();
  }
}

void Broker::run(const std::vector<std::string>& addresses) {
  blockHostSignals();

  zmq::socket_t socket(m_context, ZMQ_ROUTER);
  socket.set(zmq::sockopt::linger, 0);
  socket.set(zmq::sockopt::router_mandatory, 1);
  socket.set(zmq::sockopt::maxmsgsize, MAX_MESSAGE_SIZE_BYTES);

  // XPUB is a PUB that also reports who subscribes; see isClientListDue.
  zmq::socket_t inspectorSocket(m_context, ZMQ_XPUB);
  m_tapSubscriptions = 0;
  inspectorSocket.set(zmq::sockopt::linger, 0);
  inspectorSocket.set(zmq::sockopt::maxmsgsize, MAX_MESSAGE_SIZE_BYTES);
  const std::string inspectorConnection = m_inspectorEndpoint;
  if (ipcEndpointIsServed(inspectorConnection)) {
    Logger::Log(Logger::Warning, "Another process is already serving the inspector tap at " + inspectorConnection +
                                     " - taking it over, so that broker's traffic will no longer be visible there. Give each broker its own tap "
                                     "(WISP_INSPECTOR_SOCK) to run several on one host.");
  }
  try {
    inspectorSocket.bind(inspectorConnection);  // The dedicated inspector port
    Logger::Log(Logger::Info, "Inspector socket active on " + inspectorConnection);
  } catch (const zmq::error_t& e) {
    Logger::Log(Logger::Error, "Failed to bind to " + inspectorConnection + ": " + e.what());
  }

  // Optional second tap endpoint for tools elsewhere on the network. Opt-in
  // (see enableRemoteInspector): everything routed, payloads included, is
  // readable by anyone who can reach this port.
  if (m_inspectorTcpPort != 0) {
    const std::string remoteTap = "tcp://*:" + std::to_string(m_inspectorTcpPort);
    try {
      inspectorSocket.bind(remoteTap);
      Logger::Log(Logger::Warning, "Remote inspector tap active on " + remoteTap + " - all broker traffic is readable there");
    } catch (const zmq::error_t& e) {
      Logger::Log(Logger::Error, "Failed to bind the remote inspector tap to " + remoteTap + ": " + e.what());
    }
  }

  // Wake pings from peer workers (see PEER_WAKE_ENDPOINT). The queue itself
  // stays the data path; this socket only interrupts the poll.
  zmq::socket_t peerWakeSocket(m_context, ZMQ_PULL);
  peerWakeSocket.set(zmq::sockopt::linger, 0);
  peerWakeSocket.bind(PEER_WAKE_ENDPOINT);

  std::size_t boundCount = 0;
  for (const auto& addr : addresses) {
    try {
      socket.bind(addr);
      ++boundCount;
      Logger::Log(Logger::Info, "Bound to: " + addr);
    } catch (const zmq::error_t& e) {
      Logger::Log(Logger::Error, "Failed to bind to " + addr + " : " + e.what());
    }
  }

  // A broker that bound nothing keeps running but can never be reached, and
  // its would-be clients silently attach to whatever *other* process holds the
  // port instead - which looks like data loss rather than a misconfiguration.
  // Say so unmistakably.
  if (boundCount == 0 && !addresses.empty()) {
    Logger::Log(Logger::Error, "No endpoints bound (all " + std::to_string(addresses.size()) +
                                   " failed) - this broker is unreachable. Is another process already using the address?");
  }

  auto lastCleanup = std::chrono::steady_clock::now();
  auto lastSettle = lastCleanup;
  auto lastRefresh = lastCleanup;
  std::deque<Envelope> peerBatch;

  // Malformed traffic is counted and reported periodically rather than per
  // message; see LogThrottle.
  std::uint64_t malformedCount = 0;
  LogThrottle malformedThrottle;
  auto noteMalformed = [&](const char* what) {
    ++malformedCount;
    if (malformedThrottle.ready()) {
      Logger::Log(Logger::Warning, std::string(what) + " - dropped (" + std::to_string(malformedCount) + " malformed message(s) since last report)");
      malformedCount = 0;
    }
  };

  // Reused across messages: protobuf's Clear() keeps the string fields' heap
  // buffers, so parsing into the same object is allocation-free after warmup
  // (a fresh header per message costs ~1us more per parse).
  broker::MessageHeader header;

  while (m_running) {
    // Poll for local clients and peer wake pings
    zmq::pollitem_t items[] = {
        {socket.handle(), 0, ZMQ_POLLIN, 0},
        {peerWakeSocket.handle(), 0, ZMQ_POLLIN, 0},
    };
    // Idle tick only: client traffic and peer pings wake the poll via the
    // sockets above, so this just paces the stats (1 s) and cleanup (2 s)
    // schedules below.
    zmq::poll(items, 2, std::chrono::milliseconds(100));

    if (items[0].revents & ZMQ_POLLIN) {
      // Drain the socket rather than taking one message per poll wakeup; the
      // cap bounds time spent here so cleanup and stats still run under load.
      for (int drained = 0; drained < MaxMessagesPerWake; drained++) {
        zmq::message_t identity;
        if (!socket.recv(identity, zmq::recv_flags::dontwait)) {
          break;
        }
        if (!socket.get(zmq::sockopt::rcvmore)) {
          noteMalformed("Single-part message on the ROUTER socket");
          continue;
        }
        // Identity consumed; next is the header frame, then an optional
        // payload frame kept as a zmq message so recipients can share its
        // bytes without copying (the broker never parses the payload).
        zmq::message_t headerFrame;
        if (!socket.recv(headerFrame, zmq::recv_flags::none)) {
          continue;
        }
        if (!Wire::decodeHeaderFrame(headerFrame.data(), headerFrame.size(), header)) {
          noteMalformed("Undecodable header frame");
          Wire::drainMultipart(socket);  // unknown format byte or a bad header
          continue;
        }
        zmq::message_t payload;
        if (socket.get(zmq::sockopt::rcvmore)) {
          (void)socket.recv(payload, zmq::recv_flags::none);
          Wire::drainMultipart(socket);  // anything past the payload frame is garbage
        }

        // Stats
        m_totalMessages++;
        m_msgsInterval++;
        m_bytesInterval += headerFrame.size() + payload.size();

        processMessage(socket, inspectorSocket, header, payload, identity.to_string(), false);
      }
    }

    // Clear pending wake pings; the unconditional queue drain below picks up
    // the data they announced (and anything pushed before the ping arrived).
    if (items[1].revents & ZMQ_POLLIN) {
      zmq::message_t ping;
      while (peerWakeSocket.recv(ping, zmq::recv_flags::dontwait)) {
      }
    }

    // Poll for peer messages, drained in one lock acquisition. The queue hands
    // over payloads as strings; wrap each in a zmq message once so the shared
    // fan-out path applies.
    m_peerInboundQueue.drainTo(peerBatch);
    // After the drain and before the processing: whatever interest came ahead
    // of these messages is then in place for them.
    applyLinkNews(socket);
    for (Envelope& peerEnv : peerBatch) {
      zmq::message_t peerPayload(peerEnv.payload.data(), peerEnv.payload.size());
      processMessage(socket, inspectorSocket, peerEnv.header, peerPayload, "PEER", true);
    }

    auto now = std::chrono::steady_clock::now();

    // Cleanup zombies, at most MaxRemovalsPerSweep of them - whatever is left
    // over goes in the next sweep.
    if (now - lastCleanup > m_cleanupInterval) {
      int removed = 0;
      for (auto it = m_clients.begin(); it != m_clients.end() && removed < MaxRemovalsPerSweep;) {
        auto elapsed = now - it->second.lastSeen;

        if (elapsed > m_clientTimeout) {
          auto nextIt = std::next(it);
          removeClient(it->first, "Timeout / Zombie");
          ++removed;
          it = nextIt;  // Reset iterator safely after erasing
        } else {
          ++it;
        }
      }
      lastCleanup = now;
    }

    if (now - lastRefresh > InterestRefreshInterval) {
      for (auto& [clientId, link] : m_inboundLinks) {
        link.needsSnapshot = true;
      }
      lastRefresh = now;
    }
    if (now - lastSettle > InterestSettleInterval) {
      settleInterest(socket);
      lastSettle = now;
    }

    // Broadcast stats
    if (now - m_lastStatsTime > std::chrono::seconds(1)) {
      broadcastStats(socket, inspectorSocket);
      m_lastStatsTime = now;
      m_msgsInterval = 0;
      m_bytesInterval = 0;
    }
  }
}

void Broker::processMessage(zmq::socket_t& socket,
                               zmq::socket_t& inspectorSocket,
                               broker::MessageHeader& header,
                               zmq::message_t& payload,
                               const std::string& senderId,
                               bool isFromPeer) {
  // Ahead of the dedup, or a message refused here would also be refused when it
  // arrives by a route that still counts.
  if (!isFromPeer && refuseUnlinked(socket, header, senderId)) {
    return;
  }

  // Stamp identity up front (fresh messages only; forwarded ones keep their
  // origin uuid, which loop detection relies on) so the header is final before
  // we serialize it exactly once - reused by the inspector tap here and by
  // every recipient in the delivery loop below.
  if (header.message_uuid().empty()) {
    header.set_message_uuid(generateBinaryUUID());
    header.set_origin_broker_id(m_brokerId);
  }
  const std::string headerBytes = Wire::encodeHeader(header);

  // Peer traffic bypasses the client-socket drain where local messages are
  // counted; count it here so the stats cover everything received.
  if (isFromPeer) {
    m_totalMessages++;
    m_msgsInterval++;
    m_bytesInterval += headerBytes.size() + payload.size();
  }

  // Loop protection, checked before the tap: a message flooded into the mesh
  // comes back from every peer link, and those echoes are dropped here - so
  // the inspector shows each message once, as routed, not once per echo.
  // Reserved keys skip the check so heartbeat/control chatter can't churn the
  // dedup windows.
  const bool isReserved = Keys::isReservedKey(header.handler_key());
  if (!isReserved && isDuplicate(header.message_uuid())) {
    return;
  }

  // The inspector sees every routed message, control included. Forward the
  // header and payload frames verbatim - the broker never parses the payload.
  Wire::sendFrames(inspectorSocket, headerBytes, payload);

  // Session bookkeeping and control keys apply to local clients only; a peer's
  // traffic goes straight to the routing path below.
  if (!isFromPeer && handleClientMessage(socket, header, payload, senderId)) {
    return;
  }

  // The __KEY__ namespace is reserved for control messages. Reaching this
  // point means the dispatch above did not recognize the key - a message from
  // a newer (or misbehaving) node - so drop it rather than route it into
  // subscribers and peers as application traffic.
  if (isReserved) {
    return;
  }

  deliverToSubscribers(socket, header, headerBytes, payload, senderId, isFromPeer);
  forwardToPeers(header.topic(), headerBytes, payload);
}

bool Broker::handleClientMessage(zmq::socket_t& socket, const broker::MessageHeader& header, zmq::message_t& payload, const std::string& senderId) {
  const std::string& key = header.handler_key();

  if (key == Keys::DISCONNECT) {
    removeClient(senderId, "Disconnect");
    return true;
  }

  const bool newClient = (m_clients.find(senderId) == m_clients.end());
  ClientState& client = m_clients[senderId];
  client.lastSeen = std::chrono::steady_clock::now();

  if (newClient) {
    if (key == Keys::CONNECT) {
      // A fresh session leading with CONNECT, as the protocol prescribes:
      // register it silently - the client sends its subscriptions itself.
      Logger::Log(Logger::Info, "New client: " + senderId);
    } else {
      // An identity we don't know that thinks it has a session: the broker
      // restarted, or the client was timed out. Ask it to rebuild via
      // RESET. The triggering message is still processed normally -
      // nothing is sacrificed (a publish still routes).
      Logger::Log(Logger::Info, "Unknown session from " + senderId + ". Requesting subscription reset");
      Wire::sendTo(socket, senderId, Wire::encodeHeader(Wire::makeControlHeader(Keys::RESET, m_brokerId)), std::string());
    }
  }

  const bool isLink = isPeerLinkId(senderId);
  if (isLink && (newClient || key == Keys::CONNECT)) {
    greetInboundLink(socket, senderId);
  }

  if (key == Keys::CONNECT || key == Keys::HEARTBEAT) {
    // Just keep-alive, already handled by updating 'lastSeen' above
    if (key == Keys::HEARTBEAT) {
      // Named, so the client can tell this broker's own traffic from what the
      // mesh carried in (see Origin).
      Wire::sendTo(socket, senderId, Wire::encodeHeader(Wire::makeControlHeader(Keys::HEARTBEAT_ACK, m_brokerId)), std::string());
    }
    return true;
  }

  if (key == Keys::SUBSCRIBE) {
    if (header.topic().empty()) {
      // "" was the wildcard before Keys::WILDCARD_TOPIC ("*") replaced it;
      // reject it loudly so a stale client fails visibly instead of
      // subscribing to nothing.
      Logger::Log(Logger::Warning,
                  "Client " + senderId + " sent SUBSCRIBE with an empty topic - use \"" + std::string(Keys::WILDCARD_TOPIC) + "\" for the wildcard");
    } else if (header.topic().size() > MAX_TOPIC_LENGTH_BYTES) {
      noteRejectedSubscription(senderId, "topic is " + std::to_string(header.topic().size()) + " bytes, over the " +
                                             std::to_string(MAX_TOPIC_LENGTH_BYTES) + "-byte limit");
    } else if (!canSubscribe(senderId, header.topic())) {
      noteRejectedSubscription(senderId, "already at the " + std::to_string(MAX_SUBSCRIPTIONS_PER_CLIENT) + "-subscription limit");
    } else {
      // The payload carries the subscription's Origin scope; an absent one
      // means both, which is what every client sent before scopes existed.
      const Origin scope = decodeSubscribeScope(payload.data<char>(), payload.size());
      bool changed = m_subscriptions.subscribe(senderId, header.topic(), scope);
      if (changed) {
        Logger::Log(Logger::Debug, "Client " + senderId + " Subscribed to " + header.topic());
      }
      if (isLink) {
        int& distance = m_inboundLinks[senderId].edge.heard[header.topic()];
        const int reported = Interest::distanceFromSubscribe(payload.data<char>(), payload.size());
        changed = changed || distance != reported;
        distance = reported;
      }
      if (changed) {
        noteInterest(socket, header.topic());
      }
    }
    return true;
  }

  if (key == Keys::UNSUBSCRIBE) {
    if (m_subscriptions.unsubscribe(senderId, header.topic())) {
      Logger::Log(Logger::Debug, "Client " + senderId + " Unsubscribed from " + header.topic());
      if (isLink) {
        m_inboundLinks[senderId].edge.heard.erase(header.topic());
      }
      noteInterest(socket, header.topic());
    }
    return true;
  }

  if (key == Keys::SET_CLUSTER) {
    // The payload carries the new cluster name (see Keys::SET_CLUSTER).
    const std::string newCluster(payload.data<char>(), payload.size());
    if (!Beacon::isValidClusterName(newCluster)) {
      Logger::Log(Logger::Warning, "SET_CLUSTER from " + senderId + " rejected: name must be 1-64 chars without '|'");
    } else if (!m_discovery) {
      Logger::Log(Logger::Warning, "SET_CLUSTER from " + senderId + " ignored: discovery is not active");
    } else if (newCluster != m_clusterName) {
      Logger::Log(Logger::Info, "Switching cluster '" + m_clusterName + "' -> '" + newCluster + "' (requested by " + senderId + ")");
      const std::string previousCluster = m_clusterName;
      m_clusterName = newCluster;
      // Links this broker dialed are dropped by discovery; the ones dialed by
      // others have to be told, or they keep sending across the boundary.
      unlinkInboundPeers(socket, previousCluster);
      m_discovery->setCluster(newCluster);
    }
    return true;  // Never broadcast; the swap is local to this broker
  }

  return false;
}

void Broker::deliverToSubscribers(zmq::socket_t& socket, const broker::MessageHeader& header, const std::string& headerBytes, zmq::message_t& payload,
                                     const std::string& senderId, bool isFromPeer) {
  const std::vector<Subscriber>* exactSubs = m_subscriptions.subscribersOf(header.topic());

  // A "*" subscription is the wildcard: it receives every topic.
  static const std::string wildcardTopic{Keys::WILDCARD_TOPIC};
  const std::vector<Subscriber>* wildcardSubs = header.topic() == wildcardTopic ? nullptr : m_subscriptions.subscribersOf(wildcardTopic);

  if (!exactSubs && !wildcardSubs) {
    return;
  }

  // A message crosses a peer link whichever end dialed it: one this broker
  // dialed sets isFromPeer, while a peer that dialed in looks like a client.
  const bool isLocal = !isFromPeer && !isPeerLinkId(senderId);

  // Whether this client's exact subscription already took this message. Asked
  // of the registry's per-client map rather than by searching exactSubs, which
  // would cost exact x wildcard comparisons per message.
  auto servedByExact = [&](const std::string& clientId) {
    if (!exactSubs) {
      return false;
    }
    const std::map<std::string, Origin>* held = m_subscriptions.subscriptionsOf(clientId);
    if (!held) {
      return false;
    }
    auto it = held->find(header.topic());
    return it != held->end() && scopeAccepts(it->second, isLocal);
  };

  auto deliver = [&](const Subscriber& subscriber) {
    // Don't echo back to sender if it's a local client
    if (!isFromPeer && subscriber.clientId == senderId) {
      return;
    }

    if (!scopeAccepts(subscriber.scope, isLocal)) {
      return;
    }

    // Verify client is still connected (safety check)
    if (m_clients.find(subscriber.clientId) == m_clients.end()) {
      return;
    }

    if (!Wire::sendTo(socket, subscriber.clientId, headerBytes, payload)) {
      noteDroppedTo(subscriber.clientId);
    }
  };

  if (exactSubs) {
    for (const auto& subscriber : *exactSubs) {
      deliver(subscriber);
    }
  }

  if (wildcardSubs) {
    for (const auto& subscriber : *wildcardSubs) {
      // Skip clients already served by their exact subscription - but only
      // where that subscription accepted this message, or a client holding a
      // local-only exact subscription alongside a wildcard would lose the mesh
      // traffic its wildcard asked for.
      if (servedByExact(subscriber.clientId)) {
        continue;
      }
      deliver(subscriber);
    }
  }
}

void Broker::forwardToPeers(const std::string& topic, const std::string& headerBytes, zmq::message_t& payload) {
  static const std::string wildcardTopic{Keys::WILDCARD_TOPIC};

  // Encoded once and shared by every link: one payload materialization and no
  // header re-encoding, so an extra peer costs a refcount bump. Not at all when
  // no link wants the message.
  Wire::WireMessagePtr fwd;

  std::lock_guard<std::mutex> lock(m_peersMutex);
  for (auto& [key, peer] : m_peers) {
    if (peer.edge.advertises && peer.edge.heard.count(topic) == 0 && peer.edge.heard.count(wildcardTopic) == 0) {
      continue;
    }
    if (!fwd) {
      fwd = Wire::makeWireMessage(headerBytes, std::string(payload.data<char>(), payload.size()));
    }
    if (!peer.worker->writeEncoded(fwd)) {
      notePeerDrop(key);
    }
  }
}

// A peer link refuses forwarded traffic once its queue is full: the link is
// down, or the remote is slower than this broker routes. Waiting instead would
// stall every client this broker serves (see ZmqWorker::writeEncoded), so the
// message goes - counted, because a mesh losing traffic is otherwise invisible.
void Broker::notePeerDrop(const std::string& peerKey) {
  m_totalDropped++;
  if (!m_peerDropThrottle.ready()) {
    return;
  }
  Logger::Log(Logger::Warning, "Peer link '" + peerKey + "' is not keeping up - forwarded messages are being dropped (" +
                                   std::to_string(m_totalDropped) + " drops broker-wide since startup)");
}

bool Broker::canSubscribe(const std::string& clientId, const std::string& topic) const {
  const std::map<std::string, Origin>* topics = m_subscriptions.subscriptionsOf(clientId);
  if (!topics || topics->count(topic) > 0) {
    return true;
  }
  return topics->size() < MAX_SUBSCRIPTIONS_PER_CLIENT;
}

void Broker::noteRejectedSubscription(const std::string& clientId, const std::string& reason) {
  m_rejectedSubscriptions++;
  if (!m_subRejectThrottle.ready()) {
    return;
  }
  Logger::Log(Logger::Warning, "Rejected SUBSCRIBE from " + clientId + ": " + reason + " (" + std::to_string(m_rejectedSubscriptions) +
                                   " rejected since startup)");
}

void Broker::noteDroppedTo(const std::string& clientId) {
  auto it = m_clients.find(clientId);
  if (it != m_clients.end()) {
    it->second.droppedMessages++;
  }
  m_totalDropped++;
}

bool Broker::isDuplicate(const std::string& uuid) {
  MessageId id = messageIdFrom(uuid);
  if (id.hi == 0 && id.lo == 0) {
    id.lo = 1;  // {0,0} is MessageIdSet's empty-slot sentinel; remap the 2^-128 collision
  }

  if (m_seenCurrent.contains(id) || m_seenPrevious.contains(id)) {
    return true;
  }
  m_seenCurrent.insert(id);

  // Rotate the windows once the current one is full; the previous window is
  // forgotten wholesale, so no per-message eviction is ever needed.
  if (m_seenCurrent.size() >= MaxHistorySize) {
    std::swap(m_seenCurrent, m_seenPrevious);
    m_seenCurrent.clear();
  }
  return false;
}

bool Broker::isClientListDue(zmq::socket_t& inspectorSocket, std::chrono::steady_clock::time_point now) {
  const bool wasAttached = m_tapSubscriptions > 0;
  zmq::message_t change;
  while (inspectorSocket.recv(change, zmq::recv_flags::dontwait)) {
    // One byte, 1 to subscribe or 0 to unsubscribe, then the prefix. Anything
    // else is data a peer has no business sending here.
    const int kind = change.size() > 0 ? *change.data<unsigned char>() : -1;
    if (kind == 1) {
      m_tapSubscriptions++;
    } else if (kind == 0 && m_tapSubscriptions > 0) {
      m_tapSubscriptions--;
    }
  }

  bool isDue = m_subscriptions.subscribersOf(Keys::SYS_STATS) != nullptr;
  if (m_tapSubscriptions > 0 && (!wasAttached || now - m_lastClientListTime >= TapClientListInterval)) {
    isDue = true;
  }
  if (isDue) {
    m_lastClientListTime = now;
  }
  return isDue;
}

void Broker::broadcastStats(zmq::socket_t& socket, zmq::socket_t& inspectorSocket) {
  const auto now = std::chrono::steady_clock::now();
  auto uptime = std::chrono::duration_cast<std::chrono::seconds>(now - m_startTime).count();

  // The interval is nominally 1 s but actually 1.0-1.1 s (paced by the poll
  // timeout), so scale the rates by the real elapsed time.
  const double intervalSec = std::max(std::chrono::duration<double>(now - m_lastStatsTime).count(), 0.001);
  const double msgsSec = static_cast<double>(m_msgsInterval) / intervalSec;
  const double kbSec = static_cast<double>(m_bytesInterval) / 1024.0 / intervalSec;

  size_t peersCount = 0;
  {
    std::lock_guard<std::mutex> lock(m_peersMutex);
    peersCount = m_peers.size();
  }

  broker::SystemStats stats;
  stats.set_broker_id(m_brokerId);
  stats.set_clients_count(m_clients.size());
  stats.set_peers_count(peersCount);
  stats.set_msgs_per_sec(static_cast<int>(msgsSec + 0.5));
  stats.set_kb_per_sec(kbSec);
  stats.set_total_msgs(m_totalMessages);
  stats.set_uptime_sec(uptime);
  stats.set_cluster(m_clusterName);  // empty when discovery is disabled
  stats.set_total_dropped(m_totalDropped);
  stats.set_total_rejected_subs(m_rejectedSubscriptions);

  if (isClientListDue(inspectorSocket, now)) {
    for (const auto& entry : m_clients) {
      broker::ClientInfo* clientInfo = stats.add_connected_clients();
      clientInfo->set_id(entry.first);
      clientInfo->set_dropped_messages(entry.second.droppedMessages);

      if (const auto* topics = m_subscriptions.subscriptionsOf(entry.first)) {
        clientInfo->set_subscription_count(static_cast<std::uint32_t>(topics->size()));
        std::size_t listed = 0;
        for (const auto& subscription : *topics) {
          if (listed++ >= MaxListedSubscriptions) {
            break;
          }
          clientInfo->add_subscriptions(subscription.first);
        }
      }
    }
  }

  const broker::MessageHeader header = Wire::makeControlHeader(Keys::SYS_STATS, "BROKER_SYSTEM", Keys::SYS_STATS);

  // Packed into an Any so subscribing clients decode it through the same path as
  // any other protobuf payload (ConnectionManager's tryUnpack).
  google::protobuf::Any any;
  any.PackFrom(stats);
  const std::string payload = any.SerializeAsString();
  const std::string headerBytes = Wire::encodeHeader(header);

  Wire::sendFrames(inspectorSocket, headerBytes, payload);

  // Exact-match subscribers only, unlike processMessage's exact+wildcard
  // union: wildcard subscribers include peer links, and per-broker stats must
  // not flood the mesh every second. The cost is that a local wildcard
  // subscriber misses stats too - subscribe to SYS_STATS explicitly to get them.
  if (const auto* subs = m_subscriptions.subscribersOf(Keys::SYS_STATS)) {
    for (const auto& subscriber : *subs) {
      // This broker's own report, so a subscriber that asked for mesh traffic
      // alone is not one of its recipients.
      if (!scopeAccepts(subscriber.scope, true)) {
        continue;
      }
      if (!Wire::sendTo(socket, subscriber.clientId, headerBytes, payload)) {
        noteDroppedTo(subscriber.clientId);
      }
    }
  }
}

void Broker::connectToPeer(const std::string& peerAddress) {
  // Manual peering keys the link by its address.
  addPeer(peerAddress, peerAddress);
}

void Broker::disconnectFromPeer(const std::string& peerAddress) {
  // Keyed by address, as connectToPeer added it.
  removePeer(peerAddress);
}

void Broker::enableDiscovery(const std::string& clusterName, std::uint16_t discoveryPort) {
  // Same rule SET_CLUSTER enforces; an invalid name here (e.g. from the
  // WISP_CLUSTER environment) would silently break this broker's own beacons.
  if (!Beacon::isValidClusterName(clusterName)) {
    Logger::Log(Logger::Warning, "Discovery not enabled: cluster name must be 1-64 chars without '|'");
    return;
  }
  m_discoveryEnabled = true;
  m_clusterName = clusterName;
  m_discoveryPort = discoveryPort;
}

void Broker::enableRemoteInspector(std::uint16_t port) {
  m_inspectorTcpPort = port;
}

void Broker::setInspectorEndpoint(const std::string& endpoint) {
  if (!endpoint.empty()) {
    m_inspectorEndpoint = endpoint;
  }
}

void Broker::addPeer(const std::string& key, const std::string& peerAddress) {
  ConnectionConfig config;
  config.address = peerAddress;
  config.clientId = Detail::peerLinkId(m_brokerId, key);

  // A peer link is a thread plus two zmq sockets and a context; constructing or
  // starting one throws when the process is out of descriptors or threads.
  // Discovery drives this from beacon traffic, so an unguarded throw here would
  // ride up through the discovery thread and terminate the process. Log and
  // skip the peer instead - the broker keeps serving everyone it already has.
  try {
    auto worker = std::make_unique<ZmqWorker>(config, nullptr, nullptr);

    // Owned by the callback and used only on the worker thread (worker->start()
    // provides the hand-off barrier zmq requires for socket migration).
    auto wakeSocket = std::make_shared<zmq::socket_t>(m_context, ZMQ_PUSH);
    wakeSocket->set(zmq::sockopt::linger, 0);
    wakeSocket->connect(PEER_WAKE_ENDPOINT);

    // `mutable` so the throttle below can be updated; one instance per link, and
    // a link's callback only ever runs on its own worker thread.
    auto inbox = std::make_shared<LinkInbox>();
    worker->setMessageCallback([this, linkId = config.clientId, wakeSocket, inbox, dropThrottle = LogThrottle()](const Envelope& env) mutable {
      const auto wakeBroker = [&wakeSocket] {
        zmq::message_t ping;
        (void)wakeSocket->send(ping, zmq::send_flags::dontwait);
      };

      // All three are left for the broker thread, which owns the interest state.

      /* The remote has left the cluster, so nothing is wanted there. The link
         stays up: discovery retires it once the beacons stop, and a remote that
         comes back sends a RESET, which starts the session afresh. */
      if (env.header.handler_key() == Keys::UNLINK) {
        Logger::Log(Logger::Info, "Peer link '" + linkId + "' was told to unlink; no longer forwarding to it");
        inbox->noteInterest(env.header.sender_id(), Interest::Kind::Snapshot, {});
        m_linkNews = true;
        wakeBroker();
        return;
      }

      if (env.header.handler_key() == Keys::RESET) {
        inbox->noteReset(env.header.sender_id());
        m_linkNews = true;
        wakeBroker();
        return;
      }

      if (env.header.handler_key() == Keys::INTEREST) {
        Interest::Kind kind;
        InterestMap topics;
        if (Interest::decode(env.payload, kind, topics)) {
          inbox->noteInterest(env.header.sender_id(), kind, std::move(topics));
          m_linkNews = true;
          wakeBroker();
        }
        return;
      }

      /* Bounded, never an unbounded wait.

         This runs on the peer worker's thread and the broker thread is the only
         drainer - and that same broker thread joins this worker in removePeer()
         when a SET_CLUSTER swap drops every dialed link. Waiting here without a
         bound deadlocks the two against each other: the broker waits for the
         worker to exit, the worker waits for the broker to drain. The wait
         rides out a burst; past it the message is dropped, as best-effort
         delivery does everywhere else in the stack. */
      bool wasEmpty = false;
      if (!m_peerInboundQueue.push(env, PEER_INBOUND_WAIT, wasEmpty)) {
        if (dropThrottle.ready()) {
          Logger::Log(Logger::Warning, "Peer link '" + linkId + "' is delivering faster than this broker routes - inbound messages are being dropped");
        }
        return;
      }

      // Ping the broker poll awake only when the queue was empty - a non-empty
      // queue means a wakeup is already pending. A refused send is also fine:
      // the broker isn't polling yet and its poll-timeout drain still delivers.
      if (wasEmpty) {
        wakeBroker();
      }
    });

    {
      std::lock_guard<std::mutex> lock(m_peersMutex);
      if (m_peers.count(key)) {
        return;  // already linked; the unstarted worker is discarded here
      }
      // The same broker can be reached under two keys - dialed manually by
      // address, then discovered by uuid. Both would deliver the same traffic,
      // which the remote's dedup would discard, so keep only the first link.
      // This matches on the address string, so it catches the identical-address
      // case but not the same broker reached under two *different* addresses
      // (a WISP_PEERS hostname vs the IP discovery derives from its beacon).
      // That leaves a harmless duplicate link - deduplicated at both ends -
      // rather than being closed; deduping it would need the remote's broker id
      // over the link, which the peer protocol does not carry.
      for (const auto& [existingKey, existing] : m_peers) {
        if (existing.address == peerAddress) {
          Logger::Log(Logger::Info, "Already linked to " + peerAddress + " under key " + existingKey + "; ignoring the duplicate link");
          return;
        }
      }
      worker->start();
      PeerLink peer;
      peer.address = peerAddress;
      peer.linkId = config.clientId;
      peer.worker = std::move(worker);
      peer.inbox = inbox;
      m_peers.emplace(key, std::move(peer));
    }
    // The broker thread subscribes the link: it alone knows what is wanted, so
    // no subscription can slip between reading that and the link existing.
    m_linkNews = true;
    Logger::Log(Logger::Info, "Connected to Peer: " + peerAddress);
  } catch (const std::exception& e) {
    Logger::Log(Logger::Error, "Could not open a peer link to " + peerAddress + ": " + e.what() +
                                   " - out of file descriptors or threads? Skipping this peer.");
  }
}

void Broker::removePeer(const std::string& key) {
  std::unique_ptr<ZmqWorker> worker;
  {
    std::lock_guard<std::mutex> lock(m_peersMutex);
    auto it = m_peers.find(key);
    if (it == m_peers.end()) {
      return;
    }
    worker = std::move(it->second.worker);
    for (const auto& entry : it->second.edge.heard) {
      m_unsettledTopics.insert(entry.first);
    }
    m_peers.erase(it);
  }
  // Join the worker thread outside the lock so forwarding isn't stalled.
  disconnectPeerLink(*worker, m_brokerId);
  worker->stop();
  Logger::Log(Logger::Info, "Dropped peer: " + key);
}

void Broker::removeClient(std::string clientId, const std::string& reason) {
  Logger::Log(Logger::Info, "Removing Client: " + clientId + " (" + reason + ")");

  // Whatever it held may no longer be wanted by anyone.
  if (const std::map<std::string, Origin>* held = m_subscriptions.subscriptionsOf(clientId)) {
    std::lock_guard<std::mutex> lock(m_peersMutex);
    for (const auto& entry : *held) {
      m_unsettledTopics.insert(entry.first);
    }
  }

  m_subscriptions.removeClient(clientId);
  m_inboundLinks.erase(clientId);
  m_clients.erase(clientId);
}

void Broker::unlinkInboundPeers(zmq::socket_t& socket, const std::string& leftCluster) {
  // Links left behind in the cluster now being joined may resume: with no
  // session here, their next heartbeat draws the RESET that restarts them.
  for (auto it = m_unlinkedPeers.begin(); it != m_unlinkedPeers.end();) {
    it = it->second == m_clusterName ? m_unlinkedPeers.erase(it) : std::next(it);
  }

  // Collected first: removing a client mutates the very map being walked.
  std::vector<std::string> inboundLinks;
  for (const auto& [clientId, state] : m_clients) {
    if (isPeerLinkId(clientId)) {
      inboundLinks.push_back(clientId);
    }
  }

  const std::string unlinkFrame = Wire::encodeHeader(Wire::makeControlHeader(Keys::UNLINK, m_brokerId));
  for (const std::string& clientId : inboundLinks) {
    (void)Wire::sendTo(socket, clientId, unlinkFrame, std::string());
    // Forgotten here as well, so nothing more is delivered to a link that is
    // about to go away even if the remote is too old to understand __UNLINK__.
    removeClient(clientId, "cluster swap");
    m_unlinkedPeers[clientId] = leftCluster;
  }
  if (!inboundLinks.empty()) {
    Logger::Log(Logger::Info, "Told " + std::to_string(inboundLinks.size()) + " inbound peer link(s) to unlink after the cluster swap");
  }
}

bool Broker::refuseUnlinked(zmq::socket_t& socket, const broker::MessageHeader& header, const std::string& senderId) {
  auto it = m_unlinkedPeers.find(senderId);
  if (it == m_unlinkedPeers.end()) {
    return false;
  }

  // CONNECT is only sent by a link that was just dialed, so the remote wants
  // this broker as it is now. DISCONNECT means the old link is gone.
  const std::string& key = header.handler_key();
  if (key == Keys::CONNECT || key == Keys::DISCONNECT) {
    m_unlinkedPeers.erase(it);
    return false;
  }

  // Answered so the remote does not report a broker that is up as lost.
  if (key == Keys::HEARTBEAT) {
    Wire::sendTo(socket, senderId, Wire::encodeHeader(Wire::makeControlHeader(Keys::HEARTBEAT_ACK, m_brokerId)), std::string());
  }
  return true;
}

int Broker::interestDistance(const std::string& topic, const std::string& exceptTag) const {
  int nearest = 0;
  const auto consider = [&nearest](int distance) {
    if (distance <= MAX_INTEREST_DISTANCE && isCloser(distance, nearest)) {
      nearest = distance;
    }
  };

  if (const std::vector<Subscriber>* subscribers = m_subscriptions.subscribersOf(topic)) {
    for (const Subscriber& subscriber : *subscribers) {
      if (!scopeAccepts(subscriber.scope, false)) {
        continue;
      }
      if (!isPeerLinkId(subscriber.clientId)) {
        return 1;  // a client of this broker; nothing is nearer
      }
      auto link = m_inboundLinks.find(subscriber.clientId);
      if (link != m_inboundLinks.end() && link->second.edge.remoteTag != exceptTag) {
        consider(std::max(distanceIn(link->second.edge.heard, topic), 1) + 1);
      }
    }
  }

  for (const auto& [key, peer] : m_peers) {
    const int heard = distanceIn(peer.edge.heard, topic);
    if (heard != 0 && peer.edge.remoteTag != exceptTag) {
      consider(heard + 1);
    }
  }
  return nearest;
}

void Broker::noteInterest(zmq::socket_t& socket, const std::string& topic) {
  if (!isPropagatableTopic(topic)) {
    return;
  }

  std::lock_guard<std::mutex> lock(m_peersMutex);
  bool settled = true;
  for (auto& [key, peer] : m_peers) {
    settled = updateDialed(peer, topic, false) && settled;
  }
  for (auto& [clientId, link] : m_inboundLinks) {
    settled = updateInbound(socket, clientId, link, topic, false) && settled;
  }
  if (!settled) {
    m_unsettledTopics.insert(topic);
  }
}

void Broker::settleInterest(zmq::socket_t& socket) {
  std::lock_guard<std::mutex> lock(m_peersMutex);

  std::set<std::string> topics;
  topics.swap(m_unsettledTopics);
  for (const std::string& topic : topics) {
    if (!isPropagatableTopic(topic)) {
      continue;
    }
    bool settled = true;
    for (auto& [key, peer] : m_peers) {
      settled = updateDialed(peer, topic, true) && settled;
    }
    for (auto& [clientId, link] : m_inboundLinks) {
      settled = updateInbound(socket, clientId, link, topic, true) && settled;
    }
    if (!settled) {
      m_unsettledTopics.insert(topic);
    }
  }

  for (auto& [key, peer] : m_peers) {
    if (peer.edge.saturated && peer.edge.told.size() <= MaxInterestTopics / 2) {
      tellDialedEverything(peer);
    }
  }
  for (auto& [clientId, link] : m_inboundLinks) {
    if (link.needsSnapshot) {
      sendSnapshot(socket, clientId, link);
    }
  }
}

bool Broker::updateDialed(PeerLink& peer, const std::string& topic, bool settling) {
  if (peer.isNew) {
    return true;  // about to be told everything
  }

  InterestEdge& edge = peer.edge;
  const int distance = interestDistance(topic, edge.remoteTag);
  const int known = distanceIn(edge.told, topic);
  if (distance == known) {
    return true;
  }
  if (!settling && !isCloser(distance, known)) {
    return false;
  }

  const bool isWildcard = topic == Keys::WILDCARD_TOPIC;
  if (distance == 0) {
    // While saturated the link needs its wildcard whoever else wanted one.
    if (!(isWildcard && edge.saturated) && !unsubscribeLink(peer, topic)) {
      return false;
    }
    edge.told.erase(topic);
    return true;
  }

  if (!edge.saturated && !subscribeLink(peer, topic, distance)) {
    return false;
  }
  edge.told[topic] = distance;
  if (!edge.saturated && edge.told.size() > MaxInterestTopics) {
    Logger::Log(Logger::Info, "Peer link to " + peer.address + " passed " + std::to_string(MaxInterestTopics) + " topics; it now takes everything");
    edge.saturated = subscribeLink(peer, Keys::WILDCARD_TOPIC, 1);
  }
  return true;
}

bool Broker::updateInbound(zmq::socket_t& socket, const std::string& clientId, InboundLink& link, const std::string& topic, bool settling) {
  InterestEdge& edge = link.edge;
  const int distance = interestDistance(topic, edge.remoteTag);
  const int known = distanceIn(edge.told, topic);
  if (distance == known) {
    return true;
  }

  if (isCloser(distance, known)) {
    edge.told[topic] = distance;
    // Past the limit, or with a snapshot already owed, that says it instead.
    if (edge.saturated || link.needsSnapshot) {
      return true;
    }
    if (edge.told.size() > MaxInterestTopics) {
      sendSnapshot(socket, clientId, link);
      return true;
    }
    const std::string header = Wire::encodeHeader(Wire::makeControlHeader(Keys::INTEREST, m_brokerId));
    link.needsSnapshot = !Wire::sendTo(socket, clientId, header, Interest::encode(Interest::Kind::Addition, {{topic, distance}}));
    return true;
  }

  if (!settling) {
    return false;
  }
  if (distance == 0) {
    edge.told.erase(topic);
  } else {
    edge.told[topic] = distance;
  }
  link.needsSnapshot = true;
  return true;
}

void Broker::rebuildTold(InterestEdge& edge) const {
  edge.told.clear();
  const auto add = [&](const std::string& topic) {
    if (!isPropagatableTopic(topic)) {
      return;
    }
    const int distance = interestDistance(topic, edge.remoteTag);
    if (distance != 0) {
      edge.told[topic] = distance;
    }
  };

  m_subscriptions.forEachTopic(add);
  for (const auto& [key, peer] : m_peers) {
    for (const auto& entry : peer.edge.heard) {
      add(entry.first);
    }
  }
}

void Broker::tellDialedEverything(PeerLink& peer) {
  InterestEdge& edge = peer.edge;
  const bool wasSaturated = edge.saturated;
  edge.saturated = edge.told.size() > MaxInterestTopics;
  if (edge.saturated) {
    (void)subscribeLink(peer, Keys::WILDCARD_TOPIC, 1);
    return;
  }

  for (const auto& [topic, distance] : edge.told) {
    (void)subscribeLink(peer, topic, distance);
  }
  // Last, so there is no moment at which a wanted topic is not covered.
  if (wasSaturated && edge.told.count(Keys::WILDCARD_TOPIC) == 0) {
    (void)unsubscribeLink(peer, Keys::WILDCARD_TOPIC);
  }
}

void Broker::sendSnapshot(zmq::socket_t& socket, const std::string& clientId, InboundLink& link) {
  // The lower bar for leaving saturation keeps a count near the limit from
  // flapping between the two.
  const std::size_t limit = link.edge.saturated ? MaxInterestTopics / 2 : MaxInterestTopics;
  link.edge.saturated = link.edge.told.size() > limit;

  const InterestMap everything{{Keys::WILDCARD_TOPIC, 1}};
  const std::string payload = Interest::encode(Interest::Kind::Snapshot, link.edge.saturated ? everything : link.edge.told);
  const std::string header = Wire::encodeHeader(Wire::makeControlHeader(Keys::INTEREST, m_brokerId));
  link.needsSnapshot = !Wire::sendTo(socket, clientId, header, payload);
}

void Broker::greetInboundLink(zmq::socket_t& socket, const std::string& clientId) {
  std::lock_guard<std::mutex> lock(m_peersMutex);
  InboundLink& link = m_inboundLinks[clientId];
  link.edge.remoteTag = tagOfLink(clientId);
  rebuildTold(link.edge);
  sendSnapshot(socket, clientId, link);
}

void Broker::applyLinkNews(zmq::socket_t& socket) {
  if (!m_linkNews.exchange(false)) {
    return;
  }

  std::set<std::string> changed;
  {
    std::lock_guard<std::mutex> lock(m_peersMutex);
    for (auto& [key, peer] : m_peers) {
      InterestEdge& edge = peer.edge;
      bool reset = false;
      bool snapshot = false;
      InterestMap heard;
      std::string remoteId;
      {
        std::lock_guard<std::mutex> inboxLock(peer.inbox->mutex);
        std::swap(reset, peer.inbox->reset);
        std::swap(snapshot, peer.inbox->snapshot);
        heard.swap(peer.inbox->heard);
        remoteId = peer.inbox->remoteId;
      }

      const std::string tag = brokerTag(remoteId);
      if (tag != edge.remoteTag) {
        // Some of what it was told may turn out to be its own interest.
        edge.remoteTag = tag;
        for (const auto& entry : edge.told) {
          m_unsettledTopics.insert(entry.first);
        }
      }

      if (reset || snapshot) {
        for (const auto& [topic, distance] : edge.heard) {
          if (distanceIn(heard, topic) != distance) {
            changed.insert(topic);
          }
        }
      }
      for (const auto& [topic, distance] : heard) {
        if (distanceIn(edge.heard, topic) != distance) {
          changed.insert(topic);
        }
      }

      if (reset || snapshot) {
        edge.heard = std::move(heard);
        edge.advertises = snapshot;
      } else {
        for (const auto& [topic, distance] : heard) {
          if (edge.heard.size() < MAX_HEARD_TOPICS || edge.heard.count(topic) > 0) {
            edge.heard[topic] = distance;
          }
        }
      }

      if (reset) {
        // The session is gone and its subscriptions with it.
        edge.saturated = false;
        peer.isNew = true;
      }
    }

    // Only once every link's news is in, so each is told the whole of it.
    for (auto& [key, peer] : m_peers) {
      if (peer.isNew) {
        peer.isNew = false;
        rebuildTold(peer.edge);
        tellDialedEverything(peer);
      }
    }
  }

  for (const std::string& topic : changed) {
    noteInterest(socket, topic);
  }
}

}  // namespace Wisp
