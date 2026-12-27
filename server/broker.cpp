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

// Carries interest over the broker's own links and sockets.
class LinkInterestSink final : public InterestSink {
public:
  LinkInterestSink(zmq::socket_t& socket, PeerLinks& peerLinks, const std::string& brokerId)
      : m_socket(socket), m_peerLinks(peerLinks), m_brokerId(brokerId) {}

  bool subscribe(const std::string& peerKey, const std::string& topic, int distance) override {
    const std::string payload = {static_cast<char>(Origin::Any), static_cast<char>(distance)};
    return m_peerLinks.sendControl(peerKey, Keys::SUBSCRIBE, topic, payload);
  }

  bool unsubscribe(const std::string& peerKey, const std::string& topic) override {
    return m_peerLinks.sendControl(peerKey, Keys::UNSUBSCRIBE, topic, std::string());
  }

  bool advertise(const std::string& clientId, Interest::Kind kind, const InterestMap& topics) override {
    const std::string header = Wire::encodeHeader(Wire::makeControlHeader(Keys::INTEREST, m_brokerId));
    return Wire::sendTo(m_socket, clientId, header, Interest::encode(kind, topics));
  }

private:
  zmq::socket_t& m_socket;
  PeerLinks& m_peerLinks;
  const std::string& m_brokerId;
};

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

// Whether a tcp:// host can only be reached from this machine.
bool isLoopbackHost(const std::string& host) {
  if (host == "localhost" || host == "[::1]" || host == "::1" || host == "lo") {
    return true;
  }
  return host.rfind("127.", 0) == 0 && host.find_first_not_of("0123456789.") == std::string::npos;
}

}  // namespace

namespace Detail {

std::uint16_t networkPort(const std::vector<std::string>& bindAddresses) {
  const std::string prefix = "tcp://";
  for (const std::string& address : bindAddresses) {
    if (address.rfind(prefix, 0) != 0) {
      continue;
    }
    const std::size_t colon = address.rfind(':');
    if (colon < prefix.size() || isLoopbackHost(address.substr(prefix.size(), colon - prefix.size()))) {
      continue;
    }
    std::uint16_t port = 0;
    if (parsePort(address.substr(colon + 1), false, port)) {
      return port;
    }
  }
  return 0;
}

}  // namespace Detail

Broker::Broker(std::chrono::milliseconds clientTimeout)
    : m_running(false),
      m_context(1),
      m_clientTimeout(clientTimeout),
      m_cleanupInterval(std::min<std::chrono::milliseconds>(std::chrono::seconds(2), clientTimeout / 2)),
      m_brokerId(generateUUID()),
      m_interest(m_subscriptions),
      m_peerLinks(m_context, m_brokerId),
      m_discoveryEnabled(false),
      m_discoveryPort(BrokerDiscovery::DefaultPort),
      m_inspectorTcpPort(0),
      m_inspectorEndpoint("ipc:///tmp/broker_inspector.sock"),
      m_tapSubscriptions(0),
      m_totalMessages(0),
      m_totalDropped(0),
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
  m_peerLinks.startReceiving();

  m_running = true;
  m_startTime = std::chrono::steady_clock::now();
  m_lastStatsTime = std::chrono::steady_clock::now();

  // Discovery is set up before the broker thread exists, so m_discovery is
  // never written while that thread might read it (SET_CLUSTER handling).
  // Peers dialed this early just retry until the ROUTER binds.
  m_discovery.reset();
  if (m_discoveryEnabled) {
    const std::uint16_t routerPort = Detail::networkPort(bindAddresses);
    if (routerPort == 0) {
      // Peers could not dial back, and dialing them would put local traffic on
      // the network after all.
      Logger::Log(Logger::Info, "Not listening on the network, so not looking for other brokers either. Bind an address like tcp://*:5555 to join a mesh.");
    } else {
      m_discovery = std::make_unique<BrokerDiscovery>(
          m_clusterName, m_brokerId, routerPort, m_inspectorTcpPort, m_discoveryPort,
          [this](const std::string& uuid, const std::string& address) { m_peerLinks.add(uuid, address); },
          [this](const std::string& uuid) { m_peerLinks.remove(uuid); });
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
  m_peerLinks.stopReceiving();

  if (m_brokerThread.joinable()) {
    m_brokerThread.join();
  }

  m_peerLinks.removeAll();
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

  // Only interrupts the poll; the messages come from takeMessages().
  zmq::socket_t peerWakeSocket = m_peerLinks.openWakeSocket();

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
    m_peerLinks.takeMessages(peerBatch);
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
      m_interest.refreshInbound();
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
  if (!isReserved && !m_dedupHistory.remember(header.message_uuid())) {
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
  forwardToPeers(socket, header.topic(), headerBytes, payload);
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

  const bool isLink = LinkId::isPeerLink(senderId);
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
        const int distance = Interest::distanceFromSubscribe(payload.data<char>(), payload.size());
        changed = m_interest.noteSubscribed(senderId, header.topic(), distance) || changed;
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
        m_interest.noteUnsubscribed(senderId, header.topic());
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
  const bool isLocal = !isFromPeer && !LinkId::isPeerLink(senderId);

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

void Broker::forwardToPeers(zmq::socket_t& socket, const std::string& topic, const std::string& headerBytes, const zmq::message_t& payload) {
  // A link opened just before this message was sent has to carry it too.
  applyLinkNews(socket);
  // Counted, because a mesh losing traffic is otherwise invisible.
  m_totalDropped += m_peerLinks.forward(m_interest, topic, headerBytes, payload);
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

  broker::SystemStats stats;
  stats.set_broker_id(m_brokerId);
  stats.set_clients_count(m_clients.size());
  stats.set_peers_count(m_peerLinks.size());
  stats.set_msgs_per_sec(static_cast<int>(msgsSec + 0.5));
  stats.set_kb_per_sec(kbSec);
  stats.set_total_msgs(m_totalMessages);
  stats.set_uptime_sec(uptime);
  stats.set_cluster(m_discovery ? m_clusterName : std::string());  // empty when discovery is off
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
  m_peerLinks.add(peerAddress, peerAddress);
}

void Broker::disconnectFromPeer(const std::string& peerAddress) {
  // Keyed by address, as connectToPeer added it.
  m_peerLinks.remove(peerAddress);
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

void Broker::removeClient(std::string clientId, const std::string& reason) {
  Logger::Log(Logger::Info, "Removing Client: " + clientId + " (" + reason + ")");

  // Whatever it held may no longer be wanted by anyone.
  if (const std::map<std::string, Origin>* held = m_subscriptions.subscriptionsOf(clientId)) {
    for (const auto& entry : *held) {
      m_interest.deferChange(entry.first);
    }
  }
  m_interest.removeInbound(clientId);

  m_subscriptions.removeClient(clientId);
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
    if (LinkId::isPeerLink(clientId)) {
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

void Broker::noteInterest(zmq::socket_t& socket, const std::string& topic) {
  LinkInterestSink sink(socket, m_peerLinks, m_brokerId);
  m_interest.noteChange(topic, sink);
}

void Broker::settleInterest(zmq::socket_t& socket) {
  LinkInterestSink sink(socket, m_peerLinks, m_brokerId);
  m_interest.settle(sink);
}

void Broker::greetInboundLink(zmq::socket_t& socket, const std::string& clientId) {
  LinkInterestSink sink(socket, m_peerLinks, m_brokerId);
  m_interest.greetInbound(clientId, sink);
}

void Broker::applyLinkNews(zmq::socket_t& socket) {
  PeerLinks::News news;
  if (!m_peerLinks.takeNews(news)) {
    return;
  }

  for (const PeerLinks::Change& change : news.changes) {
    if (change.isAdded) {
      m_interest.addDialed(change.key);
    } else {
      m_interest.removeDialed(change.key);
    }
  }
  LinkInterestSink sink(socket, m_peerLinks, m_brokerId);
  m_interest.applyNews(news.heard, sink);
}

}  // namespace Wisp
