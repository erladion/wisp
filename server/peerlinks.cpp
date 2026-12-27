#include "peerlinks.h"

#include <exception>
#include <utility>

#include "config.h"
#include "messagekeys.h"

namespace Wisp {

namespace {

// Link workers ping this inproc endpoint after queueing into the inbound queue,
// so a peer message interrupts the broker poll instead of waiting out its
// timeout. Per-context namespace, so multiple brokers in one process don't clash.
constexpr const char* WAKE_ENDPOINT = "inproc://peer_wake";

// How long a link worker waits for room in the inbound queue before dropping.
// Bounded on purpose - see the message callback in makeWorker().
constexpr std::chrono::milliseconds INBOUND_WAIT{100};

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
  return LinkId::PREFIX + LinkId::tagOfBroker(brokerId) + "-" + suffix;
}

}  // namespace Detail

void PeerLinks::Inbox::noteReset(const std::string& brokerId) {
  std::lock_guard<std::mutex> lock(m_mutex);
  m_news.reset = true;
  m_news.snapshot = false;
  m_news.heard.clear();
  m_news.remoteId = brokerId;
}

void PeerLinks::Inbox::noteInterest(const std::string& brokerId, Interest::Kind kind, InterestMap topics) {
  std::lock_guard<std::mutex> lock(m_mutex);
  m_news.remoteId = brokerId;
  if (kind == Interest::Kind::Snapshot) {
    m_news.snapshot = true;
    m_news.heard = std::move(topics);
    return;
  }
  for (const auto& [topic, distance] : topics) {
    if (m_news.heard.size() < MAX_HEARD_TOPICS || m_news.heard.count(topic) > 0) {
      m_news.heard[topic] = distance;
    }
  }
}

LinkNews PeerLinks::Inbox::take() {
  std::lock_guard<std::mutex> lock(m_mutex);
  LinkNews taken;
  taken.remoteId = m_news.remoteId;
  std::swap(taken, m_news);
  return taken;
}

PeerLinks::PeerLinks(zmq::context_t& context, const std::string& brokerId)
    : m_context(context), m_brokerId(brokerId), m_hasNews(false), m_refused(0), m_refusedThrottle() {}

PeerLinks::~PeerLinks() {
  stopReceiving();
  removeAll();
}

void PeerLinks::add(const std::string& key, const std::string& address) {
  ConnectionConfig config;
  config.address = address;
  config.clientId = Detail::peerLinkId(m_brokerId, key);

  // A peer link is a thread plus two zmq sockets and a context; constructing or
  // starting one throws when the process is out of descriptors or threads.
  // Discovery drives this from beacon traffic, so an unguarded throw here would
  // ride up through the discovery thread and terminate the process. Log and
  // skip the peer instead - the broker keeps serving everyone it already has.
  try {
    Link link;
    link.address = address;
    link.linkId = config.clientId;
    link.pInbox = std::make_shared<Inbox>();
    link.pWorker = makeWorker(config, link.pInbox);

    {
      std::lock_guard<std::mutex> lock(m_mutex);
      if (m_links.count(key) > 0) {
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
      for (const auto& [existingKey, existing] : m_links) {
        if (existing.address == address) {
          Logger::Log(Logger::Info, "Already linked to " + address + " under key " + existingKey + "; ignoring the duplicate link");
          return;
        }
      }
      link.pWorker->start();
      m_links.emplace(key, std::move(link));
      // The broker thread subscribes the link: it alone knows what is wanted, so
      // no subscription can slip between reading that and the link existing.
      m_changes.push_back({key, true});
      m_hasNews = true;
    }
    Logger::Log(Logger::Info, "Connected to Peer: " + address);
  } catch (const std::exception& e) {
    Logger::Log(Logger::Error, "Could not open a peer link to " + address + ": " + e.what() +
                                   " - out of file descriptors or threads? Skipping this peer.");
  }
}

std::unique_ptr<ZmqWorker> PeerLinks::makeWorker(const ConnectionConfig& config, std::shared_ptr<Inbox> pInbox) {
  auto pWorker = std::make_unique<ZmqWorker>(config, nullptr, nullptr);

  // Owned by the callback and used only on the worker thread (ZmqWorker::start()
  // provides the hand-off barrier zmq requires for socket migration).
  auto pWakeSocket = std::make_shared<zmq::socket_t>(m_context, ZMQ_PUSH);
  pWakeSocket->set(zmq::sockopt::linger, 0);
  pWakeSocket->connect(WAKE_ENDPOINT);

  // `mutable` so the throttle below can be updated; one instance per link, and
  // a link's callback only ever runs on its own worker thread.
  pWorker->setMessageCallback([this, linkId = config.clientId, pWakeSocket, pInbox, dropThrottle = LogThrottle()](const Envelope& env) mutable {
    const auto wakeBroker = [&pWakeSocket] {
      zmq::message_t ping;
      (void)pWakeSocket->send(ping, zmq::send_flags::dontwait);
    };
    const std::string& key = env.header.handler_key();

    // All three are left for the broker thread, which owns the interest state.

    /* The remote has left the cluster, so nothing is wanted there. The link
       stays up: discovery retires it once the beacons stop, and a remote that
       comes back sends a RESET, which starts the session afresh. */
    if (key == Keys::UNLINK) {
      Logger::Log(Logger::Info, "Peer link '" + linkId + "' was told to unlink; no longer forwarding to it");
      pInbox->noteInterest(env.header.sender_id(), Interest::Kind::Snapshot, {});
      m_hasNews = true;
      wakeBroker();
      return;
    }

    if (key == Keys::RESET) {
      pInbox->noteReset(env.header.sender_id());
      m_hasNews = true;
      wakeBroker();
      return;
    }

    if (key == Keys::INTEREST) {
      Interest::Kind kind;
      InterestMap topics;
      if (Interest::decode(env.payload, kind, topics)) {
        pInbox->noteInterest(env.header.sender_id(), kind, std::move(topics));
        m_hasNews = true;
        wakeBroker();
      }
      return;
    }

    /* Bounded, never an unbounded wait.

       This runs on the link worker's thread and the broker thread is the only
       drainer - and that same broker thread joins this worker in remove() when a
       SET_CLUSTER swap drops every dialed link. Waiting here without a bound
       deadlocks the two against each other: the broker waits for the worker to
       exit, the worker waits for the broker to drain. The wait rides out a
       burst; past it the message is dropped, as best-effort delivery does
       everywhere else in the stack. */
    bool wasEmpty = false;
    if (!m_inboundQueue.push(env, INBOUND_WAIT, wasEmpty)) {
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
  return pWorker;
}

void PeerLinks::remove(const std::string& key) {
  Link link;
  {
    std::lock_guard<std::mutex> lock(m_mutex);
    auto it = m_links.find(key);
    if (it == m_links.end()) {
      return;
    }
    link = std::move(it->second);
    m_links.erase(it);
    m_changes.push_back({key, false});
    m_hasNews = true;
  }
  close(*link.pWorker);
  Logger::Log(Logger::Info, "Dropped peer: " + key);
}

void PeerLinks::removeAll() {
  std::unordered_map<std::string, Link> links;
  {
    std::lock_guard<std::mutex> lock(m_mutex);
    links.swap(m_links);
    for (const auto& entry : links) {
      m_changes.push_back({entry.first, false});
      m_hasNews = true;
    }
  }
  for (auto& [key, link] : links) {
    close(*link.pWorker);
  }
}

void PeerLinks::close(ZmqWorker& worker) {
  // So the remote broker forgets the link at once instead of waiting out its
  // zombie timeout. The worker's shutdown drain sends it as the socket closes.
  worker.writeControlMessage(Wire::makeControl(Keys::DISCONNECT, m_brokerId));
  worker.stop();
}

std::size_t PeerLinks::size() const {
  std::lock_guard<std::mutex> lock(m_mutex);
  return m_links.size();
}

void PeerLinks::startReceiving() {
  m_inboundQueue.reset();
}

void PeerLinks::stopReceiving() {
  m_inboundQueue.stop();
}

zmq::socket_t PeerLinks::openWakeSocket() {
  zmq::socket_t socket(m_context, ZMQ_PULL);
  socket.set(zmq::sockopt::linger, 0);
  socket.bind(WAKE_ENDPOINT);
  return socket;
}

void PeerLinks::takeMessages(std::deque<Envelope>& out) {
  m_inboundQueue.drainTo(out);
}

bool PeerLinks::takeNews(News& out) {
  // Read first: this is asked for every message, and is nearly always false.
  if (!m_hasNews.load() || !m_hasNews.exchange(false)) {
    return false;
  }

  out.changes.clear();
  out.heard.clear();
  std::lock_guard<std::mutex> lock(m_mutex);
  out.changes.swap(m_changes);
  for (const auto& [key, link] : m_links) {
    out.heard.emplace(key, link.pInbox->take());
  }
  return true;
}

std::size_t PeerLinks::forward(const MeshInterest& interest,
                               const std::string& topic,
                               const std::string& headerBytes,
                               const zmq::message_t& payload) {
  // Encoded once and shared by every link: one payload materialization and no
  // header re-encoding, so an extra peer costs a refcount bump. Not at all when
  // no link wants the message.
  Wire::WireMessagePtr pMessage;
  std::size_t refused = 0;

  std::lock_guard<std::mutex> lock(m_mutex);
  for (const auto& [key, link] : m_links) {
    if (!interest.isWantedBy(key, topic)) {
      continue;
    }
    if (!pMessage) {
      pMessage = Wire::makeWireMessage(headerBytes, std::string(payload.data<char>(), payload.size()));
    }
    if (!link.pWorker->writeEncoded(pMessage)) {
      ++refused;
      noteRefused(key);
    }
  }
  return refused;
}

void PeerLinks::noteRefused(const std::string& key) {
  ++m_refused;
  if (!m_refusedThrottle.ready()) {
    return;
  }
  Logger::Log(Logger::Warning, "Peer link '" + key + "' is not keeping up - forwarded messages are being dropped (" + std::to_string(m_refused) +
                                   " over all peer links since startup)");
}

bool PeerLinks::sendControl(const std::string& peerKey, const std::string& controlKey, const std::string& topic, const std::string& payload) {
  std::lock_guard<std::mutex> lock(m_mutex);
  auto it = m_links.find(peerKey);
  if (it == m_links.end()) {
    return false;
  }
  Envelope env = Wire::makeControl(controlKey, it->second.linkId, topic);
  env.payload = payload;
  return it->second.pWorker->writeControlMessage(std::move(env));
}

}  // namespace Wisp
