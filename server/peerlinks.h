#ifndef PEERLINKS_H
#define PEERLINKS_H

#include <zmq.hpp>

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>
#include <vector>

#include "logger.h"
#include "meshinterest.h"
#include "safequeue.h"
#include "wireframe.h"
#include "zmqworker.h"

namespace Wisp {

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

}  // namespace Detail

/* The links this broker dialed to other brokers, and the way in for what
   arrives over them. Links dialed by the other side are not here: those are
   client sessions like any other.

   Links come and go on whichever thread asks (the application's, discovery's,
   or the broker's), and each has a worker thread of its own. The broker thread
   hears of all of it through takeMessages() and takeNews(). */
class PeerLinks {
public:
  // A link that was opened or closed.
  struct Change {
    std::string key;
    bool isAdded;
  };

  // What happened to the links since it was last asked.
  struct News {
    // In the order it happened: one key can be removed and added again.
    std::vector<Change> changes;
    // By key, for every link there is now.
    std::map<std::string, LinkNews> heard;
  };

  PeerLinks(zmq::context_t& context, const std::string& brokerId);
  ~PeerLinks();

  PeerLinks(const PeerLinks&) = delete;
  PeerLinks& operator=(const PeerLinks&) = delete;

  // --- Any thread ---

  /* Dial `address` under `key` (a remote uuid for discovered peers, the address
     for manual ones). Does nothing if the key or the address is already linked,
     or, after logging it, if the link cannot be opened. */
  void add(const std::string& key, const std::string& address);

  // Waits for the link's thread to finish. Does nothing for an unknown key.
  void remove(const std::string& key);
  void removeAll();

  std::size_t size() const;

  /* Take in messages from the links, or stop doing so.

     Stopping releases a link that is waiting for room in the queue. Without it,
     removing that link could not finish once nothing drains the queue. */
  void startReceiving();
  void stopReceiving();

  // --- Broker thread ---

  // A socket that becomes readable when there is something to take.
  zmq::socket_t openWakeSocket();

  // The messages that came in since the last call, replacing what is in `out`.
  void takeMessages(std::deque<Envelope>& out);

  /* False if there is none, which is cheap to find out. A link stores news
     before queueing any later message, so news taken after takeMessages() covers
     everything that came ahead of those messages. */
  bool takeNews(News& out);

  /* Forward a message over every link whose far side wants it. Returns how many
     of them could not take it: the link is down, or the remote is slower than
     this broker routes. Waiting instead would stall every client (see
     ZmqWorker::writeEncoded). */
  std::size_t forward(const MeshInterest& interest, const std::string& topic, const std::string& headerBytes, const zmq::message_t& payload);

  // Send a control message over one link. False if it is gone or did not take it.
  bool sendControl(const std::string& peerKey, const std::string& controlKey, const std::string& topic, const std::string& payload);

private:
  /* Hands a link's news from its worker thread to the broker thread.

     Merged state rather than a queue: nothing is ever dropped for want of room,
     and it is stored before any later message from the same broker is queued, so
     a request can never overtake the interest its reply depends on. */
  class Inbox {
  public:
    void noteReset(const std::string& brokerId);
    void noteInterest(const std::string& brokerId, Interest::Kind kind, InterestMap topics);
    // Everything since the last call. The broker's id stays, once known.
    LinkNews take();

  private:
    std::mutex m_mutex;
    LinkNews m_news;
  };

  // The dialing worker, the address it dialed, and the identity it presents
  // there (which is what its subscriptions are made under).
  struct Link {
    std::string address;
    std::string linkId;
    std::unique_ptr<ZmqWorker> pWorker;
    std::shared_ptr<Inbox> pInbox;
  };

  std::unique_ptr<ZmqWorker> makeWorker(const ConnectionConfig& config, std::shared_ptr<Inbox> pInbox);
  // Say goodbye and join the worker. Not with the mutex held, or forwarding
  // would stall for as long as it takes.
  void close(ZmqWorker& worker);
  void noteRefused(const std::string& key);

private:
  zmq::context_t& m_context;
  const std::string m_brokerId;

  mutable std::mutex m_mutex;
  std::unordered_map<std::string, Link> m_links;
  std::vector<Change> m_changes;

  // Set when there is something for takeNews().
  std::atomic<bool> m_hasNews;
  SafeQueue<Envelope> m_inboundQueue;

  // Broker thread only.
  std::uint64_t m_refused;
  LogThrottle m_refusedThrottle;
};

}  // namespace Wisp

#endif  // PEERLINKS_H
