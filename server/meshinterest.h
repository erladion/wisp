#ifndef MESHINTEREST_H
#define MESHINTEREST_H

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <map>
#include <mutex>
#include <set>
#include <string>
#include <unordered_map>
#include <utility>

#include "config.h"
#include "subscriptionregistry.h"

namespace Wisp {

/* Topics wanted somewhere in the mesh, each with the number of links between
   the broker holding this and the nearest subscriber.

   The distance is what lets interest travel both ways over a link. A mesh has
   loops, so two brokers can each hear from the other that a topic is wanted
   long after its last subscriber left. Every pass round a loop adds a link to
   the distance, so such a topic outgrows MAX_INTEREST_DISTANCE and disappears. */
using InterestMap = std::map<std::string, int>;

// Also the most links a message can be asked for across.
constexpr int MAX_INTEREST_DISTANCE = 16;

// Bounds what a misbehaving peer can make this broker remember.
constexpr std::size_t MAX_HEARD_TOPICS = MAX_SUBSCRIPTIONS_PER_CLIENT;

/* One end of a link: what the far broker wants, and what it has been told is
   wanted here. */
struct InterestEdge {
  // Identifies the far broker, so what it asked for is never told back to it.
  // Empty until it has named itself.
  std::string remoteTag;
  InterestMap heard;
  InterestMap told;
  // Too many topics to name: the far broker has been asked for everything.
  bool saturated = false;
  // The far broker reports its interest. One that predates that is sent
  // everything, as `heard` says nothing about what it wants.
  bool advertises = false;
};

namespace Interest {

// The payload of an __INTEREST__: one of these, then the entries.
enum class Kind : char {
  Snapshot = 'S',  // everything wanted; whatever is not listed is not wanted
  Addition = 'A',  // on top of what was sent before
};

// Each entry is a distance byte, a big-endian 16-bit length, and the topic.
inline void append(std::string& out, const std::string& topic, int distance) {
  out.push_back(static_cast<char>(distance));
  out.push_back(static_cast<char>((topic.size() >> 8) & 0xff));
  out.push_back(static_cast<char>(topic.size() & 0xff));
  out += topic;
}

inline std::string encode(Kind kind, const InterestMap& topics) {
  std::string out(1, static_cast<char>(kind));
  for (const auto& [topic, distance] : topics) {
    append(out, topic, distance);
  }
  return out;
}

// False, leaving the outputs unspecified, unless the whole payload is valid.
inline bool decode(const std::string& payload, Kind& kind, InterestMap& topics) {
  if (payload.empty() || (payload[0] != static_cast<char>(Kind::Snapshot) && payload[0] != static_cast<char>(Kind::Addition))) {
    return false;
  }
  kind = static_cast<Kind>(payload[0]);
  topics.clear();

  const auto byteAt = [&](std::size_t index) { return static_cast<std::size_t>(static_cast<unsigned char>(payload[index])); };
  std::size_t pos = 1;
  while (pos < payload.size()) {
    if (payload.size() - pos < 3) {
      return false;
    }
    const int distance = static_cast<int>(byteAt(pos));
    const std::size_t length = (byteAt(pos + 1) << 8) | byteAt(pos + 2);
    pos += 3;
    if (distance < 1 || distance > MAX_INTEREST_DISTANCE || length == 0 || length > MAX_TOPIC_LENGTH_BYTES || length > payload.size() - pos ||
        topics.size() >= MAX_HEARD_TOPICS) {
      return false;
    }
    topics[payload.substr(pos, length)] = distance;
    pos += length;
  }
  return true;
}

/* The distance a peer link appends to its __SUBSCRIBE__ payload, after the
   scope byte. A broker that predates it reads only the scope; a link that
   predates it sends none, which counts as the nearest. */
inline int distanceFromSubscribe(const char* data, std::size_t size) {
  if (size < 2) {
    return 1;
  }
  return std::clamp(static_cast<int>(static_cast<unsigned char>(data[1])), 1, MAX_INTEREST_DISTANCE);
}

}  // namespace Interest

// The ids peer links connect under: a prefix, the tag of the broker that dialed,
// and a suffix (see PROTOCOL.md, Broker meshing).
namespace LinkId {

inline const std::string PREFIX = "BrokerLink-";
inline constexpr std::size_t TAG_LENGTH = 8;

inline bool isPeerLink(const std::string& clientId) {
  return clientId.rfind(PREFIX, 0) == 0;
}

// The part of a broker's id that its links carry in theirs, which is what lets
// both directions of a pair of links be recognized as the same broker.
inline std::string tagOfBroker(const std::string& brokerId) {
  return brokerId.substr(0, TAG_LENGTH);
}

inline std::string tagOfLink(const std::string& linkId) {
  return linkId.substr(PREFIX.size(), TAG_LENGTH);
}

}  // namespace LinkId

// What a dialed link has heard from the far broker since it was last asked.
struct LinkNews {
  // The far broker has lost this link's session, and what it wanted with it.
  bool reset = false;
  // `heard` replaces what was known instead of adding to it.
  bool snapshot = false;
  InterestMap heard;
  std::string remoteId;
};

/* Hands a dialed link's news from its worker thread to the broker thread.

   Merged state rather than a queue: nothing is ever dropped for want of room,
   and it is stored before any later message from the same broker is queued, so a
   request can never overtake the interest its reply depends on. */
struct LinkInbox {
  std::mutex mutex;
  LinkNews news;

  void noteReset(const std::string& brokerId) {
    std::lock_guard<std::mutex> lock(mutex);
    news.reset = true;
    news.snapshot = false;
    news.heard.clear();
    news.remoteId = brokerId;
  }

  void noteInterest(const std::string& brokerId, Interest::Kind kind, InterestMap topics) {
    std::lock_guard<std::mutex> lock(mutex);
    news.remoteId = brokerId;
    if (kind == Interest::Kind::Snapshot) {
      news.snapshot = true;
      news.heard = std::move(topics);
      return;
    }
    for (const auto& [topic, distance] : topics) {
      if (news.heard.size() < MAX_HEARD_TOPICS || news.heard.count(topic) > 0) {
        news.heard[topic] = distance;
      }
    }
  }

  // Everything since the last call. The broker's id stays, once known.
  LinkNews take() {
    std::lock_guard<std::mutex> lock(mutex);
    LinkNews taken;
    taken.remoteId = news.remoteId;
    std::swap(taken, news);
    return taken;
  }
};

/* How MeshInterest reaches the far brokers. Each returns false if the message
   was not taken, which is then made up for later. */
class InterestSink {
public:
  virtual ~InterestSink() = default;

  // Over a link this broker dialed, by its peer key.
  virtual bool subscribe(const std::string& peerKey, const std::string& topic, int distance) = 0;
  virtual bool unsubscribe(const std::string& peerKey, const std::string& topic) = 0;

  // To a peer that dialed this broker, by its client id.
  virtual bool advertise(const std::string& clientId, Interest::Kind kind, const InterestMap& topics) = 0;
};

/* What each link's far side is told is wanted on this side, and what it wants.

   A link is told what this broker's own clients want from the mesh plus what
   every other link asked for, so a distant subscriber's interest crosses the
   mesh one link at a time, whichever end dialed. See InterestMap for how it is
   kept from circulating forever.

   Knows nothing of sockets or threads: the broker guards it with its peer mutex
   and calls whatever reads the registry from the broker thread only. */
class MeshInterest {
public:
  /* Topics a link names individually before it asks for everything instead.
     Saturation costs efficiency, never correctness, and ends once the count
     has halved. */
  static constexpr std::size_t MaxTopics = 1000;

  explicit MeshInterest(const SubscriptionRegistry& subscriptions) : m_subscriptions(subscriptions) {}

  // A new link is told everything by the next applyNews().
  void addDialed(const std::string& peerKey);
  void removeDialed(const std::string& peerKey);

  // Whether a message on `topic` is to be forwarded over this dialed link.
  bool isWantedBy(const std::string& peerKey, const std::string& topic) const;

  // Take in what the dialed links heard, by peer key.
  void applyNews(const std::map<std::string, LinkNews>& news, InterestSink& sink);

  // A link that dialed this broker has (re)started its session.
  void greetInbound(const std::string& clientId, InterestSink& sink);
  void removeInbound(const std::string& clientId);

  // An inbound link subscribed; true if that changes how far away `topic` is.
  bool noteSubscribed(const std::string& clientId, const std::string& topic, int distance);
  void noteUnsubscribed(const std::string& clientId, const std::string& topic);

  // Pass on a change in who wants `topic`. Only news that brings it closer goes
  // out at once; the rest waits for settle().
  void noteChange(const std::string& topic, InterestSink& sink);

  // The same, leaving all of it to settle().
  void deferChange(const std::string& topic) { m_unsettledTopics.insert(topic); }

  void settle(InterestSink& sink);

  // Have the next settle() tell inbound links everything again.
  void refreshInbound();

private:
  // A link this broker dialed.
  struct DialedLink {
    InterestEdge edge;
    // Not yet told anything; applyNews() does that.
    bool isNew = true;
  };

  // A peer that dialed this broker. Its subscriptions live in the registry like
  // any client's; this holds what it is told in return.
  struct InboundLink {
    InterestEdge edge;
    // Set when it could not be sent all it should know, or is due a refresh.
    bool needsSnapshot = true;
  };

  // How far away the nearest subscriber to `topic` is as seen from a peer,
  // leaving out what the broker tagged `exceptTag` wants. 0 when nobody wants it.
  int distanceTo(const std::string& topic, const std::string& exceptTag) const;

  // Bring every link up to date on one topic, deferring what was put off.
  void update(const std::string& topic, bool settling, InterestSink& sink);

  // Bring one link up to date on one topic. False if that was put off.
  bool updateDialed(const std::string& peerKey, DialedLink& link, const std::string& topic, bool settling, InterestSink& sink);
  bool updateInbound(const std::string& clientId, InboundLink& link, const std::string& topic, bool settling, InterestSink& sink);

  // Work out everything `edge` should be told, from nothing.
  void rebuildTold(InterestEdge& edge) const;
  void tellDialedEverything(const std::string& peerKey, DialedLink& link, InterestSink& sink);
  void sendSnapshot(const std::string& clientId, InboundLink& link, InterestSink& sink);

private:
  const SubscriptionRegistry& m_subscriptions;
  std::unordered_map<std::string, DialedLink> m_dialed;
  std::unordered_map<std::string, InboundLink> m_inbound;
  // Topics whose loss of interest has yet to be passed on.
  std::set<std::string> m_unsettledTopics;
};

}  // namespace Wisp

#endif  // MESHINTEREST_H
