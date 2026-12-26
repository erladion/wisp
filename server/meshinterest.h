#ifndef MESHINTEREST_H
#define MESHINTEREST_H

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <map>
#include <mutex>
#include <string>
#include <utility>

#include "config.h"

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

/* What a dialed link's worker thread has heard from the far broker, waiting for
   the broker thread.

   Merged state rather than a queue: nothing is ever dropped for want of room,
   and it is stored before any later message from the same broker is queued, so a
   request can never overtake the interest its reply depends on. */
struct LinkInbox {
  std::mutex mutex;
  // The far broker has lost this link's session, and what it wanted with it.
  bool reset = false;
  // `heard` replaces what was known instead of adding to it.
  bool snapshot = false;
  InterestMap heard;
  std::string remoteId;

  void noteReset(const std::string& brokerId) {
    std::lock_guard<std::mutex> lock(mutex);
    reset = true;
    snapshot = false;
    heard.clear();
    remoteId = brokerId;
  }

  void noteInterest(const std::string& brokerId, Interest::Kind kind, InterestMap topics) {
    std::lock_guard<std::mutex> lock(mutex);
    remoteId = brokerId;
    if (kind == Interest::Kind::Snapshot) {
      snapshot = true;
      heard = std::move(topics);
      return;
    }
    for (const auto& [topic, distance] : topics) {
      if (heard.size() < MAX_HEARD_TOPICS || heard.count(topic) > 0) {
        heard[topic] = distance;
      }
    }
  }
};

}  // namespace Wisp

#endif  // MESHINTEREST_H
