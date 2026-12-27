#ifndef TOPICRULES_H
#define TOPICRULES_H

#include <string>

#include "config.h"
#include "messagekeys.h"

namespace Wisp {

/* What a broker refuses without telling the client, checked before sending so
   the caller hears about it. Each returns the reason, or "" if the topic is
   fine. */
namespace TopicRules {

inline std::string subscribeError(const std::string& topic) {
  if (topic.empty()) {
    return "the topic is empty - use \"" + Keys::WILDCARD_TOPIC + "\" for every topic";
  }
  if (topic.size() > MAX_TOPIC_LENGTH_BYTES) {
    return "the topic is " + std::to_string(topic.size()) + " bytes, over the broker's " + std::to_string(MAX_TOPIC_LENGTH_BYTES) + "-byte limit";
  }
  return std::string();
}

// The control keys a client may send are let through; setCluster relies on it.
inline std::string publishError(const std::string& topic) {
  if (Keys::isReservedKey(topic) && !Keys::isControlMessage(topic)) {
    return "'" + topic + "' is in the reserved __KEY__ namespace, which a broker drops rather than routes";
  }
  return std::string();
}

// A reply topic is subscribed to by one side and published on by the other.
inline std::string replyTopicError(const std::string& topic) {
  if (Keys::isReservedKey(topic)) {
    return "reply topic '" + topic + "' is in the reserved __KEY__ namespace, which a broker drops rather than routes";
  }
  const std::string error = subscribeError(topic);
  return error.empty() ? error : "reply topic: " + error;
}

}  // namespace TopicRules

}  // namespace Wisp

#endif  // TOPICRULES_H
