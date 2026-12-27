#include "meshinterest.h"

#include "logger.h"
#include "messagekeys.h"

#include <algorithm>
#include <vector>

namespace Wisp {

namespace {

/* Whether a topic is one a broker carries interest in to its peers.

   Not the reserved namespace, which is never routed as application traffic:
   interest in __SYS_STATS__ would drag every broker's statistics across the
   mesh. */
bool isPropagatableTopic(const std::string& topic) {
  return !topic.empty() && !Keys::isReservedKey(topic);
}

int distanceIn(const InterestMap& topics, const std::string& topic) {
  auto it = topics.find(topic);
  return it != topics.end() ? it->second : 0;
}

bool isCloser(int distance, int known) {
  return distance != 0 && (known == 0 || distance < known);
}

}  // namespace

void MeshInterest::addDialed(const std::string& peerKey) {
  m_dialed.emplace(peerKey, DialedLink());
}

void MeshInterest::removeDialed(const std::string& peerKey) {
  auto it = m_dialed.find(peerKey);
  if (it == m_dialed.end()) {
    return;
  }
  for (const auto& entry : it->second.edge.heard) {
    deferChange(entry.first);
  }
  m_dialed.erase(it);
}

bool MeshInterest::isWantedBy(const std::string& peerKey, const std::string& topic) const {
  auto it = m_dialed.find(peerKey);
  if (it == m_dialed.end()) {
    return false;
  }
  const InterestEdge& edge = it->second.edge;
  return !edge.advertises || edge.heard.count(topic) > 0 || edge.heard.count(Keys::WILDCARD_TOPIC) > 0;
}

void MeshInterest::applyNews(const std::map<std::string, LinkNews>& news, InterestSink& sink) {
  std::set<std::string> changed;
  for (const auto& [peerKey, item] : news) {
    auto it = m_dialed.find(peerKey);
    if (it == m_dialed.end()) {
      continue;
    }
    InterestEdge& edge = it->second.edge;

    const std::string tag = LinkId::tagOfBroker(item.remoteId);
    if (tag != edge.remoteTag) {
      // Some of what it was told may turn out to be its own interest.
      edge.remoteTag = tag;
      for (const auto& entry : edge.told) {
        deferChange(entry.first);
      }
    }

    const bool replaces = item.reset || item.snapshot;
    if (replaces) {
      for (const auto& [topic, distance] : edge.heard) {
        if (distanceIn(item.heard, topic) != distance) {
          changed.insert(topic);
        }
      }
    }
    for (const auto& [topic, distance] : item.heard) {
      if (distanceIn(edge.heard, topic) != distance) {
        changed.insert(topic);
      }
    }

    if (replaces) {
      edge.heard = item.heard;
      edge.advertises = item.snapshot;
    } else {
      for (const auto& [topic, distance] : item.heard) {
        if (edge.heard.size() < MAX_HEARD_TOPICS || edge.heard.count(topic) > 0) {
          edge.heard[topic] = distance;
        }
      }
    }

    if (item.reset) {
      // The session is gone and its subscriptions with it.
      edge.saturated = false;
      it->second.isNew = true;
    }
  }

  // Only once every link's news is in, so each is told the whole of it.
  for (auto& [peerKey, link] : m_dialed) {
    if (link.isNew) {
      link.isNew = false;
      rebuildTold(link.edge);
      tellDialedEverything(peerKey, link, sink);
    }
  }

  for (const std::string& topic : changed) {
    noteChange(topic, sink);
  }
}

void MeshInterest::greetInbound(const std::string& clientId, InterestSink& sink) {
  InboundLink& link = m_inbound[clientId];
  link.edge.remoteTag = LinkId::tagOfLink(clientId);
  rebuildTold(link.edge);
  sendSnapshot(clientId, link, sink);
}

void MeshInterest::removeInbound(const std::string& clientId) {
  m_inbound.erase(clientId);
}

bool MeshInterest::noteSubscribed(const std::string& clientId, const std::string& topic, int distance) {
  int& known = m_inbound[clientId].edge.heard[topic];
  const bool changed = known != distance;
  known = distance;
  return changed;
}

void MeshInterest::noteUnsubscribed(const std::string& clientId, const std::string& topic) {
  auto it = m_inbound.find(clientId);
  if (it != m_inbound.end()) {
    it->second.edge.heard.erase(topic);
  }
}

void MeshInterest::noteChange(const std::string& topic, InterestSink& sink) {
  update(topic, false, sink);
}

void MeshInterest::settle(InterestSink& sink) {
  std::set<std::string> topics;
  topics.swap(m_unsettledTopics);
  for (const std::string& topic : topics) {
    update(topic, true, sink);
  }

  for (auto& [peerKey, link] : m_dialed) {
    if (link.edge.saturated && link.edge.told.size() <= MaxTopics / 2) {
      tellDialedEverything(peerKey, link, sink);
    }
  }
  for (auto& [clientId, link] : m_inbound) {
    if (link.needsSnapshot) {
      sendSnapshot(clientId, link, sink);
    }
  }
}

void MeshInterest::refreshInbound() {
  for (auto& [clientId, link] : m_inbound) {
    link.needsSnapshot = true;
  }
}

int MeshInterest::distanceTo(const std::string& topic, const std::string& exceptTag) const {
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
      if (!LinkId::isPeerLink(subscriber.clientId)) {
        return 1;  // a client of this broker; nothing is nearer
      }
      auto link = m_inbound.find(subscriber.clientId);
      if (link != m_inbound.end() && link->second.edge.remoteTag != exceptTag) {
        consider(std::max(distanceIn(link->second.edge.heard, topic), 1) + 1);
      }
    }
  }

  for (const auto& [peerKey, link] : m_dialed) {
    const int heard = distanceIn(link.edge.heard, topic);
    if (heard != 0 && link.edge.remoteTag != exceptTag) {
      consider(heard + 1);
    }
  }
  return nearest;
}

void MeshInterest::update(const std::string& topic, bool settling, InterestSink& sink) {
  if (!isPropagatableTopic(topic)) {
    return;
  }

  bool settled = true;
  for (auto& [peerKey, link] : m_dialed) {
    settled = updateDialed(peerKey, link, topic, settling, sink) && settled;
  }
  for (auto& [clientId, link] : m_inbound) {
    settled = updateInbound(clientId, link, topic, settling, sink) && settled;
  }
  if (!settled) {
    deferChange(topic);
  }
}

bool MeshInterest::updateDialed(const std::string& peerKey, DialedLink& link, const std::string& topic, bool settling, InterestSink& sink) {
  if (link.isNew) {
    return true;  // about to be told everything
  }

  InterestEdge& edge = link.edge;
  const int distance = distanceTo(topic, edge.remoteTag);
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
    if (!(isWildcard && edge.saturated) && !sink.unsubscribe(peerKey, topic)) {
      return false;
    }
    edge.told.erase(topic);
    return true;
  }

  if (!edge.saturated && !sink.subscribe(peerKey, topic, distance)) {
    return false;
  }
  edge.told[topic] = distance;
  if (!edge.saturated && edge.told.size() > MaxTopics) {
    Logger::Log(Logger::Info, "Peer link '" + peerKey + "' passed " + std::to_string(MaxTopics) + " topics; it now takes everything");
    edge.saturated = sink.subscribe(peerKey, Keys::WILDCARD_TOPIC, 1);
  }
  return true;
}

bool MeshInterest::updateInbound(const std::string& clientId, InboundLink& link, const std::string& topic, bool settling, InterestSink& sink) {
  InterestEdge& edge = link.edge;
  const int distance = distanceTo(topic, edge.remoteTag);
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
    if (edge.told.size() > MaxTopics) {
      sendSnapshot(clientId, link, sink);
      return true;
    }
    link.needsSnapshot = !sink.advertise(clientId, Interest::Kind::Addition, {{topic, distance}});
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

void MeshInterest::rebuildTold(InterestEdge& edge) const {
  edge.told.clear();
  const auto add = [&](const std::string& topic) {
    if (!isPropagatableTopic(topic)) {
      return;
    }
    const int distance = distanceTo(topic, edge.remoteTag);
    if (distance != 0) {
      edge.told[topic] = distance;
    }
  };

  m_subscriptions.forEachTopic(add);
  for (const auto& [peerKey, link] : m_dialed) {
    for (const auto& entry : link.edge.heard) {
      add(entry.first);
    }
  }
}

void MeshInterest::tellDialedEverything(const std::string& peerKey, DialedLink& link, InterestSink& sink) {
  InterestEdge& edge = link.edge;
  const bool wasSaturated = edge.saturated;
  edge.saturated = edge.told.size() > MaxTopics;
  if (edge.saturated) {
    (void)sink.subscribe(peerKey, Keys::WILDCARD_TOPIC, 1);
    return;
  }

  for (const auto& [topic, distance] : edge.told) {
    (void)sink.subscribe(peerKey, topic, distance);
  }
  // Last, so there is no moment at which a wanted topic is not covered.
  if (wasSaturated && edge.told.count(Keys::WILDCARD_TOPIC) == 0) {
    (void)sink.unsubscribe(peerKey, Keys::WILDCARD_TOPIC);
  }
}

void MeshInterest::sendSnapshot(const std::string& clientId, InboundLink& link, InterestSink& sink) {
  // The lower bar for leaving saturation keeps a count near the limit from
  // flapping between the two.
  const std::size_t limit = link.edge.saturated ? MaxTopics / 2 : MaxTopics;
  link.edge.saturated = link.edge.told.size() > limit;

  const InterestMap everything{{Keys::WILDCARD_TOPIC, 1}};
  link.needsSnapshot = !sink.advertise(clientId, Interest::Kind::Snapshot, link.edge.saturated ? everything : link.edge.told);
}

}  // namespace Wisp
