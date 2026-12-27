#include "brokersession.h"

#include <algorithm>
#include <thread>

#include "interrupt.h"
#include "messagekeys.h"

using namespace Wisp;

namespace WispCli {

constexpr std::chrono::milliseconds BrokerSession::PollSlice;

BrokerSession::BrokerSession() : m_open(false) {}

BrokerSession::~BrokerSession() {
  close();
}

bool BrokerSession::open(const std::string& address, const std::string& clientId, std::string& outError) {
  m_config.address = address;
  m_config.clientId = clientId;

  // The worker validates the endpoint on its own thread and reports the failure
  // offline rather than throwing, so an unusable address surfaces as a sync()
  // that never completes. Catching here covers what it can reject outright.
  try {
    m_pWorker = std::make_unique<ZmqWorker>(m_config, &m_inbound, nullptr);
    m_pWorker->setResetCallback([this] { restoreSession(); });
    m_pWorker->start();
  } catch (const std::exception& e) {
    outError = std::string("could not start a session on ") + address + ": " + e.what();
    m_pWorker.reset();
    return false;
  }

  m_open = true;
  return true;
}

bool BrokerSession::sendControl(const std::string& key, const std::string& topic) {
  if (!m_open) {
    return false;
  }
  return m_pWorker->writeControlMessage(Wire::makeControl(key, m_config.clientId, topic));
}

bool BrokerSession::subscribe(const std::string& topic, Origin scope) {
  if (!m_open) {
    return false;
  }
  Envelope env = Wire::makeControl(Keys::SUBSCRIBE, m_config.clientId, topic);
  env.payload = encodeSubscribeScope(scope);
  // Held across both, or a __RESET__ in between would miss this topic.
  std::lock_guard<std::mutex> lock(m_subscriptionsMutex);
  if (!m_pWorker->writeControlMessage(std::move(env))) {
    return false;
  }
  auto held = std::find_if(m_subscriptions.begin(), m_subscriptions.end(), [&](const auto& entry) { return entry.first == topic; });
  if (held == m_subscriptions.end()) {
    m_subscriptions.push_back({topic, scope});
  } else {
    held->second = scope;
  }
  return true;
}

// The broker restarted, or timed this session out. This is what keeps a
// long-running sub alive across that.
void BrokerSession::restoreSession() {
  m_pWorker->writeControlMessage(Wire::makeControl(Keys::CONNECT, m_config.clientId));
  std::lock_guard<std::mutex> lock(m_subscriptionsMutex);
  for (const auto& [topic, scope] : m_subscriptions) {
    Envelope env = Wire::makeControl(Keys::SUBSCRIBE, m_config.clientId, topic);
    env.payload = encodeSubscribeScope(scope);
    m_pWorker->writeControlMessage(std::move(env));
  }
}

bool BrokerSession::publish(const std::string& topic, const std::string& payload, const std::string& replyTopic) {
  if (!m_open) {
    return false;
  }

  Envelope envelope;
  envelope.header.set_handler_key(topic);
  envelope.header.set_sender_id(m_config.clientId);
  envelope.header.set_topic(topic);
  if (!replyTopic.empty()) {
    envelope.header.set_reply_topic(replyTopic);
  }
  envelope.payload = payload;
  return publishEnvelope(std::move(envelope));
}

bool BrokerSession::publishEnvelope(Envelope envelope) {
  if (!m_open) {
    return false;
  }
  return m_pWorker->writeMessage(std::move(envelope));
}

bool BrokerSession::sync(std::chrono::milliseconds timeout) {
  return m_open && m_pWorker->sync(timeout);
}

bool BrokerSession::receive(Envelope& out, std::chrono::milliseconds timeout) {
  if (!m_open) {
    return false;
  }

  const auto deadline = std::chrono::steady_clock::now() + timeout;
  while (!interrupted()) {
    if (m_inbound.try_pop(out)) {
      return true;
    }

    if (std::chrono::steady_clock::now() >= deadline) {
      return false;
    }
    std::this_thread::sleep_for(PollSlice);
  }
  return false;
}

void BrokerSession::close() {
  if (!m_open) {
    return;
  }
  // The worker flushes its control queue on the way out, so this reaches the
  // broker rather than being dropped with the socket.
  sendControl(Keys::DISCONNECT);
  m_open = false;
  m_pWorker->stop();
  m_pWorker.reset();
}

}  // namespace WispCli
