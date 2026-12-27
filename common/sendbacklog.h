#ifndef SENDBACKLOG_H
#define SENDBACKLOG_H

#include <cstddef>
#include <deque>

#include "config.h"
#include "safequeue.h"
#include "wireframe.h"

namespace Wisp {

// Where SendBacklog puts messages: the socket, or a stand-in for it.
class SendPipe {
public:
  virtual ~SendPipe() = default;

  // False, without waiting, if the pipe is full.
  virtual bool send(const Envelope& message) = 0;
  virtual bool send(const Wire::WireMessage& message) = 0;

  // A message was given up on.
  virtual void noteDropped() = 0;
};

/* Decides what a worker sends next, and holds what cannot go yet.

   Control messages are state: a lost __SUBSCRIBE__ costs a topic silently, so
   they are kept until the pipe takes them. Data is best-effort and dropped when
   the pipe is full.

   Data never overtakes control queued before it. A publish that arrives ahead
   of its client's __SUBSCRIBE__ is routed by a broker that does not have the
   subscription yet, and a request loses its reply exactly that way.

   The queues may be filled from any thread; the rest is for the worker's. */
class SendBacklog {
public:
  /* How many control messages can be waiting before the oldest are dropped, on
     the queue and again here.

     Answering a __RESET__ re-sends every subscription at once, so this follows
     the broker's cap on those, plus room for whatever else is on its way. */
  static constexpr std::size_t ControlLimit = MAX_SUBSCRIPTIONS_PER_CLIENT + 1024;

  // The same for data waiting for control to go first, which takes an iteration
  // or two. Matches the depth of the data queue.
  static constexpr std::size_t DataLimit = 5000;

  // `encoded` is data as well, but already serialized (see
  // WorkerInterface::writeEncoded).
  SendBacklog(SafeQueue<Envelope>& control, SafeQueue<Envelope>& data, SafeQueue<Wire::WireMessagePtr>& encoded)
      : m_controlQueue(control), m_dataQueue(data), m_encodedQueue(encoded) {}

  // Send what can be sent. Data stays in its queue while offline. True if
  // anything moved, so there may be more to do right away.
  bool pump(SendPipe& pipe, bool isOnline);

  // Send control messages only. True once none are left.
  bool pumpControl(SendPipe& pipe);

  // Control messages are waiting for room in the pipe.
  bool isBlocked() const { return !m_control.empty(); }

  // Nothing is waiting, here or in the queues.
  bool isEmpty() const { return isControlClear() && m_data.empty() && m_dataQueue.empty() && m_encodedQueue.empty(); }

private:
  bool isControlClear() const { return m_control.empty() && m_controlQueue.empty(); }
  void sendData(SendPipe& pipe, const std::deque<Envelope>& messages);
  static void append(std::deque<Envelope>& backlog, std::deque<Envelope>& messages, std::size_t limit, SendPipe& pipe);

private:
  SafeQueue<Envelope>& m_controlQueue;
  SafeQueue<Envelope>& m_dataQueue;
  SafeQueue<Wire::WireMessagePtr>& m_encodedQueue;

  std::deque<Envelope> m_control;
  std::deque<Envelope> m_data;

  // Kept between calls for their buffers.
  std::deque<Envelope> m_batch;
  std::deque<Wire::WireMessagePtr> m_encodedBatch;
};

}  // namespace Wisp

#endif  // SENDBACKLOG_H
