#include "zmqworker.h"

#include "logger.h"
#include "messagekeys.h"
#include "threadsignals.h"
#include "wireframe.h"
#include "zmqframes.h"

#include <deque>

namespace Wisp {

namespace {
// In-process wake channel between producer threads and the run() loop. A fresh
// endpoint name is minted per start() (see below) rather than using a fixed one:
// a stop()/start() restart reuses the worker's context, and rebinding the same
// inproc name can race the previous bind's teardown - surfacing as "Address
// already in use" on the rebind.
constexpr const char* WAKE_ENDPOINT_PREFIX = "inproc://worker_wake_";
std::atomic<std::uint64_t> g_wakeCounter{0};

/* How many control messages the client can have in flight before any are
   lost, on the queue and again in the send backlog.

   Answering a __RESET__ means re-sending every subscription held, in one
   burst, and losing any of them costs a topic silently. So the bound is
   derived from the broker's per-client subscription cap rather than picked -
   raising that cap raises this with it - plus headroom for the connect and
   request/reply control traffic travelling alongside. */
constexpr std::size_t CONTROL_BACKLOG_LIMIT = MAX_SUBSCRIPTIONS_PER_CLIENT + 1024;

/* The same for data held back while a control message is still on its way (see
   the send ordering in runLoop). Losing data is what best-effort delivery
   already permits, so this is only wide enough to ride out the poll iteration
   or two that control takes to drain, and matches the outbound queue's own
   depth rather than the subscription cap. */
constexpr std::size_t DATA_BACKLOG_LIMIT = 5000;

// How long a producer waits for room in a worker queue before giving up. Short
// enough that a stalled worker can't hold a caller for long, long enough to
// ride out a brief burst.
constexpr std::chrono::milliseconds QUEUE_WAIT{100};

// How long a new connection goes unanswered before the log says what may be
// wrong. Past the default heartbeat, so a broker has had two chances to answer.
constexpr std::chrono::seconds NO_ANSWER_HINT_DELAY{5};

// Lets one send loop serve both the envelope queues and the pre-encoded one.
const Envelope& deref(const Envelope& env) {
  return env;
}

const Wire::WireMessage& deref(const Wire::WireMessagePtr& msg) {
  return *msg;
}
}  // namespace

ZmqWorker::ZmqWorker(const ConnectionConfig& config, SafeQueue<Envelope>* inboundQueue, WorkerStatusCallback statusCb)
    : m_config(config),
      m_pInboundQueue(inboundQueue),
      m_statusCallback(statusCb),
      m_running(false),
      m_context(1),
      m_wakePush(m_context, ZMQ_PUSH),
      m_controlQueue(CONTROL_BACKLOG_LIMIT),
      m_hasEncoded(false),
      m_droppedSends(0),
      m_dropLogThrottle(),
      m_heartbeatsSent(0),
      m_acksReceived(0),
      m_syncRequested(false),
      m_syncTarget(0) {}

ZmqWorker::~ZmqWorker() {
  stop();
}

void ZmqWorker::start() {
  // Starting twice would assign over a joinable std::thread - std::terminate.
  if (m_workerThread.joinable()) {
    Logger::Log(Logger::Warning, "ZmqWorker::start() called while already running - ignored");
    return;
  }

  {
    // (Re)create the wake pipe on every start: an inproc pipe does not survive
    // its bound peer, so after a stop() the previous PUSH would ping into the
    // void and sends would silently regress to poll-timeout latency. run()
    // binds the PULL end; connect-before-bind is fine on inproc (zmq >= 4.2).
    std::lock_guard<std::mutex> lock(m_wakeMutex);
    m_wakeEndpoint = WAKE_ENDPOINT_PREFIX + std::to_string(g_wakeCounter.fetch_add(1, std::memory_order_relaxed));
    m_wakePush = zmq::socket_t(m_context, ZMQ_PUSH);
    m_wakePush.set(zmq::sockopt::linger, 0);
    m_wakePush.connect(m_wakeEndpoint);
  }

  m_running = true;
  m_workerThread = std::thread(&ZmqWorker::run, this);
}

void ZmqWorker::stop() {
  m_running = false;
  /* A sync() waiting on an ack that can no longer come must fail now rather
     than sleep out its timeout against a stopped worker. The lock is taken and
     dropped rather than held: m_running is not guarded by it, so without
     passing through it a waiter sitting between its predicate check and its
     wait would miss this notify entirely. */
  {
    std::lock_guard<std::mutex> lock(m_syncMutex);
  }
  m_syncCv.notify_all();
  if (m_workerThread.joinable()) {
    m_workerThread.join();
  }
}

void ZmqWorker::noteBrokerId(const std::string& brokerId) {
  if (brokerId.empty()) {
    return;
  }
  std::lock_guard<std::mutex> lock(m_brokerIdMutex);
  m_brokerId = brokerId;
}

std::string ZmqWorker::brokerId() const {
  std::lock_guard<std::mutex> lock(m_brokerIdMutex);
  return m_brokerId;
}

bool ZmqWorker::sync(std::chrono::milliseconds timeout) {
  std::lock_guard<std::mutex> callLock(m_syncCallMutex);
  if (!m_running) {
    return false;
  }

  const auto deadline = std::chrono::steady_clock::now() + timeout;

  std::unique_lock<std::mutex> lock(m_syncMutex);
  m_syncTarget = 0;
  m_syncRequested = true;
  lock.unlock();
  // The loop may be asleep on its poll timeout; the request is only useful once
  // it looks.
  wake();
  lock.lock();

  /* The loop sends the heartbeat once everything queued before this call is on
     the wire, and reports which one it was. Withdrawing the request on failure
     is safe under the lock: either the loop has already set a target, or its
     own check of m_syncRequested has yet to run and will now find it false. */
  m_syncCv.wait_until(lock, deadline, [this] { return m_syncTarget != 0 || !m_running; });
  if (m_syncTarget == 0) {
    m_syncRequested = false;
    return false;
  }

  /* Acks pair with heartbeats in order, so reaching this index means ours came
     back - and with it, everything sent ahead of it. The answer is that fact
     alone: a worker stopping immediately after the ack arrived does not undo
     what the broker had already processed. */
  const std::uint64_t target = m_syncTarget;
  m_syncCv.wait_until(lock, deadline, [this, target] { return m_acksReceived >= target || !m_running; });
  return m_acksReceived >= target;
}

// Ping the run() loop only when the queue was empty: a non-empty queue means a
// wakeup is already pending, so further pings would just be drained and
// discarded. `timeout` bounds the wait for room; past it the message is
// dropped, as best-effort delivery does everywhere else in the stack.
template <typename T>
bool ZmqWorker::enqueue(SafeQueue<T>& queue, T msg, std::chrono::milliseconds timeout) {
  bool wasEmpty = false;
  if (!queue.push(std::move(msg), timeout, wasEmpty)) {
    return false;
  }
  if (wasEmpty) {
    wake();
  }
  return true;
}

bool ZmqWorker::writeMessage(Envelope msg) {
  return enqueue(m_outboundQueue, std::move(msg), QUEUE_WAIT);
}

bool ZmqWorker::writeControlMessage(Envelope msg) {
  return enqueue(m_controlQueue, std::move(msg), QUEUE_WAIT);
}

/* Never waits for room, unlike the queues above.

   This is the fan-out path (see WorkerInterface::writeEncoded): one producer
   hands the same message to many workers in turn, so waiting for room would
   let one dead link set the pace for all the others. Forwarded traffic is
   data, best-effort like data everywhere else, so a full queue drops it. */
bool ZmqWorker::writeEncoded(Wire::WireMessagePtr msg) {
  // Relaxed: the queue's own mutex synchronizes the message itself, and a
  // momentarily stale read only costs one extra poll cycle before the drain.
  m_hasEncoded.store(true, std::memory_order_relaxed);
  return enqueue(m_encodedQueue, std::move(msg), std::chrono::milliseconds::zero());
}

// A refused send means the pipe to the broker is full: the client is
// publishing faster than the broker drains, or the broker is gone. Best-effort
// delivery drops the message, but silence would leave the publisher with no
// way to notice, so count every one and report periodically (see LogThrottle).
void ZmqWorker::noteDroppedSend() {
  const std::uint64_t total = m_droppedSends.fetch_add(1, std::memory_order_relaxed) + 1;

  if (!m_dropLogThrottle.ready()) {
    return;
  }
  Logger::Log(Logger::Warning, "Client '" + m_config.clientId + "' dropped " + std::to_string(total) +
                                   " message(s) so far: the send pipe to the broker is full (publishing faster than it can be delivered)");
}

void ZmqWorker::wake() {
  // A refused send is fine: pings already in the pipe guarantee a wakeup, and
  // anything queued before run() binds the PULL end is picked up by the
  // poll-timeout queue drain.
  std::lock_guard<std::mutex> lock(m_wakeMutex);
  zmq::message_t ping;
  (void)m_wakePush.send(ping, zmq::send_flags::dontwait);
}

void ZmqWorker::setMessageCallback(WorkerMessageCallback callback) {
  m_messageCallback = callback;
}

void ZmqWorker::run() {
  blockHostSignals();
  try {
    runLoop();
  } catch (const zmq::error_t& e) {
    // Nothing here is recoverable from inside the thread (a malformed
    // address or an invalid routing id stays wrong on retry), so report
    // offline and exit cleanly; stop() can still join us.
    Logger::Log(Logger::Error, "Client '" + m_config.clientId + "' connection worker stopped: " + std::string(e.what()) +
                                   " - check the address and client id in the ConnectionConfig");
    if (m_statusCallback) {
      m_statusCallback(false);
    }
  }
}

void ZmqWorker::runLoop() {
  zmq::socket_t socket(m_context, ZMQ_DEALER);
  // Small linger so the shutdown drain below can reach the wire; bounded so
  // a dead broker can't stall close() for long.
  socket.set(zmq::sockopt::linger, 100);
  socket.set(zmq::sockopt::routing_id, m_config.clientId);
  socket.set(zmq::sockopt::maxmsgsize, MAX_MESSAGE_SIZE_BYTES);
  socket.connect(m_config.address);

  zmq::socket_t wakePull(m_context, ZMQ_PULL);
  wakePull.set(zmq::sockopt::linger, 0);
  // m_wakeEndpoint was set in start() before this thread launched, and is only
  // reassigned by the next start() (after this thread is joined), so reading it
  // here without the lock is safe.
  wakePull.bind(m_wakeEndpoint);

  // Lead with CONNECT before anything else on the socket: a session that
  // announces itself is registered silently, while any other first message
  // from an unknown identity draws a __RESET__ (see PROTOCOL.md, Sessions).
  (void)Wire::send(socket, Wire::makeControlHeader(Keys::CONNECT, m_config.clientId), std::string());

  // Heartbeat cadence and offline detection come from the connection config;
  // non-positive values fall back to the defaults. The silence window must
  // exceed the heartbeat interval or the connection would flap offline
  // between heartbeats - correct such configs upward rather than honor them.
  const auto heartbeatInterval = std::chrono::milliseconds(m_config.keepAliveTime > 0 ? m_config.keepAliveTime : 3000);
  auto serverTimeout = std::chrono::milliseconds(m_config.keepAliveTimeout > 0 ? m_config.keepAliveTimeout : 10000);
  if (serverTimeout <= heartbeatInterval) {
    serverTimeout = heartbeatInterval * 3;
    Logger::Log(Logger::Warning, "keepAliveTimeout <= keepAliveTime; raising the timeout to " + std::to_string(serverTimeout.count()) + " ms");
  }

  // Idle tick only: sends and receives wake the poll via sockets, so this
  // just paces heartbeat/timeout checks. Keep it well under the heartbeat
  // interval; raising it further mostly saves idle wakeups.
  auto pollTimeout = std::chrono::milliseconds(100);
  auto lastHeartbeat = std::chrono::steady_clock::now() - heartbeatInterval;
  bool isOnline = false;
  auto lastRxTime = std::chrono::steady_clock::now();
  // Only until the first answer; losing a broker later is reported as that.
  bool awaitingFirstAnswer = true;

  if (m_statusCallback) {
    m_statusCallback(isOnline);
  }

  std::deque<Envelope> batch;
  std::deque<Wire::WireMessagePtr> encodedBatch;
  // Control messages waiting for room in the send pipe; see flushControl.
  std::deque<Envelope> controlBacklog;
  // Data waiting for the control ahead of it to be sent; see the send ordering
  // below.
  std::deque<Envelope> dataBacklog;

  // Envelopes are serialized here; pre-encoded messages go straight out.
  const auto sendBatch = [&](auto& queued) {
    for (const auto& msg : queued) {
      const bool sent = Wire::send(socket, deref(msg));
      if (!sent) {
        noteDroppedSend();
      }
    }
  };

  /* Send as much of the control backlog as the pipe will take, in order.
     True once it is empty.

     Control messages are state, not data. A dropped data message costs one
     message and tells the publisher it is outrunning the broker; a dropped
     __SUBSCRIBE__ costs a topic silently, until something triggers a RESET.
     So these are held and retried rather than dropped - a client re-sending a
     full subscription set (RESET recovery) exceeds the socket's send
     high-water mark long before it exceeds anything else. */
  const auto flushControl = [&] {
    while (!controlBacklog.empty()) {
      if (!Wire::send(socket, controlBacklog.front())) {
        return false;
      }
      controlBacklog.pop_front();
    }
    return true;
  };

  // Reused across receives; when the envelope is moved into the inbound queue
  // its buffers are stolen anyway, but on the callback path (peer links) the
  // reuse makes repeated parses allocation-free.
  Envelope inbound;
  bool didWork = false;
  while (m_running) {
    // POLLOUT only while control messages are waiting, so the retry happens
    // the moment the pipe has room instead of after a poll timeout.
    short socketEvents = ZMQ_POLLIN;
    if (!controlBacklog.empty()) {
      socketEvents |= ZMQ_POLLOUT;
    }
    zmq::pollitem_t items[] = {
        {socket.handle(), 0, socketEvents, 0},
        {wakePull.handle(), 0, ZMQ_POLLIN, 0},
    };

    // A pending backlog always waits on the poll: spinning at a zero timeout
    // would burn the CPU until the pipe drains, which is what POLLOUT is for.
    const bool spin = didWork && controlBacklog.empty();
    zmq::poll(items, 2, spin ? std::chrono::milliseconds(0) : pollTimeout);
    didWork = false;

    // Clear pending wake pings; the queue drains below pick up the data.
    if (items[1].revents & ZMQ_POLLIN) {
      zmq::message_t ping;
      while (wakePull.recv(ping, zmq::recv_flags::dontwait)) {
      }
    }

    if (items[0].revents & ZMQ_POLLIN) {
      // DEALER never carries the routing-id frame, so the first frame is the
      // header - Wire::recv reads it plus any payload continuation frame.
      if (Wire::recv(socket, inbound, zmq::recv_flags::none)) {
        didWork = true;
        lastRxTime = std::chrono::steady_clock::now();

        // Before the status callback below, which is what makes the client send
        // its subscriptions: the broker is identified before anything it routes
        // can come back (see WorkerInterface::brokerId).
        if (inbound.header.handler_key() == Keys::HEARTBEAT_ACK || inbound.header.handler_key() == Keys::RESET) {
          noteBrokerId(inbound.header.sender_id());
        }

        if (!isOnline) {
          isOnline = true;
          awaitingFirstAnswer = false;
          if (m_statusCallback) {
            m_statusCallback(isOnline);
          }
        }

        if (inbound.header.handler_key() == Keys::HEARTBEAT_ACK) {
          // Liveness (lastRxTime was updated above), and the evidence sync()
          // waits on: the Nth ack answers the Nth heartbeat.
          {
            std::lock_guard<std::mutex> syncLock(m_syncMutex);
            m_acksReceived++;
          }
          m_syncCv.notify_all();
        } else if (m_pInboundQueue) {
          // Single timed attempt: if the consumer can't keep up, drop -
          // delivery is best-effort everywhere else in the stack too.
          (void)m_pInboundQueue->push(std::move(inbound), std::chrono::milliseconds(100));
        } else if (m_messageCallback) {
          m_messageCallback(inbound);
        }
      }
    }

    // Each queue drains in one lock acquisition per wakeup instead of one per
    // element. dontwait sends: a full send pipe (broker down or stalled) must
    // not wedge this thread - stop() needs the loop alive to join it. Overflow
    // is dropped; subscriptions resync via the RESET handshake on reconnect.
    if (m_controlQueue.drainTo(batch) > 0) {
      for (Envelope& queued : batch) {
        controlBacklog.push_back(std::move(queued));
      }
    }
    if (!controlBacklog.empty()) {
      // Bounded so an unreachable broker can't grow this without limit. The
      // oldest go first, and are counted like any other dropped send; the
      // RESET handshake rebuilds subscription state once the link is back.
      while (controlBacklog.size() > CONTROL_BACKLOG_LIMIT) {
        controlBacklog.pop_front();
        noteDroppedSend();
      }
      if (flushControl()) {
        didWork = true;
      }
    }

    // Data messages wait for the connection to be online. Not a protocol
    // requirement (the broker routes a publish even from an unknown session);
    // holding just avoids pushing payloads at a broker that may not be
    // reachable. Messages queued while offline are held, not dropped.
    if (isOnline && m_outboundQueue.drainTo(batch) > 0) {
      // Straight from the drain when there is nothing to be ordered against,
      // which is the steady state: the control queue only fills when the
      // application subscribes, and heartbeats bypass it. Only the case that
      // has to wait pays for the move into the backlog.
      if (dataBacklog.empty() && controlBacklog.empty() && m_controlQueue.empty()) {
        sendBatch(batch);
        didWork = true;
      } else {
        for (Envelope& queued : batch) {
          dataBacklog.push_back(std::move(queued));
        }
        // Bounded like the control backlog: a producer must not be able to grow
        // this without limit while the send is held.
        while (dataBacklog.size() > DATA_BACKLOG_LIMIT) {
          dataBacklog.pop_front();
          noteDroppedSend();
        }
      }
    }

    /* Data leaves only once no control message is still waiting anywhere -
       above for the common path, here for what had to wait.

       Control carries state that data depends on: a publish arriving ahead of
       its client's __SUBSCRIBE__ is routed by a broker that does not have the
       subscription yet. A request loses its reply exactly that way, since the
       reply topic is subscribed by a control message sent just before it.

       Both conditions are needed. The backlog can hold a __SUBSCRIBE__
       flushControl() could not place in a full pipe; the queue can hold one
       pushed after this iteration's control drain, which is the wider window of
       the two - a producer sending a control message and then a data message
       lands either side of it in ordinary use. Checking the queue *after*
       draining the data is what makes the order sound: anything enqueued before
       the data now in hand is by then either sent or still in that queue.

       Delaying costs a poll iteration at most, since control drains every one
       of them. */
    if (!dataBacklog.empty() && controlBacklog.empty() && m_controlQueue.empty()) {
      sendBatch(dataBacklog);
      dataBacklog.clear();
      didWork = true;
    }

    /* Pre-encoded data (peer links). Gated on control the same way, but without
       a backlog of its own: a peer link subscribes only as interest changes, so
       the narrow window this leaves can only cost a forwarded message at that
       instant - which peer delivery already
       treats as droppable, unlike a client's request losing its reply. */
    if (isOnline && controlBacklog.empty() && m_controlQueue.empty() && m_hasEncoded.load(std::memory_order_relaxed) &&
        m_encodedQueue.drainTo(encodedBatch) > 0) {
      sendBatch(encodedBatch);
      didWork = true;
    }

    /* A pending sync()'s heartbeat, sent from here rather than by the caller
       because this is the only place that knows everything queued ahead of it
       has gone out. Every queue and backlog being empty is that condition; the
       ack it draws is then evidence for all of it.

       An offline worker holds its data, so a queue stays non-empty and no
       heartbeat is sent - the waiting sync() times out, which is the honest
       answer while there is no broker to have processed anything. */
    if (isOnline && controlBacklog.empty() && dataBacklog.empty() && m_controlQueue.empty() && m_outboundQueue.empty() && m_encodedQueue.empty()) {
      std::unique_lock<std::mutex> syncLock(m_syncMutex);
      if (m_syncRequested) {
        m_syncRequested = false;
        syncLock.unlock();
        sendHeartbeat(socket);
        lastHeartbeat = std::chrono::steady_clock::now();
        syncLock.lock();
        m_syncTarget = m_heartbeatsSent;
        syncLock.unlock();
        m_syncCv.notify_all();
      }
    }

    auto now = std::chrono::steady_clock::now();
    if (now - lastHeartbeat > heartbeatInterval) {
      sendHeartbeat(socket);
      lastHeartbeat = now;
    }

    /* ZeroMQ reports neither of these: a connect succeeds with nobody there, and
       a ROUTER silently ignores a second peer with an id it already has. */
    if (awaitingFirstAnswer && now - lastRxTime > NO_ANSWER_HINT_DELAY) {
      awaitingFirstAnswer = false;
      Logger::Log(Logger::Warning, "Client '" + m_config.clientId + "' has had no answer from " + m_config.address +
                                       " - either no broker is reachable there, or another client is already connected with the same client id. "
                                       "Still trying.");
    }

    if (isOnline && (now - lastRxTime > serverTimeout)) {
      Logger::Log(Logger::Error, "Server timed out! Switching to OFFLINE.");
      isOnline = false;
      if (m_statusCallback) {
        m_statusCallback(false);
      }
    }
  }

  // Final drain so control messages queued during shutdown (DISCONNECT from
  // ConnectionManager::shutdown()) are sent before the socket closes; without
  // it the broker only notices the disconnect via its zombie timeout. Retried
  // briefly for the same reason the loop retries, then abandoned - shutdown
  // must not block on a broker that is not reading.
  m_controlQueue.drainTo(batch);
  for (Envelope& queued : batch) {
    controlBacklog.push_back(std::move(queued));
  }
  for (int attempt = 0; attempt < 100 && !flushControl(); ++attempt) {
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }

  socket.close();
}

void ZmqWorker::sendHeartbeat(zmq::socket_t& socket) {
  (void)Wire::send(socket, Wire::makeControlHeader(Keys::HEARTBEAT, m_config.clientId), std::string());
  // Counted whoever asked for it: sync() identifies its own ack by position,
  // so every heartbeat on the wire has to advance the count.
  std::lock_guard<std::mutex> lock(m_syncMutex);
  m_heartbeatsSent++;
}

}  // namespace Wisp
