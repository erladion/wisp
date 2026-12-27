#include "zmqworker.h"

#include "logger.h"
#include "messagekeys.h"
#include "threadsignals.h"
#include "wireframe.h"
#include "zmqframes.h"

namespace Wisp {

namespace {
// In-process wake channel between producer threads and the run() loop. A fresh
// endpoint name is minted per start() (see below) rather than using a fixed one:
// a stop()/start() restart reuses the worker's context, and rebinding the same
// inproc name can race the previous bind's teardown - surfacing as "Address
// already in use" on the rebind.
constexpr const char* WAKE_ENDPOINT_PREFIX = "inproc://worker_wake_";
std::atomic<std::uint64_t> g_wakeCounter{0};

// How long a producer waits for room in a worker queue before giving up. Short
// enough that a stalled worker can't hold a caller for long, long enough to
// ride out a brief burst.
constexpr std::chrono::milliseconds QUEUE_WAIT{100};

// How long a new connection goes unanswered before the log says what may be
// wrong. Past the default heartbeat, so a broker has had two chances to answer.
constexpr std::chrono::seconds NO_ANSWER_HINT_DELAY{5};

// The worker whose thread this is, if any; see ZmqWorker::enqueue.
thread_local const ZmqWorker* t_pCurrentWorker = nullptr;

}  // namespace

class ZmqWorker::SocketPipe final : public SendPipe {
public:
  SocketPipe(ZmqWorker& worker, zmq::socket_t& socket) : m_worker(worker), m_socket(socket) {}

  bool send(const Envelope& message) override { return Wire::send(m_socket, message); }
  bool send(const Wire::WireMessage& message) override { return Wire::send(m_socket, message); }
  void noteDropped() override { m_worker.noteDroppedSend(); }

private:
  ZmqWorker& m_worker;
  zmq::socket_t& m_socket;
};

ZmqWorker::ZmqWorker(const ConnectionConfig& config, SafeQueue<Envelope>* inboundQueue, WorkerStatusCallback statusCb)
    : m_config(config),
      m_pInboundQueue(inboundQueue),
      m_statusCallback(statusCb),
      m_running(false),
      m_context(1),
      m_wakePush(m_context, ZMQ_PUSH),
      m_controlQueue(SendBacklog::ControlLimit),
      m_backlog(m_controlQueue, m_outboundQueue, m_encodedQueue),
      m_droppedSends(0),
      m_dropLogThrottle(),
      m_droppedReceives(0),
      m_receiveDropLogThrottle(),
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
  if (t_pCurrentWorker == this) {
    timeout = std::chrono::milliseconds::zero();
  }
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

// The consumer has fallen a whole queue behind. Only logged: unlike a send,
// nobody can act on the count in the program.
void ZmqWorker::noteDroppedReceive() {
  m_droppedReceives++;
  if (!m_receiveDropLogThrottle.ready()) {
    return;
  }
  Logger::Log(Logger::Warning, "Client '" + m_config.clientId + "' lost " + std::to_string(m_droppedReceives) +
                                   " received message(s) so far: its callbacks are not keeping up");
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

void ZmqWorker::setResetCallback(WorkerResetCallback callback) {
  m_resetCallback = callback;
}

void ZmqWorker::run() {
  blockHostSignals();
  t_pCurrentWorker = this;
  try {
    runLoop();
  } catch (const zmq::error_t& e) {
    // Nothing here is recoverable from inside the thread (a malformed
    // address or an invalid routing id stays wrong on retry), so report
    // offline and exit cleanly; stop() can still join us.
    Logger::Log(Logger::Error, "Client '" + m_config.clientId + "' connection worker stopped: " + std::string(e.what()) +
                                   " - check the address and client id in the ConnectionConfig");
    reportStatus(false);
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

  LinkState link = initialLinkState();
  reportStatus(link.isOnline);

  SocketPipe pipe(*this, socket);

  // Idle tick only: sends and receives wake the poll via sockets, so this
  // just paces heartbeat/timeout checks. Keep it well under the heartbeat
  // interval; raising it further mostly saves idle wakeups.
  const auto pollTimeout = std::chrono::milliseconds(100);

  // Reused across receives; when the envelope is moved into the inbound queue
  // its buffers are stolen anyway, but on the callback path (peer links) the
  // reuse makes repeated parses allocation-free.
  Envelope inbound;
  bool didWork = false;
  while (m_running) {
    // POLLOUT only while control messages are waiting, so the retry happens
    // the moment the pipe has room instead of after a poll timeout.
    const bool isBlocked = m_backlog.isBlocked();
    zmq::pollitem_t items[] = {
        {socket.handle(), 0, static_cast<short>(isBlocked ? ZMQ_POLLIN | ZMQ_POLLOUT : ZMQ_POLLIN), 0},
        {wakePull.handle(), 0, ZMQ_POLLIN, 0},
    };

    // A pending backlog always waits on the poll: spinning at a zero timeout
    // would burn the CPU until the pipe drains, which is what POLLOUT is for.
    zmq::poll(items, 2, didWork && !isBlocked ? std::chrono::milliseconds(0) : pollTimeout);
    didWork = false;

    // Clear pending wake pings; the backlog below picks up the data.
    if (items[1].revents & ZMQ_POLLIN) {
      zmq::message_t ping;
      while (wakePull.recv(ping, zmq::recv_flags::dontwait)) {
      }
    }

    if (items[0].revents & ZMQ_POLLIN) {
      didWork = receive(socket, link, inbound);
    }
    didWork = m_backlog.pump(pipe, link.isOnline) || didWork;

    // An offline worker holds its data, so it answers no sync(): there is no
    // broker to have processed anything.
    if (link.isOnline && m_backlog.isEmpty()) {
      answerSync(socket, link);
    }
    checkLiveness(socket, link);
  }

  // Final drain so control messages queued during shutdown (DISCONNECT from
  // ConnectionManager::shutdown()) are sent before the socket closes; without
  // it the broker only notices the disconnect via its zombie timeout. Retried
  // briefly for the same reason the loop retries, then abandoned - shutdown
  // must not block on a broker that is not reading.
  for (int attempt = 0; attempt < 100 && !m_backlog.pumpControl(pipe); ++attempt) {
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }

  socket.close();
}

ZmqWorker::LinkState ZmqWorker::initialLinkState() const {
  // Heartbeat cadence and offline detection come from the connection config;
  // non-positive values fall back to the defaults. The silence window must
  // exceed the heartbeat interval or the connection would flap offline
  // between heartbeats - correct such configs upward rather than honor them.
  LinkState link;
  link.heartbeatInterval = std::chrono::milliseconds(m_config.keepAliveTime > 0 ? m_config.keepAliveTime : 3000);
  link.serverTimeout = std::chrono::milliseconds(m_config.keepAliveTimeout > 0 ? m_config.keepAliveTimeout : 10000);
  if (link.serverTimeout <= link.heartbeatInterval) {
    link.serverTimeout = link.heartbeatInterval * 3;
    Logger::Log(Logger::Warning, "keepAliveTimeout <= keepAliveTime; raising the timeout to " + std::to_string(link.serverTimeout.count()) + " ms");
  }

  link.lastReceived = std::chrono::steady_clock::now();
  link.lastHeartbeat = link.lastReceived - link.heartbeatInterval;  // due at once
  return link;
}

bool ZmqWorker::receive(zmq::socket_t& socket, LinkState& link, Envelope& inbound) {
  // DEALER never carries the routing-id frame, so the first frame is the
  // header - Wire::recv reads it plus any payload continuation frame.
  if (!Wire::recv(socket, inbound, zmq::recv_flags::none)) {
    return false;
  }
  link.lastReceived = std::chrono::steady_clock::now();

  const std::string& key = inbound.header.handler_key();
  const bool isAck = key == Keys::HEARTBEAT_ACK;
  const bool isReset = key == Keys::RESET;

  // Before the status callback below, which is what makes the client send
  // its subscriptions: the broker is identified before anything it routes
  // can come back (see WorkerInterface::brokerId).
  if (isAck || isReset) {
    noteBrokerId(inbound.header.sender_id());
  }

  const bool isComingOnline = !link.isOnline;
  if (isComingOnline) {
    link.isOnline = true;
    link.isAwaitingFirstAnswer = false;
    reportStatus(true);
  }

  if (isAck) {
    // Liveness, noted above, and the evidence sync() waits on: the Nth ack
    // answers the Nth heartbeat.
    {
      std::lock_guard<std::mutex> syncLock(m_syncMutex);
      m_acksReceived++;
    }
    m_syncCv.notify_all();
  } else if (isReset && m_resetCallback) {
    // Coming online has just made the client send its subscriptions.
    if (!isComingOnline || !m_statusCallback) {
      m_resetCallback();
    }
  } else {
    deliver(inbound);
  }
  return true;
}

void ZmqWorker::deliver(Envelope& inbound) {
  if (m_pInboundQueue) {
    // Single timed attempt: if the consumer can't keep up, drop -
    // delivery is best-effort everywhere else in the stack too.
    if (!m_pInboundQueue->push(std::move(inbound), QUEUE_WAIT) && m_running) {
      noteDroppedReceive();
    }
  } else if (m_messageCallback) {
    m_messageCallback(inbound);
  }
}

void ZmqWorker::answerSync(zmq::socket_t& socket, LinkState& link) {
  std::unique_lock<std::mutex> lock(m_syncMutex);
  if (!m_syncRequested) {
    return;
  }
  m_syncRequested = false;
  lock.unlock();
  sendHeartbeat(socket);
  link.lastHeartbeat = std::chrono::steady_clock::now();
  lock.lock();
  m_syncTarget = m_heartbeatsSent;
  lock.unlock();
  m_syncCv.notify_all();
}

void ZmqWorker::checkLiveness(zmq::socket_t& socket, LinkState& link) {
  const auto now = std::chrono::steady_clock::now();
  if (now - link.lastHeartbeat > link.heartbeatInterval) {
    sendHeartbeat(socket);
    link.lastHeartbeat = now;
  }

  /* ZeroMQ reports neither of these: a connect succeeds with nobody there, and
     a ROUTER silently ignores a second peer with an id it already has. */
  if (link.isAwaitingFirstAnswer && now - link.lastReceived > NO_ANSWER_HINT_DELAY) {
    link.isAwaitingFirstAnswer = false;
    Logger::Log(Logger::Warning, "Client '" + m_config.clientId + "' has had no answer from " + m_config.address +
                                     " - either no broker is reachable there, or another client is already connected with the same client id. "
                                     "Still trying.");
  }

  if (link.isOnline && now - link.lastReceived > link.serverTimeout) {
    Logger::Log(Logger::Error, "Server timed out! Switching to OFFLINE.");
    link.isOnline = false;
    reportStatus(false);
  }
}

void ZmqWorker::reportStatus(bool isOnline) {
  if (m_statusCallback) {
    m_statusCallback(isOnline);
  }
}

void ZmqWorker::sendHeartbeat(zmq::socket_t& socket) {
  (void)Wire::send(socket, Wire::makeControlHeader(Keys::HEARTBEAT, m_config.clientId), std::string());
  // Counted whoever asked for it: sync() identifies its own ack by position,
  // so every heartbeat on the wire has to advance the count.
  std::lock_guard<std::mutex> lock(m_syncMutex);
  m_heartbeatsSent++;
}

}  // namespace Wisp
