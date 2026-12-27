#ifndef ZMQWORKER_H
#define ZMQWORKER_H

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <functional>
#include <mutex>
#include <thread>

#include <zmq.hpp>

#include "config.h"
#include "logger.h"
#include "safequeue.h"
#include "sendbacklog.h"
#include "wireframe.h"
#include "workerinterface.h"

namespace Wisp {

class ZmqWorker final : public WorkerInterface {
public:
  ZmqWorker(const ConnectionConfig& config, SafeQueue<Envelope>* inboundQueue, WorkerStatusCallback statusCb);
  ~ZmqWorker();

  void start() override;
  void stop() override;
  bool writeMessage(Envelope msg) override;
  bool writeControlMessage(Envelope msg) override;
  bool writeEncoded(Wire::WireMessagePtr msg) override;
  void setMessageCallback(WorkerMessageCallback callback) override;
  void setResetCallback(WorkerResetCallback callback) override;
  std::string brokerId() const override;
  std::uint64_t droppedSends() const override { return m_droppedSends.load(std::memory_order_relaxed); }

  // Serialized: the run loop tracks one pending request, so concurrent callers
  // wait their turn rather than sharing an answer.
  bool sync(std::chrono::milliseconds timeout) override;

private:
  // What the run loop knows about the connection.
  struct LinkState {
    std::chrono::milliseconds heartbeatInterval;
    std::chrono::milliseconds serverTimeout;
    std::chrono::steady_clock::time_point lastHeartbeat;
    std::chrono::steady_clock::time_point lastReceived;
    bool isOnline = false;
    // Only until the first answer; losing a broker later is reported as that.
    bool isAwaitingFirstAnswer = true;
  };

  class SocketPipe;

  // Thread entry: runs runLoop() behind an exception barrier. A zmq::error_t
  // from socket setup (malformed address, routing id outside 1-255 bytes)
  // must be logged and reported offline, not escape the thread and terminate
  // the process.
  void run();
  void runLoop();
  LinkState initialLinkState() const;
  // Take in one message. `inbound` is only passed in to reuse its buffers.
  bool receive(zmq::socket_t& socket, LinkState& link, Envelope& inbound);
  // Hand a message on to whoever this worker works for.
  void deliver(Envelope& inbound);
  // Send the heartbeat a waiting sync() asked for. Everything queued ahead of it
  // must have gone out.
  void answerSync(zmq::socket_t& socket, LinkState& link);
  // Heartbeat when due, and notice a broker that never answered or fell silent.
  void checkLiveness(zmq::socket_t& socket, LinkState& link);
  void reportStatus(bool isOnline);
  void sendHeartbeat(zmq::socket_t& socket);
  void wake();
  // Record the broker's own id from one of its control answers; ignores an
  // empty one, which is all an older broker sends.
  void noteBrokerId(const std::string& brokerId);
  // Queue `msg` and wake the run() loop if it may be asleep. `timeout` bounds
  // the wait for room; zero never blocks the caller. Nor does the worker's own
  // thread wait, being the one that makes room.
  template <typename T>
  bool enqueue(SafeQueue<T>& queue, T msg, std::chrono::milliseconds timeout);
  // Worker thread only (the throttles are unsynchronized).
  void noteDroppedSend();
  void noteDroppedReceive();

private:
  ConnectionConfig m_config;
  SafeQueue<Envelope>* m_pInboundQueue;
  WorkerStatusCallback m_statusCallback;
  WorkerMessageCallback m_messageCallback;
  WorkerResetCallback m_resetCallback;

  std::atomic<bool> m_running;
  std::thread m_workerThread;

  zmq::context_t m_context;

  // Pings the run() loop awake after a queue push so sends don't wait out the
  // poll timeout. Shared by all producer threads, hence the mutex. The endpoint
  // is minted fresh each start() so a restart never rebinds a lingering name.
  std::mutex m_wakeMutex;
  zmq::socket_t m_wakePush;
  std::string m_wakeEndpoint;

  SafeQueue<Envelope> m_controlQueue;
  SafeQueue<Envelope> m_outboundQueue;
  // Data messages that arrived already encoded (see writeEncoded). A worker
  // uses this or m_outboundQueue, never both: the broker's peer links publish
  // only pre-encoded messages, client links only envelopes.
  SafeQueue<Wire::WireMessagePtr> m_encodedQueue;
  // Takes from the three queues above, on the worker thread.
  SendBacklog m_backlog;

  // Latched by the worker thread from the broker's control answers, read by the
  // processing thread on the messages it dispatches (see brokerId()).
  mutable std::mutex m_brokerIdMutex;
  std::string m_brokerId;

  // Written by the worker thread, read by anyone (see droppedSends()).
  std::atomic<std::uint64_t> m_droppedSends;
  LogThrottle m_dropLogThrottle;
  std::uint64_t m_droppedReceives;
  LogThrottle m_receiveDropLogThrottle;

  /* sync() state, all guarded by m_syncMutex.

     Heartbeats and their acks pair up in order on one connection, so counting
     both is enough to recognize a particular heartbeat's answer: the Nth ack
     belongs to the Nth heartbeat. Counting acks alone would not do - the run
     loop's own periodic heartbeats draw acks too, and one of those arriving
     says nothing about a caller's messages.

     The request is handed to the run loop rather than sent here, because only
     the loop knows when everything queued ahead of it has actually gone out.
     A heartbeat sent from this side would travel the control queue, which is
     drained ahead of data - its ack would then prove nothing about a publish
     still waiting in the outbound one. */
  std::mutex m_syncMutex;
  std::condition_variable m_syncCv;
  std::uint64_t m_heartbeatsSent;
  std::uint64_t m_acksReceived;
  bool m_syncRequested;
  // Heartbeat index that answers the pending request; 0 until the loop sends it.
  std::uint64_t m_syncTarget;
  // Held for the whole of sync(), so one request is outstanding at a time.
  std::mutex m_syncCallMutex;
};

}  // namespace Wisp

#endif  // ZMQWORKER_H
