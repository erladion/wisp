#ifndef WORKERINTERFACE_H
#define WORKERINTERFACE_H

#include <chrono>
#include <cstdint>
#include <functional>
#include <string>

#include "wireframe.h"

namespace Wisp {

using WorkerMessageCallback = std::function<void(const Envelope&)>;
using WorkerStatusCallback = std::function<void(bool)>;
using WorkerResetCallback = std::function<void()>;

class WorkerInterface {
public:
  virtual ~WorkerInterface() = default;

  virtual void start() = 0;
  virtual void stop() = 0;

  // Sink parameters: pass with std::move to hand the envelope over without
  // copying its payload; passing an lvalue costs one copy. The header is
  // serialized on the worker thread, at send time.
  virtual bool writeMessage(Envelope msg) = 0;
  virtual bool writeControlMessage(Envelope msg) = 0;

  // Fan-out path: hand any number of links the same already-encoded message.
  // The header is encoded and the payload materialized once by the caller, so
  // each additional link costs a refcount bump instead of an encode and a
  // copy. The broker floods peers this way; a client publishing to its one
  // broker has nothing to fan out and uses writeMessage above.
  virtual bool writeEncoded(Wire::WireMessagePtr msg) = 0;

  virtual void setMessageCallback(WorkerMessageCallback cb) = 0;

  /* Called when the broker has lost this client's session and wants every
     subscription again. Set it before start().

     Runs on the worker thread, so it neither waits for a client that is busy
     with other messages nor gets lost when there are too many of them. Without
     it a __RESET__ is delivered like any other message, and can be. */
  virtual void setResetCallback(WorkerResetCallback cb) = 0;

  /* Block until the broker has processed everything handed to this worker
     before the call, or `timeout` elapses.

     The broker answers every __HEARTBEAT__ with a __HEARTBEAT_ACK__, and a
     connection delivers in order, so an ack is evidence that what went out
     ahead of the heartbeat drawing it has already been routed. That is what
     makes a publish confirmable and a subscription usable the moment this
     returns, rather than at some unknown later point.

     False on timeout, or when the worker is stopped or offline - neither is
     terminal, and nothing queued is lost either way. */
  virtual bool sync(std::chrono::milliseconds timeout) = 0;

  /* The id of the broker this worker is connected to, or "" while it is not
     known yet.

     A broker names itself on its own control answers, so this is latched from
     the first one - which, since a client is only reported online once the
     broker has answered something, always lands before any application message
     can be dispatched. Compared against a message's origin_broker_id, it is
     what separates traffic published on this broker from traffic that crossed a
     peer link (see Origin). Stays empty against a broker predating the field;
     callers must read that as "unknown", not "remote". */
  virtual std::string brokerId() const = 0;

  // Messages this worker accepted but could not put on the wire, because the
  // send pipe to the broker was full (publishing faster than the broker
  // drains, or the broker is unreachable). Delivery is best-effort, so these
  // are dropped rather than queued forever - this counter is how a publisher
  // finds out it is over-publishing.
  virtual std::uint64_t droppedSends() const = 0;
};

}  // namespace Wisp

#endif  // WORKERINTERFACE_H
