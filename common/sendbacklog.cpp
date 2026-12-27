#include "sendbacklog.h"

#include <utility>

namespace Wisp {

bool SendBacklog::pump(SendPipe& pipe, bool isOnline) {
  const bool hadControl = !isControlClear();
  bool didWork = pumpControl(pipe) && hadControl;

  if (!isOnline) {
    return didWork;
  }

  /* Whether control is clear is asked after draining the data, not before. A
     producer that queues control and then data may do both after the control
     drain above; the control is then still in its queue when the data is in
     hand, and that is what gives it away. */
  if (m_dataQueue.drainTo(m_batch) > 0) {
    if (m_data.empty() && isControlClear()) {
      sendData(pipe, m_batch);
      didWork = true;
    } else {
      append(m_data, m_batch, DataLimit, pipe);
    }
  }
  if (!m_data.empty() && isControlClear()) {
    sendData(pipe, m_data);
    m_data.clear();
    didWork = true;
  }

  /* Checked before draining, so control queued in between can still be
     overtaken. Only peer links send this way, and they subscribe as interest
     changes: at worst that costs a forwarded message. */
  if (isControlClear() && m_encodedQueue.drainTo(m_encodedBatch) > 0) {
    for (const Wire::WireMessagePtr& pMessage : m_encodedBatch) {
      if (!pipe.send(*pMessage)) {
        pipe.noteDropped();
      }
    }
    didWork = true;
  }
  return didWork;
}

bool SendBacklog::pumpControl(SendPipe& pipe) {
  if (m_controlQueue.drainTo(m_batch) > 0) {
    append(m_control, m_batch, ControlLimit, pipe);
  }
  while (!m_control.empty()) {
    if (!pipe.send(m_control.front())) {
      return false;
    }
    m_control.pop_front();
  }
  return true;
}

void SendBacklog::sendData(SendPipe& pipe, const std::deque<Envelope>& messages) {
  for (const Envelope& message : messages) {
    if (!pipe.send(message)) {
      pipe.noteDropped();
    }
  }
}

void SendBacklog::append(std::deque<Envelope>& backlog, std::deque<Envelope>& messages, std::size_t limit, SendPipe& pipe) {
  for (Envelope& message : messages) {
    backlog.push_back(std::move(message));
  }
  while (backlog.size() > limit) {
    backlog.pop_front();
    pipe.noteDropped();
  }
}

}  // namespace Wisp
