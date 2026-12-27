#ifndef THREADSIGNALS_H
#define THREADSIGNALS_H

#include <csignal>

namespace Wisp {

/* Keeps the host program's signals off the calling thread.

   A handler running on a thread that uses ZeroMQ makes whichever call it lands
   in fail with EINTR, which cppzmq throws - between two frames of one message
   included, so catching it is not enough. The signals still reach the host's own
   threads.

   Faults stay deliverable: a blocked one kills the process without running the
   host's crash handler. */
inline void blockHostSignals() {
  sigset_t signals;
  sigfillset(&signals);
  for (const int fault : {SIGSEGV, SIGBUS, SIGFPE, SIGILL, SIGABRT, SIGTRAP, SIGSYS}) {
    sigdelset(&signals, fault);
  }
  pthread_sigmask(SIG_BLOCK, &signals, nullptr);
}

}  // namespace Wisp

#endif  // THREADSIGNALS_H
