#include <gtest/gtest.h>

#include <dirent.h>
#include <sys/syscall.h>
#include <unistd.h>

#include <chrono>
#include <csignal>
#include <cstdlib>
#include <string>
#include <thread>

#include "broker.h"
#include "config.h"
#include "zmqworker.h"

using namespace Wisp;

using namespace std::chrono_literals;

namespace {

const std::string kBroker = "tcp://127.0.0.1:25591";

// Aimed at each thread, as a signal sent to the process would only ever reach
// this one.
void signalOtherThreads(int signal) {
  DIR* pTasks = ::opendir("/proc/self/task");
  ASSERT_NE(pTasks, nullptr);
  while (const dirent* pEntry = ::readdir(pTasks)) {
    const int thread = std::atoi(pEntry->d_name);
    if (thread != 0 && thread != ::getpid()) {
      ::syscall(SYS_tgkill, ::getpid(), thread, signal);
    }
  }
  ::closedir(pTasks);
}

}  // namespace

// A program embedding Wisp may handle signals of its own. An unprotected broker
// thread takes the whole process down here, not just this test.
TEST(SignalTest, AHostsSignalHandlerDoesNotStopTheBrokerOrAClient) {
  struct sigaction handler {};
  struct sigaction previous {};
  handler.sa_handler = [](int) {};
  ASSERT_EQ(::sigaction(SIGUSR1, &handler, &previous), 0);

  Broker broker;
  broker.setInspectorEndpoint("ipc:///tmp/wisp_signal_" + std::to_string(::getpid()) + ".sock");
  broker.start({kBroker});

  ConnectionConfig config;
  config.address = kBroker;
  config.clientId = "signal-client";
  ZmqWorker client(config, nullptr, nullptr);
  client.start();
  ASSERT_TRUE(client.sync(3000ms));

  for (int i = 0; i < 20; ++i) {
    signalOtherThreads(SIGUSR1);
    std::this_thread::sleep_for(10ms);
  }

  EXPECT_TRUE(client.sync(3000ms)) << "the client or the broker stopped after a signal";

  client.stop();
  broker.stop();
  ::sigaction(SIGUSR1, &previous, nullptr);
}
