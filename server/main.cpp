#include <csignal>
#include <cstdio>
#include <cstdlib>
#include <string>
#include <vector>

// Whichever protobuf log-silencing API this build found; see the top-level
// CMakeLists. Neither exists across protobuf's abseil migration.
#if defined(WISP_HAVE_ABSL_LOG)
#include <absl/log/globals.h>
#elif defined(WISP_HAVE_PROTOBUF_LOG_SILENCER)
#include <google/protobuf/stubs/logging.h>
#endif

#include "config.h"
#include "logger.h"
#include "broker.h"

using namespace Wisp;

namespace {

void printUsage(const char* program) {
  std::printf(
      "Usage: %s [--inspector-port PORT] [endpoint ...]\n"
      "\n"
      "Runs a Wisp broker bound to the given ZeroMQ endpoints, e.g.:\n"
      "  %s tcp://*:6666 ipc:///tmp/my_broker.sock\n"
      "\n"
      "With no arguments it binds tcp://127.0.0.1:5555 and ipc:///tmp/broker.sock,\n"
      "which only this machine can reach. Binding a network address, such as\n"
      "tcp://*:5555, lets anyone who can reach it read and publish everything, and\n"
      "turns on LAN auto-discovery.\n"
      "\n"
      "Options:\n"
      "  --inspector-port N  also expose the inspector tap on tcp://*:N and\n"
      "                      advertise it in this broker's beacons, so an\n"
      "                      inspector elsewhere on the network can attach.\n"
      "                      Off by default: the tap carries every message,\n"
      "                      payloads included, with no access control.\n"
      "\n"
      "Environment:\n"
      "  WISP_CLUSTER        discovery cluster name (default \"default\")\n"
      "  WISP_NO_DISCOVERY   set to disable LAN auto-discovery\n"
      "  WISP_PEERS          comma-separated peer broker endpoints to dial directly,\n"
      "                      for networks UDP discovery can't reach (subnets,\n"
      "                      containers, k8s), e.g. tcp://10.0.0.2:5555,tcp://10.0.0.3:5555\n"
      "  WISP_LOG_LEVEL      minimum log severity: debug, info (default), warn, error\n"
      "  WISP_INSPECTOR_SOCK local inspector tap endpoint (default\n"
      "                      ipc:///tmp/broker_inspector.sock). Give each broker on\n"
      "                      a host its own, or they take the tap from each other.\n",
      program, program);
}

}  // namespace

int main(int argc, char* argv[]) {
  /* Silence protobuf's own parse diagnostics. It logs straight to stderr on any
     malformed frame - once per bad string field - bypassing Logger and its
     throttle, on the very thread that routes. A peer feeding the broker garbage
     headers could otherwise flood stderr unbounded; our own decode already
     rejects and counts them. FATAL still gets through either way. */
#if defined(WISP_HAVE_ABSL_LOG)
  absl::SetMinLogLevel(absl::LogSeverityAtLeast::kFatal);
#elif defined(WISP_HAVE_PROTOBUF_LOG_SILENCER)
  // Suppresses non-fatal protobuf logging for as long as it is alive, so it has
  // to outlive the broker below.
  const google::protobuf::LogSilencer protobufLogSilencer;
#endif

  std::vector<std::string> bindings;
  long inspectorPort = 0;
  for (int i = 1; i < argc; ++i) {
    const std::string arg = argv[i];
    if (arg == "--help" || arg == "-h") {
      printUsage(argv[0]);
      return 0;
    }
    if (arg == "--inspector-port") {
      if (i + 1 >= argc) {
        std::fprintf(stderr, "error: --inspector-port needs a port number\n");
        return 1;
      }
      inspectorPort = std::strtol(argv[++i], nullptr, 10);
      if (inspectorPort < 1 || inspectorPort > 65535) {
        std::fprintf(stderr, "error: --inspector-port must be between 1 and 65535\n");
        return 1;
      }
      continue;
    }
    bindings.push_back(arg);
  }
  if (bindings.empty()) {
    bindings = {"tcp://127.0.0.1:5555", "ipc:///tmp/broker.sock"};
  }

  // Block the shutdown signals before any thread is spawned, so every thread
  // inherits the mask and the sigwait below is the only consumer.
  sigset_t signals;
  sigemptyset(&signals);
  sigaddset(&signals, SIGINT);
  sigaddset(&signals, SIGTERM);
  pthread_sigmask(SIG_BLOCK, &signals, nullptr);

  Broker broker;

  // Auto-mesh on the LAN unless disabled, or not listening on it. Brokers sharing a cluster name
  // (WISP_CLUSTER, default "default") discover and link to each other with no
  // configuration. Set WISP_NO_DISCOVERY to turn it off.
  if (!std::getenv("WISP_NO_DISCOVERY")) {
    const char* cluster = std::getenv("WISP_CLUSTER");
    broker.enableDiscovery(cluster ? cluster : "default");
  }

  if (const char* tap = std::getenv("WISP_INSPECTOR_SOCK")) {
    broker.setInspectorEndpoint(tap);
  }

  if (inspectorPort != 0) {
    broker.enableRemoteInspector(static_cast<std::uint16_t>(inspectorPort));
  }

  broker.start(bindings);

  // Explicit peer brokers to dial, for networks UDP discovery can't reach
  // (across subnets, containers, Kubernetes). A peer link is bidirectional over
  // one connection, so only one side need list the other; dialed directly and
  // not counted against the discovery peer cap. libzmq keeps retrying a seed
  // that is down or not yet resolvable, so ordering at startup doesn't matter.
  if (const char* peers = std::getenv("WISP_PEERS")) {
    for (const std::string& address : parsePeerList(peers)) {
      Logger::Log(Logger::Info, "Dialing seed peer: " + address);
      broker.connectToPeer(address);
    }
  }

  int received = 0;
  sigwait(&signals, &received);
  Logger::Log(Logger::Info, std::string("Received ") + (received == SIGINT ? "SIGINT" : "SIGTERM") + ", shutting down");
  broker.stop();
  return 0;
}
