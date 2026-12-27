include(FetchContent)

FetchContent_Declare(
  googletest
  GIT_REPOSITORY https://github.com/google/googletest.git
  GIT_TAG v1.15.2
)

# Keep the vendored gtest out of `make install` - it's a test dependency, not
# a deliverable.
set(INSTALL_GTEST OFF CACHE BOOL "" FORCE)
FetchContent_MakeAvailable(googletest)

enable_testing()

set(BROKER_TEST_SOURCES
  support/test_helpers.h
  any_frame_test.cpp
  any_payload_roundtrip_test.cpp
  beacon_test.cpp
  c_api_test.cpp
  callback_registry_test.cpp
  callback_shapes_test.cpp
  cli_options_test.cpp
  cli_payload_format_test.cpp
  cli_recording_test.cpp
  cli_session_test.cpp
  client_id_correction_test.cpp
  cluster_swap_test.cpp
  cluster_swap_unlink_test.cpp
  control_ordering_test.cpp
  dedup_history_test.cpp
  dedup_text_uuid_test.cpp
  delivery_test.cpp
  discovery_test.cpp
  handshake_test.cpp
  inspector_tap_test.cpp
  interest_routing_test.cpp
  local_only_test.cpp
  lost_reset_test.cpp
  mesh_interest_test.cpp
  mesh_interest_unit_test.cpp
  message_size_limit_test.cpp
  peer_backpressure_test.cpp
  peer_link_test.cpp
  peer_links_test.cpp
  peer_list_test.cpp
  reply_topic_test.cpp
  reply_to_sender_context_test.cpp
  request_reply_test.cpp
  safequeue_test.cpp
  polling_adapter_test.cpp
  send_backlog_test.cpp
  session_recovery_test.cpp
  signal_test.cpp
  set_cluster_test.cpp
  stats_test.cpp
  shutdown_from_callback_test.cpp
  shutdown_test.cpp
  subscription_limits_test.cpp
  subscription_scope_test.cpp
  subscriptionregistry_test.cpp
  unsubscribe_while_offline_test.cpp
  uuid_test.cpp
  wildcard_subscription_test.cpp
  worker_sync_test.cpp
)

# Only exercise the C bindings when they were actually built (libprotobuf-c present).
if (TARGET WispCoreC)
  list(APPEND BROKER_TEST_SOURCES c_bindings_test.cpp)
endif()

add_executable(broker_tests ${BROKER_TEST_SOURCES})

target_include_directories(broker_tests PRIVATE ${CMAKE_CURRENT_SOURCE_DIR})

target_link_libraries(broker_tests PRIVATE
  GTest::gtest_main
  WispBroker
  WispPolling
  WispCliObjects
  WispCore
  zmq
  wisp_cppzmq
  protobuf::libprotobuf
)

if (TARGET WispCoreC)
  target_link_libraries(broker_tests PRIVATE WispCoreC)
endif()

include(GoogleTest)
gtest_discover_tests(broker_tests)

# Qt adapter tests: a separate executable because it needs its own
# QCoreApplication main() and Qt linkage. Built only when the adapter target
# exists (i.e. Qt was found). AUTOMOC is off - the test defines no Q_OBJECTs.
if (TARGET QtConnectionAdapter)
  add_executable(qt_adapter_test
    qt_adapter_test.cpp
    support/test_helpers.h
  )
  set_target_properties(qt_adapter_test PROPERTIES AUTOMOC OFF AUTOUIC OFF AUTORCC OFF)
  target_include_directories(qt_adapter_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR})
  target_link_libraries(qt_adapter_test PRIVATE
    GTest::gtest
    QtConnectionAdapter
    WispBroker
    WispCore
    zmq
    wisp_cppzmq
    protobuf::libprotobuf
  )
  gtest_discover_tests(qt_adapter_test)
endif()

# The mesh simulation harness, shared by the bounded scenarios below and the
# standalone soak runner.
add_library(WispSimulation STATIC
  sim/simulation.h
  sim/simulation.cpp
)
target_include_directories(WispSimulation PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/sim)
target_link_libraries(WispSimulation PUBLIC WispBroker WispCore zmq wisp_cppzmq protobuf::libprotobuf)

# A few fixed seeds, sized to run on every build. The soak runner below is where
# a wide search belongs.
add_executable(simulation_tests sim/sim_test.cpp)
target_link_libraries(simulation_tests PRIVATE GTest::gtest_main WispSimulation)
gtest_discover_tests(simulation_tests)

# Standalone soak runner - deliberately NOT registered with
# gtest_discover_tests: it runs until something fails, which is not what a build
# should wait for.
add_executable(wisp-sim sim/sim_runner.cpp)
target_link_libraries(wisp-sim PRIVATE WispSimulation)

# Standalone load-generator binary - deliberately NOT registered with
# gtest_discover_tests (it prints a report rather than asserting pass/fail and
# is meant to be run on demand, not as part of every `ctest` invocation).
add_executable(throughput_bench
  throughput/throughput_bench.cpp
)

target_include_directories(throughput_bench PRIVATE ${CMAKE_CURRENT_SOURCE_DIR})

target_link_libraries(throughput_bench PRIVATE
  WispBroker
  WispPolling
  WispCore
  zmq
  wisp_cppzmq
  protobuf::libprotobuf
)
