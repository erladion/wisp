set(PROTO_SRC_DIR ${CMAKE_CURRENT_SOURCE_DIR}/proto)
set(PROTO_FILES
    ${PROTO_SRC_DIR}/broker.proto
)

# --- C++ protobuf sources ---------------------------------------------------
# Regenerate at build time when a protoc is available (the protobuf::protoc
# target in config mode, or Protobuf_PROTOC_EXECUTABLE in module mode);
# otherwise fall back to the committed sources in generated/. Generation targets
# the build tree so the source tree stays pristine.
if (TARGET protobuf::protoc)
    set(PROTOC_COMMAND protobuf::protoc)
elseif (Protobuf_PROTOC_EXECUTABLE)
    set(PROTOC_COMMAND ${Protobuf_PROTOC_EXECUTABLE})
endif()

if (PROTOC_COMMAND)
    set(PROTO_GEN_DIR ${CMAKE_CURRENT_BINARY_DIR}/generated)
    file(MAKE_DIRECTORY ${PROTO_GEN_DIR})

    set(PROTO_GENERATED_SOURCES ${PROTO_GEN_DIR}/broker.pb.cc)
    set(PROTO_GENERATED_HEADERS ${PROTO_GEN_DIR}/broker.pb.h)

    add_custom_command(
        OUTPUT ${PROTO_GENERATED_SOURCES} ${PROTO_GENERATED_HEADERS}
        COMMAND ${PROTOC_COMMAND}
                --proto_path=${PROTO_SRC_DIR}
                --cpp_out=${PROTO_GEN_DIR}
                ${PROTO_FILES}
        DEPENDS ${PROTO_FILES}
        COMMENT "Generating C++ protobuf sources"
        VERBATIM
    )
    message(STATUS "protoc found - C++ protobuf sources are generated at build time")
else()
    set(PROTO_GEN_DIR ${CMAKE_CURRENT_SOURCE_DIR}/generated)
    set(PROTO_GENERATED_SOURCES ${PROTO_GEN_DIR}/broker.pb.cc)
    set(PROTO_GENERATED_HEADERS ${PROTO_GEN_DIR}/broker.pb.h)
    message(STATUS "protoc NOT found - using committed protobuf sources in ${PROTO_GEN_DIR}")
endif()

# The client library's surface: what an out-of-tree consumer of Wisp::Core
# needs, and nothing that drags a dependency in behind it. Between them these
# reach neither zmq.hpp nor protobuf, so `find_package(Wisp)` plus Wisp::Core
# needs no development headers for either. They include each other with quoted
# paths, so installing them flat into one directory keeps those working.
set(WISP_PUBLIC_HEADERS
    anyframe.h
    beacon.h
    config.h
    connectionapi.h
    connectionmanager.h
    logger.h
    messagekeys.h
    safequeue.h
)

# The framing and transport headers: installed, but deliberately not part of
# the surface above. Each one carries a dependency with it - wireframe.h a
# broker::MessageHeader and so <broker.pb.h>, zmqframes.h and zmqworker.h a
# <zmq.hpp> - and nothing reachable from <wisp/connectionmanager.h> includes
# any of them. They ship because Wisp::Broker needs them (broker.h includes
# both zmqworker.h and wireframe.h, and exposes a zmq::context_t of its own),
# as does anything driving a raw ZmqWorker or reading an Envelope.
set(WISP_INTERNAL_HEADERS
    sendbacklog.h
    wireframe.h
    workerinterface.h
    zmqframes.h
    zmqworker.h
)

# Compiled once, then used for both the static and the shared C++ library.
add_library(WispObjects OBJECT
    anyframe.h
    ${PROTO_GENERATED_SOURCES}
    ${PROTO_GENERATED_HEADERS}
    zmqworker.h
    zmqworker.cpp
    sendbacklog.h
    sendbacklog.cpp
    beacon.h
    beacon.cpp
    callbackregistry.h
    callbackregistry.cpp
    connectionapi.h
    connectionapi.cpp
    logger.h
    messagekeys.h
    threadsignals.h
    topicrules.h
    workerinterface.h
    connectionmanager.h
    connectionmanager.cpp
    config.h
    uuidhelper.h
    wireframe.h
    zmqframes.h
)

# PIC so these objects can be folded into the shared libraries below.
set_target_properties(WispObjects PROPERTIES POSITION_INDEPENDENT_CODE ON)
target_include_directories(WispObjects PUBLIC ${CMAKE_CURRENT_SOURCE_DIR} ${PROTO_GEN_DIR})
target_link_libraries(WispObjects PUBLIC zmq wisp_cppzmq protobuf::libprotobuf)

# The C++ client library, shipped both ways: static for consumers who want a
# self-contained binary, shared for those who want to swap it out. Same
# objects, same usage requirements - only the linkage differs.
add_library(WispCore STATIC $<TARGET_OBJECTS:WispObjects>)
add_library(WispCoreShared SHARED $<TARGET_OBJECTS:WispObjects>)

foreach (wispLib WispCore WispCoreShared)
    # BUILD_INTERFACE for the in-tree build (headers still scattered across the
    # source and build trees), INSTALL_INTERFACE for consumers of the package,
    # where everything sits flat in <prefix>/include/wisp.
    # Both directories: <prefix>/include so consumers can write the qualified
    # <wisp/connectionmanager.h>, and <prefix>/include/wisp because the headers
    # include each other (and <zmq.hpp>) unqualified.
    target_include_directories(${wispLib} PUBLIC
        $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}>
        $<BUILD_INTERFACE:${PROTO_GEN_DIR}>
        $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>
        $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}/wisp>
    )
    # All PRIVATE: none of the public headers above mention zmq or protobuf, so
    # a consumer of this library must not be made to find zmq.hpp or the
    # protobuf headers. Linking still works - for a static library CMake keeps
    # the dependency on the interface as $<LINK_ONLY:>, so -lzmq and
    # -lprotobuf still reach the final link, just without the include
    # directories. Targets that do include the internal headers above ask for
    # these themselves (server/, cli/, inspector/, tests/).
    target_link_libraries(${wispLib} PRIVATE
        zmq
        wisp_cppzmq
        protobuf::libprotobuf
    )
endforeach()

# libwispcore.a and libwispcore.so - the linkage is what distinguishes them,
# not the name.
set_target_properties(WispCore PROPERTIES OUTPUT_NAME wispcore)
set_target_properties(WispCoreShared PROPERTIES OUTPUT_NAME wispcore)

# EXPORT_NAME drops the redundant "Wisp" the namespace already supplies, so
# consumers write Wisp::Core rather than Wisp::WispCore. The matching in-tree
# aliases mean example code copied out of this repo builds unchanged against
# an installed Wisp.
set_target_properties(WispCore PROPERTIES EXPORT_NAME Core)
set_target_properties(WispCoreShared PROPERTIES EXPORT_NAME CoreShared)
add_library(Wisp::Core ALIAS WispCore)
add_library(Wisp::CoreShared ALIAS WispCoreShared)

install(TARGETS WispCore WispCoreShared
    EXPORT WispTargets
    ARCHIVE DESTINATION ${CMAKE_INSTALL_LIBDIR}
    LIBRARY DESTINATION ${CMAKE_INSTALL_LIBDIR}
    RUNTIME DESTINATION ${CMAKE_INSTALL_BINDIR}
)
install(FILES ${WISP_PUBLIC_HEADERS} DESTINATION ${CMAKE_INSTALL_INCLUDEDIR}/wisp)
install(FILES ${WISP_INTERNAL_HEADERS} DESTINATION ${CMAKE_INSTALL_INCLUDEDIR}/wisp)
# Generated (or committed, when protoc is absent), so it is not in the list above.
install(FILES ${PROTO_GENERATED_HEADERS} DESTINATION ${CMAKE_INSTALL_INCLUDEDIR}/wisp)

# --- Shared C ABI (libwisp.so) -----------------------------------------------
# The connectionapi.h ABI as a standalone shared library, for FFI consumers
# (Python ctypes, Rust, C#, ...). Compiles connectionapi.cpp itself so the
# ABI symbols are exported, and resolves the rest from WispCore.
add_library(wisp SHARED connectionapi.cpp)
target_link_libraries(wisp PRIVATE WispCore)

# Export only the C ABI symbols; see libwisp.map.
target_link_options(wisp PRIVATE -Wl,--version-script=${CMAKE_CURRENT_SOURCE_DIR}/libwisp.map)
set_target_properties(wisp PROPERTIES LINK_DEPENDS ${CMAKE_CURRENT_SOURCE_DIR}/libwisp.map)

# --- C protobuf bindings (protobuf-c) ---------------------------------------
# Optional pure-C bindings for C clients. Wire-compatible with the C++ types
# above (same protobuf wire format). Generated at build time when protoc-c and
# libprotobuf-c are present; otherwise the committed generated-c/ sources are
# used. Skipped entirely if libprotobuf-c is unavailable.
find_program(PROTOC_C_EXECUTABLE protoc-c)
find_library(PROTOBUF_C_LIBRARY NAMES protobuf-c)
find_path(PROTOBUF_C_INCLUDE_DIR protobuf-c/protobuf-c.h)

if (PROTOBUF_C_LIBRARY AND PROTOBUF_C_INCLUDE_DIR)
    if (PROTOC_C_EXECUTABLE)
        set(PROTO_C_GEN_DIR ${CMAKE_CURRENT_BINARY_DIR}/generated-c)
        file(MAKE_DIRECTORY ${PROTO_C_GEN_DIR})

        set(PROTO_C_SOURCES ${PROTO_C_GEN_DIR}/broker.pb-c.c)
        set(PROTO_C_HEADERS ${PROTO_C_GEN_DIR}/broker.pb-c.h)

        add_custom_command(
            OUTPUT ${PROTO_C_SOURCES} ${PROTO_C_HEADERS}
            COMMAND ${PROTOC_C_EXECUTABLE}
                    --proto_path=${PROTO_SRC_DIR}
                    --c_out=${PROTO_C_GEN_DIR}
                    ${PROTO_FILES}
            DEPENDS ${PROTO_FILES}
            COMMENT "Generating C protobuf sources (protoc-c: ${PROTOC_C_EXECUTABLE})"
            VERBATIM
        )
        message(STATUS "protoc-c found - C protobuf bindings are generated at build time")
    else()
        set(PROTO_C_GEN_DIR ${CMAKE_CURRENT_SOURCE_DIR}/generated-c)
        set(PROTO_C_SOURCES ${PROTO_C_GEN_DIR}/broker.pb-c.c)
        set(PROTO_C_HEADERS ${PROTO_C_GEN_DIR}/broker.pb-c.h)
        message(STATUS "protoc-c NOT found - using committed C bindings in ${PROTO_C_GEN_DIR}")
    endif()

    add_library(WispCoreC STATIC
        ${PROTO_C_SOURCES}
        ${PROTO_C_HEADERS}
    )
    target_include_directories(WispCoreC PUBLIC ${PROTO_C_GEN_DIR} ${PROTOBUF_C_INCLUDE_DIR})
    target_link_libraries(WispCoreC PUBLIC ${PROTOBUF_C_LIBRARY})
else()
    message(WARNING "libprotobuf-c not found - C bindings (WispCoreC) will not be built")
endif()
