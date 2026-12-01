find_package(Protobuf REQUIRED)

# Newer gRPC installations export CMake targets, while older Debian/Ubuntu
# packages only ship grpc++.pc and grpc_cpp_plugin. Support both layouts so
# the distributed prototype builds on the project's existing server images.
find_package(gRPC CONFIG QUIET)
if (TARGET gRPC::grpc++ AND TARGET gRPC::grpc_cpp_plugin)
  set(LSMG_GRPCPP_TARGET gRPC::grpc++)
  set(LSMG_GRPC_CPP_PLUGIN $<TARGET_FILE:gRPC::grpc_cpp_plugin>)
  message(STATUS "Using gRPC CMake package")
else ()
  find_package(PkgConfig REQUIRED)
  pkg_check_modules(GRPCPP REQUIRED IMPORTED_TARGET grpc++)
  find_program(LSMG_GRPC_CPP_PLUGIN grpc_cpp_plugin)
  if (NOT LSMG_GRPC_CPP_PLUGIN)
    message(FATAL_ERROR
        "grpc_cpp_plugin not found; install protobuf-compiler-grpc")
  endif ()
  set(LSMG_GRPCPP_TARGET PkgConfig::GRPCPP)
  message(STATUS "Using gRPC from pkg-config: ${GRPCPP_VERSION}")
endif ()

set(LSMG_CLUSTER_PROTO ${CMAKE_CURRENT_SOURCE_DIR}/proto/lsmg_cluster.proto)
set(LSMG_CLUSTER_PROTO_DIR ${CMAKE_CURRENT_SOURCE_DIR}/proto)
set(LSMG_CLUSTER_GENERATED_DIR ${CMAKE_CURRENT_BINARY_DIR}/generated)
file(MAKE_DIRECTORY ${LSMG_CLUSTER_GENERATED_DIR})

set(LSMG_CLUSTER_PROTO_SRC ${LSMG_CLUSTER_GENERATED_DIR}/lsmg_cluster.pb.cc)
set(LSMG_CLUSTER_PROTO_HDR ${LSMG_CLUSTER_GENERATED_DIR}/lsmg_cluster.pb.h)
set(LSMG_CLUSTER_GRPC_SRC ${LSMG_CLUSTER_GENERATED_DIR}/lsmg_cluster.grpc.pb.cc)
set(LSMG_CLUSTER_GRPC_HDR ${LSMG_CLUSTER_GENERATED_DIR}/lsmg_cluster.grpc.pb.h)

add_custom_command(
    OUTPUT
      ${LSMG_CLUSTER_PROTO_SRC}
      ${LSMG_CLUSTER_PROTO_HDR}
      ${LSMG_CLUSTER_GRPC_SRC}
      ${LSMG_CLUSTER_GRPC_HDR}
    COMMAND protobuf::protoc
    ARGS
      --proto_path=${LSMG_CLUSTER_PROTO_DIR}
      --cpp_out=${LSMG_CLUSTER_GENERATED_DIR}
      --grpc_out=${LSMG_CLUSTER_GENERATED_DIR}
      --plugin=protoc-gen-grpc=${LSMG_GRPC_CPP_PLUGIN}
      ${LSMG_CLUSTER_PROTO}
    DEPENDS ${LSMG_CLUSTER_PROTO}
    VERBATIM)

add_library(lsmg_cluster_proto
    ${LSMG_CLUSTER_PROTO_SRC}
    ${LSMG_CLUSTER_GRPC_SRC})
target_include_directories(lsmg_cluster_proto PUBLIC
    ${LSMG_CLUSTER_GENERATED_DIR})
target_link_libraries(lsmg_cluster_proto PUBLIC
    protobuf::libprotobuf
    ${LSMG_GRPCPP_TARGET})

add_executable(lsmg_storage_server
    server/storage_server.cc
    ../src/flags.cc)
target_link_libraries(lsmg_storage_server PRIVATE
    lsmg_cluster_proto
    LSMGraph
    gflags)

add_executable(lsmg_cluster_client
    client/cluster_client.cc
    common/placement_policy.h
    common/placement_router.h)
target_link_libraries(lsmg_cluster_client PRIVATE
    lsmg_cluster_proto
    gflags)

add_executable(lsmg_placement_test
    ../test/placement_router_test.cc
    common/placement_policy.h
    common/placement_router.h)

if (LSMG_ENABLE_GRAPE)
  add_executable(lsmg_grape_bfs
      ../compute/lsmg_grape_bfs.cc)
  target_include_directories(lsmg_grape_bfs PRIVATE
      ${LIBGRAPELITE_INCLUDE_DIRS})
  target_link_libraries(lsmg_grape_bfs PRIVATE
      lsmg_cluster_proto
      grape-lite
      MPI::MPI_CXX
      gflags)

  # BFS, weighted SSSP and deterministic multi-source K-hop share the same
  # storage RPC client while retaining their distinct algorithm semantics.
  add_executable(lsmg_grape_apps
      ../compute/lsmg_grape_bfs.cc)
  target_include_directories(lsmg_grape_apps PRIVATE
      ${LIBGRAPELITE_INCLUDE_DIRS})
  target_link_libraries(lsmg_grape_apps PRIVATE
      lsmg_cluster_proto
      grape-lite
      MPI::MPI_CXX
      gflags)
endif ()
