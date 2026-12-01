cmake_minimum_required(VERSION 3.10)

# Need to use the specified gcc-7 version
if(NOT DEFINED CMAKE_C_COMPILER AND EXISTS "/usr/bin/gcc-11")
  set(CMAKE_C_COMPILER "/usr/bin/gcc-11")
endif()
if(NOT DEFINED CMAKE_CXX_COMPILER AND EXISTS "/usr/bin/g++-11")
  set(CMAKE_CXX_COMPILER "/usr/bin/g++-11")
endif()

project(LSMGraph)

set(CMAKE_BUILD_TYPE "Release") # Release Debug

set (CMAKE_CXX_STANDARD 17)
option(LSMG_ENABLE_DISTRIBUTED "Build the gRPC storage cluster" OFF)
option(LSMG_ENABLE_GRAPE "Build the MPI/libgrape-lite smoke runner" OFF)
set (CMAKE_CXX_FLAGS "-pthread -ltcmalloc -lgflags -fopenmp")
# set (CMAKE_CXX_FLAGS "-pthread -ltcmalloc -lgflags -fopenmp -fno-omit-frame-pointer") # for perf
add_definitions("-g")

# 应该关闭
# set (CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -fsanitize=address")

set(CMAKE_MODULE_PATH ${CMAKE_MODULE_PATH} "${CMAKE_SOURCE_DIR}/cmake")

#find_package(TBB REQUIRED)
#include_directories(${TBB_INCLUDE_DIRS})
#link_directories(${TBB_LIBRARY_DIRS})
#link_libraries(${TBB_LIBRARIES})
#message("${TBB_INCLUDE_DIRS}, ${TBB_LIBRARY_DIRS}, ${TBB_LIBRARIES}")
include_directories(/usr/include/tbb)
link_libraries(/usr/lib/x86_64-linux-gnu/libtbb.so)

find_package(OpenMP)
if (OPENMP_FOUND)
    set (CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} ${OpenMP_CXX_FLAGS}")
    set (CMAKE_EXE_LINKER_FLAGS "${CMAKE_EXE_LINKER_FLAGS} ${OpenMP_EXE_LINKER_FLAGS}")
endif()

# find gflags-------------------------------------------------------------------
include("cmake/FindGFlags.cmake")
if (NOT GFLAGS_FOUND)
    message(STATUS "gflags not found, build without gflags")
else ()
    include_directories(SYSTEM ${GFLAGS_INCLUDE_DIRS})
endif ()

set(CMAKE_CXX_FLAGS_RELEASE "-O3 -DNDEBUG")
set(CMAKE_CXX_FLAGS_RELWITHDEBINFO "-O3 -g -DNDEBUG")
if(NOT CMAKE_BUILD_TYPE)
    set(CMAKE_BUILD_TYPE "Release" CACHE STRING
        "Choose the type of build, options are: Debug Release RelWithDebInfo MinSizeRel." FORCE)
endif(NOT CMAKE_BUILD_TYPE)
message(STATUS "Build type: [${CMAKE_BUILD_TYPE}]")

# -DCMAKE_C_COMPILER=gcc-9 -DCMAKE_CXX_COMPILER=g++-9  .. 

option(COUNT_COST "" false) # count cost of system
if (COUNT_COST)
  message("Opend count cost of system")
  add_definitions(-DDEBUG_COST)
endif ()

include_directories(. util src core)
link_directories(/usr/local/lib)

# LSMGraph Library
add_library(LSMGraph "")
# app/bfs.h is also copied into old DB4 benchmark trees. Only consumers of
# this projection-capable storage library request the new iterator argument.
target_compile_definitions(LSMGraph PUBLIC LSMG_HAS_EDGE_PROJECTION=1)
target_sources(LSMGraph
        PRIVATE
        "src/compaction.cpp"
        "src/lsmstore.cpp"
        "src/SSTable.cpp"
        "src/version_set.cpp"
        "src/commonfunc.cpp"
        "src/superversion.cpp"
        "src/file.cpp"
        "src/bucket.cpp"
        "src/bucket_merge.cpp"
        "src/edge_iterator_stats.cpp"

        "core/DataStructs.h"
        "core/file.h"
        "core/lsmstore.h"
        "core/MemTable.h"
        "core/MurmurHash3.h"
        "core/SSTable.h"
        "core/types.h"
        "core/config.h"
        "core/utils.h"
        "core/flags.h"
        "core/compaction.h"
        "core/version_set.h"
        "core/commonfunc.h"
        "core/commonfunc2.h"
        "core/superversion.h"
        "core/LargeMemTable.h"
        "core/neighbors.h"
        "core/edge_iterator_base.h"

        "util/arena.h"
        "util/char_arena.h"
        "util/loader.h"
        "util/timer.h"
        "util/lock.h"
        "util/thread_pool.h"
        "util/worker_pool.cpp"
        "util/worker_pool.h"
        "util/ThreadLocalRandom.h"
        "util/ThreadLocalRandom.cpp"

        "core/cache/BlockManager.h"
        "core/cache/SSTDataCache.h"

        $<$<VERSION_GREATER:CMAKE_VERSION,3.2>:PUBLIC>
        "core/graph/edge.h"
        "core/graph/edge_record.h"
        "core/graph/vertex.h"
        "app/bfs.h"
        )

if (LSMG_ENABLE_GRAPE)
  find_package(MPI REQUIRED)
  find_package(libgrapelite CONFIG REQUIRED)

  add_executable(lsmg_grape_smoke compute/test_grape_cluster.cc)
  target_include_directories(lsmg_grape_smoke PRIVATE
      ${LIBGRAPELITE_INCLUDE_DIRS})
  target_link_libraries(lsmg_grape_smoke PRIVATE
      grape-lite MPI::MPI_CXX)
endif ()

if (LSMG_ENABLE_DISTRIBUTED)
  add_subdirectory(distributed)
endif ()


# lsm_test
add_executable(lsm_test
        test/lsm_test.cpp
        src/flags.cc
        )
target_link_libraries(lsm_test LSMGraph -lgflags)

# SStable correctness test
add_executable(sstable-correctness
        test/test_read_sst.cpp
        src/flags.cc
        )
target_link_libraries(sstable-correctness LSMGraph -lgflags)



add_executable(test_read_write
        test/test_read_write.cpp
        src/flags.cc
        )
target_link_libraries(test_read_write LSMGraph -lgflags)
# The DB4 copy of this driver builds without it and rejects three-layer runs.
target_compile_definitions(test_read_write PRIVATE LSMG_THREE_LAYER_EXPERIMENT=1)
target_sources(LSMGraph PRIVATE src/small_vertex_layer_stats.cpp)
target_sources(LSMGraph PRIVATE src/whole_file_compaction.cpp)
add_executable(test_small_vertex_layer_stats test/test_small_vertex_layer_stats.cpp src/flags.cc)
target_link_libraries(test_small_vertex_layer_stats LSMGraph -lgflags)

# Cache lifecycle and repeated preload regressions under small FD limits.
add_executable(test_sst_cache_lifecycle test/test_sst_cache_lifecycle.cpp)
target_compile_definitions(test_sst_cache_lifecycle PRIVATE LSMG_CACHE_HAS_ENSURE_LOAD)
target_link_libraries(test_sst_cache_lifecycle -lgflags)
add_executable(test_sst_cache_reload test/test_sst_cache_reload.cpp src/flags.cc)
target_link_libraries(test_sst_cache_reload LSMGraph -lgflags)
enable_testing()
add_executable(test_buffer_pool_lifecycle test/test_buffer_pool_lifecycle.cpp src/flags.cc)
target_link_libraries(test_buffer_pool_lifecycle LSMGraph -lgflags)
add_test(NAME buffer-pool-lifecycle COMMAND test_buffer_pool_lifecycle)
add_test(NAME index-metadata-trim COMMAND test_buffer_pool_lifecycle --index-only)
add_executable(test_maintenance_io test/test_maintenance_io.cpp src/flags.cc)
target_link_libraries(test_maintenance_io LSMGraph -lgflags)
add_test(NAME maintenance-io COMMAND test_maintenance_io)
add_test(NAME small-vertex-layer-stats COMMAND test_small_vertex_layer_stats)
add_executable(test_whole_file_compaction test/test_whole_file_compaction.cpp src/flags.cc)
target_link_libraries(test_whole_file_compaction LSMGraph -lgflags)
add_test(NAME three-layer-whole-file-compaction COMMAND test_whole_file_compaction)
add_test(NAME three-layer-online-job COMMAND test_whole_file_compaction --whole_test_mode=online)
foreach(mode deepest deepest-online bottom-segments two two-online two-converge
        borrow borrow-online borrow-dirty borrow-stale borrow-stale-parallel ahead ahead-wrap ahead-ranges overlap-pick overlap-pick-parallel index-reorder)
  add_test(NAME "three-layer-${mode}" COMMAND test_whole_file_compaction --whole_test_mode=${mode})
endforeach()
foreach(mode duplicates exhaustion partial-failure ensure-load concurrent-load mapping-failure
        descriptor-budget many-caches point-mapping scan-mapping)
  add_test(NAME "cache-${mode}" COMMAND test_sst_cache_lifecycle "${mode}")
endforeach()
add_test(NAME cache-reload-integration COMMAND test_sst_cache_reload)
# Large-vertex bucket reads: membership, disjoint dedup, read-driven compaction.
add_executable(test_bucket_read_path test/test_bucket_read_path.cpp src/flags.cc)
target_link_libraries(test_bucket_read_path LSMGraph -lgflags)
add_test(NAME bucket-read-path COMMAND test_bucket_read_path)
add_executable(test_bucket_snapshot test/test_bucket_snapshot.cpp src/flags.cc)
target_link_libraries(test_bucket_snapshot LSMGraph -lgflags)
add_test(NAME bucket-snapshot COMMAND test_bucket_snapshot)
add_executable(test_bucket_stream test/test_bucket_stream.cpp)
target_link_libraries(test_bucket_stream LSMGraph -lgflags)
add_test(NAME bucket-stream COMMAND test_bucket_stream)
add_executable(test_bucket_disjoint_runs test/test_bucket_disjoint_runs.cpp src/flags.cc)
target_link_libraries(test_bucket_disjoint_runs LSMGraph -lgflags)
add_test(NAME bucket-disjoint-runs COMMAND test_bucket_disjoint_runs)
# Source-range bucket parts: per-part merges, splits and concurrent reads.
add_executable(test_bucket_parts test/test_bucket_parts.cpp src/flags.cc)
target_link_libraries(test_bucket_parts LSMGraph -lgflags)
add_test(NAME bucket-parts COMMAND test_bucket_parts)
# Snapshot reads include writes and deletes whose sequence equals the cut.
add_executable(test_snapshot_cut test/test_snapshot_cut.cpp src/flags.cc)
target_link_libraries(test_snapshot_cut LSMGraph -lgflags)
add_test(NAME snapshot-cut COMMAND test_snapshot_cut)
add_executable(test_bfs_topology test/test_bfs_topology.cpp src/flags.cc)
target_link_libraries(test_bfs_topology LSMGraph -lgflags)
add_test(NAME bfs-topology-correctness COMMAND test_bfs_topology)

find_package(Threads REQUIRED)
add_executable(test_scan_tile_workload test/test_scan_tile_workload.cpp)
target_link_libraries(test_scan_tile_workload PRIVATE Threads::Threads)
add_test(NAME scan-tile-workload COMMAND test_scan_tile_workload)
add_executable(test_sssp_frontier test/test_sssp_frontier.cpp src/flags.cc)
target_link_libraries(test_sssp_frontier LSMGraph -lgflags)
add_test(NAME sssp-frontier-correctness COMMAND test_sssp_frontier)

# TSAN stress for the bucket write path (see test/test_bucket_tsan.cpp).
add_executable(test_bucket_tsan
        test/test_bucket_tsan.cpp
        src/flags.cc
        )
target_link_libraries(test_bucket_tsan LSMGraph -lgflags)

# Online checkpoint regression: small-LSM and large-bucket reads must remain
# visible while checkpoint flushes overlap a continuing writer.
add_executable(test_online_checkpoint
        test/test_online_checkpoint.cpp
        src/flags.cc
        )
target_link_libraries(test_online_checkpoint LSMGraph -lgflags)

# Regression for migration snapshots taken while a full MemTable is being
# flushed in the background.
add_executable(test_snapshot_visibility
        test/test_snapshot_visibility.cpp
        src/flags.cc
        )
target_link_libraries(test_snapshot_visibility LSMGraph -lgflags)

# debug
add_executable(test_esst
        test/test_esst.cpp
        src/flags.cc
        )
target_link_libraries(test_esst LSMGraph -lgflags)

# iterator
add_executable(test_skiplist
        test/test_skiplist.cpp
        src/flags.cc
        )
target_link_libraries(test_skiplist LSMGraph -lgflags)

# total_test
add_executable(total_test
        test/total_test.cpp
        src/flags.cc
        )
target_link_libraries(total_test LSMGraph -lgflags)
