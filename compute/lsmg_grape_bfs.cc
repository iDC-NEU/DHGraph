#include <algorithm>
#include <atomic>
#include <charconv>
#include <chrono>
#include <cstdint>
#include <iomanip>
#include <iostream>
#include <limits>
#include <map>
#include <memory>
#include <mutex>
#include <random>
#include <sstream>
#include <string>
#include <thread>
#include <unordered_set>
#include <unordered_map>
#include <utility>
#include <vector>

#include <gflags/gflags.h>
#include <grpcpp/grpcpp.h>
#include <mpi.h>

#include "grape/communication/sync_comm.h"
#include "grape/grape.h"
#include "distributed/common/placement_router.h"
#include "lsmg_cluster.grpc.pb.h"

DEFINE_string(nodes, "127.0.0.1:50051,127.0.0.1:50052,127.0.0.1:50053",
              "Comma-separated storage nodes in MPI rank order");
DEFINE_string(algorithm, "bfs", "Read-only graph algorithm: bfs|sssp|khop");
DEFINE_uint64(bfs_source, 0, "BFS source vertex id");
DEFINE_string(sssp_scheduler, "frontier",
              "SSSP scheduler: frontier|bucket");
DEFINE_uint64(sssp_delta, 16,
              "Distance bucket width used by bucket SSSP scheduler");
DEFINE_bool(sssp_pushdown, false,
            "Compute weighted SSSP relaxations inside storage nodes");
DEFINE_uint64(khop_depth, 1, "Maximum traversal depth for khop");
DEFINE_uint64(khop_num, 1000,
              "Generate vertex_count/khop_num deterministic K-hop sources");
DEFINE_uint64(khop_seed, 0, "Deterministic K-hop source seed");
DEFINE_uint64(expected_visited, 0,
              "Optional expected global visited vertex count");
DEFINE_int64(expected_max_depth, -1,
             "Optional expected maximum BFS depth");
DEFINE_uint64(expected_distance_sum, std::numeric_limits<uint64_t>::max(),
              "Optional expected BFS/SSSP distance sum");
DEFINE_int32(rpc_timeout_ms, 30000, "Per-neighbor-query RPC timeout");
DEFINE_uint64(neighbor_batch_size, 1024,
              "Vertices included in each batched neighbor-query RPC");
DEFINE_uint64(max_inflight_neighbor_batches, 4,
              "Concurrent batched neighbor-query RPCs per MPI worker");
DEFINE_bool(verbose, false, "Print per-worker traversal diagnostics");

namespace {

using lsmg::distributed::v1::BatchGetNeighborsRequest;
using lsmg::distributed::v1::BatchGetNeighborsResponse;
using lsmg::distributed::v1::BatchRelaxRequest;
using lsmg::distributed::v1::BatchRelaxResponse;
using lsmg::distributed::v1::GetPlacementSnapshotRequest;
using lsmg::distributed::v1::GetPlacementSnapshotResponse;
using lsmg::distributed::v1::LsmgStorageService;
using lsmg::distributed::v1::NodeStatsRequest;
using lsmg::distributed::v1::NodeStatsResponse;

std::vector<std::string> SplitAddresses(const std::string& value) {
  std::vector<std::string> addresses;
  std::stringstream stream(value);
  std::string address;
  while (std::getline(stream, address, ',')) {
    if (!address.empty()) addresses.push_back(address);
  }
  return addresses;
}

void SetDeadline(grpc::ClientContext* context) {
  context->set_deadline(std::chrono::system_clock::now() +
                        std::chrono::milliseconds(FLAGS_rpc_timeout_ms));
}

bool ReadNodeMetadata(LsmgStorageService::Stub* stub, int worker_id,
                      uint64_t* vertex_count, uint64_t* request_id) {
  NodeStatsRequest request;
  request.mutable_meta()->set_request_id((*request_id)++);
  request.mutable_meta()->set_cluster_epoch(1);
  NodeStatsResponse response;
  grpc::ClientContext context;
  SetDeadline(&context);
  const grpc::Status status =
      stub->GetNodeStats(&context, request, &response);
  if (!status.ok() || !response.success()) {
    std::cerr << "[lsmg bfs] worker=" << worker_id
              << " cannot read node metadata: " << status.error_message()
              << " " << response.error_message() << std::endl;
    return false;
  }
  if (response.node_id() != static_cast<uint32_t>(worker_id)) {
    std::cerr << "[lsmg bfs] worker=" << worker_id
              << " is connected to storage node=" << response.node_id()
              << std::endl;
    return false;
  }
  if (!response.sealed()) {
    std::cerr << "[lsmg bfs] storage node=" << response.node_id()
              << " must be sealed before MPI computation" << std::endl;
    return false;
  }
  *vertex_count = response.initialized_vertices();
  return true;
}

struct RoutedVertexQuery {
  uint64_t vertex = 0;
  uint64_t expected_epoch = 0;
};

struct RoutedRelaxVertex {
  uint64_t vertex = 0;
  uint64_t source_distance = 0;
  uint64_t expected_epoch = 0;
};

struct NeighborBatchResult {
  explicit NeighborBatchResult(int worker_num)
      : outgoing_by_owner(static_cast<size_t>(worker_num)),
        relaxations_by_owner(static_cast<size_t>(worker_num)) {}

  struct Relaxation {
    uint64_t vertex = 0;
    uint64_t distance = 0;
  };

  std::vector<std::vector<uint64_t>> outgoing_by_owner;
  std::vector<std::vector<Relaxation>> relaxations_by_owner;
  uint64_t expanded_edges = 0;
  uint64_t neighbor_checksum = 0;
};

bool ReadNeighborBatch(
    LsmgStorageService::Stub* stub, int worker_id, uint32_t node,
    const std::vector<RoutedVertexQuery>& vertices, size_t begin, size_t count,
    uint64_t vertex_count, int worker_num, uint64_t request_id,
    NeighborBatchResult* result,
    const std::vector<uint64_t>* local_distances = nullptr) {
  const bool weighted = local_distances != nullptr;
  BatchGetNeighborsRequest request;
  request.mutable_meta()->set_request_id(request_id);
  request.mutable_meta()->set_cluster_epoch(1);
  request.set_compact_dst_only(!weighted);
  request.set_compact_with_int64_weight(weighted);
  for (size_t i = begin; i < begin + count; ++i) {
    auto* item = request.add_vertices();
    item->set_vertex_id(vertices[i].vertex);
    item->set_expected_placement_epoch(vertices[i].expected_epoch);
  }

  grpc::ClientContext context;
  SetDeadline(&context);
  std::unique_ptr<grpc::ClientReader<BatchGetNeighborsResponse>> reader(
      stub->BatchGetNeighbors(&context, request));
  BatchGetNeighborsResponse response;
  bool response_ok = true;
  std::string response_error;
  size_t completed = 0;
  auto consume = [&](uint64_t vertex, const auto& dst_ids,
                     const auto& weights, bool vertex_complete) {
    if (completed >= count ||
        vertex != vertices[begin + completed].vertex) {
      std::cerr << "[lsmg bfs] worker=" << worker_id << " node=" << node
                << " batch response order mismatch at item=" << completed
                << " vertex=" << vertex << std::endl;
      response_ok = false;
      return;
    }
    if (weighted && weights.size() != dst_ids.size()) {
      std::cerr << "[lsmg sssp] vertex=" << vertex
                << " returned mismatched dst/weight arrays" << std::endl;
      response_ok = false;
      return;
    }
    const size_t local_index = static_cast<size_t>(
        vertex / static_cast<uint64_t>(worker_num));
    if (weighted && local_index >= local_distances->size()) {
      response_ok = false;
      return;
    }
    for (size_t i = 0; i < static_cast<size_t>(dst_ids.size()); ++i) {
      const uint64_t dst = dst_ids[static_cast<int>(i)];
      if (dst >= vertex_count) {
        std::cerr << "[lsmg bfs] vertex=" << vertex
                  << " returned out-of-range neighbor=" << dst << std::endl;
        response_ok = false;
        continue;
      }
      const size_t owner =
          static_cast<size_t>(dst % static_cast<uint64_t>(worker_num));
      if (weighted) {
        const int64_t signed_weight = weights[static_cast<int>(i)];
        if (signed_weight < 0) {
          std::cerr << "[lsmg sssp] negative edge weight is unsupported: "
                    << signed_weight << std::endl;
          response_ok = false;
          continue;
        }
        const uint64_t source_distance = (*local_distances)[local_index];
        const uint64_t weight = static_cast<uint64_t>(signed_weight);
        if (source_distance > std::numeric_limits<uint64_t>::max() - weight) {
          response_ok = false;
          continue;
        }
        result->relaxations_by_owner[owner].push_back(
            {dst, source_distance + weight});
      } else {
        result->outgoing_by_owner[owner].push_back(dst);
      }
      ++result->expanded_edges;
      result->neighbor_checksum += dst;
    }
    if (vertex_complete) ++completed;
  };
  while (reader->Read(&response)) {
    response_ok = response_ok && response.success();
    if (!response.error_message().empty()) {
      response_error = response.error_message();
    }
    if (response.vertex_batches_size() > 0) {
      for (const auto& batch : response.vertex_batches()) {
        consume(batch.vertex_id(), batch.dst_ids(), batch.weights(),
                batch.vertex_complete());
      }
    } else {
      std::vector<uint64_t> legacy_dst_ids;
      std::vector<int64_t> legacy_weights;
      legacy_dst_ids.reserve(response.neighbors_size());
      for (const auto& neighbor : response.neighbors()) {
        legacy_dst_ids.push_back(neighbor.dst_id());
        int64_t weight = 0;
        const std::string& property = neighbor.property();
        std::from_chars(property.data(), property.data() + property.size(),
                        weight);
        legacy_weights.push_back(weight);
      }
      consume(response.vertex_id(), legacy_dst_ids, legacy_weights,
              response.vertex_complete());
    }
  }
  const grpc::Status status = reader->Finish();
  if (!status.ok() || !response_ok || completed != count) {
    std::cerr << "[lsmg bfs] worker=" << worker_id << " node=" << node
              << " batch query failed: " << status.error_message() << " "
              << response_error << " completed=" << completed << "/" << count
              << std::endl;
    return false;
  }
  return true;
}

bool ReadRelaxationBatch(
    LsmgStorageService::Stub* stub, int worker_id, uint32_t node,
    const std::vector<RoutedRelaxVertex>& vertices, size_t begin,
    size_t count, uint64_t vertex_count, int worker_num, uint64_t request_id,
    NeighborBatchResult* result, uint64_t* returned_candidates) {
  BatchRelaxRequest request;
  request.mutable_meta()->set_request_id(request_id);
  request.mutable_meta()->set_cluster_epoch(1);
  request.set_vertex_count(vertex_count);
  request.set_worker_count(static_cast<uint32_t>(worker_num));
  for (size_t i = begin; i < begin + count; ++i) {
    auto* item = request.add_vertices();
    item->set_vertex_id(vertices[i].vertex);
    item->set_source_distance(vertices[i].source_distance);
    item->set_expected_placement_epoch(vertices[i].expected_epoch);
  }

  grpc::ClientContext context;
  SetDeadline(&context);
  std::unique_ptr<grpc::ClientReader<BatchRelaxResponse>> reader(
      stub->BatchRelax(&context, request));
  BatchRelaxResponse response;
  bool response_ok = true;
  std::string response_error;
  bool final_seen = false;
  uint64_t observed_candidates = 0;
  uint64_t final_returned_candidates = 0;
  uint64_t expanded_edges = 0;

  while (reader->Read(&response)) {
    if (final_seen) {
      response_ok = false;
      response_error = "batch relax response received after final response";
    }
    if (!response.success()) response_ok = false;
    if (!response.error_message().empty()) {
      response_error = response.error_message();
    }
    for (const auto& owner_batch : response.owner_batches()) {
      const uint32_t owner = owner_batch.owner();
      if (owner >= static_cast<uint32_t>(worker_num)) {
        response_ok = false;
        response_error = "batch relax response has an invalid owner";
        continue;
      }
      if (owner_batch.dst_ids_size() !=
          owner_batch.candidate_distances_size()) {
        response_ok = false;
        response_error = "batch relax response has mismatched arrays";
        continue;
      }
      for (int i = 0; i < owner_batch.dst_ids_size(); ++i) {
        const uint64_t dst = owner_batch.dst_ids(i);
        if (dst >= vertex_count) {
          response_ok = false;
          response_error = "batch relax response has an out-of-range dst";
          continue;
        }
        if (dst % static_cast<uint64_t>(worker_num) != owner) {
          response_ok = false;
          response_error = "batch relax response has a mismatched owner";
          continue;
        }
        result->relaxations_by_owner[owner].push_back(
            {dst, owner_batch.candidate_distances(i)});
        ++observed_candidates;
      }
    }
    if (response.final()) {
      if (final_seen) {
        response_ok = false;
        response_error = "batch relax response contains multiple final responses";
      } else {
        final_seen = true;
        expanded_edges = response.expanded_edges();
        final_returned_candidates = response.returned_candidates();
      }
    }
  }
  const grpc::Status status = reader->Finish();
  if (final_seen && final_returned_candidates != observed_candidates) {
    response_ok = false;
    response_error = "batch relax candidate count does not match response data";
  }
  if (!status.ok() || !response_ok || !final_seen) {
    std::cerr << "[lsmg sssp] worker=" << worker_id << " node=" << node
              << " batch relax failed: " << status.error_message() << " "
              << response_error << std::endl;
    return false;
  }
  result->expanded_edges += expanded_edges;
  *returned_candidates = final_returned_candidates;
  return true;
}

bool FetchPlacements(LsmgStorageService::Stub* stub, int worker_id,
                     lsmg::distributed::PlacementRouter* router,
                     uint64_t* request_id) {
  GetPlacementSnapshotRequest request;
  request.mutable_meta()->set_request_id((*request_id)++);
  request.mutable_meta()->set_cluster_epoch(1);
  GetPlacementSnapshotResponse response;
  grpc::ClientContext context;
  SetDeadline(&context);
  const grpc::Status status =
      stub->GetPlacementSnapshot(&context, request, &response);
  if (!status.ok() || !response.success()) {
    std::cerr << "[lsmg bfs] worker=" << worker_id
              << " cannot read placement: " << status.error_message()
              << std::endl;
    return false;
  }
  for (const auto& proto : response.placements()) {
    lsmg::distributed::PlacementInfo placement;
    placement.vertex_id = proto.vertex_id();
    placement.degree = proto.degree();
    placement.home_node = proto.home_node();
    placement.placement_epoch = proto.placement_epoch();
    placement.hash_version = proto.hash_version();
    switch (proto.state()) {
      case lsmg::distributed::v1::PLACEMENT_PROMOTING:
        placement.state = lsmg::distributed::PlacementState::kPromoting;
        break;
      case lsmg::distributed::v1::PLACEMENT_MIGRATING:
        placement.state = lsmg::distributed::PlacementState::kMigrating;
        break;
      case lsmg::distributed::v1::PLACEMENT_ABORTED:
        placement.state = lsmg::distributed::PlacementState::kAborted;
        break;
      case lsmg::distributed::v1::PLACEMENT_SPLIT:
        placement.state = lsmg::distributed::PlacementState::kSplit;
        break;
      default:
        placement.state = lsmg::distributed::PlacementState::kNormal;
        break;
    }
    placement.members.assign(proto.member_nodes().begin(),
                             proto.member_nodes().end());
    placement.virtual_shard_count = proto.virtual_shard_count();
    placement.virtual_shard_nodes.assign(proto.virtual_shard_nodes().begin(),
                                         proto.virtual_shard_nodes().end());
    placement.promotion_degree = proto.promotion_degree();
    placement.migrated_edges = proto.migrated_edges();
    placement.migration_batches = proto.migration_batches();
    placement.migration_progress = proto.migration_progress();
    placement.failure_reason = proto.failure_reason();
    if (placement.state != lsmg::distributed::PlacementState::kSplit) {
      std::cerr << "[lsmg bfs] worker=" << worker_id
                << " saw uncommitted placement vertex="
                << placement.vertex_id << std::endl;
      return false;
    }
    router->Add(std::move(placement));
  }
  return true;
}

bool FitsMpiCount(size_t count) {
  return count <= static_cast<size_t>(std::numeric_limits<int>::max());
}

struct BfsResult {
  uint64_t visited_vertices = 0;
  uint64_t max_depth = 0;
  uint64_t distance_sum = 0;
  uint64_t expanded_edges = 0;
  uint64_t neighbor_rpc_calls = 0;
  uint64_t neighbor_vertex_reads = 0;
  double neighbor_rpc_seconds = 0;
  double algorithm_seconds = 0;
};

struct NeighborBatchTask {
  size_t node = 0;
  size_t begin = 0;
  size_t count = 0;
  uint64_t request_id = 0;
};

struct NeighborBatchWorkerStats {
  uint64_t expanded_edges = 0;
  uint64_t rpc_candidates = 0;
  double rpc_seconds = 0;
};

bool RunDistributedBfs(const grape::CommSpec& comm_spec,
                       const std::vector<std::unique_ptr<LsmgStorageService::Stub>>& stubs,
                       const lsmg::distributed::PlacementRouter& router,
                       uint64_t vertex_count,
                       BfsResult* result) {
  const int worker_id = comm_spec.worker_id();
  const int worker_num = comm_spec.worker_num();
  uint64_t request_id = 1;
  uint64_t expanded_edges = 0;
  uint64_t neighbor_rpc_calls = 0;
  uint64_t neighbor_vertex_reads = 0;
  double neighbor_rpc_seconds = 0;
  MPI_Barrier(comm_spec.comm());
  const double algorithm_start = MPI_Wtime();
  std::unordered_set<uint64_t> visited;
  std::vector<uint64_t> frontier;
  if (FLAGS_bfs_source % static_cast<uint64_t>(worker_num) ==
      static_cast<uint64_t>(worker_id)) {
    visited.insert(FLAGS_bfs_source);
    frontier.push_back(FLAGS_bfs_source);
  }

  uint64_t local_frontier = frontier.size();
  uint64_t global_frontier = 0;
  MPI_Allreduce(&local_frontier, &global_frontier, 1, MPI_UINT64_T, MPI_SUM,
                comm_spec.comm());

  uint64_t max_depth = 0;
  uint64_t local_distance_sum = 0;
  while (global_frontier > 0) {
    if (FLAGS_algorithm == "khop" && max_depth >= FLAGS_khop_depth) break;
    std::vector<std::unordered_set<uint64_t>> outgoing(worker_num);
    std::vector<std::vector<RoutedVertexQuery>> queries_by_node(stubs.size());
    bool local_ok = true;
    for (uint64_t vertex : frontier) {
      const auto* placement = router.Find(vertex);
      const uint64_t expected_epoch =
          placement != nullptr &&
                  placement->state ==
                      lsmg::distributed::PlacementState::kSplit
              ? placement->placement_epoch
              : 0;
      for (uint32_t node : router.ReadNodes(vertex)) {
        if (node >= stubs.size()) {
          std::cerr << "[lsmg bfs] vertex=" << vertex
                    << " routed to invalid storage node=" << node << std::endl;
          local_ok = false;
          break;
        }
        queries_by_node[node].push_back({vertex, expected_epoch});
      }
      if (!local_ok) break;
    }

    const size_t batch_size = static_cast<size_t>(FLAGS_neighbor_batch_size);
    std::vector<NeighborBatchTask> batch_tasks;
    for (size_t node = 0; local_ok && node < queries_by_node.size(); ++node) {
      const auto& queries = queries_by_node[node];
      for (size_t begin = 0; begin < queries.size(); begin += batch_size) {
        const size_t count = std::min(batch_size, queries.size() - begin);
        batch_tasks.push_back({node, begin, count, request_id++});
        ++neighbor_rpc_calls;
        neighbor_vertex_reads += count;
      }
    }

    if (local_ok && !batch_tasks.empty()) {
      const size_t worker_count = std::min(
          static_cast<size_t>(FLAGS_max_inflight_neighbor_batches),
          batch_tasks.size());
      std::atomic<size_t> next_task{0};
      std::atomic<bool> batch_reads_ok{true};
      std::vector<std::mutex> outgoing_mutexes(
          static_cast<size_t>(worker_num));
      std::vector<NeighborBatchWorkerStats> worker_stats(worker_count);
      std::vector<std::thread> read_workers;
      read_workers.reserve(worker_count);
      for (size_t thread_id = 0; thread_id < worker_count; ++thread_id) {
        read_workers.emplace_back([&, thread_id]() {
          auto& stats = worker_stats[thread_id];
          while (batch_reads_ok.load(std::memory_order_relaxed)) {
            const size_t task_id =
                next_task.fetch_add(1, std::memory_order_relaxed);
            if (task_id >= batch_tasks.size()) break;
            const auto& task = batch_tasks[task_id];
            NeighborBatchResult batch_result(worker_num);
            const auto read_start = std::chrono::steady_clock::now();
            const bool read_ok = ReadNeighborBatch(
                stubs[task.node].get(), worker_id,
                static_cast<uint32_t>(task.node), queries_by_node[task.node],
                task.begin, task.count, vertex_count, worker_num,
                task.request_id, &batch_result);
            stats.rpc_seconds += std::chrono::duration<double>(
                std::chrono::steady_clock::now() - read_start).count();
            stats.expanded_edges += batch_result.expanded_edges;
            if (!read_ok) {
              batch_reads_ok.store(false, std::memory_order_relaxed);
              break;
            }
            for (size_t owner = 0;
                 owner < batch_result.outgoing_by_owner.size(); ++owner) {
              const auto& candidates =
                  batch_result.outgoing_by_owner[owner];
              if (candidates.empty()) continue;
              std::lock_guard<std::mutex> lock(outgoing_mutexes[owner]);
              outgoing[owner].insert(candidates.begin(), candidates.end());
            }
          }
        });
      }
      for (auto& worker : read_workers) worker.join();
      for (const auto& stats : worker_stats) {
        expanded_edges += stats.expanded_edges;
        neighbor_rpc_seconds += stats.rpc_seconds;
      }
      if (!batch_reads_ok.load(std::memory_order_relaxed)) {
        local_ok = false;
      }
    }

    if (!local_ok) {
      for (auto& buffer : outgoing) {
        buffer.clear();
      }
    }

    std::vector<int> send_counts(worker_num, 0);
    std::vector<int> recv_counts(worker_num, 0);
    size_t send_total_size = 0;
    for (int owner = 0; owner < worker_num; ++owner) {
      const size_t count = outgoing[owner].size();
      if (!FitsMpiCount(count)) {
        local_ok = false;
      } else {
        send_counts[owner] = static_cast<int>(count);
      }
      send_total_size += count;
    }
    if (!FitsMpiCount(send_total_size)) local_ok = false;
    int local_ok_int = local_ok ? 1 : 0;
    int global_ok_int = 0;
    MPI_Allreduce(&local_ok_int, &global_ok_int, 1, MPI_INT, MPI_MIN,
                  comm_spec.comm());
    if (global_ok_int == 0) return false;

    MPI_Alltoall(send_counts.data(), 1, MPI_INT, recv_counts.data(), 1,
                 MPI_INT, comm_spec.comm());
    size_t recv_total_size = 0;
    for (int count : recv_counts) recv_total_size += static_cast<size_t>(count);
    local_ok = FitsMpiCount(recv_total_size);
    local_ok_int = local_ok ? 1 : 0;
    MPI_Allreduce(&local_ok_int, &global_ok_int, 1, MPI_INT, MPI_MIN,
                  comm_spec.comm());
    if (global_ok_int == 0) return false;
    std::vector<int> send_displacements(worker_num, 0);
    std::vector<int> recv_displacements(worker_num, 0);
    for (int i = 1; i < worker_num; ++i) {
      send_displacements[i] = send_displacements[i - 1] + send_counts[i - 1];
      recv_displacements[i] = recv_displacements[i - 1] + recv_counts[i - 1];
    }
    const int send_total =
        send_displacements.back() + send_counts.back();
    const int recv_total =
        recv_displacements.back() + recv_counts.back();
    std::vector<uint64_t> send_vertices;
    send_vertices.reserve(static_cast<size_t>(send_total));
    for (const auto& buffer : outgoing) {
      send_vertices.insert(send_vertices.end(), buffer.begin(), buffer.end());
    }
    std::vector<uint64_t> recv_vertices(static_cast<size_t>(recv_total));
    MPI_Alltoallv(send_vertices.empty() ? nullptr : send_vertices.data(),
                  send_counts.data(), send_displacements.data(), MPI_UINT64_T,
                  recv_vertices.empty() ? nullptr : recv_vertices.data(),
                  recv_counts.data(), recv_displacements.data(), MPI_UINT64_T,
                  comm_spec.comm());

    std::vector<uint64_t> next_frontier;
    next_frontier.reserve(recv_vertices.size());
    for (uint64_t vertex : recv_vertices) {
      if (vertex % static_cast<uint64_t>(worker_num) !=
          static_cast<uint64_t>(worker_id)) {
        std::cerr << "[lsmg bfs] received vertex=" << vertex
                  << " on wrong worker=" << worker_id << std::endl;
        local_ok = false;
        break;
      }
      if (visited.insert(vertex).second) next_frontier.push_back(vertex);
    }
    local_ok_int = local_ok ? 1 : 0;
    MPI_Allreduce(&local_ok_int, &global_ok_int, 1, MPI_INT, MPI_MIN,
                  comm_spec.comm());
    if (global_ok_int == 0) return false;

    const uint64_t local_next = next_frontier.size();
    uint64_t global_next = 0;
    MPI_Allreduce(&local_next, &global_next, 1, MPI_UINT64_T, MPI_SUM,
                  comm_spec.comm());
    if (global_next == 0) break;
    ++max_depth;
    local_distance_sum += local_next * max_depth;
    frontier.swap(next_frontier);
    global_frontier = global_next;
  }

  const uint64_t local_visited = visited.size();
  MPI_Allreduce(&local_visited, &result->visited_vertices, 1, MPI_UINT64_T,
                MPI_SUM, comm_spec.comm());
  MPI_Allreduce(&local_distance_sum, &result->distance_sum, 1, MPI_UINT64_T,
                MPI_SUM, comm_spec.comm());
  MPI_Allreduce(&expanded_edges, &result->expanded_edges, 1, MPI_UINT64_T,
                MPI_SUM, comm_spec.comm());
  MPI_Allreduce(&neighbor_rpc_calls, &result->neighbor_rpc_calls, 1,
                MPI_UINT64_T, MPI_SUM, comm_spec.comm());
  MPI_Allreduce(&neighbor_vertex_reads, &result->neighbor_vertex_reads, 1,
                MPI_UINT64_T, MPI_SUM, comm_spec.comm());
  MPI_Allreduce(&neighbor_rpc_seconds, &result->neighbor_rpc_seconds, 1,
                MPI_DOUBLE, MPI_SUM, comm_spec.comm());
  MPI_Barrier(comm_spec.comm());
  const double local_algorithm_seconds = MPI_Wtime() - algorithm_start;
  MPI_Allreduce(&local_algorithm_seconds, &result->algorithm_seconds, 1,
                MPI_DOUBLE, MPI_MAX, comm_spec.comm());
  result->max_depth = max_depth;
  if (FLAGS_verbose) {
    std::cout << "[DETAIL][" << FLAGS_algorithm << "] worker=" << worker_id
              << " local_visited=" << local_visited
              << " expanded_edges=" << expanded_edges
              << " neighbor_rpc_calls=" << neighbor_rpc_calls
              << " neighbor_vertex_reads=" << neighbor_vertex_reads
              << " max_inflight_neighbor_batches="
              << FLAGS_max_inflight_neighbor_batches
              << " neighbor_rpc_s=" << neighbor_rpc_seconds << std::endl;
  }
  return true;
}

struct SsspResult {
  uint64_t reached_vertices = 0;
  uint64_t max_distance = 0;
  uint64_t distance_sum = 0;
  uint64_t supersteps = 0;
  uint64_t expanded_edges = 0;
  uint64_t successful_updates = 0;
  uint64_t neighbor_rpc_calls = 0;
  uint64_t neighbor_vertex_reads = 0;
  uint64_t rpc_candidates = 0;
  uint64_t vertex_expansions = 0;
  uint64_t repeat_expansions = 0;
  uint64_t reactivations = 0;
  uint64_t stale_queue_entries = 0;
  uint64_t bucket_rounds = 0;
  uint64_t buckets_processed = 0;
  uint64_t peak_queued_vertices = 0;
  double neighbor_rpc_seconds = 0;
  double algorithm_seconds = 0;
};

struct SsspRoundResult {
  bool ok = true;
  std::vector<std::pair<uint64_t, uint64_t>> received_candidates;
  uint64_t expanded_edges = 0;
  uint64_t rpc_calls = 0;
  uint64_t rpc_vertices = 0;
  uint64_t rpc_candidates = 0;
  double rpc_seconds = 0;
};

struct SsspLocalStats {
  uint64_t supersteps = 0;
  uint64_t expanded_edges = 0;
  uint64_t successful_updates = 0;
  uint64_t neighbor_rpc_calls = 0;
  uint64_t neighbor_vertex_reads = 0;
  uint64_t rpc_candidates = 0;
  uint64_t vertex_expansions = 0;
  uint64_t repeat_expansions = 0;
  uint64_t reactivations = 0;
  uint64_t stale_queue_entries = 0;
  uint64_t bucket_rounds = 0;
  uint64_t buckets_processed = 0;
  uint64_t peak_queued_vertices = 0;
  double neighbor_rpc_seconds = 0;
};

SsspRoundResult ExpandAndExchangeSsspRound(
    const grape::CommSpec& comm_spec,
    const std::vector<std::unique_ptr<LsmgStorageService::Stub>>& stubs,
    const lsmg::distributed::PlacementRouter& router, uint64_t vertex_count,
    const std::vector<uint64_t>& active_vertices,
    const std::vector<uint64_t>& distances, uint64_t* request_id,
    bool initial_ok) {
  const int worker_id = comm_spec.worker_id();
  const int worker_num = comm_spec.worker_num();
  const uint64_t worker_count = static_cast<uint64_t>(worker_num);
  const uint64_t infinity = std::numeric_limits<uint64_t>::max();
  SsspRoundResult result;
  bool local_ok = initial_ok;
  std::vector<std::unordered_map<uint64_t, uint64_t>> outgoing(
      static_cast<size_t>(worker_num));
  std::vector<std::vector<RoutedVertexQuery>> queries_by_node(stubs.size());
  std::vector<std::vector<RoutedRelaxVertex>> relax_queries_by_node(
      stubs.size());

  if (local_ok) {
    for (uint64_t vertex : active_vertices) {
      if (vertex >= vertex_count ||
          vertex % worker_count != static_cast<uint64_t>(worker_id)) {
        std::cerr << "[lsmg sssp] active vertex=" << vertex
                  << " is owned by a different worker" << std::endl;
        local_ok = false;
        break;
      }
      const size_t local_index = static_cast<size_t>(vertex / worker_count);
      if (local_index >= distances.size() || distances[local_index] == infinity) {
        std::cerr << "[lsmg sssp] active vertex=" << vertex
                  << " has no finite local distance" << std::endl;
        local_ok = false;
        break;
      }
      const auto* placement = router.Find(vertex);
      const uint64_t expected_epoch =
          placement != nullptr &&
                  placement->state == lsmg::distributed::PlacementState::kSplit
              ? placement->placement_epoch
              : 0;
      const uint64_t source_distance = distances[local_index];
      for (uint32_t node : router.ReadNodes(vertex)) {
        if (node >= stubs.size()) {
          std::cerr << "[lsmg sssp] vertex=" << vertex
                    << " routed to invalid storage node=" << node
                    << std::endl;
          local_ok = false;
          break;
        }
        if (FLAGS_sssp_pushdown) {
          relax_queries_by_node[node].push_back(
              {vertex, source_distance, expected_epoch});
        } else {
          queries_by_node[node].push_back({vertex, expected_epoch});
        }
      }
      if (!local_ok) break;
    }
  }

  const size_t batch_size = static_cast<size_t>(FLAGS_neighbor_batch_size);
  std::vector<NeighborBatchTask> tasks;
  for (size_t node = 0; local_ok && node < queries_by_node.size(); ++node) {
    const size_t query_count = FLAGS_sssp_pushdown
                                   ? relax_queries_by_node[node].size()
                                   : queries_by_node[node].size();
    for (size_t begin = 0; begin < query_count; begin += batch_size) {
      const size_t count = std::min(batch_size, query_count - begin);
      tasks.push_back({node, begin, count, (*request_id)++});
      ++result.rpc_calls;
      result.rpc_vertices += count;
    }
  }

  if (local_ok && !tasks.empty()) {
    const size_t thread_count = std::min(
        static_cast<size_t>(FLAGS_max_inflight_neighbor_batches), tasks.size());
    std::atomic<size_t> next_task{0};
    std::atomic<bool> reads_ok{true};
    std::vector<std::mutex> outgoing_mutexes(static_cast<size_t>(worker_num));
    std::vector<NeighborBatchWorkerStats> stats(thread_count);
    std::vector<std::thread> workers;
    workers.reserve(thread_count);
    for (size_t thread_id = 0; thread_id < thread_count; ++thread_id) {
      workers.emplace_back([&, thread_id]() {
        while (reads_ok.load(std::memory_order_relaxed)) {
          const size_t task_id =
              next_task.fetch_add(1, std::memory_order_relaxed);
          if (task_id >= tasks.size()) break;
          const auto& task = tasks[task_id];
          NeighborBatchResult batch_result(worker_num);
          uint64_t returned_candidates = 0;
          const auto begin = std::chrono::steady_clock::now();
          const bool ok = FLAGS_sssp_pushdown
                              ? ReadRelaxationBatch(
                                    stubs[task.node].get(), worker_id,
                                    static_cast<uint32_t>(task.node),
                                    relax_queries_by_node[task.node],
                                    task.begin, task.count, vertex_count,
                                    worker_num, task.request_id, &batch_result,
                                    &returned_candidates)
                              : ReadNeighborBatch(
                                    stubs[task.node].get(), worker_id,
                                    static_cast<uint32_t>(task.node),
                                    queries_by_node[task.node], task.begin,
                                    task.count, vertex_count, worker_num,
                                    task.request_id, &batch_result, &distances);
          stats[thread_id].rpc_seconds += std::chrono::duration<double>(
              std::chrono::steady_clock::now() - begin).count();
          stats[thread_id].expanded_edges += batch_result.expanded_edges;
          stats[thread_id].rpc_candidates += returned_candidates;
          if (!ok) {
            reads_ok.store(false, std::memory_order_relaxed);
            break;
          }
          for (size_t owner = 0;
               owner < batch_result.relaxations_by_owner.size(); ++owner) {
            const auto& candidates = batch_result.relaxations_by_owner[owner];
            if (candidates.empty()) continue;
            std::lock_guard<std::mutex> lock(outgoing_mutexes[owner]);
            auto& minima = outgoing[owner];
            for (const auto& candidate : candidates) {
              auto found = minima.find(candidate.vertex);
              if (found == minima.end()) {
                minima.emplace(candidate.vertex, candidate.distance);
              } else if (candidate.distance < found->second) {
                found->second = candidate.distance;
              }
            }
          }
        }
      });
    }
    for (auto& worker : workers) worker.join();
    for (const auto& item : stats) {
      result.expanded_edges += item.expanded_edges;
      result.rpc_candidates += item.rpc_candidates;
      result.rpc_seconds += item.rpc_seconds;
    }
    local_ok = reads_ok.load(std::memory_order_relaxed);
  }

  if (!local_ok) {
    for (auto& buffer : outgoing) buffer.clear();
  }

  std::vector<int> send_counts(worker_num, 0);
  std::vector<int> recv_counts(worker_num, 0);
  size_t send_elements = 0;
  for (int owner = 0; owner < worker_num; ++owner) {
    const size_t entries = outgoing[owner].size();
    if (entries > std::numeric_limits<size_t>::max() / 2) {
      local_ok = false;
      continue;
    }
    const size_t elements = entries * 2;
    if (!FitsMpiCount(elements) ||
        elements > std::numeric_limits<size_t>::max() - send_elements) {
      local_ok = false;
      continue;
    }
    send_counts[owner] = static_cast<int>(elements);
    send_elements += elements;
  }
  if (!FitsMpiCount(send_elements)) local_ok = false;
  int local_ok_int = local_ok ? 1 : 0;
  int global_ok_int = 0;
  MPI_Allreduce(&local_ok_int, &global_ok_int, 1, MPI_INT, MPI_MIN,
                comm_spec.comm());
  if (global_ok_int == 0) {
    result.ok = false;
    return result;
  }

  MPI_Alltoall(send_counts.data(), 1, MPI_INT, recv_counts.data(), 1, MPI_INT,
               comm_spec.comm());
  size_t recv_elements = 0;
  local_ok = true;
  for (int count : recv_counts) {
    if (count < 0 ||
        static_cast<size_t>(count) >
            std::numeric_limits<size_t>::max() - recv_elements) {
      local_ok = false;
      continue;
    }
    recv_elements += static_cast<size_t>(count);
  }
  if (!FitsMpiCount(recv_elements)) local_ok = false;
  local_ok_int = local_ok ? 1 : 0;
  MPI_Allreduce(&local_ok_int, &global_ok_int, 1, MPI_INT, MPI_MIN,
                comm_spec.comm());
  if (global_ok_int == 0) {
    result.ok = false;
    return result;
  }

  std::vector<int> send_displacements(worker_num, 0);
  std::vector<int> recv_displacements(worker_num, 0);
  for (int i = 1; i < worker_num; ++i) {
    send_displacements[i] = send_displacements[i - 1] + send_counts[i - 1];
    recv_displacements[i] = recv_displacements[i - 1] + recv_counts[i - 1];
  }
  const int send_total =
      send_displacements.back() + send_counts.back();
  const int recv_total =
      recv_displacements.back() + recv_counts.back();
  if (send_total < 0 || recv_total < 0 || send_total % 2 != 0 ||
      recv_total % 2 != 0) {
    result.ok = false;
    return result;
  }

  std::vector<uint64_t> send_buffer;
  send_buffer.reserve(send_elements);
  for (const auto& minima : outgoing) {
    for (const auto& candidate : minima) {
      send_buffer.push_back(candidate.first);
      send_buffer.push_back(candidate.second);
    }
  }
  std::vector<uint64_t> recv_buffer(recv_elements);
  MPI_Alltoallv(send_buffer.empty() ? nullptr : send_buffer.data(),
                send_counts.data(), send_displacements.data(), MPI_UINT64_T,
                recv_buffer.empty() ? nullptr : recv_buffer.data(),
                recv_counts.data(), recv_displacements.data(), MPI_UINT64_T,
                comm_spec.comm());

  local_ok = recv_buffer.size() % 2 == 0;
  result.received_candidates.reserve(recv_buffer.size() / 2);
  for (size_t i = 0; i + 1 < recv_buffer.size(); i += 2) {
    const uint64_t vertex = recv_buffer[i];
    if (vertex >= vertex_count ||
        vertex % worker_count != static_cast<uint64_t>(worker_id)) {
      std::cerr << "[lsmg sssp] received vertex=" << vertex
                << " on wrong worker=" << worker_id << std::endl;
      local_ok = false;
      continue;
    }
    const size_t local_index = static_cast<size_t>(vertex / worker_count);
    if (local_index >= distances.size()) {
      local_ok = false;
      continue;
    }
    result.received_candidates.emplace_back(vertex, recv_buffer[i + 1]);
  }
  local_ok_int = local_ok ? 1 : 0;
  MPI_Allreduce(&local_ok_int, &global_ok_int, 1, MPI_INT, MPI_MIN,
                comm_spec.comm());
  if (global_ok_int == 0) result.ok = false;
  return result;
}

bool FinishDistributedSssp(
    const grape::CommSpec& comm_spec, const std::vector<uint64_t>& distances,
    const double algorithm_start, const SsspLocalStats& stats,
    SsspResult* result) {
  const uint64_t infinity = std::numeric_limits<uint64_t>::max();
  uint64_t local_reached = 0;
  uint64_t local_max_distance = 0;
  uint64_t local_distance_sum = 0;
  for (uint64_t distance : distances) {
    if (distance == infinity) continue;
    ++local_reached;
    local_max_distance = std::max(local_max_distance, distance);
    local_distance_sum += distance;
  }
  MPI_Allreduce(&local_reached, &result->reached_vertices, 1, MPI_UINT64_T,
                MPI_SUM, comm_spec.comm());
  MPI_Allreduce(&local_max_distance, &result->max_distance, 1, MPI_UINT64_T,
                MPI_MAX, comm_spec.comm());
  MPI_Allreduce(&local_distance_sum, &result->distance_sum, 1, MPI_UINT64_T,
                MPI_SUM, comm_spec.comm());
  MPI_Allreduce(&stats.supersteps, &result->supersteps, 1, MPI_UINT64_T,
                MPI_MAX, comm_spec.comm());
  MPI_Allreduce(&stats.expanded_edges, &result->expanded_edges, 1,
                MPI_UINT64_T, MPI_SUM, comm_spec.comm());
  MPI_Allreduce(&stats.successful_updates, &result->successful_updates, 1,
                MPI_UINT64_T, MPI_SUM, comm_spec.comm());
  MPI_Allreduce(&stats.neighbor_rpc_calls, &result->neighbor_rpc_calls, 1,
                MPI_UINT64_T, MPI_SUM, comm_spec.comm());
  MPI_Allreduce(&stats.neighbor_vertex_reads, &result->neighbor_vertex_reads,
                1, MPI_UINT64_T, MPI_SUM, comm_spec.comm());
  MPI_Allreduce(&stats.rpc_candidates, &result->rpc_candidates, 1,
                MPI_UINT64_T, MPI_SUM, comm_spec.comm());
  MPI_Allreduce(&stats.vertex_expansions, &result->vertex_expansions, 1,
                MPI_UINT64_T, MPI_SUM, comm_spec.comm());
  MPI_Allreduce(&stats.repeat_expansions, &result->repeat_expansions, 1,
                MPI_UINT64_T, MPI_SUM, comm_spec.comm());
  MPI_Allreduce(&stats.reactivations, &result->reactivations, 1,
                MPI_UINT64_T, MPI_SUM, comm_spec.comm());
  MPI_Allreduce(&stats.stale_queue_entries, &result->stale_queue_entries, 1,
                MPI_UINT64_T, MPI_SUM, comm_spec.comm());
  MPI_Allreduce(&stats.bucket_rounds, &result->bucket_rounds, 1,
                MPI_UINT64_T, MPI_MAX, comm_spec.comm());
  MPI_Allreduce(&stats.buckets_processed, &result->buckets_processed, 1,
                MPI_UINT64_T, MPI_MAX, comm_spec.comm());
  MPI_Allreduce(&stats.peak_queued_vertices, &result->peak_queued_vertices, 1,
                MPI_UINT64_T, MPI_MAX, comm_spec.comm());
  MPI_Allreduce(&stats.neighbor_rpc_seconds, &result->neighbor_rpc_seconds, 1,
                MPI_DOUBLE, MPI_SUM, comm_spec.comm());
  MPI_Barrier(comm_spec.comm());
  const double local_seconds = MPI_Wtime() - algorithm_start;
  MPI_Allreduce(&local_seconds, &result->algorithm_seconds, 1, MPI_DOUBLE,
                MPI_MAX, comm_spec.comm());
  return true;
}

bool RunDistributedSsspFrontier(
    const grape::CommSpec& comm_spec,
    const std::vector<std::unique_ptr<LsmgStorageService::Stub>>& stubs,
    const lsmg::distributed::PlacementRouter& router, uint64_t vertex_count,
    SsspResult* result) {
  const int worker_id = comm_spec.worker_id();
  const int worker_num = comm_spec.worker_num();
  const uint64_t worker_count = static_cast<uint64_t>(worker_num);
  const uint64_t local_vertex_count =
      vertex_count / worker_count +
      (static_cast<uint64_t>(worker_id) < vertex_count % worker_count ? 1 : 0);
  const uint64_t infinity = std::numeric_limits<uint64_t>::max();
  std::vector<uint64_t> distances(static_cast<size_t>(local_vertex_count),
                                  infinity);
  std::vector<uint8_t> expanded_once(static_cast<size_t>(local_vertex_count),
                                     0);
  std::vector<uint64_t> frontier;
  if (FLAGS_bfs_source % worker_count == static_cast<uint64_t>(worker_id)) {
    distances[static_cast<size_t>(FLAGS_bfs_source / worker_count)] = 0;
    frontier.push_back(FLAGS_bfs_source);
  }

  uint64_t request_id = 1;
  SsspLocalStats stats;
  stats.peak_queued_vertices = frontier.size();
  uint64_t local_frontier = frontier.size();
  uint64_t global_frontier = 0;
  MPI_Barrier(comm_spec.comm());
  const double algorithm_start = MPI_Wtime();
  MPI_Allreduce(&local_frontier, &global_frontier, 1, MPI_UINT64_T, MPI_SUM,
                comm_spec.comm());

  int local_ok_int = 0;
  int global_ok_int = 0;
  while (global_frontier > 0) {
    ++stats.supersteps;
    bool local_ok = true;
    for (uint64_t vertex : frontier) {
      if (vertex >= vertex_count ||
          vertex % worker_count != static_cast<uint64_t>(worker_id)) {
        local_ok = false;
        break;
      }
      const size_t local_index = static_cast<size_t>(vertex / worker_count);
      if (local_index >= distances.size() ||
          distances[local_index] == infinity) {
        local_ok = false;
        break;
      }
      ++stats.vertex_expansions;
      if (expanded_once[local_index] != 0) {
        ++stats.repeat_expansions;
      } else {
        expanded_once[local_index] = 1;
      }
    }

    SsspRoundResult round = ExpandAndExchangeSsspRound(
        comm_spec, stubs, router, vertex_count, frontier, distances,
        &request_id, local_ok);
    if (!round.ok) return false;
    stats.expanded_edges += round.expanded_edges;
    stats.neighbor_rpc_calls += round.rpc_calls;
    stats.neighbor_vertex_reads += round.rpc_vertices;
    stats.rpc_candidates += round.rpc_candidates;
    stats.neighbor_rpc_seconds += round.rpc_seconds;

    std::unordered_set<uint64_t> next_set;
    next_set.reserve(round.received_candidates.size());
    local_ok = true;
    for (const auto& [vertex, candidate] : round.received_candidates) {
      if (vertex >= vertex_count ||
          vertex % worker_count != static_cast<uint64_t>(worker_id)) {
        local_ok = false;
        break;
      }
      const size_t local_index = static_cast<size_t>(vertex / worker_count);
      if (local_index >= distances.size()) {
        local_ok = false;
        break;
      }
      uint64_t& current = distances[local_index];
      if (candidate < current) {
        if (current != infinity) ++stats.reactivations;
        current = candidate;
        next_set.insert(vertex);
        ++stats.successful_updates;
      }
    }
    local_ok_int = local_ok ? 1 : 0;
    MPI_Allreduce(&local_ok_int, &global_ok_int, 1, MPI_INT, MPI_MIN,
                  comm_spec.comm());
    if (global_ok_int == 0) return false;
    frontier.assign(next_set.begin(), next_set.end());
    local_frontier = frontier.size();
    stats.peak_queued_vertices =
        std::max(stats.peak_queued_vertices, local_frontier);
    MPI_Allreduce(&local_frontier, &global_frontier, 1, MPI_UINT64_T, MPI_SUM,
                  comm_spec.comm());
  }

  return FinishDistributedSssp(comm_spec, distances, algorithm_start, stats,
                               result);
}

using BucketEntries = std::unordered_map<uint64_t, uint64_t>;

uint64_t BucketOf(uint64_t distance) {
  return distance / FLAGS_sssp_delta;
}

void ScheduleVertex(std::map<uint64_t, BucketEntries>* buckets,
                    uint64_t vertex, uint64_t distance) {
  auto& bucket = (*buckets)[BucketOf(distance)];
  auto [it, inserted] = bucket.emplace(vertex, distance);
  if (!inserted && distance < it->second) it->second = distance;
}

uint64_t QueuedVertexCount(
    const std::map<uint64_t, BucketEntries>& buckets) {
  uint64_t count = 0;
  for (const auto& [bucket_id, entries] : buckets) {
    (void)bucket_id;
    count += static_cast<uint64_t>(entries.size());
  }
  return count;
}

bool RunDistributedSsspBucket(
    const grape::CommSpec& comm_spec,
    const std::vector<std::unique_ptr<LsmgStorageService::Stub>>& stubs,
    const lsmg::distributed::PlacementRouter& router, uint64_t vertex_count,
    SsspResult* result) {
  const int worker_id = comm_spec.worker_id();
  const int worker_num = comm_spec.worker_num();
  const uint64_t worker_count = static_cast<uint64_t>(worker_num);
  const uint64_t local_vertex_count =
      vertex_count / worker_count +
      (static_cast<uint64_t>(worker_id) < vertex_count % worker_count ? 1 : 0);
  const uint64_t infinity = std::numeric_limits<uint64_t>::max();
  std::vector<uint64_t> distances(static_cast<size_t>(local_vertex_count),
                                  infinity);
  std::vector<uint8_t> expanded_once(static_cast<size_t>(local_vertex_count),
                                     0);
  std::map<uint64_t, BucketEntries> buckets;
  if (FLAGS_bfs_source % worker_count == static_cast<uint64_t>(worker_id)) {
    distances[static_cast<size_t>(FLAGS_bfs_source / worker_count)] = 0;
    ScheduleVertex(&buckets, FLAGS_bfs_source, 0);
  }

  SsspLocalStats stats;
  stats.peak_queued_vertices = QueuedVertexCount(buckets);
  uint64_t request_id = 1;
  uint64_t last_processed_bucket = infinity;
  MPI_Barrier(comm_spec.comm());
  const double algorithm_start = MPI_Wtime();

  while (true) {
    const uint64_t local_min_bucket =
        buckets.empty() ? infinity : buckets.begin()->first;
    uint64_t global_min_bucket = infinity;
    MPI_Allreduce(&local_min_bucket, &global_min_bucket, 1, MPI_UINT64_T,
                  MPI_MIN, comm_spec.comm());
    if (global_min_bucket == infinity) break;

    ++stats.supersteps;
    ++stats.bucket_rounds;
    if (global_min_bucket != last_processed_bucket) {
      ++stats.buckets_processed;
      last_processed_bucket = global_min_bucket;
    }

    std::vector<uint64_t> active_vertices;
    bool local_ok = true;
    auto found = buckets.find(global_min_bucket);
    if (found != buckets.end()) {
      BucketEntries current_entries = std::move(found->second);
      buckets.erase(found);
      active_vertices.reserve(current_entries.size());
      for (const auto& [vertex, scheduled_distance] : current_entries) {
        if (vertex >= vertex_count ||
            vertex % worker_count != static_cast<uint64_t>(worker_id)) {
          std::cerr << "[lsmg sssp] bucket vertex=" << vertex
                    << " is owned by a different worker" << std::endl;
          local_ok = false;
          break;
        }
        const size_t local_index = static_cast<size_t>(vertex / worker_count);
        if (local_index >= distances.size()) {
          local_ok = false;
          break;
        }
        const uint64_t current_distance = distances[local_index];
        if (scheduled_distance != current_distance ||
            current_distance == infinity ||
            BucketOf(current_distance) != global_min_bucket) {
          ++stats.stale_queue_entries;
          continue;
        }
        active_vertices.push_back(vertex);
        ++stats.vertex_expansions;
        if (expanded_once[local_index] != 0) {
          ++stats.repeat_expansions;
        } else {
          expanded_once[local_index] = 1;
        }
      }
    }

    SsspRoundResult round = ExpandAndExchangeSsspRound(
        comm_spec, stubs, router, vertex_count, active_vertices, distances,
        &request_id, local_ok);
    if (!round.ok) return false;
    stats.expanded_edges += round.expanded_edges;
    stats.neighbor_rpc_calls += round.rpc_calls;
    stats.neighbor_vertex_reads += round.rpc_vertices;
    stats.rpc_candidates += round.rpc_candidates;
    stats.neighbor_rpc_seconds += round.rpc_seconds;

    local_ok = true;
    for (const auto& [vertex, candidate] : round.received_candidates) {
      if (vertex >= vertex_count ||
          vertex % worker_count != static_cast<uint64_t>(worker_id)) {
        local_ok = false;
        break;
      }
      const size_t local_index = static_cast<size_t>(vertex / worker_count);
      if (local_index >= distances.size()) {
        local_ok = false;
        break;
      }
      uint64_t& current = distances[local_index];
      if (candidate < current) {
        if (current != infinity) ++stats.reactivations;
        current = candidate;
        ++stats.successful_updates;
        ScheduleVertex(&buckets, vertex, candidate);
      }
    }
    int local_ok_int = local_ok ? 1 : 0;
    int global_ok_int = 0;
    MPI_Allreduce(&local_ok_int, &global_ok_int, 1, MPI_INT, MPI_MIN,
                  comm_spec.comm());
    if (global_ok_int == 0) return false;
    stats.peak_queued_vertices =
        std::max(stats.peak_queued_vertices, QueuedVertexCount(buckets));
  }

  return FinishDistributedSssp(comm_spec, distances, algorithm_start, stats,
                               result);
}

bool RunDistributedSssp(
    const grape::CommSpec& comm_spec,
    const std::vector<std::unique_ptr<LsmgStorageService::Stub>>& stubs,
    const lsmg::distributed::PlacementRouter& router, uint64_t vertex_count,
    SsspResult* result) {
  if (FLAGS_sssp_scheduler == "bucket") {
    return RunDistributedSsspBucket(comm_spec, stubs, router, vertex_count,
                                    result);
  }
  return RunDistributedSsspFrontier(comm_spec, stubs, router, vertex_count,
                                    result);
}

struct KhopResult {
  uint64_t source_count = 0;
  uint64_t expanded_vertex_queries = 0;
  uint64_t expanded_edges = 0;
  uint64_t source_checksum = 0;
  uint64_t neighbor_checksum = 0;
  uint64_t neighbor_rpc_calls = 0;
  uint64_t neighbor_vertex_reads = 0;
  double neighbor_rpc_seconds = 0;
  double algorithm_seconds = 0;
};

bool RunDistributedKhop(
    const grape::CommSpec& comm_spec,
    const std::vector<std::unique_ptr<LsmgStorageService::Stub>>& stubs,
    const lsmg::distributed::PlacementRouter& router, uint64_t vertex_count,
    KhopResult* result) {
  const int worker_id = comm_spec.worker_id();
  const int worker_num = comm_spec.worker_num();
  const uint64_t worker_count = static_cast<uint64_t>(worker_num);
  const uint64_t source_count = vertex_count / FLAGS_khop_num;
  std::mt19937_64 rng(FLAGS_khop_seed);
  std::vector<uint64_t> frontier;
  uint64_t local_source_checksum = 0;
  for (uint64_t i = 0; i < source_count; ++i) {
    const uint64_t source = rng() % vertex_count;
    if (source % worker_count == static_cast<uint64_t>(worker_id)) {
      frontier.push_back(source);
      local_source_checksum += source;
    }
  }

  uint64_t request_id = 1;
  uint64_t expanded_vertex_queries = 0;
  uint64_t expanded_edges = 0;
  uint64_t neighbor_checksum = 0;
  uint64_t neighbor_rpc_calls = 0;
  uint64_t neighbor_vertex_reads = 0;
  double neighbor_rpc_seconds = 0;
  MPI_Barrier(comm_spec.comm());
  const double algorithm_start = MPI_Wtime();

  for (uint64_t depth = 0; depth < FLAGS_khop_depth; ++depth) {
    expanded_vertex_queries += frontier.size();
    bool local_ok = true;
    std::vector<std::vector<uint64_t>> outgoing(
        static_cast<size_t>(worker_num));
    std::vector<std::vector<RoutedVertexQuery>> queries_by_node(stubs.size());
    for (uint64_t vertex : frontier) {
      const auto* placement = router.Find(vertex);
      const uint64_t expected_epoch =
          placement != nullptr &&
                  placement->state == lsmg::distributed::PlacementState::kSplit
              ? placement->placement_epoch
              : 0;
      for (uint32_t node : router.ReadNodes(vertex)) {
        if (node >= stubs.size()) {
          local_ok = false;
          break;
        }
        queries_by_node[node].push_back({vertex, expected_epoch});
      }
      if (!local_ok) break;
    }
    const size_t batch_size = static_cast<size_t>(FLAGS_neighbor_batch_size);
    std::vector<NeighborBatchTask> tasks;
    for (size_t node = 0; local_ok && node < queries_by_node.size(); ++node) {
      const auto& queries = queries_by_node[node];
      for (size_t begin = 0; begin < queries.size(); begin += batch_size) {
        const size_t count = std::min(batch_size, queries.size() - begin);
        tasks.push_back({node, begin, count, request_id++});
        ++neighbor_rpc_calls;
        neighbor_vertex_reads += count;
      }
    }
    if (local_ok && !tasks.empty()) {
      const size_t thread_count = std::min(
          static_cast<size_t>(FLAGS_max_inflight_neighbor_batches),
          tasks.size());
      std::atomic<size_t> next_task{0};
      std::atomic<bool> reads_ok{true};
      std::vector<std::mutex> outgoing_mutexes(
          static_cast<size_t>(worker_num));
      std::vector<NeighborBatchWorkerStats> stats(thread_count);
      std::vector<uint64_t> checksums(thread_count, 0);
      std::vector<std::thread> workers;
      for (size_t thread_id = 0; thread_id < thread_count; ++thread_id) {
        workers.emplace_back([&, thread_id]() {
          while (reads_ok.load(std::memory_order_relaxed)) {
            const size_t task_id =
                next_task.fetch_add(1, std::memory_order_relaxed);
            if (task_id >= tasks.size()) break;
            const auto& task = tasks[task_id];
            NeighborBatchResult batch_result(worker_num);
            const auto begin = std::chrono::steady_clock::now();
            const bool ok = ReadNeighborBatch(
                stubs[task.node].get(), worker_id,
                static_cast<uint32_t>(task.node), queries_by_node[task.node],
                task.begin, task.count, vertex_count, worker_num,
                task.request_id, &batch_result);
            stats[thread_id].rpc_seconds += std::chrono::duration<double>(
                std::chrono::steady_clock::now() - begin).count();
            stats[thread_id].expanded_edges += batch_result.expanded_edges;
            checksums[thread_id] += batch_result.neighbor_checksum;
            if (!ok) {
              reads_ok.store(false, std::memory_order_relaxed);
              break;
            }
            for (size_t owner = 0;
                 owner < batch_result.outgoing_by_owner.size(); ++owner) {
              const auto& candidates = batch_result.outgoing_by_owner[owner];
              if (candidates.empty()) continue;
              std::lock_guard<std::mutex> lock(outgoing_mutexes[owner]);
              outgoing[owner].insert(outgoing[owner].end(),
                                     candidates.begin(), candidates.end());
            }
          }
        });
      }
      for (auto& worker : workers) worker.join();
      for (size_t i = 0; i < thread_count; ++i) {
        expanded_edges += stats[i].expanded_edges;
        neighbor_rpc_seconds += stats[i].rpc_seconds;
        neighbor_checksum += checksums[i];
      }
      local_ok = reads_ok.load(std::memory_order_relaxed);
    }

    int local_ok_int = local_ok ? 1 : 0;
    int global_ok_int = 0;
    MPI_Allreduce(&local_ok_int, &global_ok_int, 1, MPI_INT, MPI_MIN,
                  comm_spec.comm());
    if (global_ok_int == 0) return false;
    if (depth + 1 == FLAGS_khop_depth) break;

    std::vector<int> send_counts(worker_num, 0);
    std::vector<int> recv_counts(worker_num, 0);
    for (int owner = 0; owner < worker_num; ++owner) {
      if (!FitsMpiCount(outgoing[owner].size())) local_ok = false;
      send_counts[owner] =
          local_ok ? static_cast<int>(outgoing[owner].size()) : 0;
    }
    local_ok_int = local_ok ? 1 : 0;
    MPI_Allreduce(&local_ok_int, &global_ok_int, 1, MPI_INT, MPI_MIN,
                  comm_spec.comm());
    if (global_ok_int == 0) return false;
    MPI_Alltoall(send_counts.data(), 1, MPI_INT, recv_counts.data(), 1,
                 MPI_INT, comm_spec.comm());
    std::vector<int> send_displacements(worker_num, 0);
    std::vector<int> recv_displacements(worker_num, 0);
    for (int i = 1; i < worker_num; ++i) {
      send_displacements[i] = send_displacements[i - 1] + send_counts[i - 1];
      recv_displacements[i] = recv_displacements[i - 1] + recv_counts[i - 1];
    }
    const int send_total = send_displacements.back() + send_counts.back();
    const int recv_total = recv_displacements.back() + recv_counts.back();
    std::vector<uint64_t> send_buffer;
    send_buffer.reserve(static_cast<size_t>(send_total));
    for (const auto& values : outgoing) {
      send_buffer.insert(send_buffer.end(), values.begin(), values.end());
    }
    frontier.resize(static_cast<size_t>(recv_total));
    MPI_Alltoallv(send_buffer.empty() ? nullptr : send_buffer.data(),
                  send_counts.data(), send_displacements.data(), MPI_UINT64_T,
                  frontier.empty() ? nullptr : frontier.data(),
                  recv_counts.data(), recv_displacements.data(), MPI_UINT64_T,
                  comm_spec.comm());
  }

  result->source_count = source_count;
  MPI_Allreduce(&expanded_vertex_queries, &result->expanded_vertex_queries, 1,
                MPI_UINT64_T, MPI_SUM, comm_spec.comm());
  MPI_Allreduce(&expanded_edges, &result->expanded_edges, 1, MPI_UINT64_T,
                MPI_SUM, comm_spec.comm());
  MPI_Allreduce(&local_source_checksum, &result->source_checksum, 1,
                MPI_UINT64_T, MPI_SUM, comm_spec.comm());
  MPI_Allreduce(&neighbor_checksum, &result->neighbor_checksum, 1,
                MPI_UINT64_T, MPI_SUM, comm_spec.comm());
  MPI_Allreduce(&neighbor_rpc_calls, &result->neighbor_rpc_calls, 1,
                MPI_UINT64_T, MPI_SUM, comm_spec.comm());
  MPI_Allreduce(&neighbor_vertex_reads, &result->neighbor_vertex_reads, 1,
                MPI_UINT64_T, MPI_SUM, comm_spec.comm());
  MPI_Allreduce(&neighbor_rpc_seconds, &result->neighbor_rpc_seconds, 1,
                MPI_DOUBLE, MPI_SUM, comm_spec.comm());
  MPI_Barrier(comm_spec.comm());
  const double local_seconds = MPI_Wtime() - algorithm_start;
  MPI_Allreduce(&local_seconds, &result->algorithm_seconds, 1, MPI_DOUBLE,
                MPI_MAX, comm_spec.comm());
  return true;
}

}  // namespace

int main(int argc, char** argv) {
  google::ParseCommandLineFlags(&argc, &argv, true);
  if (FLAGS_sssp_scheduler != "frontier" &&
      FLAGS_sssp_scheduler != "bucket") {
    std::cerr << "--sssp_scheduler must be frontier or bucket" << std::endl;
    return 2;
  }
  if (FLAGS_sssp_scheduler == "bucket" && FLAGS_sssp_delta == 0) {
    std::cerr << "--sssp_delta must be positive for bucket scheduler"
              << std::endl;
    return 2;
  }
  if (FLAGS_neighbor_batch_size == 0 ||
      FLAGS_neighbor_batch_size >
          static_cast<uint64_t>(std::numeric_limits<int>::max())) {
    std::cerr << "--neighbor_batch_size must be between 1 and INT_MAX"
              << std::endl;
    return 2;
  }
  if (FLAGS_max_inflight_neighbor_batches == 0 ||
      FLAGS_max_inflight_neighbor_batches > 1024) {
    std::cerr << "--max_inflight_neighbor_batches must be between 1 and 1024"
              << std::endl;
    return 2;
  }
  if (FLAGS_algorithm != "bfs" && FLAGS_algorithm != "sssp" &&
      FLAGS_algorithm != "khop") {
    std::cerr << "--algorithm must be bfs, sssp, or khop" << std::endl;
    return 2;
  }
  if (FLAGS_algorithm == "khop" &&
      (FLAGS_khop_depth == 0 || FLAGS_khop_num == 0)) {
    std::cerr << "--khop_depth and --khop_num must be positive" << std::endl;
    return 2;
  }
  grape::InitMPIComm();
  int exit_code = 0;
  {
    grape::CommSpec comm_spec;
    comm_spec.Init(MPI_COMM_WORLD);
    const int worker_id = comm_spec.worker_id();
    const std::vector<std::string> addresses = SplitAddresses(FLAGS_nodes);
    bool local_ok =
        addresses.size() == static_cast<size_t>(comm_spec.worker_num());
    if (!local_ok && worker_id == grape::kCoordinatorRank) {
      std::cerr << "--nodes count must equal MPI worker count" << std::endl;
    }
    int local_ok_int = local_ok ? 1 : 0;
    int global_ok_int = 0;
    MPI_Allreduce(&local_ok_int, &global_ok_int, 1, MPI_INT, MPI_MIN,
                  comm_spec.comm());

    uint64_t vertex_count = 0;
    std::vector<std::unique_ptr<LsmgStorageService::Stub>> stubs;
    uint64_t metadata_request_id = 1;
    if (global_ok_int != 0) {
      for (const auto& address : addresses) {
        auto channel = grpc::CreateChannel(
            address, grpc::InsecureChannelCredentials());
        stubs.push_back(LsmgStorageService::NewStub(channel));
      }
      local_ok = ReadNodeMetadata(stubs[worker_id].get(), worker_id, &vertex_count,
                                  &metadata_request_id);
    } else {
      local_ok = false;
    }
    local_ok_int = local_ok ? 1 : 0;
    MPI_Allreduce(&local_ok_int, &global_ok_int, 1, MPI_INT, MPI_MIN,
                  comm_spec.comm());

    uint64_t min_vertex_count = 0;
    uint64_t max_vertex_count = 0;
    if (global_ok_int != 0) {
      MPI_Allreduce(&vertex_count, &min_vertex_count, 1, MPI_UINT64_T, MPI_MIN,
                    comm_spec.comm());
      MPI_Allreduce(&vertex_count, &max_vertex_count, 1, MPI_UINT64_T, MPI_MAX,
                    comm_spec.comm());
      if (min_vertex_count != max_vertex_count ||
          FLAGS_bfs_source >= min_vertex_count) {
        if (worker_id == grape::kCoordinatorRank) {
          std::cerr << "inconsistent vertex counts or invalid BFS source"
                    << std::endl;
        }
        global_ok_int = 0;
      }
    }

    lsmg::distributed::PlacementRouter router(addresses.size());
    if (global_ok_int != 0) {
      local_ok = FetchPlacements(stubs[0].get(), worker_id, &router,
                                 &metadata_request_id);
      local_ok_int = local_ok ? 1 : 0;
      MPI_Allreduce(&local_ok_int, &global_ok_int, 1, MPI_INT, MPI_MIN,
                    comm_spec.comm());
    }

    bool algorithm_ok = global_ok_int != 0;
    bool expected_ok = true;
    std::cout << std::fixed << std::setprecision(6);
    if (algorithm_ok && FLAGS_algorithm == "bfs") {
      BfsResult result;
      algorithm_ok = RunDistributedBfs(comm_spec, stubs, router,
                                       min_vertex_count, &result);
      expected_ok = algorithm_ok &&
          (FLAGS_expected_visited == 0 ||
           result.visited_vertices == FLAGS_expected_visited) &&
          (FLAGS_expected_max_depth < 0 ||
           result.max_depth == static_cast<uint64_t>(FLAGS_expected_max_depth)) &&
          (FLAGS_expected_distance_sum ==
               std::numeric_limits<uint64_t>::max() ||
           result.distance_sum == FLAGS_expected_distance_sum);
      if (worker_id == grape::kCoordinatorRank && algorithm_ok) {
        const double teps = result.algorithm_seconds > 0
                                ? result.expanded_edges / result.algorithm_seconds
                                : 0;
        std::cout << "[BFS] status=" << (expected_ok ? "PASS" : "FAIL")
                  << " source=" << FLAGS_bfs_source
                  << " visited_vertices=" << result.visited_vertices
                  << " max_depth=" << result.max_depth
                  << " distance_sum=" << result.distance_sum
                  << " expanded_edges=" << result.expanded_edges
                  << " time_s=" << result.algorithm_seconds
                  << " teps=" << teps
                  << " rpc_calls=" << result.neighbor_rpc_calls
                  << " rpc_vertices=" << result.neighbor_vertex_reads
                  << " rpc_batch_size=" << FLAGS_neighbor_batch_size
                  << " rpc_inflight=" << FLAGS_max_inflight_neighbor_batches
                  << " rpc_time_sum_s=" << result.neighbor_rpc_seconds
                  << std::endl;
      }
    } else if (algorithm_ok && FLAGS_algorithm == "sssp") {
      SsspResult result;
      algorithm_ok = RunDistributedSssp(comm_spec, stubs, router,
                                        min_vertex_count, &result);
      expected_ok = algorithm_ok &&
          (FLAGS_expected_visited == 0 ||
           result.reached_vertices == FLAGS_expected_visited) &&
          (FLAGS_expected_max_depth < 0 ||
           result.max_distance ==
               static_cast<uint64_t>(FLAGS_expected_max_depth)) &&
          (FLAGS_expected_distance_sum ==
               std::numeric_limits<uint64_t>::max() ||
           result.distance_sum == FLAGS_expected_distance_sum);
      if (worker_id == grape::kCoordinatorRank && algorithm_ok) {
        const double teps = result.algorithm_seconds > 0
                                ? result.expanded_edges / result.algorithm_seconds
                                : 0;
        std::cout << "[SSSP] status=" << (expected_ok ? "PASS" : "FAIL")
                  << " source=" << FLAGS_bfs_source
                  << " reached_vertices=" << result.reached_vertices
                  << " max_distance=" << result.max_distance
                  << " distance_sum=" << result.distance_sum
                  << " supersteps=" << result.supersteps
                  << " expanded_edges=" << result.expanded_edges
                  << " successful_updates=" << result.successful_updates
                  << " scheduler=" << FLAGS_sssp_scheduler
                  << " delta=" << FLAGS_sssp_delta
                  << " time_s=" << result.algorithm_seconds
                  << " teps=" << teps
                  << " rpc_calls=" << result.neighbor_rpc_calls
                  << " rpc_vertices=" << result.neighbor_vertex_reads
                  << " rpc_batch_size=" << FLAGS_neighbor_batch_size
                  << " rpc_inflight=" << FLAGS_max_inflight_neighbor_batches
                  << " rpc_time_sum_s=" << result.neighbor_rpc_seconds
                  << " edge_weight=stored_int64"
                  << " pushdown=" << (FLAGS_sssp_pushdown ? "true" : "false")
                  << " rpc_candidates=" << result.rpc_candidates
                  << " vertex_expansions=" << result.vertex_expansions
                  << " repeat_expansions=" << result.repeat_expansions
                  << " reactivations=" << result.reactivations
                  << " stale_queue_entries=" << result.stale_queue_entries
                  << " bucket_rounds=" << result.bucket_rounds
                  << " buckets_processed=" << result.buckets_processed
                  << " peak_queued_vertices=" << result.peak_queued_vertices
                  << std::endl;
      }
    } else if (algorithm_ok) {
      KhopResult result;
      algorithm_ok = RunDistributedKhop(comm_spec, stubs, router,
                                        min_vertex_count, &result);
      expected_ok = algorithm_ok;
      if (worker_id == grape::kCoordinatorRank && algorithm_ok) {
        const double teps = result.algorithm_seconds > 0
                                ? result.expanded_edges / result.algorithm_seconds
                                : 0;
        std::cout << "[KHOP] status=PASS"
                  << " k=" << FLAGS_khop_depth
                  << " khop_num=" << FLAGS_khop_num
                  << " seed=" << FLAGS_khop_seed
                  << " source_count=" << result.source_count
                  << " expanded_vertex_queries="
                  << result.expanded_vertex_queries
                  << " expanded_edges=" << result.expanded_edges
                  << " source_checksum=" << result.source_checksum
                  << " neighbor_checksum=" << result.neighbor_checksum
                  << " time_s=" << result.algorithm_seconds
                  << " teps=" << teps
                  << " rpc_calls=" << result.neighbor_rpc_calls
                  << " rpc_vertices=" << result.neighbor_vertex_reads
                  << " rpc_batch_size=" << FLAGS_neighbor_batch_size
                  << " rpc_inflight=" << FLAGS_max_inflight_neighbor_batches
                  << " rpc_time_sum_s=" << result.neighbor_rpc_seconds
                  << std::endl;
      }
    }
    if (worker_id == grape::kCoordinatorRank && algorithm_ok && !expected_ok) {
      std::cerr << "[lsmg " << FLAGS_algorithm
                << "] result does not match expectation" << std::endl;
    }
    local_ok_int = algorithm_ok && expected_ok ? 1 : 0;
    MPI_Allreduce(&local_ok_int, &global_ok_int, 1, MPI_INT, MPI_MIN,
                  comm_spec.comm());
    exit_code = global_ok_int == 0 ? 1 : 0;
  }
  grape::FinalizeMPIComm();
  return exit_code;
}
