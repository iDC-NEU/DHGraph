#include <algorithm>
#include <atomic>
#include <chrono>
#include <charconv>
#include <csignal>
#include <cstdint>
#include <filesystem>
#include <iostream>
#include <limits>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <string>
#include <string_view>
#include <system_error>
#include <thread>
#include <unordered_map>
#include <utility>
#include <vector>

#include <gflags/gflags.h>
#include <grpcpp/grpcpp.h>

#include "core/flags.h"
#include "core/LSMGraph.h"
#include "distributed/common/placement_router.h"
#include "lsmg_cluster.grpc.pb.h"

DEFINE_uint32(cluster_node_id, 0, "Stable storage node id");
DEFINE_string(listen_address, "0.0.0.0:50051",
              "gRPC address for the storage node");
DEFINE_uint64(max_vertex_num, 1000000,
              "Maximum number of vertex ids supported by this node");

namespace {

std::atomic<bool> g_running{true};

void SignalHandler(int) { g_running.store(false, std::memory_order_relaxed); }

using lsmg::distributed::PlacementInfo;
using lsmg::distributed::PlacementRouter;
using RouterPlacementState = lsmg::distributed::PlacementState;
using namespace lsmg::distributed::v1;

RouterPlacementState FromProtoState(
    lsmg::distributed::v1::PlacementState state) {
  switch (state) {
    case PLACEMENT_PROMOTING: return RouterPlacementState::kPromoting;
    case PLACEMENT_MIGRATING: return RouterPlacementState::kMigrating;
    case PLACEMENT_SPLIT: return RouterPlacementState::kSplit;
    case PLACEMENT_ABORTED: return RouterPlacementState::kAborted;
    default: return RouterPlacementState::kNormal;
  }
}

lsmg::distributed::v1::PlacementState ToProtoState(
    RouterPlacementState state) {
  switch (state) {
    case RouterPlacementState::kPromoting: return PLACEMENT_PROMOTING;
    case RouterPlacementState::kMigrating: return PLACEMENT_MIGRATING;
    case RouterPlacementState::kSplit: return PLACEMENT_SPLIT;
    case RouterPlacementState::kAborted: return PLACEMENT_ABORTED;
    default: return PLACEMENT_NORMAL;
  }
}

PlacementInfo FromProto(const VertexPlacement& proto) {
  PlacementInfo p;
  p.vertex_id = proto.vertex_id();
  p.degree = proto.degree();
  p.home_node = proto.home_node();
  p.placement_epoch = proto.placement_epoch();
  p.hash_version = proto.hash_version();
  p.state = FromProtoState(proto.state());
  p.members.assign(proto.member_nodes().begin(), proto.member_nodes().end());
  p.virtual_shard_count = proto.virtual_shard_count();
  p.virtual_shard_nodes.assign(proto.virtual_shard_nodes().begin(),
                               proto.virtual_shard_nodes().end());
  p.promotion_degree = proto.promotion_degree();
  p.migrated_edges = proto.migrated_edges();
  p.migration_batches = proto.migration_batches();
  p.migration_progress = proto.migration_progress();
  p.failure_reason = proto.failure_reason();
  return p;
}

void ToProto(const PlacementInfo& p, VertexPlacement* proto) {
  proto->set_vertex_id(p.vertex_id);
  proto->set_degree(p.degree);
  proto->set_home_node(p.home_node);
  proto->set_placement_epoch(p.placement_epoch);
  proto->set_hash_version(p.hash_version);
  proto->set_state(ToProtoState(p.state));
  proto->set_virtual_shard_count(p.virtual_shard_count);
  proto->set_promotion_degree(p.promotion_degree);
  proto->set_migrated_edges(p.migrated_edges);
  proto->set_migration_batches(p.migration_batches);
  proto->set_migration_progress(p.migration_progress);
  proto->set_failure_reason(p.failure_reason);
  for (uint32_t node : p.members) proto->add_member_nodes(node);
  for (uint32_t node : p.virtual_shard_nodes) {
    proto->add_virtual_shard_nodes(node);
  }
}

uint64_t DirectoryBytes(const std::string& path) {
  namespace fs = std::filesystem;
  std::error_code ec;
  uint64_t total = 0;
  if (!fs::exists(path, ec)) return 0;
  for (fs::recursive_directory_iterator it(
           path, fs::directory_options::skip_permission_denied, ec),
       end;
       it != end; it.increment(ec)) {
    if (ec) {
      ec.clear();
      continue;
    }
    if (it->is_regular_file(ec)) {
      total += static_cast<uint64_t>(it->file_size(ec));
      if (ec) ec.clear();
    }
  }
  return total;
}

bool ParseNonNegativeWeight(std::string_view property, uint64_t* weight,
                            std::string* error) {
  if (property.empty()) {
    *error = "edge weight is empty";
    return false;
  }
  if (property.front() == '-') {
    *error = "negative edge weight is unsupported";
    return false;
  }
  const auto parsed = std::from_chars(
      property.data(), property.data() + property.size(), *weight);
  if (parsed.ec != std::errc()) {
    *error = "edge weight is not a valid uint64";
    return false;
  }
  if (parsed.ptr != property.data() + property.size()) {
    *error = "edge weight contains trailing characters";
    return false;
  }
  return true;
}

class StorageService final
    : public lsmg::distributed::v1::LsmgStorageService::Service {
 public:
  StorageService(uint32_t node_id, uint64_t max_vertex_num,
                 std::string data_path, lsmgraph::LSMGraph* graph)
      : node_id_(node_id),
        max_vertex_num_(max_vertex_num),
        data_path_(std::move(data_path)),
        graph_(graph),
        initialized_vertices_(graph_->get_max_vertex_num()) {}

  grpc::Status Health(
      grpc::ServerContext*,
      const lsmg::distributed::v1::HealthRequest*,
      lsmg::distributed::v1::HealthResponse* response) override {
    response->set_success(true);
    response->set_api_version(2);
    response->set_node_id(node_id_);
    response->set_sealed(sealed_.load(std::memory_order_acquire));
    return grpc::Status::OK;
  }

  grpc::Status InitVertices(
      grpc::ServerContext*,
      const lsmg::distributed::v1::InitVerticesRequest* request,
      lsmg::distributed::v1::InitVerticesResponse* response) override {
    std::unique_lock<std::shared_mutex> lifecycle_lock(lifecycle_mu_);
    if (sealed_.load(std::memory_order_acquire)) {
      return Fail(response, grpc::StatusCode::FAILED_PRECONDITION,
                  "node is sealed; restart it before accepting writes");
    }
    if (request->max_vertex_id() >= max_vertex_num_) {
      return Fail(response, grpc::StatusCode::INVALID_ARGUMENT,
                  "max_vertex_id exceeds --max_vertex_num capacity");
    }
    try {
      uint64_t count = initialized_vertices_.load(std::memory_order_relaxed);
      while (count <= request->max_vertex_id()) {
        const auto allocated = graph_->new_vertex();
        graph_->put_vertex(allocated, "0");
        ++count;
      }
      initialized_vertices_.store(count, std::memory_order_release);
      response->set_success(true);
      response->set_initialized_vertices(count);
      return grpc::Status::OK;
    } catch (const std::exception& e) {
      return Fail(response, grpc::StatusCode::INTERNAL, e.what());
    }
  }

  grpc::Status InstallPlacements(
      grpc::ServerContext*,
      const lsmg::distributed::v1::InstallPlacementsRequest* request,
      lsmg::distributed::v1::InstallPlacementsResponse* response) override {
    std::shared_lock<std::shared_mutex> lifecycle_lock(lifecycle_mu_);
    if (sealed_.load(std::memory_order_acquire)) {
      return Fail(response, grpc::StatusCode::FAILED_PRECONDITION,
                  "node is sealed; placement cannot be changed");
    }
    try {
      std::unique_lock<std::shared_mutex> lock(placement_mu_);
      placements_.clear();
      local_split_vertices_ = 0;
      local_virtual_shards_ = 0;
      for (const auto& proto : request->placements()) {
        PlacementInfo placement = FromProto(proto);
        if (placement.state == RouterPlacementState::kNormal) {
          placement.state = RouterPlacementState::kSplit;
        }
        if (placement.members.size() < 2 &&
            placement.virtual_shard_nodes.empty()) {
          return Fail(response, grpc::StatusCode::INVALID_ARGUMENT,
                      "split placement must contain at least two members");
        }
        bool local_member = false;
        const auto& nodes = placement.virtual_shard_nodes.empty()
                                ? placement.members
                                : placement.virtual_shard_nodes;
        for (uint32_t member : nodes) {
          if (member == node_id_) {
            local_member = true;
            ++local_virtual_shards_;
          }
        }
        placements_[placement.vertex_id] = placement;
        if (local_member) {
          graph_->register_large_vertex(placement.vertex_id);
          ++local_split_vertices_;
        }
      }
      response->set_success(true);
      response->set_installed_placements(placements_.size());
      return grpc::Status::OK;
    } catch (const std::exception& e) {
      return Fail(response, grpc::StatusCode::INTERNAL, e.what());
    }
  }

  grpc::Status UpdatePlacement(
      grpc::ServerContext*, const UpdatePlacementRequest* request,
      UpdatePlacementResponse* response) override {
    std::shared_lock<std::shared_mutex> lifecycle_lock(lifecycle_mu_);
    if (sealed_.load(std::memory_order_acquire)) {
      return Fail(response, grpc::StatusCode::FAILED_PRECONDITION,
                  "node is sealed; placement cannot be changed");
    }
    PlacementInfo next = FromProto(request->placement());
    if (next.virtual_shard_count == 0 ||
        next.virtual_shard_nodes.size() != next.virtual_shard_count) {
      return Fail(response, grpc::StatusCode::INVALID_ARGUMENT,
                  "dynamic placement requires a complete virtual shard map");
    }
    for (uint32_t node : next.virtual_shard_nodes) {
      if (node >= 1024) {
        return Fail(response, grpc::StatusCode::INVALID_ARGUMENT,
                    "invalid physical node in virtual shard map");
      }
    }
    try {
      std::unique_lock<std::shared_mutex> lock(placement_mu_);
      auto old = placements_.find(next.vertex_id);
      if (old != placements_.end() &&
          next.placement_epoch < old->second.placement_epoch) {
        return Fail(response, grpc::StatusCode::FAILED_PRECONDITION,
                    "placement epoch moved backwards");
      }
      if (old != placements_.end() &&
          next.placement_epoch == old->second.placement_epoch) {
        const auto from = old->second.state;
        const auto to = next.state;
        const bool valid =
            (from == RouterPlacementState::kPromoting &&
             (to == RouterPlacementState::kPromoting ||
              to == RouterPlacementState::kMigrating ||
              to == RouterPlacementState::kAborted)) ||
            (from == RouterPlacementState::kMigrating &&
             (to == RouterPlacementState::kMigrating ||
              to == RouterPlacementState::kSplit ||
              to == RouterPlacementState::kAborted)) ||
            (from == RouterPlacementState::kSplit &&
             (to == RouterPlacementState::kSplit ||
              to == RouterPlacementState::kAborted)) ||
            (from == RouterPlacementState::kAborted &&
             to == RouterPlacementState::kAborted);
        if (!valid) {
          return Fail(response, grpc::StatusCode::FAILED_PRECONDITION,
                      "invalid placement state transition");
        }
      }
      bool was_local = false;
      if (old != placements_.end()) {
        for (uint32_t node : old->second.virtual_shard_nodes) {
          was_local = was_local || node == node_id_;
        }
      }
      bool is_local = false;
      for (uint32_t node : next.virtual_shard_nodes) {
        is_local = is_local || node == node_id_;
      }
      if (is_local && !was_local) graph_->register_large_vertex(next.vertex_id);
      placements_[next.vertex_id] = std::move(next);
      RecountPlacementStatsLocked();
      response->set_success(true);
      return grpc::Status::OK;
    } catch (const std::exception& e) {
      return Fail(response, grpc::StatusCode::INTERNAL, e.what());
    }
  }

  grpc::Status GetPlacementSnapshot(
      grpc::ServerContext*,
      const lsmg::distributed::v1::GetPlacementSnapshotRequest*,
      lsmg::distributed::v1::GetPlacementSnapshotResponse* response) override {
    std::shared_lock<std::shared_mutex> lock(placement_mu_);
    response->set_success(true);
    for (const auto& entry : placements_) {
      ToProto(entry.second, response->add_placements());
    }
    return grpc::Status::OK;
  }

  grpc::Status PutEdgeBatch(
      grpc::ServerContext*,
      const lsmg::distributed::v1::PutEdgeBatchRequest* request,
      lsmg::distributed::v1::PutEdgeBatchResponse* response) override {
    // Keep terminal Seal exclusive while allowing independent gRPC handlers
    // to enter the work21 multi-writer path concurrently.
    std::shared_lock<std::shared_mutex> lifecycle_lock(lifecycle_mu_);
    if (sealed_.load(std::memory_order_acquire)) {
      return Fail(response, grpc::StatusCode::FAILED_PRECONDITION,
                  "node is sealed; writes are no longer accepted");
    }
    const uint64_t initialized =
        initialized_vertices_.load(std::memory_order_acquire);
    std::vector<lsmgraph::LSMGraph::BatchEdge> batch;
    batch.reserve(static_cast<size_t>(request->edges_size()));
    uint64_t split_edges = 0;
    uint64_t snapshot_edges = 0;
    uint64_t delta_edges = 0;
    for (const auto& edge : request->edges()) {
      if (edge.src_id() >= initialized || edge.dst_id() >= initialized) {
        return Fail(response, grpc::StatusCode::FAILED_PRECONDITION,
                  "edge references a vertex that has not been initialized");
      }
      PlacementInfo placement;
      bool has_placement = false;
      {
        std::shared_lock<std::shared_mutex> lock(placement_mu_);
        auto found = placements_.find(edge.src_id());
        if (found != placements_.end()) {
          placement = found->second;
          has_placement = true;
        }
      }
      if (has_placement && placement.state == RouterPlacementState::kAborted) {
        return Fail(response, grpc::StatusCode::FAILED_PRECONDITION,
                    "writes are disabled for an aborted vertex migration");
      }
      if (has_placement) {
        if (edge.placement_epoch() != placement.placement_epoch) {
          return Fail(response, grpc::StatusCode::FAILED_PRECONDITION,
                      "edge placement epoch does not match installed epoch");
        }
        const PlacementRouter validator;
        const size_t shard = validator.VirtualShard(
            placement, edge.src_id(), edge.dst_id());
        if (edge.virtual_shard_id() != shard ||
            validator.RouteWithPlacement(placement, edge.src_id(),
                                         edge.dst_id()) != node_id_) {
          return Fail(response, grpc::StatusCode::FAILED_PRECONDITION,
                      "edge was routed to the wrong virtual shard or node");
        }
        const bool migrating =
            placement.state == RouterPlacementState::kPromoting ||
            placement.state == RouterPlacementState::kMigrating;
        const bool migration_write =
            edge.write_kind() == WRITE_MIGRATION_SNAPSHOT ||
            edge.write_kind() == WRITE_MIGRATION_DELTA;
        if (migrating != migration_write) {
          return Fail(response, grpc::StatusCode::FAILED_PRECONDITION,
                      "edge write kind is invalid for placement state");
        }
        ++split_edges;
        if (edge.write_kind() == WRITE_MIGRATION_SNAPSHOT) ++snapshot_edges;
        if (edge.write_kind() == WRITE_MIGRATION_DELTA) ++delta_edges;
      }
      batch.push_back({edge.src_id(), edge.dst_id(),
                       edge.property().empty() ? "0" : edge.property()});
    }
    try {
      pending_write_edges_.fetch_add(batch.size(), std::memory_order_relaxed);
      const auto start = std::chrono::steady_clock::now();
      graph_->put_edges_batch(batch);
      const auto elapsed = std::chrono::duration_cast<std::chrono::microseconds>(
          std::chrono::steady_clock::now() - start);
      written_edges_.fetch_add(batch.size(), std::memory_order_relaxed);
      write_rpc_count_.fetch_add(1, std::memory_order_relaxed);
      write_rpc_time_us_.fetch_add(
          static_cast<uint64_t>(elapsed.count()), std::memory_order_relaxed);
      split_edges_.fetch_add(split_edges, std::memory_order_relaxed);
      migration_snapshot_edges_.fetch_add(snapshot_edges,
                                           std::memory_order_relaxed);
      migration_delta_edges_.fetch_add(delta_edges,
                                        std::memory_order_relaxed);
      pending_write_edges_.fetch_sub(batch.size(), std::memory_order_relaxed);
      response->set_success(true);
      response->set_inserted_edges(batch.size());
      return grpc::Status::OK;
    } catch (const std::exception& e) {
      pending_write_edges_.fetch_sub(batch.size(), std::memory_order_relaxed);
      return Fail(response, grpc::StatusCode::INTERNAL, e.what());
    }
  }

  grpc::Status GetNeighbors(
      grpc::ServerContext*,
      const lsmg::distributed::v1::GetNeighborsRequest* request,
      grpc::ServerWriter<lsmg::distributed::v1::GetNeighborsResponse>* writer)
      override {
    // A streaming read may outlive a single storage call. Keep terminal Seal
    // from releasing write-phase arenas until the stream has finished.
    std::shared_lock<std::shared_mutex> lifecycle_lock(lifecycle_mu_);
    if (request->vertex_id() >=
        initialized_vertices_.load(std::memory_order_acquire)) {
      return grpc::Status(grpc::StatusCode::INVALID_ARGUMENT,
                          "vertex_id has not been initialized");
    }
    PlacementInfo placement;
    bool has_placement = false;
    {
      std::shared_lock<std::shared_mutex> lock(placement_mu_);
      auto found = placements_.find(request->vertex_id());
      if (found != placements_.end()) {
        placement = found->second;
        has_placement = true;
      }
    }
    if (has_placement &&
        (placement.state == RouterPlacementState::kPromoting ||
         placement.state == RouterPlacementState::kMigrating)) {
      return grpc::Status(grpc::StatusCode::FAILED_PRECONDITION,
                          "vertex migration is in progress; retry after cutover");
    }
    if (has_placement && placement.state == RouterPlacementState::kSplit &&
        request->expected_placement_epoch() != placement.placement_epoch) {
      return grpc::Status(grpc::StatusCode::FAILED_PRECONDITION,
                          "query placement epoch does not match storage epoch");
    }
    try {
      const auto start = std::chrono::steady_clock::now();
      constexpr size_t kNeighborsPerResponse = 4096;
      lsmg::distributed::v1::GetNeighborsResponse response;
      response.set_success(true);
      uint64_t returned = 0;
      const PlacementRouter validator;
      auto append = [&](uint64_t dst, std::string_view property) {
        if (has_placement && placement.state == RouterPlacementState::kSplit &&
            !validator.PhysicalNodeOwns(placement, node_id_,
                                        request->vertex_id(),
                                        dst)) {
          return true;
        }
        auto* neighbor = response.add_neighbors();
        neighbor->set_dst_id(dst);
        neighbor->set_property(property.data(), property.size());
        ++returned;
        if (response.neighbors_size() >=
            static_cast<int>(kNeighborsPerResponse)) {
          if (!writer->Write(response)) {
            return false;
          }
          response.Clear();
          response.set_success(true);
        }
        return true;
      };
      if (request->use_snapshot()) {
        for (auto edge = graph_->get_edges(request->vertex_id(),
                                           request->snapshot_sequence());
             edge.valid(); edge.next()) {
          if (!append(edge.dst_id(), edge.edge_data())) {
            return grpc::Status(grpc::StatusCode::CANCELLED,
                                "client cancelled neighbor stream");
          }
        }
      } else {
        std::vector<lsmgraph::Edge> edges;
        graph_->get_edges(request->vertex_id(), edges);
        for (const auto& edge : edges) {
          if (!append(edge.destination(), edge.property())) {
            return grpc::Status(grpc::StatusCode::CANCELLED,
                                "client cancelled neighbor stream");
          }
        }
      }
      if (response.neighbors_size() > 0 || returned == 0) {
        if (!writer->Write(response)) {
          return grpc::Status(grpc::StatusCode::CANCELLED,
                              "client cancelled neighbor stream");
        }
      }
      const auto elapsed = std::chrono::duration_cast<std::chrono::microseconds>(
          std::chrono::steady_clock::now() - start);
      neighbor_rpc_count_.fetch_add(1, std::memory_order_relaxed);
      neighbor_edges_returned_.fetch_add(returned,
                                         std::memory_order_relaxed);
      neighbor_rpc_time_us_.fetch_add(
          static_cast<uint64_t>(elapsed.count()), std::memory_order_relaxed);
      return grpc::Status::OK;
    } catch (const std::exception& e) {
      return grpc::Status(grpc::StatusCode::INTERNAL, e.what());
    }
  }

  grpc::Status BatchGetNeighbors(
      grpc::ServerContext*, const BatchGetNeighborsRequest* request,
      grpc::ServerWriter<BatchGetNeighborsResponse>* writer) override {
    std::shared_lock<std::shared_mutex> lifecycle_lock(lifecycle_mu_);
    const auto start = std::chrono::steady_clock::now();
    uint64_t returned = 0;
    constexpr size_t kNeighborsPerResponse = 4096;
    constexpr int kVerticesPerCompactResponse = 256;
    const PlacementRouter validator;
    try {
      BatchGetNeighborsResponse compact_response;
      compact_response.set_success(true);
      size_t compact_neighbor_count = 0;
      auto flush_compact_response = [&]() {
        if (compact_response.vertex_batches_size() == 0) return true;
        if (!writer->Write(compact_response)) return false;
        compact_response.Clear();
        compact_response.set_success(true);
        compact_neighbor_count = 0;
        return true;
      };

      for (const auto& vertex_request : request->vertices()) {
        const uint64_t vertex = vertex_request.vertex_id();
        if (vertex >= initialized_vertices_.load(std::memory_order_acquire)) {
          return grpc::Status(grpc::StatusCode::INVALID_ARGUMENT,
                              "batch vertex_id has not been initialized");
        }
        PlacementInfo placement;
        bool has_placement = false;
        {
          std::shared_lock<std::shared_mutex> lock(placement_mu_);
          auto found = placements_.find(vertex);
          if (found != placements_.end()) {
            placement = found->second;
            has_placement = true;
          }
        }
        if (has_placement &&
            (placement.state == RouterPlacementState::kPromoting ||
             placement.state == RouterPlacementState::kMigrating)) {
          return grpc::Status(
              grpc::StatusCode::FAILED_PRECONDITION,
              "batch vertex migration is in progress; retry after cutover");
        }
        if (has_placement && placement.state == RouterPlacementState::kSplit &&
            vertex_request.expected_placement_epoch() !=
                placement.placement_epoch) {
          return grpc::Status(
              grpc::StatusCode::FAILED_PRECONDITION,
              "batch query placement epoch does not match storage epoch");
        }

        auto visit_edges = [&](auto&& append) {
          if (request->use_snapshot()) {
            for (auto edge = graph_->get_edges(vertex,
                                               request->snapshot_sequence());
                 edge.valid(); edge.next()) {
              if (!append(edge.dst_id(), edge.edge_data())) return false;
            }
          } else {
            std::vector<lsmgraph::Edge> edges;
            graph_->get_edges(vertex, edges);
            for (const auto& edge : edges) {
              if (!append(edge.destination(), edge.property())) return false;
            }
          }
          return true;
        };

        if (request->compact_dst_only() ||
            request->compact_with_int64_weight()) {
          auto* vertex_batch = compact_response.add_vertex_batches();
          vertex_batch->set_vertex_id(vertex);
          std::string weight_error;
          auto append = [&](uint64_t dst, std::string_view property) {
            if (has_placement &&
                placement.state == RouterPlacementState::kSplit &&
                !validator.PhysicalNodeOwns(placement, node_id_, vertex, dst)) {
              return true;
            }
            uint64_t parsed_weight = 0;
            if (request->compact_with_int64_weight()) {
              if (!ParseNonNegativeWeight(property, &parsed_weight,
                                          &weight_error)) {
                return false;
              }
              if (parsed_weight >
                  static_cast<uint64_t>(
                      std::numeric_limits<int64_t>::max())) {
                weight_error = "edge weight exceeds int64 range";
                return false;
              }
            }
            vertex_batch->add_dst_ids(dst);
            if (request->compact_with_int64_weight()) {
              vertex_batch->add_weights(static_cast<int64_t>(parsed_weight));
            }
            ++returned;
            ++compact_neighbor_count;
            if (compact_neighbor_count >= kNeighborsPerResponse) {
              vertex_batch->set_vertex_complete(false);
              if (!flush_compact_response()) return false;
              vertex_batch = compact_response.add_vertex_batches();
              vertex_batch->set_vertex_id(vertex);
            }
            return true;
          };
          if (!visit_edges(append)) {
            if (!weight_error.empty()) {
              return grpc::Status(grpc::StatusCode::INVALID_ARGUMENT,
                                  weight_error);
            }
            return grpc::Status(grpc::StatusCode::CANCELLED,
                                "client cancelled compact neighbor stream");
          }
          vertex_batch->set_vertex_complete(true);
          if (compact_response.vertex_batches_size() >=
                  kVerticesPerCompactResponse &&
              !flush_compact_response()) {
            return grpc::Status(grpc::StatusCode::CANCELLED,
                                "client cancelled compact neighbor stream");
          }
          continue;
        }

        BatchGetNeighborsResponse response;
        auto reset_response = [&]() {
          response.Clear();
          response.set_success(true);
          response.set_vertex_id(vertex);
        };
        reset_response();
        auto append = [&](uint64_t dst, std::string_view property) {
          if (has_placement && placement.state == RouterPlacementState::kSplit &&
              !validator.PhysicalNodeOwns(placement, node_id_, vertex, dst)) {
            return true;
          }
          auto* neighbor = response.add_neighbors();
          neighbor->set_dst_id(dst);
          neighbor->set_property(property.data(), property.size());
          ++returned;
          if (response.neighbors_size() >=
              static_cast<int>(kNeighborsPerResponse)) {
            response.set_vertex_complete(false);
            if (!writer->Write(response)) return false;
            reset_response();
          }
          return true;
        };
        if (!visit_edges(append)) {
          return grpc::Status(grpc::StatusCode::CANCELLED,
                              "client cancelled batch neighbor stream");
        }
        response.set_vertex_complete(true);
        if (!writer->Write(response)) {
          return grpc::Status(grpc::StatusCode::CANCELLED,
                              "client cancelled batch neighbor stream");
        }
      }
      if ((request->compact_dst_only() ||
           request->compact_with_int64_weight()) &&
          !flush_compact_response()) {
        return grpc::Status(grpc::StatusCode::CANCELLED,
                            "client cancelled compact neighbor stream");
      }
      const auto elapsed = std::chrono::duration_cast<std::chrono::microseconds>(
          std::chrono::steady_clock::now() - start);
      neighbor_rpc_count_.fetch_add(1, std::memory_order_relaxed);
      neighbor_edges_returned_.fetch_add(returned,
                                         std::memory_order_relaxed);
      neighbor_rpc_time_us_.fetch_add(
          static_cast<uint64_t>(elapsed.count()), std::memory_order_relaxed);
      return grpc::Status::OK;
    } catch (const std::exception& e) {
      return grpc::Status(grpc::StatusCode::INTERNAL, e.what());
    }
  }

  grpc::Status BatchRelax(
      grpc::ServerContext*, const BatchRelaxRequest* request,
      grpc::ServerWriter<BatchRelaxResponse>* writer) override {
    std::shared_lock<std::shared_mutex> lifecycle_lock(lifecycle_mu_);
    const auto start = std::chrono::steady_clock::now();
    constexpr size_t kMaxBufferedRelaxations = 262144;
    constexpr size_t kRelaxationsPerResponse = 4096;
    const uint32_t worker_count = request->worker_count();
    if (worker_count == 0 || worker_count > 1024) {
      return grpc::Status(grpc::StatusCode::INVALID_ARGUMENT,
                          "worker_count must be between 1 and 1024");
    }
    std::vector<std::unordered_map<uint64_t, uint64_t>> minima_by_owner(
        worker_count);
    const PlacementRouter validator;
    size_t buffered_relaxations = 0;
    uint64_t expanded_edges = 0;
    uint64_t returned_candidates = 0;

    auto flush = [&]() {
      BatchRelaxResponse response;
      response.set_success(true);
      for (uint32_t owner = 0; owner < worker_count; ++owner) {
        const auto& minima = minima_by_owner[owner];
        if (minima.empty()) continue;
        auto* batch = response.add_owner_batches();
        batch->set_owner(owner);
        for (const auto& entry : minima) {
          batch->add_dst_ids(entry.first);
          batch->add_candidate_distances(entry.second);
        }
      }
      if (response.owner_batches_size() == 0) return true;
      if (!writer->Write(response)) return false;
      returned_candidates +=
          static_cast<uint64_t>(buffered_relaxations);
      for (auto& minima : minima_by_owner) minima.clear();
      buffered_relaxations = 0;
      return true;
    };

    try {
      for (const auto& vertex_request : request->vertices()) {
        const uint64_t vertex = vertex_request.vertex_id();
        if (vertex >= initialized_vertices_.load(std::memory_order_acquire)) {
          return grpc::Status(grpc::StatusCode::INVALID_ARGUMENT,
                              "batch relax vertex_id has not been initialized");
        }

        PlacementInfo placement;
        bool has_placement = false;
        {
          std::shared_lock<std::shared_mutex> lock(placement_mu_);
          auto found = placements_.find(vertex);
          if (found != placements_.end()) {
            placement = found->second;
            has_placement = true;
          }
        }
        if (has_placement &&
            (placement.state == RouterPlacementState::kPromoting ||
             placement.state == RouterPlacementState::kMigrating)) {
          return grpc::Status(
              grpc::StatusCode::FAILED_PRECONDITION,
              "batch relax vertex migration is in progress; retry after cutover");
        }
        if (has_placement && placement.state == RouterPlacementState::kSplit &&
            vertex_request.expected_placement_epoch() !=
                placement.placement_epoch) {
          return grpc::Status(
              grpc::StatusCode::FAILED_PRECONDITION,
              "batch relax placement epoch does not match storage epoch");
        }

        std::vector<lsmgraph::Edge> edges;
        graph_->get_edges(vertex, edges);
        for (const auto& edge : edges) {
          const uint64_t dst = edge.destination();
          if (has_placement &&
              placement.state == RouterPlacementState::kSplit &&
              !validator.PhysicalNodeOwns(placement, node_id_, vertex, dst)) {
            continue;
          }
          if (request->vertex_count() != 0 && dst >= request->vertex_count()) {
            return grpc::Status(grpc::StatusCode::INVALID_ARGUMENT,
                                "edge destination exceeds vertex_count");
          }

          uint64_t weight = 0;
          std::string weight_error;
          if (!ParseNonNegativeWeight(edge.property(), &weight,
                                      &weight_error)) {
            return grpc::Status(
                grpc::StatusCode::INVALID_ARGUMENT,
                "invalid edge weight for vertex " + std::to_string(vertex) +
                    " to " + std::to_string(dst) + ": " + weight_error);
          }
          if (weight > static_cast<uint64_t>(
                           std::numeric_limits<int64_t>::max())) {
            return grpc::Status(grpc::StatusCode::INVALID_ARGUMENT,
                                "edge weight exceeds int64 range");
          }
          if (vertex_request.source_distance() >
              std::numeric_limits<uint64_t>::max() - weight) {
            return grpc::Status(
                grpc::StatusCode::INVALID_ARGUMENT,
                "distance overflow for vertex " + std::to_string(vertex) +
                    " to " + std::to_string(dst));
          }

          ++expanded_edges;
          const uint64_t candidate =
              vertex_request.source_distance() + weight;
          const uint32_t owner =
              static_cast<uint32_t>(dst % worker_count);
          auto& minima = minima_by_owner[owner];
          auto found = minima.find(dst);
          if (found == minima.end()) {
            minima.emplace(dst, candidate);
            ++buffered_relaxations;
            if ((buffered_relaxations >= kRelaxationsPerResponse ||
                 buffered_relaxations >= kMaxBufferedRelaxations) &&
                !flush()) {
              return grpc::Status(grpc::StatusCode::CANCELLED,
                                  "client cancelled batch relax stream");
            }
          } else if (candidate < found->second) {
            found->second = candidate;
          }
        }
      }
      if (!flush()) {
        return grpc::Status(grpc::StatusCode::CANCELLED,
                            "client cancelled batch relax stream");
      }

      BatchRelaxResponse final_response;
      final_response.set_success(true);
      final_response.set_final(true);
      final_response.set_expanded_edges(expanded_edges);
      final_response.set_returned_candidates(returned_candidates);
      if (!writer->Write(final_response)) {
        return grpc::Status(grpc::StatusCode::CANCELLED,
                            "client cancelled batch relax stream");
      }
      const auto elapsed = std::chrono::duration_cast<std::chrono::microseconds>(
          std::chrono::steady_clock::now() - start);
      neighbor_rpc_count_.fetch_add(1, std::memory_order_relaxed);
      neighbor_edges_returned_.fetch_add(returned_candidates,
                                          std::memory_order_relaxed);
      neighbor_rpc_time_us_.fetch_add(
          static_cast<uint64_t>(elapsed.count()), std::memory_order_relaxed);
      return grpc::Status::OK;
    } catch (const std::exception& e) {
      return grpc::Status(grpc::StatusCode::INTERNAL, e.what());
    }
  }

  grpc::Status GetMigrationSnapshot(
      grpc::ServerContext*, const GetMigrationSnapshotRequest* request,
      grpc::ServerWriter<GetNeighborsResponse>* writer) override {
    PlacementInfo placement;
    {
      std::shared_lock<std::shared_mutex> lock(placement_mu_);
      auto found = placements_.find(request->vertex_id());
      if (found == placements_.end()) {
        return grpc::Status(grpc::StatusCode::NOT_FOUND,
                            "migration placement was not prepared");
      }
      placement = found->second;
    }
    if (placement.home_node != node_id_ ||
        placement.placement_epoch != request->placement_epoch() ||
        (placement.state != RouterPlacementState::kPromoting &&
         placement.state != RouterPlacementState::kMigrating)) {
      return grpc::Status(grpc::StatusCode::FAILED_PRECONDITION,
                          "migration snapshot request does not match placement");
    }
    std::shared_lock<std::shared_mutex> lifecycle_lock(lifecycle_mu_);
    try {
      std::vector<lsmgraph::Edge> edges;
      // The coordinator drains all pre-promotion home batches before this
      // RPC. work21 get_edges() pins one complete SuperVersion, so a flush
      // cannot create a visibility gap and no global store lock is needed.
      graph_->get_edges(request->vertex_id(), edges);
      constexpr size_t kNeighborsPerResponse = 4096;
      GetNeighborsResponse response;
      response.set_success(true);
      for (const auto& edge : edges) {
        auto* neighbor = response.add_neighbors();
        neighbor->set_dst_id(edge.destination());
        neighbor->set_property(edge.property());
        if (response.neighbors_size() >=
            static_cast<int>(kNeighborsPerResponse)) {
          if (!writer->Write(response)) {
            return grpc::Status(grpc::StatusCode::CANCELLED,
                                "client cancelled migration snapshot");
          }
          response.Clear();
          response.set_success(true);
        }
      }
      if (response.neighbors_size() > 0 || edges.empty()) {
        if (!writer->Write(response)) {
          return grpc::Status(grpc::StatusCode::CANCELLED,
                              "client cancelled migration snapshot");
        }
      }
      return grpc::Status::OK;
    } catch (const std::exception& e) {
      return grpc::Status(grpc::StatusCode::INTERNAL, e.what());
    }
  }

  grpc::Status CleanupMigratedVertex(
      grpc::ServerContext*, const CleanupMigratedVertexRequest*,
      CleanupMigratedVertexResponse* response) override {
    return Fail(response, grpc::StatusCode::FAILED_PRECONDITION,
                "physical cleanup is reserved; v1 uses logical migration");
  }

  grpc::Status Seal(
      grpc::ServerContext*,
      const lsmg::distributed::v1::SealRequest*,
      lsmg::distributed::v1::SealResponse* response) override {
    std::unique_lock<std::shared_mutex> lifecycle_lock(lifecycle_mu_);
    if (sealed_.load(std::memory_order_acquire)) {
      response->set_success(true);
      return grpc::Status::OK;
    }
    {
      std::shared_lock<std::shared_mutex> placement_lock(placement_mu_);
      for (const auto& entry : placements_) {
        if (entry.second.state == RouterPlacementState::kPromoting ||
            entry.second.state == RouterPlacementState::kMigrating) {
          return Fail(response, grpc::StatusCode::FAILED_PRECONDITION,
                      "cannot seal while vertex migration is in progress");
        }
      }
    }
    try {
      graph_->WaitForBackgroundFlush();
      graph_->SaveLargeMemTable();
      sealed_.store(true, std::memory_order_release);
      response->set_success(true);
      return grpc::Status::OK;
    } catch (const std::exception& e) {
      return Fail(response, grpc::StatusCode::INTERNAL, e.what());
    }
  }

  grpc::Status OnlineCheckpoint(
      grpc::ServerContext*, const OnlineCheckpointRequest*,
      OnlineCheckpointResponse* response) override {
    // Shared with writers and exclusive against terminal Seal. The storage
    // engine performs its own short epoch fence and resumes writes before
    // durable bucket/L0 I/O completes.
    std::shared_lock<std::shared_mutex> lifecycle_lock(lifecycle_mu_);
    try {
      uint64_t placement_epoch = 0;
      // Keep placement stable through the storage-engine cut. A concurrent
      // promotion can start only after this node has produced its token; the
      // client then detects a cross-node watermark mismatch and retries.
      std::shared_lock<std::shared_mutex> placement_lock(placement_mu_);
      for (const auto& entry : placements_) {
        if (entry.second.state == RouterPlacementState::kPromoting ||
            entry.second.state == RouterPlacementState::kMigrating) {
          return Fail(response, grpc::StatusCode::FAILED_PRECONDITION,
                      "cannot checkpoint while placement migration is active");
        }
        placement_epoch =
            std::max(placement_epoch, entry.second.placement_epoch);
      }
      const uint64_t sequence = sealed_.load(std::memory_order_acquire)
                                    ? graph_->get_sequence()
                                    : graph_->OnlineCheckpoint();
      last_checkpoint_sequence_.store(sequence, std::memory_order_release);
      response->set_success(true);
      response->set_node_id(node_id_);
      response->set_snapshot_sequence(sequence);
      response->set_placement_epoch(placement_epoch);
      return grpc::Status::OK;
    } catch (const std::exception& e) {
      return Fail(response, grpc::StatusCode::INTERNAL, e.what());
    }
  }

  grpc::Status GetNodeStats(
      grpc::ServerContext*,
      const lsmg::distributed::v1::NodeStatsRequest*,
      lsmg::distributed::v1::NodeStatsResponse* response) override {
    uint64_t local_split_vertices = 0;
    uint64_t local_virtual_shards = 0;
    {
      std::shared_lock<std::shared_mutex> placement_lock(placement_mu_);
      local_split_vertices = local_split_vertices_;
      local_virtual_shards = local_virtual_shards_;
    }
    response->set_success(true);
    response->set_node_id(node_id_);
    response->set_initialized_vertices(
        initialized_vertices_.load(std::memory_order_acquire));
    response->set_written_edges_since_start(
        written_edges_.load(std::memory_order_relaxed));
    response->set_database_bytes(DirectoryBytes(data_path_));
    response->set_sealed(sealed_.load(std::memory_order_acquire));
    response->set_write_rpc_count(
        write_rpc_count_.load(std::memory_order_relaxed));
    response->set_write_rpc_time_us(
        write_rpc_time_us_.load(std::memory_order_relaxed));
    response->set_neighbor_rpc_count(
        neighbor_rpc_count_.load(std::memory_order_relaxed));
    response->set_neighbor_edges_returned(
        neighbor_edges_returned_.load(std::memory_order_relaxed));
    response->set_neighbor_rpc_time_us(
        neighbor_rpc_time_us_.load(std::memory_order_relaxed));
    response->set_split_vertex_count(local_split_vertices);
    response->set_split_edges_since_start(
        split_edges_.load(std::memory_order_relaxed));
    response->set_migrating_edges(
        migrating_edges_.load(std::memory_order_relaxed));
    response->set_pending_write_edges(
        pending_write_edges_.load(std::memory_order_relaxed));
    response->set_virtual_shard_count(local_virtual_shards);
    response->set_migration_snapshot_edges(
        migration_snapshot_edges_.load(std::memory_order_relaxed));
    response->set_migration_delta_edges(
        migration_delta_edges_.load(std::memory_order_relaxed));
    const lsmgraph::MaintenanceStats maintenance =
        graph_->GetMaintenanceStats();
    response->set_background_flush_count(
        maintenance.background_flush_count);
    response->set_background_flush_time_us(
        maintenance.background_flush_time_us);
    response->set_background_compaction_count(
        maintenance.background_compaction_count);
    response->set_background_compaction_time_us(
        maintenance.background_compaction_time_us);
    response->set_max_delta_chain(maintenance.max_delta_chain);
    response->set_current_delta_count(maintenance.current_delta_count);
    response->set_seal_wait_background_time_us(
        maintenance.seal_wait_background_time_us);
    response->set_seal_tail_flush_time_us(
        maintenance.seal_tail_flush_time_us);
    response->set_seal_delta_compaction_time_us(
        maintenance.seal_delta_compaction_time_us);
    response->set_seal_release_memory_time_us(
        maintenance.seal_release_memory_time_us);
    return grpc::Status::OK;
  }

 private:
  void RecountPlacementStatsLocked() {
    local_split_vertices_ = 0;
    local_virtual_shards_ = 0;
    uint64_t migrating = 0;
    for (const auto& entry : placements_) {
      bool local = false;
      for (uint32_t node : entry.second.virtual_shard_nodes) {
        if (node == node_id_) {
          local = true;
          ++local_virtual_shards_;
        }
      }
      if (local && entry.second.state == RouterPlacementState::kSplit) {
        ++local_split_vertices_;
      }
      if (entry.second.state == RouterPlacementState::kPromoting ||
          entry.second.state == RouterPlacementState::kMigrating) {
        migrating += entry.second.degree;
      }
    }
    migrating_edges_.store(migrating, std::memory_order_relaxed);
  }

  template <typename Response>
  grpc::Status Fail(Response* response, grpc::StatusCode code,
                    const std::string& message) {
    response->set_success(false);
    response->set_error_message(message);
    return grpc::Status(code, message);
  }

  const uint32_t node_id_;
  const uint64_t max_vertex_num_;
  const std::string data_path_;
  lsmgraph::LSMGraph* graph_;
  mutable std::shared_mutex lifecycle_mu_;
  mutable std::shared_mutex placement_mu_;
  std::atomic<uint64_t> initialized_vertices_{0};
  std::atomic<uint64_t> written_edges_{0};
  std::atomic<uint64_t> write_rpc_count_{0};
  std::atomic<uint64_t> write_rpc_time_us_{0};
  std::atomic<uint64_t> neighbor_rpc_count_{0};
  std::atomic<uint64_t> neighbor_edges_returned_{0};
  std::atomic<uint64_t> neighbor_rpc_time_us_{0};
  std::atomic<uint64_t> split_edges_{0};
  std::atomic<uint64_t> migrating_edges_{0};
  std::atomic<uint64_t> pending_write_edges_{0};
  std::atomic<uint64_t> migration_snapshot_edges_{0};
  std::atomic<uint64_t> migration_delta_edges_{0};
  std::atomic<uint64_t> last_checkpoint_sequence_{0};
  std::atomic<bool> sealed_{false};
  uint64_t local_split_vertices_ = 0;
  uint64_t local_virtual_shards_ = 0;
  std::unordered_map<uint64_t, PlacementInfo> placements_;
};

}  // namespace

int main(int argc, char** argv) {
  google::ParseCommandLineFlags(&argc, &argv, true);
  if (FLAGS_db_path.empty() || FLAGS_max_vertex_num == 0) {
    std::cerr << "--db_path and a positive --max_vertex_num are required"
              << std::endl;
    return 2;
  }
  if (FLAGS_mmap_path.empty()) {
    FLAGS_mmap_path = FLAGS_db_path + "/block.mmap";
  }

  std::signal(SIGINT, SignalHandler);
  std::signal(SIGTERM, SignalHandler);

  lsmgraph::LSMGraph* graph = nullptr;
  try {
    lsmgraph::LSMGraph::open(FLAGS_db_path, FLAGS_max_vertex_num, &graph);
  } catch (const std::exception& e) {
    std::cerr << "failed to open LSMGraph: " << e.what() << std::endl;
    return 1;
  }
  if (graph == nullptr) {
    std::cerr << "failed to open LSMGraph" << std::endl;
    return 1;
  }

  StorageService service(FLAGS_cluster_node_id, FLAGS_max_vertex_num,
                         FLAGS_db_path, graph);
  grpc::ServerBuilder builder;
  builder.AddListeningPort(FLAGS_listen_address,
                           grpc::InsecureServerCredentials());
  builder.RegisterService(&service);
  std::unique_ptr<grpc::Server> server(builder.BuildAndStart());
  if (!server) {
    std::cerr << "failed to listen on " << FLAGS_listen_address << std::endl;
    delete graph;
    return 1;
  }

  std::cout << "[storage node " << FLAGS_cluster_node_id << "] listening on "
            << FLAGS_listen_address << ", db=" << FLAGS_db_path << std::endl;
  while (g_running.load(std::memory_order_relaxed)) {
    std::this_thread::sleep_for(std::chrono::milliseconds(200));
  }

  server->Shutdown();
  delete graph;
  std::cout << "[storage node " << FLAGS_cluster_node_id << "] stopped"
            << std::endl;
  return 0;
}
