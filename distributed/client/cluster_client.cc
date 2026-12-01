#include <algorithm>
#include <atomic>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <deque>
#include <fstream>
#include <future>
#include <iomanip>
#include <iostream>
#include <iterator>
#include <memory>
#include <mutex>
#include <random>
#include <sstream>
#include <string>
#include <thread>
#include <unordered_map>
#include <utility>
#include <vector>

#include <gflags/gflags.h>
#include <grpcpp/grpcpp.h>

#include "distributed/common/placement_router.h"
#include "distributed/common/placement_policy.h"
#include "lsmg_cluster.grpc.pb.h"

DEFINE_string(operation, "health",
              "inspect|health|load|query|batch_query|benchmark_read|"
              "checkpoint|stats|seal");
DEFINE_string(nodes, "127.0.0.1:50051,127.0.0.1:50052,127.0.0.1:50053",
              "Comma-separated storage node gRPC addresses");
DEFINE_string(input, "", "Edge-list input for inspect, load, or benchmark_read");
DEFINE_string(input_format, "auto", "Input format: auto|text|binary");
DEFINE_uint64(max_vertex_id, 0, "Maximum vertex id; 0 means infer it");
DEFINE_uint64(query_vertex, 0, "Vertex id for query");
DEFINE_string(query_vertices, "",
              "Comma-separated vertex ids for batch_query");
DEFINE_string(snapshot_sequences, "",
              "Optional comma-separated per-node checkpoint sequences");
DEFINE_uint64(snapshot_placement_epoch, 0,
              "Placement watermark paired with --snapshot_sequences");
DEFINE_uint32(batch_size, 10000, "Edges per PutEdgeBatch RPC");
DEFINE_uint32(max_inflight_batches_per_node, 4,
              "Concurrent PutEdgeBatch RPCs allowed per storage node");
DEFINE_int32(rpc_timeout_ms, 30000, "RPC timeout in milliseconds");
DEFINE_uint64(distributed_split_threshold, 0,
              "Static-mode final degree threshold; 0 disables");
DEFINE_uint64(target_edges_per_shard, 1000000,
              "Target edge count per split-vertex shard");
DEFINE_uint64(placement_epoch, 1, "Initial placement epoch");
DEFINE_string(placement, "static", "Placement mode: baseline|static|dynamic");
DEFINE_uint64(promotion_threshold, 100000,
              "Online degree threshold for dynamic promotion");
DEFINE_uint32(virtual_shard_count, 128,
              "Fixed virtual shards per dynamically promoted vertex");
DEFINE_uint64(target_edges_per_subring_node, 100000,
              "Target promoted-vertex edges per physical subring member");
DEFINE_uint32(min_subring_nodes, 2,
              "Minimum physical nodes selected for a promoted vertex");
DEFINE_uint32(max_subring_nodes, 0,
              "Maximum physical nodes per promoted vertex; 0 means all");
DEFINE_uint32(migration_batch_size, 10000,
              "Edges per snapshot or delta migration RPC");
DEFINE_uint32(max_migration_workers, 4,
              "Maximum concurrent vertex migrations");
DEFINE_uint64(read_queries, 1000, "Measured full-neighbor queries");
DEFINE_uint64(read_warmup_queries, 100, "Warm-up full-neighbor queries");
DEFINE_uint64(read_seed, 1, "Deterministic read benchmark seed");
DEFINE_bool(read_src_filter, false,
            "Read only source ids in the inclusive read_src range");
DEFINE_uint64(read_src_begin, 0, "Inclusive source id for filtered reads");
DEFINE_uint64(read_src_end, 0, "Inclusive source id for filtered reads");
DEFINE_bool(verbose, false, "Print per-node and per-placement diagnostic details");

namespace {

using lsmg::distributed::PlacementInfo;
using lsmg::distributed::PlacementPolicy;
using lsmg::distributed::PlacementRouter;
using RouterPlacementState = lsmg::distributed::PlacementState;
using lsmg::distributed::NodeLoadSnapshot;
using namespace lsmg::distributed::v1;

struct InputEdge {
  uint64_t src = 0;
  uint64_t dst = 0;
  std::string property;
  EdgeWriteKind write_kind = WRITE_NORMAL_INPUT;
  uint64_t placement_epoch = 0;
  uint32_t virtual_shard_id = 0;
};

std::string DefaultEdgeProperty(uint64_t src, uint64_t dst) {
  // Match test/test_read_write.cpp when the input has no explicit property.
  return std::to_string((src + dst) % 64);
}

enum class InputFormat { kText, kBinary };

struct InputScan {
  uint64_t edge_count = 0;
  uint64_t inferred_max = 0;
  std::vector<uint64_t> out_degrees;
};

struct ClientNodeLoad {
  uint64_t edges = 0;
  uint64_t batches = 0;
  uint64_t rpc_time_us = 0;
};

struct DynamicVertex {
  std::mutex mutex;
  PlacementInfo placement;
  std::vector<InputEdge> delta;
  std::future<bool> worker;
};

struct MigrationMetrics {
  uint64_t promoted_vertices = 0;
  uint32_t min_members_per_vertex = 0;
  uint32_t max_members_per_vertex = 0;
  uint64_t migrated_edges = 0;
  uint64_t migration_copied_edges = 0;
  uint64_t home_retained_edges = 0;
  uint64_t migration_batches = 0;
  uint64_t buffered_delta_edges = 0;
  uint64_t max_vertex_delta_buffer = 0;
  uint64_t max_migration_queue = 0;
  uint64_t placement_epochs = 0;
  uint64_t failed_migrations = 0;
  double migration_time_s = 0;
};

const char* InputFormatName(InputFormat format) {
  return format == InputFormat::kBinary ? "binary" : "text";
}

bool EndsWith(const std::string& value, const std::string& suffix) {
  return value.size() >= suffix.size() &&
         value.compare(value.size() - suffix.size(), suffix.size(), suffix) == 0;
}

bool ResolveInputFormat(const std::string& path, InputFormat* format) {
  if (FLAGS_input_format == "auto") {
    *format = EndsWith(path, ".b") ? InputFormat::kBinary : InputFormat::kText;
    return true;
  }
  if (FLAGS_input_format == "text") {
    *format = InputFormat::kText;
    return true;
  }
  if (FLAGS_input_format == "binary") {
    *format = InputFormat::kBinary;
    return true;
  }
  std::cerr << "unknown --input_format=" << FLAGS_input_format << std::endl;
  return false;
}

std::vector<std::string> SplitAddresses(const std::string& value) {
  std::vector<std::string> addresses;
  std::stringstream stream(value);
  std::string address;
  while (std::getline(stream, address, ',')) {
    if (!address.empty()) addresses.push_back(address);
  }
  return addresses;
}

bool ParseUint64List(const std::string& input, std::vector<uint64_t>* values) {
  values->clear();
  if (input.empty()) return true;
  size_t begin = 0;
  try {
    while (begin <= input.size()) {
      const size_t comma = input.find(',', begin);
      const std::string token = input.substr(
          begin, comma == std::string::npos ? std::string::npos
                                            : comma - begin);
      if (token.empty()) return false;
      size_t consumed = 0;
      const uint64_t value = std::stoull(token, &consumed);
      if (consumed != token.size()) return false;
      values->push_back(value);
      if (comma == std::string::npos) break;
      begin = comma + 1;
    }
  } catch (...) {
    values->clear();
    return false;
  }
  return true;
}

bool ParseEdgeLine(const std::string& line, InputEdge* edge) {
  if (line.empty() || line[0] == '#' || line[0] == '%') return false;
  std::istringstream stream(line);
  if (!(stream >> edge->src >> edge->dst)) return false;
  if (!(stream >> edge->property)) {
    edge->property = DefaultEdgeProperty(edge->src, edge->dst);
  }
  return true;
}

bool ReadBinaryEdge(std::istream* input, InputEdge* edge) {
  input->read(reinterpret_cast<char*>(&edge->src), sizeof(edge->src));
  if (!*input) return false;
  input->read(reinterpret_cast<char*>(&edge->dst), sizeof(edge->dst));
  if (!*input) return false;
  edge->property = DefaultEdgeProperty(edge->src, edge->dst);
  return true;
}

template <typename Visitor>
bool VisitInput(const std::string& path, InputFormat format, Visitor visitor,
                uint64_t binary_edge_count = 0) {
  std::ios::openmode mode = std::ios::in;
  if (format == InputFormat::kBinary) mode |= std::ios::binary;
  std::ifstream input(path, mode);
  if (!input) {
    std::cerr << "cannot open input file: " << path << std::endl;
    return false;
  }
  InputEdge edge;
  if (format == InputFormat::kBinary) {
    for (uint64_t index = 0; index < binary_edge_count; ++index) {
      if (!ReadBinaryEdge(&input, &edge)) {
        std::cerr << "truncated binary edge at index=" << index << std::endl;
        return false;
      }
      if (!visitor(edge)) return false;
    }
  } else {
    std::string line;
    while (std::getline(input, line)) {
      if (ParseEdgeLine(line, &edge) && !visitor(edge)) return false;
    }
  }
  return true;
}

bool ScanInput(const std::string& path, InputFormat format, InputScan* scan,
               bool collect_degrees = true) {
  constexpr std::streamoff kRecordSize = 2 * sizeof(uint64_t);
  if (format == InputFormat::kBinary) {
    std::ifstream input(path, std::ios::binary | std::ios::ate);
    if (!input) {
      std::cerr << "cannot open input file: " << path << std::endl;
      return false;
    }
    const std::streamoff size = input.tellg();
    if (size < 0 || size % kRecordSize != 0) {
      std::cerr << "invalid binary edge file size=" << size << std::endl;
      return false;
    }
    scan->edge_count = static_cast<uint64_t>(size / kRecordSize);
  }
  uint64_t visited = 0;
  if (!VisitInput(path, format, [&](const InputEdge& edge) {
        scan->inferred_max = std::max(scan->inferred_max,
                                     std::max(edge.src, edge.dst));
        if (collect_degrees && edge.src >= scan->out_degrees.size()) {
          scan->out_degrees.resize(static_cast<size_t>(edge.src + 1), 0);
        }
        if (collect_degrees) {
          ++scan->out_degrees[static_cast<size_t>(edge.src)];
        }
        ++visited;
        return true;
      }, scan->edge_count)) {
    return false;
  }
  if (format == InputFormat::kText) scan->edge_count = visited;
  return visited == scan->edge_count;
}

PlacementInfo FromProto(const VertexPlacement& proto) {
  PlacementInfo p;
  p.vertex_id = proto.vertex_id();
  p.degree = proto.degree();
  p.home_node = proto.home_node();
  p.placement_epoch = proto.placement_epoch();
  p.hash_version = proto.hash_version();
  switch (proto.state()) {
    case PLACEMENT_PROMOTING: p.state = RouterPlacementState::kPromoting; break;
    case PLACEMENT_MIGRATING: p.state = RouterPlacementState::kMigrating; break;
    case PLACEMENT_ABORTED: p.state = RouterPlacementState::kAborted; break;
    case PLACEMENT_SPLIT: p.state = RouterPlacementState::kSplit; break;
    default: p.state = RouterPlacementState::kNormal; break;
  }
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
  switch (p.state) {
    case RouterPlacementState::kPromoting: proto->set_state(PLACEMENT_PROMOTING); break;
    case RouterPlacementState::kMigrating: proto->set_state(PLACEMENT_MIGRATING); break;
    case RouterPlacementState::kAborted: proto->set_state(PLACEMENT_ABORTED); break;
    case RouterPlacementState::kSplit: proto->set_state(PLACEMENT_SPLIT); break;
    default: proto->set_state(PLACEMENT_NORMAL); break;
  }
  proto->set_virtual_shard_count(p.virtual_shard_count);
  proto->set_promotion_degree(p.promotion_degree);
  proto->set_migrated_edges(p.migrated_edges);
  proto->set_migration_batches(p.migration_batches);
  proto->set_migration_progress(p.migration_progress);
  proto->set_failure_reason(p.failure_reason);
  for (uint32_t member : p.members) proto->add_member_nodes(member);
  for (uint32_t node : p.virtual_shard_nodes) {
    proto->add_virtual_shard_nodes(node);
  }
}

class ClusterClient {
 public:
  explicit ClusterClient(std::vector<std::string> addresses)
      : addresses_(std::move(addresses)), router_(addresses_.size()),
        node_load_(addresses_.size()) {
    for (const auto& address : addresses_) {
      auto channel = grpc::CreateChannel(address,
                                         grpc::InsecureChannelCredentials());
      stubs_.push_back(LsmgStorageService::NewStub(channel));
    }
    snapshot_sequences_valid_ =
        ParseUint64List(FLAGS_snapshot_sequences, &snapshot_sequences_) &&
        (snapshot_sequences_.empty() ||
         snapshot_sequences_.size() == stubs_.size());
  }

  bool SnapshotConfigurationValid() const {
    return snapshot_sequences_valid_;
  }

  bool InspectInput(const std::string& path) {
    InputFormat format;
    if (!ResolveInputFormat(path, &format)) return false;
    const auto start = std::chrono::steady_clock::now();
    InputScan scan;
    if (!ScanInput(path, format, &scan, false)) return false;
    if (scan.edge_count == 0) {
      std::cerr << "input graph contains no edges" << std::endl;
      return false;
    }
    const double seconds = std::chrono::duration<double>(
        std::chrono::steady_clock::now() - start).count();
    std::cout << std::fixed << std::setprecision(6)
              << "[INPUT] status=PASS format=" << InputFormatName(format)
              << " edges=" << scan.edge_count
              << " max_vertex_id=" << scan.inferred_max
              << " vertex_capacity=" << (scan.inferred_max + 1)
              << " scan_s=" << seconds << std::endl;
    return true;
  }

  bool HealthAll() {
    bool ok = true;
    size_t healthy = 0;
    size_t sealed = 0;
    std::vector<bool> seen_node_ids(stubs_.size(), false);
    for (size_t i = 0; i < stubs_.size(); ++i) {
      HealthRequest request;
      HealthResponse response;
      grpc::ClientContext context;
      SetDeadline(&context);
      const grpc::Status status = stubs_[i]->Health(&context, request, &response);
      if (!status.ok() || !response.success()) {
        PrintRpcError("health", i, status, response.error_message());
        ok = false;
      } else {
        if (response.api_version() != 2) {
          std::cerr << "health node=" << i << " address=" << addresses_[i]
                    << " returned unsupported api_version="
                    << response.api_version() << std::endl;
          ok = false;
          continue;
        }
        if (response.node_id() >= stubs_.size() ||
            seen_node_ids[response.node_id()] || response.node_id() != i) {
          std::cerr << "health endpoint index=" << i
                    << " address=" << addresses_[i]
                    << " returned invalid or duplicate node_id="
                    << response.node_id()
                    << "; --nodes must be ordered by node id" << std::endl;
          ok = false;
          continue;
        }
        seen_node_ids[response.node_id()] = true;
        ++healthy;
        if (response.sealed()) ++sealed;
        if (FLAGS_verbose) {
          std::cout << "[DETAIL][CLUSTER] node=" << response.node_id()
                    << " address=" << addresses_[i]
                    << " api_version=" << response.api_version()
                    << " sealed=" << response.sealed() << std::endl;
        }
      }
    }
    std::cout << "[CLUSTER] status=" << (ok ? "READY" : "ERROR")
              << " healthy_nodes=" << healthy << '/' << stubs_.size()
              << " sealed_nodes=" << sealed << std::endl;
    return ok;
  }

  bool InitAll(uint64_t max_vertex_id) {
    uint64_t initialized_vertices = 0;
    for (size_t i = 0; i < stubs_.size(); ++i) {
      InitVerticesRequest request;
      FillMeta(request.mutable_meta());
      request.set_max_vertex_id(max_vertex_id);
      InitVerticesResponse response;
      grpc::ClientContext context;
      SetDeadline(&context);
      const grpc::Status status = stubs_[i]->InitVertices(&context, request, &response);
      if (!status.ok() || !response.success()) {
        PrintRpcError("init", i, status, response.error_message());
        return false;
      }
      initialized_vertices = response.initialized_vertices();
      if (FLAGS_verbose) {
        std::cout << "[DETAIL][LOAD] initialized_node=" << i
                  << " vertices=" << initialized_vertices << std::endl;
      }
    }
    std::cout << "[LOAD] initialized_nodes=" << stubs_.size()
              << " vertices_per_node=" << initialized_vertices << std::endl;
    return true;
  }

  std::vector<PlacementInfo> PlanPlacements(const std::vector<uint64_t>& degrees) {
    std::vector<NodeLoadSnapshot> projected(stubs_.size());
    std::vector<uint64_t> large;
    for (uint64_t vertex = 0; vertex < degrees.size(); ++vertex) {
      const uint64_t degree = degrees[static_cast<size_t>(vertex)];
      if (degree == 0) continue;
      if (FLAGS_distributed_split_threshold == 0 ||
          degree < FLAGS_distributed_split_threshold || stubs_.size() < 2) {
        projected[static_cast<size_t>(vertex % stubs_.size())].written_edges +=
            degree;
      } else {
        large.push_back(vertex);
      }
    }
    std::sort(large.begin(), large.end(), [&](uint64_t a, uint64_t b) {
      return degrees[static_cast<size_t>(a)] > degrees[static_cast<size_t>(b)];
    });
    std::vector<PlacementInfo> placements;
    for (uint64_t vertex : large) {
      const uint64_t degree = degrees[static_cast<size_t>(vertex)];
      const uint32_t member_count = placement_policy_.SelectMemberCount(
          degree, static_cast<uint32_t>(stubs_.size()),
          FLAGS_virtual_shard_count, FLAGS_target_edges_per_shard,
          FLAGS_min_subring_nodes, FLAGS_max_subring_nodes);
      PlacementInfo p;
      p.vertex_id = vertex;
      p.degree = degree;
      p.home_node = static_cast<uint32_t>(vertex % stubs_.size());
      p.placement_epoch = FLAGS_placement_epoch;
      p.hash_version = 1;
      p.state = RouterPlacementState::kSplit;
      p.virtual_shard_count = FLAGS_virtual_shard_count;
      p.virtual_shard_nodes = placement_policy_.Assign(
          vertex, static_cast<uint32_t>(stubs_.size()),
          FLAGS_virtual_shard_count, member_count, degree, 0, &projected);
      p.members = p.virtual_shard_nodes;
      std::sort(p.members.begin(), p.members.end());
      p.members.erase(std::unique(p.members.begin(), p.members.end()),
                      p.members.end());
      placements.push_back(p);
    }
    uint64_t split_edges = 0;
    uint64_t max_split_degree = 0;
    size_t max_members = 0;
    for (const auto& p : placements) {
      split_edges += p.degree;
      max_split_degree = std::max(max_split_degree, p.degree);
      max_members = std::max(max_members, p.members.size());
    }
    std::cout << "[LOAD] placement split_vertices=" << placements.size()
              << " split_edges=" << split_edges
              << " threshold=" << FLAGS_distributed_split_threshold
              << " target_edges_per_shard=" << FLAGS_target_edges_per_shard
              << " max_degree=" << max_split_degree
              << " virtual_shards_per_vertex=" << FLAGS_virtual_shard_count
              << " max_subring_nodes=" << max_members << std::endl;
    if (FLAGS_verbose) {
      for (const auto& p : placements) {
        std::cout << "[DETAIL][PLACEMENT] vertex=" << p.vertex_id
                  << " degree=" << p.degree << " home=" << p.home_node
                  << " members=";
        for (size_t i = 0; i < p.members.size(); ++i) {
          if (i) std::cout << ',';
          std::cout << p.members[i];
        }
        std::cout << std::endl;
      }
    }
    return placements;
  }

  bool InstallPlacements(const std::vector<PlacementInfo>& placements) {
    router_.Reset(stubs_.size());
    for (const auto& p : placements) router_.Add(p);
    for (size_t node = 0; node < stubs_.size(); ++node) {
      InstallPlacementsRequest request;
      FillMeta(request.mutable_meta());
      for (const auto& p : placements) ToProto(p, request.add_placements());
      InstallPlacementsResponse response;
      grpc::ClientContext context;
      SetDeadline(&context);
      const grpc::Status status =
          stubs_[node]->InstallPlacements(&context, request, &response);
      if (!status.ok() || !response.success()) {
        PrintRpcError("install placements", node, status, response.error_message());
        return false;
      }
    }
    return true;
  }

  bool FetchPlacements() {
    GetPlacementSnapshotRequest request;
    FillMeta(request.mutable_meta());
    GetPlacementSnapshotResponse response;
    grpc::ClientContext context;
    SetDeadline(&context);
    const grpc::Status status =
        stubs_[0]->GetPlacementSnapshot(&context, request, &response);
    if (!status.ok() || !response.success()) {
      PrintRpcError("get placement snapshot", 0, status, response.error_message());
      return false;
    }
    router_.Reset(stubs_.size());
    uint64_t max_epoch = 0;
    for (const auto& p : response.placements()) {
      max_epoch = std::max(max_epoch, p.placement_epoch());
      router_.Add(FromProto(p));
    }
    if (!snapshot_sequences_.empty() &&
        max_epoch != FLAGS_snapshot_placement_epoch) {
      std::cerr << "snapshot placement changed: expected="
                << FLAGS_snapshot_placement_epoch << " current=" << max_epoch
                << std::endl;
      return false;
    }
    return true;
  }

  bool SendBatch(size_t node, const std::vector<InputEdge>& batch) {
    PutEdgeBatchRequest request;
    FillMeta(request.mutable_meta());
    for (const auto& input : batch) {
      EdgeRecord* edge = request.add_edges();
      edge->set_src_id(input.src);
      edge->set_dst_id(input.dst);
      edge->set_property(input.property);
      edge->set_write_kind(input.write_kind);
      edge->set_placement_epoch(input.placement_epoch);
      edge->set_virtual_shard_id(input.virtual_shard_id);
    }
    PutEdgeBatchResponse response;
    grpc::ClientContext context;
    SetDeadline(&context);
    const auto start = std::chrono::steady_clock::now();
    const grpc::Status status = stubs_[node]->PutEdgeBatch(&context, request, &response);
    const uint64_t elapsed = static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::microseconds>(
            std::chrono::steady_clock::now() - start).count());
    if (!status.ok() || !response.success()) {
      PrintRpcError("put batch", node, status, response.error_message());
      return false;
    }
    {
      std::lock_guard<std::mutex> lock(node_load_mu_);
      node_load_[node].edges += response.inserted_edges();
      ++node_load_[node].batches;
      node_load_[node].rpc_time_us += elapsed;
    }
    return response.inserted_edges() == batch.size();
  }

  PlacementInfo BuildDynamicPlacement(uint64_t vertex, uint64_t degree) {
    PlacementInfo placement;
    placement.vertex_id = vertex;
    placement.degree = degree;
    placement.promotion_degree = degree;
    placement.home_node = static_cast<uint32_t>(router_.Home(vertex));
    placement.placement_epoch = next_placement_epoch_.fetch_add(1);
    placement.hash_version = 1;
    placement.state = RouterPlacementState::kPromoting;
    placement.virtual_shard_count = FLAGS_virtual_shard_count;
    const uint32_t member_count = placement_policy_.SelectMemberCount(
        degree, static_cast<uint32_t>(stubs_.size()),
        FLAGS_virtual_shard_count, FLAGS_target_edges_per_subring_node,
        FLAGS_min_subring_nodes, FLAGS_max_subring_nodes);
    placement.virtual_shard_nodes = placement_policy_.Assign(
        vertex, static_cast<uint32_t>(stubs_.size()),
        FLAGS_virtual_shard_count, member_count, degree - 1, degree - 1,
        &placement_loads_);
    placement.members = placement.virtual_shard_nodes;
    std::sort(placement.members.begin(), placement.members.end());
    placement.members.erase(
        std::unique(placement.members.begin(), placement.members.end()),
        placement.members.end());
    return placement;
  }

  bool UpdatePlacementAll(const PlacementInfo& placement, bool commit) {
    std::vector<size_t> order;
    if (commit) {
      for (size_t node = 1; node < stubs_.size(); ++node) order.push_back(node);
      order.push_back(0);
    } else {
      for (size_t node = 0; node < stubs_.size(); ++node) order.push_back(node);
    }
    for (size_t node : order) {
      UpdatePlacementRequest request;
      FillMeta(request.mutable_meta());
      ToProto(placement, request.mutable_placement());
      UpdatePlacementResponse response;
      grpc::ClientContext context;
      SetDeadline(&context);
      const grpc::Status status =
          stubs_[node]->UpdatePlacement(&context, request, &response);
      if (!status.ok() || !response.success()) {
        PrintRpcError("update placement", node, status,
                      response.error_message());
        return false;
      }
    }
    return true;
  }

  bool SendMigrationBatch(const PlacementInfo& placement, size_t node,
                          std::vector<InputEdge>* batch,
                          EdgeWriteKind kind) {
    if (batch->empty()) return true;
    for (auto& edge : *batch) {
      edge.write_kind = kind;
      edge.placement_epoch = placement.placement_epoch;
      edge.virtual_shard_id = static_cast<uint32_t>(
          router_.VirtualShard(placement, edge.src, edge.dst));
    }
    const bool ok = SendBatch(node, *batch);
    batch->clear();
    return ok;
  }

  bool MigrateSnapshot(const PlacementInfo& placement,
                       uint64_t* migrated_edges, uint64_t* home_retained,
                       uint64_t* batches) {
    GetMigrationSnapshotRequest request;
    FillMeta(request.mutable_meta());
    request.set_vertex_id(placement.vertex_id);
    request.set_placement_epoch(placement.placement_epoch);
    grpc::ClientContext context;
    SetDeadline(&context);
    std::unique_ptr<grpc::ClientReader<GetNeighborsResponse>> reader(
        stubs_[placement.home_node]->GetMigrationSnapshot(&context, request));
    std::vector<std::vector<InputEdge>> buffers(stubs_.size());
    std::vector<uint64_t> moved_by_node(stubs_.size(), 0);
    GetNeighborsResponse response;
    bool response_ok = true;
    while (reader->Read(&response)) {
      response_ok = response_ok && response.success();
      for (const auto& neighbor : response.neighbors()) {
        InputEdge edge;
        edge.src = placement.vertex_id;
        edge.dst = neighbor.dst_id();
        edge.property = neighbor.property();
        const size_t node = router_.RouteWithPlacement(
            placement, edge.src, edge.dst);
        if (node == placement.home_node) {
          ++*home_retained;
          continue;
        }
        buffers[node].push_back(std::move(edge));
        ++moved_by_node[node];
        ++*migrated_edges;
        if (buffers[node].size() >= FLAGS_migration_batch_size) {
          if (!SendMigrationBatch(placement, node, &buffers[node],
                                  WRITE_MIGRATION_SNAPSHOT)) {
            return false;
          }
          ++*batches;
        }
      }
    }
    const grpc::Status status = reader->Finish();
    if (!status.ok() || !response_ok) {
      std::cerr << "migration snapshot failed vertex=" << placement.vertex_id
                << " grpc_error=" << status.error_message() << std::endl;
      return false;
    }
    for (size_t node = 0; node < buffers.size(); ++node) {
      if (!buffers[node].empty()) {
        if (!SendMigrationBatch(placement, node, &buffers[node],
                                WRITE_MIGRATION_SNAPSHOT)) {
          return false;
        }
        ++*batches;
      }
    }
    const uint64_t snapshot_edges = *migrated_edges + *home_retained;
    if (snapshot_edges + 1 != placement.promotion_degree) {
      std::cerr << "migration snapshot size mismatch vertex="
                << placement.vertex_id << " expected="
                << (placement.promotion_degree - 1) << " actual="
                << snapshot_edges << std::endl;
      return false;
    }
    {
      std::lock_guard<std::mutex> lock(logical_load_mu_);
      if (final_owner_edges_[placement.home_node] < *migrated_edges) {
        return false;
      }
      final_owner_edges_[placement.home_node] -= *migrated_edges;
      for (size_t node = 0; node < moved_by_node.size(); ++node) {
        final_owner_edges_[node] += moved_by_node[node];
      }
    }
    return true;
  }

  bool BufferDelta(const PlacementInfo& placement,
                   std::vector<InputEdge>* delta,
                   std::vector<std::vector<InputEdge>>* buffers,
                   uint64_t* batches) {
    std::vector<uint64_t> assigned(stubs_.size(), 0);
    for (auto& edge : *delta) {
      const size_t node = router_.RouteWithPlacement(
          placement, edge.src, edge.dst);
      (*buffers)[node].push_back(std::move(edge));
      ++assigned[node];
      if ((*buffers)[node].size() >= FLAGS_migration_batch_size) {
        if (!SendMigrationBatch(placement, node, &(*buffers)[node],
                                WRITE_MIGRATION_DELTA)) {
          return false;
        }
        ++*batches;
      }
    }
    delta->clear();
    {
      std::lock_guard<std::mutex> lock(logical_load_mu_);
      for (size_t node = 0; node < assigned.size(); ++node) {
        final_owner_edges_[node] += assigned[node];
      }
    }
    return true;
  }

  bool FlushDeltaTails(const PlacementInfo& placement,
                       std::vector<std::vector<InputEdge>>* buffers,
                       uint64_t* batches) {
    for (size_t node = 0; node < buffers->size(); ++node) {
      if ((*buffers)[node].empty()) continue;
      if (!SendMigrationBatch(placement, node, &(*buffers)[node],
                              WRITE_MIGRATION_DELTA)) {
        return false;
      }
      ++*batches;
    }
    return true;
  }

  bool RunMigration(DynamicVertex* vertex) {
    const auto start = std::chrono::steady_clock::now();
    PlacementInfo placement;
    {
      std::lock_guard<std::mutex> lock(vertex->mutex);
      vertex->placement.state = RouterPlacementState::kMigrating;
      placement = vertex->placement;
    }
    bool ok = UpdatePlacementAll(placement, false);
    uint64_t migrated = 0;
    uint64_t retained = 0;
    uint64_t batches = 0;
    std::vector<std::vector<InputEdge>> delta_buffers(stubs_.size());
    if (ok) ok = MigrateSnapshot(placement, &migrated, &retained, &batches);

    while (ok) {
      std::unique_lock<std::mutex> lock(vertex->mutex);
      if (!vertex->delta.empty()) {
        std::vector<InputEdge> delta;
        delta.swap(vertex->delta);
        lock.unlock();
        ok = BufferDelta(placement, &delta, &delta_buffers, &batches);
        continue;
      }
      // Keep partial per-node batches across producer/worker hand-offs.  Flush
      // at most one tail per destination only when the vertex mutex proves the
      // delta is empty; the producer is blocked until the SPLIT cutover is
      // committed, so no edge can be lost between the tail flush and commit.
      ok = FlushDeltaTails(placement, &delta_buffers, &batches);
      if (!ok) {
        lock.unlock();
        break;
      }
      placement.migrated_edges = migrated + retained;
      placement.migration_batches = batches;
      placement.migration_progress = 100;
      placement.state = RouterPlacementState::kSplit;
      ok = UpdatePlacementAll(placement, true);
      if (ok) vertex->placement = placement;
      lock.unlock();
      break;
    }

    if (!ok) {
      std::lock_guard<std::mutex> lock(vertex->mutex);
      placement.state = RouterPlacementState::kAborted;
      placement.failure_reason = "snapshot, delta, or commit RPC failed";
      vertex->placement = placement;
      UpdatePlacementAll(placement, false);
    }
    const double seconds = std::chrono::duration<double>(
        std::chrono::steady_clock::now() - start).count();
    {
      std::lock_guard<std::mutex> lock(migration_metrics_mu_);
      migration_metrics_.migrated_edges += migrated + retained;
      migration_metrics_.migration_copied_edges += migrated;
      migration_metrics_.home_retained_edges += retained;
      migration_metrics_.migration_batches += batches;
      migration_metrics_.migration_time_s += seconds;
      if (!ok) ++migration_metrics_.failed_migrations;
    }
    return ok;
  }

  void LaunchMigration(DynamicVertex* vertex) {
    vertex->worker = std::async(std::launch::async,
                                [this, vertex]() {
                                  return RunMigration(vertex);
                                });
    running_migrations_.push_back(vertex);
  }

  void StartQueuedMigrations() {
    while (!migration_queue_.empty() &&
           running_migrations_.size() < FLAGS_max_migration_workers) {
      DynamicVertex* vertex = migration_queue_.front();
      migration_queue_.pop_front();
      LaunchMigration(vertex);
    }
  }

  void ReapMigrations() {
    // Only poll the bounded set of running workers.  Scanning every historical
    // dynamic vertex here made dynamic loading O(edges * promoted_vertices),
    // even after all of those vertices had completed migration.
    for (auto it = running_migrations_.begin();
         it != running_migrations_.end();) {
      DynamicVertex* vertex = *it;
      if (vertex->worker.wait_for(std::chrono::seconds(0)) ==
          std::future_status::ready) {
        if (!vertex->worker.get()) migration_failed_.store(true);
        it = running_migrations_.erase(it);
      } else {
        ++it;
      }
    }
    StartQueuedMigrations();
  }

  bool WaitForMigrations() {
    while (!migration_queue_.empty() || !running_migrations_.empty()) {
      ReapMigrations();
      if (!migration_queue_.empty() || !running_migrations_.empty()) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
      }
    }
    return !migration_failed_.load();
  }

  bool PrintMigrationMetrics(uint64_t input_edges) {
    const uint64_t logical_sum = normal_direct_edges_ +
        prepromotion_home_edges_ + migration_metrics_.buffered_delta_edges +
        postsplit_direct_edges_;
    auto imbalance = [](const std::vector<uint64_t>& loads) {
      uint64_t total = 0;
      uint64_t maximum = 0;
      for (uint64_t load : loads) {
        total += load;
        maximum = std::max(maximum, load);
      }
      return total == 0 || loads.empty()
                 ? 0.0
                 : maximum / (static_cast<double>(total) / loads.size());
    };
    const double qps = migration_metrics_.migration_time_s > 0
                           ? migration_metrics_.migrated_edges /
                                 migration_metrics_.migration_time_s
                           : 0;
    const uint64_t migration_rpc_edges =
        migration_metrics_.migration_copied_edges +
        migration_metrics_.buffered_delta_edges;
    const double average_batch_edges =
        migration_metrics_.migration_batches == 0
            ? 0
            : migration_rpc_edges /
                  static_cast<double>(migration_metrics_.migration_batches);
    uint64_t physical_writes = 0;
    uint64_t final_logical_edges = 0;
    for (const auto& load : node_load_) physical_writes += load.edges;
    for (uint64_t load : final_owner_edges_) final_logical_edges += load;
    const bool counts_ok = logical_sum == input_edges &&
        final_logical_edges == input_edges &&
        physical_writes == input_edges +
                               migration_metrics_.migration_copied_edges;
    std::cout << "[MIGRATION] status="
              << (counts_ok &&
                          migration_metrics_.failed_migrations == 0
                      ? "PASS" : "FAIL")
              << " promoted_vertices=" << migration_metrics_.promoted_vertices
              << " min_members_per_vertex="
              << migration_metrics_.min_members_per_vertex
              << " max_members_per_vertex="
              << migration_metrics_.max_members_per_vertex
              << " migrated_edges=" << migration_metrics_.migrated_edges
              << " migration_copied_edges="
              << migration_metrics_.migration_copied_edges
              << " home_retained_edges="
              << migration_metrics_.home_retained_edges
              << " migration_batches=" << migration_metrics_.migration_batches
              << " migration_batch_avg_edges=" << average_batch_edges
              << " migration_time_s=" << migration_metrics_.migration_time_s
              << " migration_qps_edges_s=" << qps
              << " buffered_delta_edges="
              << migration_metrics_.buffered_delta_edges
              << " max_vertex_delta_buffer="
              << migration_metrics_.max_vertex_delta_buffer
              << " max_migration_queue="
              << migration_metrics_.max_migration_queue
              << " placement_epochs=" << migration_metrics_.placement_epochs
              << " failed_migrations="
              << migration_metrics_.failed_migrations
              << " load_imbalance_before=" << imbalance(baseline_node_edges_)
              << " load_imbalance_after=" << imbalance(final_owner_edges_)
              << std::endl;
    std::cout << "[LOAD] logical_edges normal_direct=" << normal_direct_edges_
              << " prepromotion_home=" << prepromotion_home_edges_
              << " buffered_delta="
              << migration_metrics_.buffered_delta_edges
              << " postsplit_direct=" << postsplit_direct_edges_
              << " logical_sum=" << logical_sum
              << " input_edges=" << input_edges
              << " final_logical_edges=" << final_logical_edges
              << " physical_writes=" << physical_writes
              << " physical_migration_copies="
              << migration_metrics_.migration_copied_edges << std::endl;
    return counts_ok && migration_metrics_.failed_migrations == 0;
  }

  bool Load(const std::string& path, uint64_t requested_max, size_t batch_size) {
    InputFormat format;
    if (!ResolveInputFormat(path, &format)) return false;
    const bool dynamic_mode = FLAGS_placement == "dynamic";
    const bool static_mode = FLAGS_placement == "static";
    const auto scan_start = std::chrono::steady_clock::now();
    InputScan scan;
    if (!ScanInput(path, format, &scan, static_mode)) return false;
    const double scan_seconds = std::chrono::duration<double>(
        std::chrono::steady_clock::now() - scan_start).count();
    const uint64_t max_vertex = requested_max == 0 ? scan.inferred_max : requested_max;
    if (max_vertex < scan.inferred_max) {
      std::cerr << "--max_vertex_id is smaller than input maximum" << std::endl;
      return false;
    }
    std::cout << std::fixed << std::setprecision(6)
              << "[LOAD] input format=" << InputFormatName(format)
              << " edges=" << scan.edge_count
              << " max_vertex_id=" << scan.inferred_max
              << " placement=" << FLAGS_placement
              << " degree_prescan=" << (static_mode ? "yes" : "no")
              << " scan_s=" << scan_seconds << std::endl;
    if (!InitAll(max_vertex)) return false;
    const auto placement_start = std::chrono::steady_clock::now();
    const auto placements = static_mode
                                ? PlanPlacements(scan.out_degrees)
                                : std::vector<PlacementInfo>{};
    if (!InstallPlacements(placements)) return false;
    const double placement_seconds = std::chrono::duration<double>(
        std::chrono::steady_clock::now() - placement_start).count();

    std::fill(node_load_.begin(), node_load_.end(), ClientNodeLoad{});
    placement_loads_.assign(stubs_.size(), NodeLoadSnapshot{});
    baseline_node_edges_.assign(stubs_.size(), 0);
    final_owner_edges_.assign(stubs_.size(), 0);
    running_migrations_.clear();
    migration_queue_.clear();
    dynamic_vertices_.clear();
    migration_failed_.store(false);
    migration_metrics_ = MigrationMetrics{};
    next_placement_epoch_.store(FLAGS_placement_epoch);
    normal_direct_edges_ = 0;
    prepromotion_home_edges_ = 0;
    postsplit_direct_edges_ = 0;
    std::vector<std::vector<InputEdge>> buffers(stubs_.size());
    std::vector<std::deque<std::future<bool>>> pending(stubs_.size());
    auto finish_one = [&](size_t node) {
      if (pending[node].empty()) return true;
      const bool ok = pending[node].front().get();
      pending[node].pop_front();
      return ok;
    };
    auto finish_all = [&](size_t node) {
      while (!pending[node].empty()) {
        if (!finish_one(node)) return false;
      }
      return true;
    };
    auto dispatch = [&](size_t node) {
      while (pending[node].size() >= FLAGS_max_inflight_batches_per_node) {
        if (!finish_one(node)) return false;
      }
      std::vector<InputEdge> batch;
      batch.swap(buffers[node]);
      pending[node].emplace_back(std::async(
          std::launch::async,
          [this, node, batch = std::move(batch)]() {
            return SendBatch(node, batch);
          }));
      return true;
    };
    const auto load_start = std::chrono::steady_clock::now();
    std::vector<uint64_t> online_degrees;
    if (dynamic_mode) online_degrees.resize(static_cast<size_t>(max_vertex + 1), 0);
    const bool visit_ok = VisitInput(path, format, [&](const InputEdge& input_edge) {
          ReapMigrations();
          if (migration_failed_.load()) return false;
          InputEdge edge = input_edge;
          const size_t home = router_.Home(edge.src);
          ++baseline_node_edges_[home];
          size_t node = home;

          if (dynamic_mode) {
            const uint64_t degree = ++online_degrees[static_cast<size_t>(edge.src)];
            auto found = dynamic_vertices_.find(edge.src);
            if (found != dynamic_vertices_.end()) {
              DynamicVertex* vertex = found->second.get();
              std::lock_guard<std::mutex> lock(vertex->mutex);
              if (vertex->placement.state == RouterPlacementState::kAborted) {
                migration_failed_.store(true);
                return false;
              }
              if (vertex->placement.state != RouterPlacementState::kSplit) {
                const size_t predicted_node = router_.RouteWithPlacement(
                    vertex->placement, edge.src, edge.dst);
                ++placement_loads_[predicted_node].pending_edges;
                vertex->delta.push_back(std::move(edge));
                std::lock_guard<std::mutex> metrics_lock(migration_metrics_mu_);
                ++migration_metrics_.buffered_delta_edges;
                migration_metrics_.max_vertex_delta_buffer = std::max<uint64_t>(
                    migration_metrics_.max_vertex_delta_buffer,
                    vertex->delta.size());
                return true;
              }
              edge.write_kind = WRITE_DYNAMIC_SPLIT;
              edge.placement_epoch = vertex->placement.placement_epoch;
              edge.virtual_shard_id = static_cast<uint32_t>(
                  router_.VirtualShard(vertex->placement, edge.src, edge.dst));
              node = router_.RouteWithPlacement(vertex->placement,
                                                edge.src, edge.dst);
              ++postsplit_direct_edges_;
              {
                std::lock_guard<std::mutex> load_lock(logical_load_mu_);
                ++final_owner_edges_[node];
              }
              ++placement_loads_[node].written_edges;
            } else if (degree >= FLAGS_promotion_threshold &&
                       stubs_.size() > 1) {
              if (!buffers[home].empty() && !dispatch(home)) return false;
              if (!finish_all(home)) return false;
              {
                std::lock_guard<std::mutex> load_lock(node_load_mu_);
                for (size_t i = 0; i < placement_loads_.size(); ++i) {
                  placement_loads_[i].write_rpc_count = node_load_[i].batches;
                  placement_loads_[i].write_rpc_time_us =
                      node_load_[i].rpc_time_us;
                }
              }
              auto promoted = std::make_unique<DynamicVertex>();
              promoted->placement = BuildDynamicPlacement(edge.src, degree);
              const size_t trigger_node = router_.RouteWithPlacement(
                  promoted->placement, edge.src, edge.dst);
              ++placement_loads_[trigger_node].pending_edges;
              promoted->delta.push_back(std::move(edge));
              DynamicVertex* vertex = promoted.get();
              if (!UpdatePlacementAll(promoted->placement, false)) {
                promoted->placement.state = RouterPlacementState::kAborted;
                promoted->placement.failure_reason = "prepare RPC failed";
                UpdatePlacementAll(promoted->placement, false);
                return false;
              }
              dynamic_vertices_[input_edge.src] = std::move(promoted);
              prepromotion_home_edges_ += degree - 1;
              normal_direct_edges_ -= degree - 1;
              {
                std::lock_guard<std::mutex> metrics_lock(migration_metrics_mu_);
                ++migration_metrics_.promoted_vertices;
                const uint32_t members = static_cast<uint32_t>(
                    vertex->placement.members.size());
                if (migration_metrics_.min_members_per_vertex == 0) {
                  migration_metrics_.min_members_per_vertex = members;
                } else {
                  migration_metrics_.min_members_per_vertex = std::min(
                      migration_metrics_.min_members_per_vertex, members);
                }
                migration_metrics_.max_members_per_vertex = std::max(
                    migration_metrics_.max_members_per_vertex, members);
                ++migration_metrics_.placement_epochs;
                ++migration_metrics_.buffered_delta_edges;
                migration_metrics_.max_vertex_delta_buffer = std::max<uint64_t>(
                    migration_metrics_.max_vertex_delta_buffer, 1);
              }
              if (running_migrations_.size() < FLAGS_max_migration_workers) {
                LaunchMigration(vertex);
              } else {
                migration_queue_.push_back(vertex);
                std::lock_guard<std::mutex> metrics_lock(migration_metrics_mu_);
                migration_metrics_.max_migration_queue = std::max<uint64_t>(
                    migration_metrics_.max_migration_queue,
                    migration_queue_.size());
              }
              return true;
            } else {
              ++normal_direct_edges_;
              {
                std::lock_guard<std::mutex> load_lock(logical_load_mu_);
                ++final_owner_edges_[home];
              }
              ++placement_loads_[home].written_edges;
            }
          } else {
            const PlacementInfo* placement = router_.Find(edge.src);
            node = router_.Route(edge.src, edge.dst);
            if (placement != nullptr) {
              edge.write_kind = WRITE_STATIC_SPLIT;
              edge.placement_epoch = placement->placement_epoch;
              edge.virtual_shard_id = static_cast<uint32_t>(
                  router_.VirtualShard(*placement, edge.src, edge.dst));
            }
          }
          auto& buffer = buffers[node];
          buffer.push_back(std::move(edge));
          if (buffer.size() < batch_size) return true;
          return dispatch(node);
        }, scan.edge_count);
    if (!visit_ok) {
      WaitForMigrations();
      return false;
    }
    for (size_t node = 0; node < buffers.size(); ++node) {
      if (!buffers[node].empty() && !dispatch(node)) return false;
    }
    for (size_t node = 0; node < pending.size(); ++node) {
      if (!finish_all(node)) return false;
    }
    if (dynamic_mode && !WaitForMigrations()) return false;
    if (dynamic_mode) {
      for (auto& entry : dynamic_vertices_) {
        DynamicVertex* vertex = entry.second.get();
        std::lock_guard<std::mutex> lock(vertex->mutex);
        if (vertex->placement.state != RouterPlacementState::kSplit) return false;
        vertex->placement.degree = online_degrees[static_cast<size_t>(entry.first)];
        if (!UpdatePlacementAll(vertex->placement, true)) return false;
      }
    }
    const double load_seconds = std::chrono::duration<double>(
        std::chrono::steady_clock::now() - load_start).count();
    uint64_t batches = 0;
    uint64_t max_node_edges = 0;
    std::cout << "[LOAD] distribution node_edges=";
    for (size_t node = 0; node < node_load_.size(); ++node) {
      batches += node_load_[node].batches;
      max_node_edges = std::max(max_node_edges, node_load_[node].edges);
      if (node) std::cout << ',';
      std::cout << node << ':' << node_load_[node].edges;
    }
    const double imbalance =
        scan.edge_count > 0
            ? max_node_edges / (static_cast<double>(scan.edge_count) / stubs_.size())
            : 0;
    std::cout << " imbalance=" << imbalance << std::endl;
    if (FLAGS_verbose) {
      for (size_t node = 0; node < node_load_.size(); ++node) {
        const double seconds = node_load_[node].rpc_time_us / 1000000.0;
        std::cout << "[DETAIL][LOAD] node=" << node
                  << " edges=" << node_load_[node].edges
                  << " batches=" << node_load_[node].batches
                  << " rpc_s=" << seconds
                  << " edge_qps="
                  << (seconds > 0 ? node_load_[node].edges / seconds : 0)
                  << std::endl;
      }
    }
    std::cout << "[LOAD] timing scan_s=" << scan_seconds
              << " placement_s=" << placement_seconds
              << " ingest_s=" << load_seconds
              << " total_s="
              << (scan_seconds + placement_seconds + load_seconds)
              << " ingest_qps_edges_s="
              << (load_seconds > 0 ? scan.edge_count / load_seconds : 0)
              << " rpc_qps=" << (load_seconds > 0 ? batches / load_seconds : 0)
              << std::endl;
    const bool metrics_ok =
        !dynamic_mode || PrintMigrationMetrics(scan.edge_count);
    std::cout << "[LOAD] status=" << (metrics_ok ? "PASS" : "FAIL")
              << " inserted_edges=" << scan.edge_count
              << " expected_edges=" << scan.edge_count
              << " max_vertex_id=" << max_vertex
              << std::endl;
    return metrics_ok;
  }

  bool ReadLocal(size_t node, uint64_t vertex,
                 std::vector<std::pair<uint64_t, std::string>>* neighbors) {
    GetNeighborsRequest request;
    FillMeta(request.mutable_meta());
    request.set_vertex_id(vertex);
    const PlacementInfo* placement = router_.Find(vertex);
    if (placement != nullptr && placement->state == RouterPlacementState::kSplit) {
      request.set_expected_placement_epoch(placement->placement_epoch);
    }
    if (!snapshot_sequences_.empty()) {
      request.set_use_snapshot(true);
      request.set_snapshot_sequence(snapshot_sequences_[node]);
    }
    grpc::ClientContext context;
    SetDeadline(&context);
    auto reader = stubs_[node]->GetNeighbors(&context, request);
    GetNeighborsResponse response;
    std::string error;
    bool success = true;
    while (reader->Read(&response)) {
      success = success && response.success();
      if (!response.error_message().empty()) error = response.error_message();
      for (const auto& neighbor : response.neighbors()) {
        neighbors->emplace_back(neighbor.dst_id(), neighbor.property());
      }
    }
    const grpc::Status status = reader->Finish();
    if (!status.ok() || !success) {
      PrintRpcError("query shard", node, status, error);
      return false;
    }
    return true;
  }

  bool ReadVertex(uint64_t vertex,
                  std::vector<std::pair<uint64_t, std::string>>* neighbors) {
    const auto members = router_.ReadNodes(vertex);
    if (members.size() == 1) {
      return ReadLocal(members.front(), vertex, neighbors);
    }
    std::vector<std::vector<std::pair<uint64_t, std::string>>> shards(members.size());
    std::vector<std::future<bool>> futures;
    for (size_t i = 0; i < members.size(); ++i) {
      futures.emplace_back(std::async(std::launch::async, [&, i]() {
        return ReadLocal(members[i], vertex, &shards[i]);
      }));
    }
    for (auto& future : futures) if (!future.get()) return false;
    for (auto& shard : shards) {
      neighbors->insert(neighbors->end(), std::make_move_iterator(shard.begin()),
                        std::make_move_iterator(shard.end()));
    }
    return true;
  }

  bool Query(uint64_t vertex) {
    if (!FetchPlacements()) return false;
    std::vector<std::pair<uint64_t, std::string>> neighbors;
    if (!ReadVertex(vertex, &neighbors)) return false;
    std::sort(neighbors.begin(), neighbors.end());
    const auto members = router_.ReadNodes(vertex);
    std::cout << "[QUERY] vertex=" << vertex << " owner=" << router_.Home(vertex);
    const PlacementInfo* placement = router_.Find(vertex);
    if (placement != nullptr) {
      const char* state = placement->state == RouterPlacementState::kSplit
                              ? "SPLIT"
                              : placement->state == RouterPlacementState::kMigrating
                                    ? "MIGRATING"
                                    : placement->state == RouterPlacementState::kPromoting
                                          ? "PROMOTING"
                                          : placement->state == RouterPlacementState::kAborted
                                                ? "ABORTED" : "NORMAL";
      std::cout << " state=" << state
                << " placement_epoch=" << placement->placement_epoch
                << " virtual_shards=" << placement->virtual_shard_count;
    } else {
      std::cout << " state=NORMAL";
    }
    if (members.size() > 1) {
      std::cout << " members=";
      for (size_t i = 0; i < members.size(); ++i) {
        if (i) std::cout << ',';
        std::cout << members[i];
      }
    }
    std::cout << " neighbor_count=" << neighbors.size() << std::endl;
    for (const auto& neighbor : neighbors) {
      std::cout << vertex << '\t' << neighbor.first << '\t' << neighbor.second << std::endl;
    }
    return true;
  }

  bool CheckpointAll() {
    std::vector<uint64_t> sequences(stubs_.size(), 0);
    std::vector<uint64_t> placement_epochs(stubs_.size(), 0);
    std::vector<std::future<bool>> futures;
    futures.reserve(stubs_.size());
    for (size_t node = 0; node < stubs_.size(); ++node) {
      futures.emplace_back(std::async(std::launch::async, [&, node]() {
        OnlineCheckpointRequest request;
        FillMeta(request.mutable_meta());
        OnlineCheckpointResponse response;
        grpc::ClientContext context;
        SetDeadline(&context);
        const grpc::Status status =
            stubs_[node]->OnlineCheckpoint(&context, request, &response);
        if (!status.ok() || !response.success()) {
          PrintRpcError("online checkpoint", node, status,
                        response.error_message());
          return false;
        }
        sequences[node] = response.snapshot_sequence();
        placement_epochs[node] = response.placement_epoch();
        return response.node_id() == node;
      }));
    }
    for (auto& future : futures) {
      if (!future.get()) return false;
    }
    if (!std::all_of(placement_epochs.begin(), placement_epochs.end(),
                     [&](uint64_t epoch) {
                       return epoch == placement_epochs.front();
                     })) {
      std::cerr << "checkpoint nodes observed different placement epochs"
                << std::endl;
      return false;
    }
    std::cout << "[CHECKPOINT] status=PASS snapshot_sequences=";
    for (size_t node = 0; node < sequences.size(); ++node) {
      if (node) std::cout << ',';
      std::cout << sequences[node];
    }
    std::cout << " placement_epoch=" << placement_epochs.front() << std::endl;
    return true;
  }

  bool BatchReadLocal(
      size_t node, const std::vector<uint64_t>& vertices,
      std::unordered_map<uint64_t,
          std::vector<std::pair<uint64_t, std::string>>>* neighbors) {
    BatchGetNeighborsRequest request;
    FillMeta(request.mutable_meta());
    if (!snapshot_sequences_.empty()) {
      request.set_use_snapshot(true);
      request.set_snapshot_sequence(snapshot_sequences_[node]);
    }
    for (uint64_t vertex : vertices) {
      auto* item = request.add_vertices();
      item->set_vertex_id(vertex);
      const PlacementInfo* placement = router_.Find(vertex);
      if (placement != nullptr &&
          placement->state == RouterPlacementState::kSplit) {
        item->set_expected_placement_epoch(placement->placement_epoch);
      }
    }
    grpc::ClientContext context;
    SetDeadline(&context);
    auto reader = stubs_[node]->BatchGetNeighbors(&context, request);
    BatchGetNeighborsResponse response;
    std::string error;
    bool success = true;
    while (reader->Read(&response)) {
      success = success && response.success();
      if (!response.error_message().empty()) error = response.error_message();
      auto& output = (*neighbors)[response.vertex_id()];
      for (const auto& neighbor : response.neighbors()) {
        output.emplace_back(neighbor.dst_id(), neighbor.property());
      }
    }
    const grpc::Status status = reader->Finish();
    if (!status.ok() || !success) {
      PrintRpcError("batch query", node, status, error);
      return false;
    }
    return true;
  }

  bool BatchQuery(const std::vector<uint64_t>& vertices) {
    if (vertices.empty() || !FetchPlacements()) return false;
    std::vector<std::vector<uint64_t>> by_node(stubs_.size());
    for (uint64_t vertex : vertices) {
      for (uint32_t node : router_.ReadNodes(vertex)) {
        by_node[node].push_back(vertex);
      }
    }
    using ResultMap = std::unordered_map<
        uint64_t, std::vector<std::pair<uint64_t, std::string>>>;
    std::vector<ResultMap> node_results(stubs_.size());
    std::vector<std::future<bool>> futures;
    for (size_t node = 0; node < stubs_.size(); ++node) {
      if (by_node[node].empty()) continue;
      futures.emplace_back(std::async(std::launch::async, [&, node]() {
        return BatchReadLocal(node, by_node[node], &node_results[node]);
      }));
    }
    for (auto& future : futures) {
      if (!future.get()) return false;
    }
    ResultMap merged;
    for (auto& result : node_results) {
      for (auto& entry : result) {
        auto& output = merged[entry.first];
        output.insert(output.end(),
                      std::make_move_iterator(entry.second.begin()),
                      std::make_move_iterator(entry.second.end()));
      }
    }
    for (uint64_t vertex : vertices) {
      auto& output = merged[vertex];
      std::sort(output.begin(), output.end());
      std::cout << "[BATCH_QUERY] vertex=" << vertex
                << " neighbor_count=" << output.size() << std::endl;
      for (const auto& neighbor : output) {
        std::cout << vertex << '\t' << neighbor.first << '\t'
                  << neighbor.second << std::endl;
      }
    }
    return true;
  }

  bool BenchmarkRead(const std::string& path) {
    std::vector<uint64_t> sources;
    const char* source_mode = "dataset";
    if (FLAGS_read_src_filter) {
      if (FLAGS_read_src_begin > FLAGS_read_src_end) {
        std::cerr << "--read_src_begin must not exceed --read_src_end"
                  << std::endl;
        return false;
      }
      source_mode = "range";
      for (uint64_t vertex = FLAGS_read_src_begin;; ++vertex) {
        sources.push_back(vertex);
        if (vertex == FLAGS_read_src_end) break;
      }
    } else {
      InputFormat format;
      if (!ResolveInputFormat(path, &format)) return false;
      InputScan scan;
      if (!ScanInput(path, format, &scan)) return false;
      for (uint64_t v = 0; v < scan.out_degrees.size(); ++v) {
        if (scan.out_degrees[static_cast<size_t>(v)] != 0) {
          sources.push_back(v);
        }
      }
    }
    if (sources.empty() || !FetchPlacements()) return false;
    std::mt19937_64 random(FLAGS_read_seed);
    std::shuffle(sources.begin(), sources.end(), random);
    for (uint64_t i = 0; i < FLAGS_read_warmup_queries; ++i) {
      std::vector<std::pair<uint64_t, std::string>> out;
      if (!ReadVertex(sources[static_cast<size_t>(i % sources.size())], &out)) return false;
    }
    std::vector<uint64_t> latencies;
    uint64_t edges = 0;
    const auto start = std::chrono::steady_clock::now();
    for (uint64_t i = 0; i < FLAGS_read_queries; ++i) {
      std::vector<std::pair<uint64_t, std::string>> out;
      const auto one = std::chrono::steady_clock::now();
      if (!ReadVertex(sources[static_cast<size_t>(i % sources.size())], &out)) return false;
      latencies.push_back(static_cast<uint64_t>(
          std::chrono::duration_cast<std::chrono::microseconds>(
              std::chrono::steady_clock::now() - one).count()));
      edges += out.size();
    }
    const double seconds = std::chrono::duration<double>(
        std::chrono::steady_clock::now() - start).count();
    std::sort(latencies.begin(), latencies.end());
    auto percentile = [&](double fraction) {
      if (latencies.empty()) return uint64_t{0};
      size_t index = static_cast<size_t>(std::ceil(fraction * latencies.size()));
      index = index == 0 ? 0 : index - 1;
      return latencies[std::min(index, latencies.size() - 1)];
    };
    std::cout << "[READ] status=PASS queries=" << FLAGS_read_queries
              << " returned_edges=" << edges << " seconds=" << seconds
              << " qps=" << (seconds > 0 ? FLAGS_read_queries / seconds : 0)
              << " scanned_edges_s=" << (seconds > 0 ? edges / seconds : 0)
              << " p50_us=" << percentile(0.50)
              << " p95_us=" << percentile(0.95)
              << " p99_us=" << percentile(0.99)
              << " source_mode=" << source_mode;
    if (FLAGS_read_src_filter) {
      std::cout << " source_begin=" << FLAGS_read_src_begin
                << " source_end=" << FLAGS_read_src_end;
    }
    std::cout << std::endl;
    return true;
  }

  bool StatsAll() {
    bool ok = true;
    uint64_t total_edges = 0, total_bytes = 0, total_split_edges = 0;
    uint64_t total_split_registrations = 0, total_write_rpcs = 0;
    uint64_t total_write_rpc_time_us = 0, total_neighbor_rpcs = 0;
    uint64_t total_neighbor_edges = 0, total_neighbor_rpc_time_us = 0;
    uint64_t total_migrating_edges = 0, total_pending_edges = 0;
    uint64_t total_virtual_shards = 0, total_snapshot_edges = 0;
    uint64_t total_delta_edges = 0;
    uint64_t total_background_flushes = 0;
    uint64_t total_background_flush_time_us = 0;
    uint64_t total_background_compactions = 0;
    uint64_t total_background_compaction_time_us = 0;
    uint64_t max_delta_chain = 0, total_current_deltas = 0;
    uint64_t total_seal_wait_background_time_us = 0;
    uint64_t total_seal_tail_flush_time_us = 0;
    uint64_t total_seal_delta_compaction_time_us = 0;
    uint64_t total_seal_release_memory_time_us = 0;
    uint64_t vertices_per_node = 0;
    size_t sealed_nodes = 0;
    std::vector<uint64_t> node_edges(stubs_.size(), 0);
    std::vector<uint64_t> node_split_edges(stubs_.size(), 0);
    for (size_t i = 0; i < stubs_.size(); ++i) {
      NodeStatsRequest request;
      FillMeta(request.mutable_meta());
      NodeStatsResponse response;
      grpc::ClientContext context;
      SetDeadline(&context);
      const grpc::Status status = stubs_[i]->GetNodeStats(&context, request, &response);
      if (!status.ok() || !response.success()) {
        PrintRpcError("stats", i, status, response.error_message());
        ok = false;
        continue;
      }
      if (i == 0) vertices_per_node = response.initialized_vertices();
      total_edges += response.written_edges_since_start();
      total_bytes += response.database_bytes();
      total_split_edges += response.split_edges_since_start();
      total_split_registrations += response.split_vertex_count();
      total_write_rpcs += response.write_rpc_count();
      total_write_rpc_time_us += response.write_rpc_time_us();
      total_neighbor_rpcs += response.neighbor_rpc_count();
      total_neighbor_edges += response.neighbor_edges_returned();
      total_neighbor_rpc_time_us += response.neighbor_rpc_time_us();
      total_migrating_edges += response.migrating_edges();
      total_pending_edges += response.pending_write_edges();
      total_virtual_shards += response.virtual_shard_count();
      total_snapshot_edges += response.migration_snapshot_edges();
      total_delta_edges += response.migration_delta_edges();
      total_background_flushes += response.background_flush_count();
      total_background_flush_time_us += response.background_flush_time_us();
      total_background_compactions +=
          response.background_compaction_count();
      total_background_compaction_time_us +=
          response.background_compaction_time_us();
      max_delta_chain = std::max(max_delta_chain, response.max_delta_chain());
      total_current_deltas += response.current_delta_count();
      total_seal_wait_background_time_us +=
          response.seal_wait_background_time_us();
      total_seal_tail_flush_time_us +=
          response.seal_tail_flush_time_us();
      total_seal_delta_compaction_time_us +=
          response.seal_delta_compaction_time_us();
      total_seal_release_memory_time_us +=
          response.seal_release_memory_time_us();
      if (response.sealed()) ++sealed_nodes;
      node_edges[i] = response.written_edges_since_start();
      node_split_edges[i] = response.split_edges_since_start();
      if (FLAGS_verbose) {
        std::cout << "[DETAIL][STATS] node=" << response.node_id()
                  << " vertices=" << response.initialized_vertices()
                  << " edges=" << response.written_edges_since_start()
                  << " split_edges=" << response.split_edges_since_start()
                  << " split_vertex_registrations="
                  << response.split_vertex_count()
                  << " write_rpcs=" << response.write_rpc_count()
                  << " write_rpc_time_us=" << response.write_rpc_time_us()
                  << " read_rpcs=" << response.neighbor_rpc_count()
                  << " returned_edges=" << response.neighbor_edges_returned()
                  << " read_rpc_time_us=" << response.neighbor_rpc_time_us()
                  << " database_bytes=" << response.database_bytes()
                  << " migrating_edges=" << response.migrating_edges()
                  << " pending_edges=" << response.pending_write_edges()
                  << " virtual_shards=" << response.virtual_shard_count()
                  << " migration_snapshot_edges="
                  << response.migration_snapshot_edges()
                  << " migration_delta_edges="
                  << response.migration_delta_edges()
                  << " background_flushes="
                  << response.background_flush_count()
                  << " background_flush_time_s="
                  << response.background_flush_time_us() / 1000000.0
                  << " background_compactions="
                  << response.background_compaction_count()
                  << " background_compaction_time_s="
                  << response.background_compaction_time_us() / 1000000.0
                  << " max_delta_chain=" << response.max_delta_chain()
                  << " current_deltas=" << response.current_delta_count()
                  << " seal_wait_background_s="
                  << response.seal_wait_background_time_us() / 1000000.0
                  << " seal_tail_flush_s="
                  << response.seal_tail_flush_time_us() / 1000000.0
                  << " seal_delta_compaction_s="
                  << response.seal_delta_compaction_time_us() / 1000000.0
                  << " seal_release_memory_s="
                  << response.seal_release_memory_time_us() / 1000000.0
                  << " sealed=" << response.sealed() << std::endl;
      }
    }
    std::cout << "[STATS] node_edges=";
    for (size_t i = 0; i < node_edges.size(); ++i) {
      if (i) std::cout << ',';
      std::cout << i << ':' << node_edges[i];
    }
    std::cout << " node_split_edges=";
    for (size_t i = 0; i < node_split_edges.size(); ++i) {
      if (i) std::cout << ',';
      std::cout << i << ':' << node_split_edges[i];
    }
    std::cout << std::endl;
    std::cout << "[STATS] status=" << (ok ? "PASS" : "FAIL")
              << " nodes=" << stubs_.size()
              << " vertices_per_node=" << vertices_per_node
              << " edges=" << total_edges
              << " split_edges=" << total_split_edges
              << " split_vertex_registrations=" << total_split_registrations
              << " write_rpcs=" << total_write_rpcs
              << " write_rpc_time_s=" << total_write_rpc_time_us / 1000000.0
              << " read_rpcs=" << total_neighbor_rpcs
              << " returned_edges=" << total_neighbor_edges
              << " read_rpc_time_s=" << total_neighbor_rpc_time_us / 1000000.0
              << " storage_mib=" << total_bytes / (1024.0 * 1024.0)
              << " migrating_edges=" << total_migrating_edges
              << " pending_edges=" << total_pending_edges
              << " virtual_shards=" << total_virtual_shards
              << " migration_snapshot_edges=" << total_snapshot_edges
              << " migration_delta_edges=" << total_delta_edges
              << " background_flushes=" << total_background_flushes
              << " background_flush_time_s="
              << total_background_flush_time_us / 1000000.0
              << " background_compactions=" << total_background_compactions
              << " background_compaction_time_s="
              << total_background_compaction_time_us / 1000000.0
              << " max_delta_chain=" << max_delta_chain
              << " current_deltas=" << total_current_deltas
              << " seal_wait_background_s="
              << total_seal_wait_background_time_us / 1000000.0
              << " seal_tail_flush_s="
              << total_seal_tail_flush_time_us / 1000000.0
              << " seal_delta_compaction_s="
              << total_seal_delta_compaction_time_us / 1000000.0
              << " seal_release_memory_s="
              << total_seal_release_memory_time_us / 1000000.0
              << " sealed_nodes=" << sealed_nodes << '/' << stubs_.size()
              << std::endl;
    return ok;
  }

  bool SealAll() {
    const auto wait_deadline = std::chrono::steady_clock::now() +
        std::chrono::milliseconds(FLAGS_rpc_timeout_ms);
    while (true) {
      if (!FetchPlacements()) return false;
      size_t in_progress = 0;
      for (const auto& entry : router_.placements()) {
        if (entry.second.state == RouterPlacementState::kPromoting ||
            entry.second.state == RouterPlacementState::kMigrating) {
          ++in_progress;
        }
      }
      if (in_progress == 0) break;
      if (std::chrono::steady_clock::now() >= wait_deadline) {
        std::cerr << "timed out waiting for " << in_progress
                  << " vertex migrations before Seal" << std::endl;
        return false;
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }
    bool ok = true;
    size_t sealed = 0;
    for (size_t i = 0; i < stubs_.size(); ++i) {
      SealRequest request;
      FillMeta(request.mutable_meta());
      SealResponse response;
      grpc::ClientContext context;
      SetDeadline(&context);
      const grpc::Status status = stubs_[i]->Seal(&context, request, &response);
      if (!status.ok() || !response.success()) {
        PrintRpcError("seal", i, status, response.error_message());
        ok = false;
      } else {
        ++sealed;
        if (FLAGS_verbose) {
          std::cout << "[DETAIL][SEAL] node=" << i << " status=PASS"
                    << std::endl;
        }
      }
    }
    std::cout << "[SEAL] status=" << (ok ? "PASS" : "FAIL")
              << " sealed_nodes=" << sealed << '/' << stubs_.size()
              << std::endl;
    return ok;
  }

 private:
  void FillMeta(RequestMeta* meta) {
    meta->set_request_id(next_request_id_.fetch_add(1));
    meta->set_cluster_epoch(FLAGS_placement_epoch);
  }
  void SetDeadline(grpc::ClientContext* context) const {
    context->set_deadline(std::chrono::system_clock::now() +
                          std::chrono::milliseconds(FLAGS_rpc_timeout_ms));
  }
  void PrintRpcError(const std::string& operation, size_t node,
                     const grpc::Status& status, const std::string& error) const {
    std::cerr << operation << " failed node=" << node
              << " address=" << addresses_[node]
              << " grpc_code=" << status.error_code()
              << " grpc_error=" << status.error_message()
              << " response_error=" << error << std::endl;
  }

  std::vector<std::string> addresses_;
  std::vector<std::unique_ptr<LsmgStorageService::Stub>> stubs_;
  PlacementRouter router_;
  std::vector<ClientNodeLoad> node_load_;
  std::mutex node_load_mu_;
  PlacementPolicy placement_policy_;
  std::vector<NodeLoadSnapshot> placement_loads_;
  std::unordered_map<uint64_t, std::unique_ptr<DynamicVertex>> dynamic_vertices_;
  std::deque<DynamicVertex*> migration_queue_;
  std::deque<DynamicVertex*> running_migrations_;
  std::atomic<bool> migration_failed_{false};
  std::atomic<uint64_t> next_placement_epoch_{1};
  MigrationMetrics migration_metrics_;
  std::mutex migration_metrics_mu_;
  std::vector<uint64_t> baseline_node_edges_;
  std::vector<uint64_t> final_owner_edges_;
  std::mutex logical_load_mu_;
  uint64_t normal_direct_edges_ = 0;
  uint64_t prepromotion_home_edges_ = 0;
  uint64_t postsplit_direct_edges_ = 0;
  std::atomic<uint64_t> next_request_id_{1};
  std::vector<uint64_t> snapshot_sequences_;
  bool snapshot_sequences_valid_ = true;
};

}  // namespace

int main(int argc, char** argv) {
  google::ParseCommandLineFlags(&argc, &argv, true);
  if (FLAGS_placement == "balanced") {
    std::cerr << "warning: --placement=balanced is deprecated; using static"
              << std::endl;
    FLAGS_placement = "static";
  }
  if (FLAGS_placement != "baseline" && FLAGS_placement != "static" &&
      FLAGS_placement != "dynamic") {
    std::cerr << "--placement must be baseline, static, or dynamic" << std::endl;
    return 2;
  }
  const auto addresses = SplitAddresses(FLAGS_nodes);
  const bool loading = FLAGS_operation == "load";
  if (addresses.empty() ||
      (loading &&
       (FLAGS_batch_size == 0 || FLAGS_max_inflight_batches_per_node == 0 ||
        (FLAGS_placement == "static" && FLAGS_target_edges_per_shard == 0) ||
        (FLAGS_placement != "baseline" &&
       (FLAGS_virtual_shard_count == 0 || FLAGS_min_subring_nodes == 0 ||
        FLAGS_min_subring_nodes > addresses.size() ||
        FLAGS_min_subring_nodes > FLAGS_virtual_shard_count ||
        (FLAGS_max_subring_nodes != 0 &&
         (FLAGS_max_subring_nodes < FLAGS_min_subring_nodes ||
          FLAGS_max_subring_nodes > addresses.size())))) ||
        (FLAGS_placement == "dynamic" &&
         (FLAGS_promotion_threshold == 0 ||
          FLAGS_target_edges_per_subring_node == 0 ||
          FLAGS_migration_batch_size == 0 ||
          FLAGS_max_migration_workers == 0))))) {
    std::cerr << "invalid nodes or zero batch/shard size" << std::endl;
    return 2;
  }
  ClusterClient client(addresses);
  if (!client.SnapshotConfigurationValid()) {
    std::cerr << "--snapshot_sequences must contain exactly one uint64 per "
                 "storage node" << std::endl;
    return 2;
  }
  bool ok = false;
  if (FLAGS_operation == "inspect" && !FLAGS_input.empty())
    ok = client.InspectInput(FLAGS_input);
  else if (FLAGS_operation == "health") ok = client.HealthAll();
  else if (FLAGS_operation == "load" && !FLAGS_input.empty())
    ok = client.Load(FLAGS_input, FLAGS_max_vertex_id, FLAGS_batch_size);
  else if (FLAGS_operation == "query") ok = client.Query(FLAGS_query_vertex);
  else if (FLAGS_operation == "batch_query") {
    std::vector<uint64_t> vertices;
    if (!ParseUint64List(FLAGS_query_vertices, &vertices) ||
        vertices.empty()) {
      std::cerr << "--batch_query requires valid --query_vertices" << std::endl;
      return 2;
    }
    ok = client.BatchQuery(vertices);
  }
  else if (FLAGS_operation == "benchmark_read" &&
           (!FLAGS_input.empty() || FLAGS_read_src_filter))
    ok = client.BenchmarkRead(FLAGS_input);
  else if (FLAGS_operation == "stats") ok = client.StatsAll();
  else if (FLAGS_operation == "checkpoint") ok = client.CheckpointAll();
  else if (FLAGS_operation == "seal") ok = client.SealAll();
  else {
    std::cerr << "unknown operation or missing --input: " << FLAGS_operation << std::endl;
    return 2;
  }
  return ok ? 0 : 1;
}
