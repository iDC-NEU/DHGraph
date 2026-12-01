#include <algorithm>
#include <chrono>
#include <cstdint>
#include <filesystem>
#include <iostream>
#include <stdexcept>
#include <string>
#include <unordered_set>
#include <vector>

#include <gflags/gflags.h>

#include "core/LSMGraph.h"
#include "core/DataStructs.h"
#include "core/config.h"
#include "core/flags.h"

namespace {

bool HasExactly(const std::vector<lsmgraph::Edge>& edges,
                uint64_t expected) {
  std::unordered_set<lsmgraph::VertexId_t> destinations;
  destinations.reserve(edges.size());
  for (const auto& edge : edges) {
    destinations.insert(edge.destination());
  }
  return edges.size() == expected && destinations.size() == expected;
}

}  // namespace

int main(int argc, char** argv) {
  google::ParseCommandLineFlags(&argc, &argv, true);

  constexpr lsmgraph::VertexId_t kMaxVertices = 100000;
  constexpr lsmgraph::VertexId_t kTarget = 90000;
  constexpr uint64_t kPrePromotionEdges = 50;
  constexpr uint64_t kTargetEdges = 1000;
  const uint64_t memtable_capacity =
      (MAX_TABLE_SIZE - lsmgraph::HEADER_SIZE - SST_CAPACITY_RESERVE) /
      sizeof(lsmgraph::EdgeBody_t);
  if (memtable_capacity <= kPrePromotionEdges) {
    std::cerr << "[TEST] invalid MemTable capacity=" << memtable_capacity
              << std::endl;
    return 1;
  }

  const auto nonce = std::chrono::steady_clock::now()
                         .time_since_epoch().count();
  const std::filesystem::path data_path =
      std::filesystem::temp_directory_path() /
      ("lsmg_snapshot_visibility_" + std::to_string(nonce));
  std::filesystem::create_directories(data_path);

  FLAGS_LOAD_OLD_DATA = false;
  FLAGS_support_mulversion = true;
  FLAGS_large_vertex = static_cast<uint32_t>(kPrePromotionEdges);
  FLAGS_memtable_num = 2;
  FLAGS_thread_num = 1;
  FLAGS_release_write_memory = false;
  FLAGS_db_path = data_path.string();
  FLAGS_mmap_path = (data_path / "block.mmap").string();

  lsmgraph::LSMGraph* graph = nullptr;
  int result = 0;
  try {
    lsmgraph::LSMGraph::open(data_path.string(), kMaxVertices, &graph);
    for (lsmgraph::VertexId_t vertex = 0; vertex < kMaxVertices; ++vertex) {
      const lsmgraph::VertexId_t created = graph->new_vertex();
      if (created != vertex) {
        throw std::runtime_error("non-contiguous vertex initialization");
      }
    }

    // Keep every filler vertex below the local large-vertex threshold so all
    // filler edges consume the regular MemTable.  Leave exactly 50 slots for
    // the target; its threshold-crossing write fills the table and starts an
    // asynchronous flush.
    uint64_t filler_left = memtable_capacity - kPrePromotionEdges;
    lsmgraph::VertexId_t src = 0;
    while (filler_left != 0) {
      if (src == kTarget) ++src;
      const uint64_t degree = std::min<uint64_t>(
          kPrePromotionEdges - 1, filler_left);
      for (uint64_t i = 0; i < degree; ++i) {
        const lsmgraph::VertexId_t dst =
            static_cast<lsmgraph::VertexId_t>((src + i + 1) % kMaxVertices);
        graph->put_edge(src, dst, "0");
      }
      filler_left -= degree;
      ++src;
    }

    for (uint64_t dst = 0; dst < kPrePromotionEdges; ++dst) {
      graph->put_edge(kTarget, dst, "0");
    }

    std::vector<lsmgraph::Edge> snapshot;
    graph->get_edges(kTarget, snapshot);
    if (!HasExactly(snapshot, kPrePromotionEdges)) {
      std::cerr << "[TEST] snapshot during flush expected="
                << kPrePromotionEdges << " actual=" << snapshot.size()
                << std::endl;
      result = 1;
    }

    for (uint64_t dst = kPrePromotionEdges; dst < kTargetEdges; ++dst) {
      graph->put_edge(kTarget, dst, "0");
    }
    graph->WaitForBackgroundFlush();
    snapshot.clear();
    graph->get_edges(kTarget, snapshot);
    if (!HasExactly(snapshot, kTargetEdges)) {
      std::cerr << "[TEST] snapshot after flush expected=" << kTargetEdges
                << " actual=" << snapshot.size() << std::endl;
      result = 1;
    }

    graph->ForceCompactL0();
    snapshot.clear();
    graph->get_edges(kTarget, snapshot);
    if (!HasExactly(snapshot, kTargetEdges)) {
      std::cerr << "[TEST] snapshot after L0 compaction expected="
                << kTargetEdges << " actual=" << snapshot.size()
                << std::endl;
      result = 1;
    }
  } catch (const std::exception& error) {
    std::cerr << "[TEST] exception=" << error.what() << std::endl;
    result = 1;
  }

  delete graph;
  std::error_code cleanup_error;
  std::filesystem::remove_all(data_path, cleanup_error);
  if (cleanup_error) {
    std::cerr << "[TEST] cleanup warning=" << cleanup_error.message()
              << std::endl;
  }
  google::ShutDownCommandLineFlags();

  std::cout << "[TEST] snapshot visibility status="
            << (result == 0 ? "PASS" : "FAIL") << std::endl;
  return result;
}
