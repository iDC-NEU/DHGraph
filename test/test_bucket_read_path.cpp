// Regression for large-vertex bucket reads: per-src bucket membership, the
// dst-disjoint dedup fast path, and the read-driven bucket compaction trigger.
#include <chrono>
#include <filesystem>
#include <iostream>
#include <map>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include <gflags/gflags.h>

#include "core/LSMGraph.h"
#include "core/bucket.h"
#include "core/flags.h"

namespace {

using Adjacency = std::map<lsmgraph::VertexId_t, std::string>;

constexpr lsmgraph::VertexId_t kVertexCount = 4096;
constexpr lsmgraph::VertexId_t kHub = 7;
constexpr int kRounds = 6;
constexpr int kEdgesPerRound = 300;

// First difference between two adjacencies, for failure messages.
std::string FirstDiff(const Adjacency& seen, const Adjacency& expected) {
  auto a = seen.begin();
  auto b = expected.begin();
  for (; a != seen.end() && b != expected.end(); ++a, ++b) {
    if (a->first != b->first) {
      return " first dst differs: got " + std::to_string(a->first) +
             ", expected " + std::to_string(b->first);
    }
    if (a->second != b->second) {
      return " dst " + std::to_string(a->first) + " property got '" +
             a->second + "', expected '" + b->second + "'";
    }
  }
  if (a != seen.end()) return " extra dst " + std::to_string(a->first);
  if (b != expected.end()) return " missing dst " + std::to_string(b->first);
  return "";
}

// Iterator read at `sequence`: dst strictly ascending, newest visible version.
void CheckIterator(lsmgraph::LSMGraph* graph, lsmgraph::SequenceNumber_t sequence,
                   const Adjacency& expected, const std::string& label) {
  Adjacency seen;
  bool first = true;
  lsmgraph::VertexId_t previous = 0;
  for (auto it = graph->get_edges(kHub, sequence); it.valid(); it.next()) {
    if (it.marker()) continue;
    const lsmgraph::VertexId_t dst = it.dst_id();
    if (!first && dst <= previous) {
      throw std::runtime_error(label + ": iterator dst not strictly ascending");
    }
    first = false;
    previous = dst;
    const auto property = it.edge_data();
    seen.emplace(dst, std::string(property.data(), property.size()));
  }
  if (seen != expected) {
    throw std::runtime_error(label + ": iterator adjacency mismatch (got " +
                             std::to_string(seen.size()) + ", expected " +
                             std::to_string(expected.size()) + ")" +
                             FirstDiff(seen, expected));
  }
}

void CheckVector(lsmgraph::LSMGraph* graph, const Adjacency& expected,
                 const std::string& label) {
  std::vector<lsmgraph::Edge> edges;
  graph->get_edges(kHub, edges);
  Adjacency seen;
  for (const auto& edge : edges) {
    if (edge.marker()) continue;
    if (!seen.emplace(edge.destination(), std::string(edge.property())).second) {
      throw std::runtime_error(label + ": vector adjacency has duplicate dst");
    }
  }
  if (seen != expected) {
    throw std::runtime_error(label + ": vector adjacency mismatch (got " +
                             std::to_string(seen.size()) + ", expected " +
                             std::to_string(expected.size()) + ")" +
                             FirstDiff(seen, expected));
  }
}

int Run() {
  const auto nonce = std::chrono::steady_clock::now().time_since_epoch().count();
  const std::filesystem::path data_path =
      std::filesystem::temp_directory_path() /
      ("lsmg_bucket_read_path_" + std::to_string(nonce));
  std::filesystem::create_directories(data_path);

  FLAGS_LOAD_OLD_DATA = false;
  FLAGS_support_mulversion = true;
  FLAGS_OPEN_SSTDATA_CACHE = true;
  FLAGS_release_write_memory = false;
  FLAGS_large_vertex = 64;
  FLAGS_bucket_count = 8;
  FLAGS_bucket_buffer_capacity = 1 << 20;   // flush only at checkpoints
  FLAGS_bucket_delta_threshold = 100000;    // keep delta chains fragmented
  FLAGS_bucket_compaction_interval_ms = 10;
  FLAGS_bucket_read_compaction = false;
  FLAGS_db_path = data_path.string();
  FLAGS_mmap_path = (data_path / "block.mmap").string();

  lsmgraph::LSMGraph* graph = nullptr;
  int result = 0;
  try {
    lsmgraph::LSMGraph::open(data_path.string(), kVertexCount, &graph);
    for (lsmgraph::VertexId_t vertex = 0; vertex < kVertexCount; ++vertex) {
      if (graph->new_vertex() != vertex) {
        throw std::runtime_error("non-contiguous vertex initialization");
      }
    }

    // Promotion edges stay in the LSM until consolidation.
    Adjacency expected;
    for (lsmgraph::VertexId_t dst = 10; dst < 10 + 2 * FLAGS_large_vertex; ++dst) {
      const std::string property = "lsm-" + std::to_string(dst);
      graph->put_edge(kHub, dst, property);
      expected[dst] = property;
    }

    // Each round touches every bucket and overwrites earlier dsts; each
    // checkpoint flushes one more delta into every bucket.
    std::vector<lsmgraph::SequenceNumber_t> cuts;
    std::vector<Adjacency> expected_at_cut;
    for (int round = 0; round < kRounds; ++round) {
      for (int i = 0; i < kEdgesPerRound; ++i) {
        const lsmgraph::VertexId_t dst =
            300 + static_cast<lsmgraph::VertexId_t>((i * 37 + round * 11) % 3700);
        const std::string property =
            "r" + std::to_string(round) + "-" + std::to_string(dst);
        graph->put_edge(kHub, dst, property);
        expected[dst] = property;
      }
      cuts.push_back(graph->OnlineCheckpoint());
      expected_at_cut.push_back(expected);
    }

    // Unflushed overwrites stay in the bucket buffers and must win over the
    // older SST versions in both the iterator and the vector merge.
    for (int i = 0; i < 50; ++i) {
      const lsmgraph::VertexId_t dst =
          300 + static_cast<lsmgraph::VertexId_t>((i * 73) % 3700);
      const std::string property = "buffer-" + std::to_string(dst);
      graph->put_edge(kHub, dst, property);
      expected[dst] = property;
    }

    // Phase 1: fragmented base + delta chains, all snapshots.
    CheckIterator(graph, lsmgraph::MAX_SEQ_ID, expected, "fragmented latest");
    CheckVector(graph, expected, "fragmented latest");
    for (size_t i = 0; i < cuts.size(); ++i) {
      CheckIterator(graph, cuts[i], expected_at_cut[i],
                    "fragmented cut " + std::to_string(i));
    }

    // Phase 2: fragmented reads must trigger read-driven compaction.
    FLAGS_bucket_read_compaction = true;
    FLAGS_bucket_read_compaction_ratio = 0.5;
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(20);
    while (graph->GetMaintenanceStats().bucket_read_triggered_compactions == 0) {
      if (std::chrono::steady_clock::now() > deadline) {
        throw std::runtime_error("read-driven bucket compaction never triggered");
      }
      CheckIterator(graph, lsmgraph::MAX_SEQ_ID, expected, "read-trigger latest");
      CheckVector(graph, expected, "read-trigger latest");
    }
    FLAGS_bucket_read_compaction = false;
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
    CheckIterator(graph, lsmgraph::MAX_SEQ_ID, expected, "after read compaction");
    CheckVector(graph, expected, "after read compaction");

    // Phase 3: bucket-only reads over one file per dst bucket take the
    // disjoint fast path in dedup_and_finalize.
    graph->ConsolidateLargeVertices();
    CheckIterator(graph, lsmgraph::MAX_SEQ_ID, expected, "consolidated latest");
    // The MemTable is still live here. get_sequence() must cover every write
    // that has returned, including the hub's edges, whose sequences were
    // reserved after the MemTable's own range (it used to report only the
    // MemTable's progress, and a read at that value dropped them).
    CheckIterator(graph, graph->get_sequence(), expected, "consolidated readable sequence");
    // OnlineCheckpoint() is the cut that later writes cannot enter.
    CheckIterator(graph, graph->OnlineCheckpoint(), expected, "consolidated cut");
    CheckVector(graph, expected, "consolidated latest");

    std::cout << "[TEST] read_triggered_compactions="
              << graph->GetMaintenanceStats().bucket_read_triggered_compactions
              << " hub_degree=" << expected.size() << std::endl;
  } catch (const std::exception& error) {
    std::cerr << "[TEST] exception=" << error.what() << std::endl;
    result = 1;
  }

  delete graph;
  std::error_code cleanup_error;
  std::filesystem::remove_all(data_path, cleanup_error);
  std::cout << "[TEST] bucket read path status="
            << (result == 0 ? "PASS" : "FAIL") << std::endl;
  return result;
}

}  // namespace

int main(int argc, char** argv) {
  gflags::ParseCommandLineFlags(&argc, &argv, true);
  return Run();
}
