// Source-range bucket parts (--bucket_parts): concurrent writers, readers and
// background part merges/splits must never expose a wrong adjacency, and the
// final state must match an independent reference before and after the
// end-of-write consolidation.
#include <atomic>
#include <cstdlib>
#include <chrono>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <map>
#include <mutex>
#include <random>
#include <sstream>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include <gflags/gflags.h>

#include "core/LSMGraph.h"
#include "core/bucket.h"
#include "core/flags.h"

namespace {

using lsmgraph::VertexId_t;
using Adjacency = std::map<VertexId_t, std::string>;

constexpr VertexId_t kVertexCount = 8192;
constexpr VertexId_t kFirstHub = 100;
constexpr VertexId_t kHubs = 240;
constexpr int kWriters = 4;
constexpr int kOpsPerWriter = 30000;

std::string Property(VertexId_t src, VertexId_t dst, int version) {
  return "s" + std::to_string(src) + "d" + std::to_string(dst) + "v" + std::to_string(version);
}

bool PropertyMatches(VertexId_t src, VertexId_t dst, std::string_view property) {
  const std::string prefix = "s" + std::to_string(src) + "d" + std::to_string(dst) + "v";
  return property.size() > prefix.size() && property.compare(0, prefix.size(), prefix) == 0;
}

std::string Describe(const Adjacency& seen, const Adjacency& expected) {
  auto a = seen.begin();
  auto b = expected.begin();
  for (; a != seen.end() && b != expected.end(); ++a, ++b) {
    if (a->first != b->first)
      return "dst " + std::to_string(a->first) + " vs expected " + std::to_string(b->first);
    if (a->second != b->second)
      return "dst " + std::to_string(a->first) + " property '" + a->second + "' vs '" + b->second + "'";
  }
  if (a != seen.end()) return "extra dst " + std::to_string(a->first);
  if (b != expected.end()) return "missing dst " + std::to_string(b->first);
  return "";
}

// Structural checks that hold at any moment, also while writers run.
void CheckLive(lsmgraph::LSMGraph* graph, VertexId_t src) {
  bool first = true;
  VertexId_t previous = 0;
  for (auto it = graph->get_edges(src); it.valid(); it.next()) {
    const VertexId_t dst = it.dst_id();
    if (!first && dst <= previous)
      throw std::runtime_error("live iterator not strictly ascending for src " + std::to_string(src));
    first = false;
    previous = dst;
    if (it.marker()) continue;
    const auto property = it.edge_data();
    if (!PropertyMatches(src, dst, std::string_view(property.data(), property.size())))
      throw std::runtime_error("live iterator returned a foreign property for src " + std::to_string(src));
  }
  std::vector<lsmgraph::Edge> edges;
  graph->get_edges(src, edges);
  std::map<VertexId_t, int> seen;
  for (const auto& e : edges) {
    if (++seen[e.destination()] > 1)
      throw std::runtime_error("live vector read has a duplicate dst for src " + std::to_string(src));
    if (!e.marker() && !PropertyMatches(src, e.destination(), e.property()))
      throw std::runtime_error("live vector read returned a foreign property");
  }
}

// point_lookups: before ConsolidateLargeVertices, get_edge on a large vertex
// may still return its pre-promotion LSM copy (existing behavior, independent
// of bucket parts), so exact point lookups are checked after consolidation.
void CheckFinal(lsmgraph::LSMGraph* graph, const std::vector<Adjacency>& expected,
                const std::string& label, bool point_lookups) {
  for (VertexId_t h = 0; h < kHubs; ++h) {
    const VertexId_t src = kFirstHub + h;
    Adjacency seen;
    for (auto it = graph->get_edges(src); it.valid(); it.next()) {
      if (it.marker()) continue;
      const auto property = it.edge_data();
      seen[it.dst_id()] = std::string(property.data(), property.size());
    }
    if (seen != expected[h])
      throw std::runtime_error(label + ": iterator src " + std::to_string(src) + " " +
                               Describe(seen, expected[h]));
    std::vector<lsmgraph::Edge> edges;
    graph->get_edges(src, edges);
    Adjacency vec;
    for (const auto& e : edges)
      if (!e.marker()) vec[e.destination()] = std::string(e.property());
    if (vec != expected[h])
      throw std::runtime_error(label + ": vector src " + std::to_string(src) + " " +
                               Describe(vec, expected[h]));
    if (!point_lookups) continue;
    // Point lookups: every seventh live edge plus a few absent destinations.
    size_t probe = 0;
    for (const auto& [dst, property] : expected[h]) {
      if (probe++ % 7) continue;
      std::string found;
      const auto status = graph->get_edge(src, dst, &found);
      if (status != lsmgraph::kOk || found != property)
        throw std::runtime_error(label + ": get_edge src " + std::to_string(src) + " dst " +
                                 std::to_string(dst) + " status " + std::to_string(int(status)) +
                                 " got '" + found + "' expected '" + property + "'");
    }
    for (VertexId_t dst = 1; dst < kVertexCount; dst += 997) {
      if (expected[h].count(dst)) continue;
      std::string found;
      if (graph->get_edge(src, dst, &found) == lsmgraph::kOk)
        throw std::runtime_error(label + ": get_edge found absent src " + std::to_string(src) +
                                 " dst " + std::to_string(dst));
    }
  }
}

struct PartsLayout {
  size_t parts = 0, deltas = 0, frozen_groups = 0;
};

PartsLayout ReadLayout(const std::filesystem::path& dir) {
  PartsLayout layout;
  std::ifstream in(dir / "bucket.parts");
  std::string line;
  while (std::getline(in, line)) {
    std::istringstream iss(line);
    std::string tag, base;
    size_t bucket = 0, n = 0;
    VertexId_t lo = 0;
    long group = 0;
    iss >> tag;
    if (tag == "F") {
      ++layout.frozen_groups;
    } else if (tag == "P") {
      iss >> bucket >> lo >> base >> group >> n;
      ++layout.parts;
      layout.deltas += n;
    }
  }
  return layout;
}

int Run() {
  const auto nonce = std::chrono::steady_clock::now().time_since_epoch().count();
  const std::filesystem::path data_path =
      std::filesystem::temp_directory_path() / ("lsmg_bucket_parts_" + std::to_string(nonce));
  std::filesystem::create_directories(data_path);

  FLAGS_LOAD_OLD_DATA = false;
  FLAGS_support_mulversion = true;
  FLAGS_OPEN_SSTDATA_CACHE = true;
  FLAGS_release_write_memory = false;
  FLAGS_large_vertex = 16;
  FLAGS_bucket_count = 4;
  FLAGS_bucket_buffer_capacity = 1500;
  FLAGS_bucket_compaction_interval_ms = 5;
  FLAGS_bucket_compaction_memory_mib = 8;
  FLAGS_bucket_read_compaction = false;
  const bool parts = std::getenv("BUCKET_PARTS_OFF") == nullptr;
  FLAGS_bucket_parts = parts;
  FLAGS_bucket_part_max_kib = 96;
  FLAGS_bucket_part_min_kib = 24;
  FLAGS_bucket_init_base_kib = 8;
  FLAGS_bucket_tier_fanout = 3;
  FLAGS_bucket_part_max_deltas = 6;
  FLAGS_bucket_heat_skew = 0.7;
  FLAGS_db_path = data_path.string();
  FLAGS_mmap_path = (data_path / "block.mmap").string();

  lsmgraph::LSMGraph* graph = nullptr;
  int result = 0;
  try {
    lsmgraph::LSMGraph::open(data_path.string(), kVertexCount, &graph);
    for (VertexId_t v = 0; v < kVertexCount; ++v)
      if (graph->new_vertex() != v) throw std::runtime_error("non-contiguous vertex ids");

    std::vector<Adjacency> expected(kHubs);
    std::atomic<bool> writing{true};
    std::atomic<uint64_t> live_reads{0};
    std::exception_ptr reader_error;

    std::thread reader([&] {
      std::mt19937_64 rng(7);
      try {
        while (writing.load(std::memory_order_acquire)) {
          CheckLive(graph, kFirstHub + static_cast<VertexId_t>(rng() % kHubs));
          live_reads.fetch_add(1, std::memory_order_relaxed);
        }
      } catch (...) {
        reader_error = std::current_exception();
      }
    });

    std::vector<std::thread> writers;
    std::vector<std::exception_ptr> writer_errors(kWriters);
    for (int t = 0; t < kWriters; ++t) {
      writers.emplace_back([&, t] {
        std::mt19937_64 rng(1000 + t);
        try {
          for (int op = 0; op < kOpsPerWriter; ++op) {
            // Hubs h with h % kWriters == t belong to this writer. Half of the
            // traffic goes to the first eighth of the hubs (source heat), and
            // destinations lean towards the low dst range (bucket heat).
            VertexId_t h = (rng() % 2) ? static_cast<VertexId_t>(rng() % (kHubs / 8))
                                       : static_cast<VertexId_t>(rng() % kHubs);
            h = h - h % kWriters + t;
            if (h >= kHubs) h = t;
            const VertexId_t src = kFirstHub + h;
            const VertexId_t dst = (rng() % 3)
                ? static_cast<VertexId_t>(rng() % (kVertexCount / 4))
                : static_cast<VertexId_t>(rng() % kVertexCount);
            auto& adjacency = expected[h];
            if (rng() % 20 == 0 && adjacency.count(dst)) {
              graph->del_edge(src, dst);
              adjacency.erase(dst);
            } else {
              const std::string property = Property(src, dst, op);
              graph->put_edge(src, dst, property);
              adjacency[dst] = property;
            }
          }
        } catch (...) {
          writer_errors[t] = std::current_exception();
        }
      });
    }
    for (auto& w : writers) w.join();
    writing.store(false, std::memory_order_release);
    reader.join();
    for (auto& e : writer_errors) if (e) std::rethrow_exception(e);
    if (reader_error) std::rethrow_exception(reader_error);

    // Let the background passes settle on the last flushes, then compare the
    // dynamic (not consolidated) state.
    std::this_thread::sleep_for(std::chrono::milliseconds(500));
    CheckFinal(graph, expected, "dynamic", false);
    const PartsLayout dynamic = ReadLayout(data_path);
    const uint64_t write_chain = graph->GetMaintenanceStats().max_delta_chain;
    std::cout << "[TEST] live_reads=" << live_reads.load() << " dynamic parts=" << dynamic.parts
              << " deltas=" << dynamic.deltas << " frozen_groups=" << dynamic.frozen_groups
              << " max_chain=" << write_chain << std::endl;
    if (parts && dynamic.parts <= FLAGS_bucket_count)
      throw std::runtime_error("no bucket part was ever split");

    // End-of-write shape: the compaction timer is stopped (as before the
    // consolidation's migration) while hub edges keep flushing. Chains must
    // still be merged by the flush-requested passes.
    graph->WaitForBackgroundFlush();
    {
      std::mt19937_64 rng(99);
      for (int op = 0; op < 40000; ++op) {
        const VertexId_t h = static_cast<VertexId_t>(rng() % (kHubs / 8));
        const VertexId_t src = kFirstHub + h;
        const VertexId_t dst = static_cast<VertexId_t>(rng() % kVertexCount);
        const std::string property = Property(src, dst, kOpsPerWriter + op);
        graph->put_edge(src, dst, property);
        expected[h][dst] = property;
      }
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(500));
    CheckFinal(graph, expected, "timer stopped", false);

    graph->ConsolidateLargeVertices();
    CheckFinal(graph, expected, "consolidated", true);
    const PartsLayout settled = ReadLayout(data_path);
    const uint64_t settle_chain = graph->GetMaintenanceStats().max_delta_chain;
    std::cout << "[TEST] consolidated parts=" << settled.parts << " deltas=" << settled.deltas
              << " frozen_groups=" << settled.frozen_groups << " max_chain=" << settle_chain
              << " read_prefetch_vertices=" << graph->GetMaintenanceStats().bucket_read_prefetch_vertices
              << std::endl;
    if (FLAGS_bucket_read_prefetch && FLAGS_bucket_read_prefetch_min_kib == 0 &&
        graph->GetMaintenanceStats().bucket_read_prefetch_vertices == 0)
      throw std::runtime_error("bucket_read_prefetch never hinted a large-vertex read");
    // Flushes ask for an immediate pass at the cap, so chains overshoot it by
    // at most the flushes that land while that pass is merging.
    if (parts && settle_chain > 3 * FLAGS_bucket_part_max_deltas)
      throw std::runtime_error("part delta chain ran far past bucket_part_max_deltas");
    if (parts && (settled.deltas != 0 || settled.frozen_groups != 0))
      throw std::runtime_error("forced part merge left deltas or an unfinished split");
  } catch (const std::exception& error) {
    std::cerr << "[TEST] exception=" << error.what() << std::endl;
    result = 1;
  }

  delete graph;
  std::error_code cleanup_error;
  std::filesystem::remove_all(data_path, cleanup_error);
  std::cout << "[TEST] bucket parts status=" << (result == 0 ? "PASS" : "FAIL") << std::endl;
  return result;
}

}  // namespace

int main(int argc, char** argv) {
  gflags::ParseCommandLineFlags(&argc, &argv, true);
  return Run();
}
