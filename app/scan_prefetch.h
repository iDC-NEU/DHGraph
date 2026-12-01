#pragma once

#include "core/LSMGraph.h"
#include "core/flags.h"
#include <algorithm>
#include <array>
#include <iostream>
#include <omp.h>
#include <vector>

namespace lsmgraph {

inline unsigned scan_tile_grain(const LSMGraph& graph, const char* algorithm, int workers,
                                unsigned configured) {
  if (!FLAGS_scan_tile_grain) return 0;
  const auto stats = graph.scan_tile_stats();
  const auto grain = stats.choose(workers);
  std::cout << "[SCAN_TILE_POLICY] algorithm=" << algorithm << " workers=" << workers
            << " tiles=" << stats.tiles << " samples=" << stats.samples
            << " largest=" << stats.largest << " selected_vertices="
            << (grain ? grain : configured) << '\n';
  return grain;
}

class ScanReadAhead {
 public:
  // Hint windows are anchored to vertex IDs. The caller chooses the scheduling
  // granularity independently; exactly one visit owns each window anchor.
  static constexpr size_t kWindow = 2048;
  static constexpr size_t kTileVertices = SourceTileWorkload::kTileVertices;
  static_assert(kTileVertices == 4 * kWindow, "scan and sampling tile width must agree");
  static constexpr size_t kTileWords = kTileVertices / 64;

  ScanReadAhead(LSMGraph& graph, VertexId_t limit, int workers, bool buckets = false)
      : graph_(graph), limit_(limit), workers_(workers), buckets_(buckets) {}

  void look_ahead(VertexId_t first, const unsigned long* active = nullptr) {
    if (first % kWindow != 0) return;
    const size_t offset = first % kTileVertices;
    auto& stats = workers_[omp_get_thread_num()].stats;
    if (offset == 0) issue(first, active, stats);
    if (offset + kWindow < kTileVertices && limit_ - first > kWindow) {
      issue(first + kWindow, active, stats);
    }
  }

  void report(const char* algorithm) const {
    EdgePrefetchStats bucket_total;
    ScanPrefetchStats total;
    for (const auto& worker : workers_) {
      bucket_total.ranges += worker.bucket_stats.ranges;
      bucket_total.bytes += worker.bucket_stats.bytes;
      const auto& s = worker.stats;
      total.windows += s.windows;
      total.ranges += s.ranges;
      total.bytes += s.bytes;
      total.errors += s.errors;
      total.retired_files += s.retired_files;
      total.limited_windows += s.limited_windows;
    }
    std::cout << "[SCAN_PREFETCH] algorithm=" << algorithm
              << " windows=" << total.windows << " ranges=" << total.ranges
              << " advised_bytes=" << total.bytes << " errors=" << total.errors
              << " bucket_ranges=" << bucket_total.ranges << " bucket_bytes=" << bucket_total.bytes
              << " retired_files=" << total.retired_files
              << " budget_exhausted_windows=" << total.limited_windows << '\n';
  }

 private:
  void issue(VertexId_t first, const unsigned long* active, ScanPrefetchStats& stats) {
    std::array<VertexId_t, kWindow> ids;
    size_t count = 0;
    const VertexId_t end = first + std::min<VertexId_t>(kWindow, limit_ - first);
    if (active) {
      for (VertexId_t v = first; v < end; v += 64) {
        unsigned long bits = active[v / 64];
        while (bits) {
          const auto id = v + __builtin_ctzl(bits);
          if (id < end) ids[count++] = id;
          bits &= bits - 1;
        }
      }
    } else {
      for (VertexId_t v = first; v < end; ++v) ids[count++] = v;
    }
    if (count) {
      graph_.prefetch_scan_edges(ids.data(), count, active ? 0 : 4096, stats);
      if (buckets_) graph_.prefetch_bucket_edges(ids.data(), count,
          size_t(FLAGS_frontier_prefetch_gap_kb) * 1024, &workers_[omp_get_thread_num()].bucket_stats);
    }
  }

  struct alignas(64) Worker { ScanPrefetchStats stats; EdgePrefetchStats bucket_stats; };
  LSMGraph& graph_;
  VertexId_t limit_;
  std::vector<Worker> workers_;
  bool buckets_;
};

}  // namespace lsmgraph
