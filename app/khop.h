//
// Created by yusong on 2023/8/5.
//
#include <assert.h>
#include <algorithm>
#include <cstdint>
#include <functional>
#include <iostream>
#include <random>
#include <utility>
#include <vector>
#include "core/LSMGraph.h"
#include "core/config.h"
#include "util/atomic.hpp"
#include "core/flags.h"

using value_t = int64_t;

int run_khop(lsmgraph::LSMGraph *gStore, const int k=1, const lsmgraph::SequenceNumber_t seq = lsmgraph::MAX_SEQ_ID) {
    vertex_t graph_num = gStore->get_max_vertex_num();
    assert(k > 0);
    if (graph_num == 0 || FLAGS_khop_num == 0) {
      std::cerr << "khop requires a non-empty graph and --khop_num > 0"
                << std::endl;
      return 1;
    }

    const auto projection = FLAGS_khop_topology_only
        ? lsmgraph::EdgeProjection::kTopologyOnly : lsmgraph::EdgeProjection::kFull;
    using Metrics = std::pair<uint64_t, uint64_t>;
    std::function<Metrics(vertex_t, int)> F;
    F = [&](vertex_t src, int remaining_depth) {
      Metrics metrics{0, 0};
      for(auto it_A = gStore->get_edges(src, seq, projection); it_A.valid(); it_A.next()) {
        ++metrics.first;
        metrics.second += static_cast<uint64_t>(it_A.dst_id());
        if (remaining_depth > 0) {
          const Metrics child = F(it_A.dst_id(), remaining_depth - 1);
          metrics.first += child.first;
          metrics.second += child.second;
        }
      }
      return metrics;
    };

    vertex_t nsrc = graph_num / FLAGS_khop_num;
    std::vector<vertex_t> sources(static_cast<size_t>(nsrc));
    std::mt19937_64 rng(FLAGS_khop_seed);
    for (vertex_t v_i = 0; v_i < nsrc; v_i++) {
      sources[static_cast<size_t>(v_i)] = rng() % graph_num;
    }

    uint64_t expanded_edges = 0;
    uint64_t neighbor_checksum = 0;
    uint64_t source_checksum = 0;
    #pragma omp parallel for schedule(dynamic, 64) num_threads(FLAGS_thread_num) \
        reduction(+:expanded_edges,neighbor_checksum,source_checksum)
    for (vertex_t v_i = 0; v_i < nsrc; v_i++) {
      const vertex_t src = sources[static_cast<size_t>(v_i)];
      const Metrics metrics = F(src, k - 1);
      expanded_edges += metrics.first;
      neighbor_checksum += metrics.second;
      source_checksum += static_cast<uint64_t>(src);
    }

    std::cout << "[KHOP_SINGLE] source_count=" << nsrc
              << " k=" << k
              << " seed=" << FLAGS_khop_seed
              << " expanded_edges=" << expanded_edges
              << " source_checksum=" << source_checksum
              << " neighbor_checksum=" << neighbor_checksum << std::endl;

  return 0;
}
