//
// Created by yusong on 2023/7/4.
//
#include <assert.h>
#include <set>
#include <algorithm>
#include "core/LSMGraph.h"
#include "app/scan_prefetch.h"
#include "core/config.h"
#include "util/bitmap.hpp"
#include "util/atomic.hpp"
#include "core/flags.h"

using value_t = int64_t;

int run_cc(lsmgraph::LSMGraph *gStore,const lsmgraph::SequenceNumber_t seq = lsmgraph::MAX_SEQ_ID) {
    vertex_t graph_num = gStore->get_max_vertex_num();
    value_t DEFAULT_VALUE = std::numeric_limits<value_t>::max();
    lsmgraph::VertexId_t root = FLAGS_source;
    std::vector<value_t> values(graph_num, DEFAULT_VALUE);
    constexpr size_t basic_chunk = 64;
    const auto grain = lsmgraph::scan_tile_grain(*gStore, "cc", FLAGS_thread_num, FLAGS_cc_dynamic_chunk_words * 64);
    const auto frontier_words = grain ? grain / 64 : FLAGS_cc_dynamic_chunk_words;
    if (frontier_words == 0) throw std::invalid_argument("cc_dynamic_chunk_words must be positive");
    Bitmap* active_out = new Bitmap(graph_num);
    Bitmap* active_in = new Bitmap(graph_num);
    active_in->clear();
    active_in->fill();
    int32_t activated = graph_num;

    #pragma omp parallel for num_threads(FLAGS_thread_num)
    for (vertex_t i = 0; i < graph_num; i++) {
      values[i] = i;
    } 

    std::function<int32_t(lsmgraph::VertexId_t)> F;

    if (FLAGS_get_edges_type == "vector") {
      F = [&](lsmgraph::VertexId_t src){
          value_t src_value = values[src];
          int32_t activated = 0;
          std::vector<lsmgraph::Edge> adj; 
          gStore->get_scan_edges(src, adj);  // return vector
          for (auto e : adj) {
            lsmgraph::VertexId_t dst = e.destination();
            if (values[src] < values[dst]) {
              write_min(&values[dst], values[src]);
              active_out->set_bit(dst);
              activated++;
            }
          }
          return activated;
      };
    } else if (FLAGS_get_edges_type == "iterator") {
      F = [&](lsmgraph::VertexId_t src){
          value_t src_value = values[src];
          int32_t activated = 0;
          auto it_A = gStore->get_scan_edges(src, seq);
          for(; it_A.valid(); it_A.next()) {
            lsmgraph::VertexId_t dst = it_A.dst_id();
            if (values[src] < values[dst]) {
              write_min(&values[dst], values[src]);
              active_out->set_bit(dst);
              activated++;
            }
          }
          return activated;
      };
    } else {
      std::cout << "no this type: FLAGS_get_edges_type=" 
                << FLAGS_get_edges_type << std::endl;
    }

    lsmgraph::ScanReadAhead scan(*gStore, graph_num, FLAGS_thread_num);
    int step = 0;
    while (activated > 0) {
      std::cout << "step=" << (++step) << " activated=" << activated << std::endl;
      activated = 0;
      active_out->clear();
      assert(step <= graph_num);
      #pragma omp parallel for schedule(dynamic, frontier_words) num_threads(FLAGS_thread_num) reduction(+:activated)
      for (lsmgraph::VertexId_t begin_v_i = 0; begin_v_i < graph_num; begin_v_i += basic_chunk) {
        scan.look_ahead(begin_v_i, step == 1 ? nullptr : active_in->data);
        lsmgraph::VertexId_t v_i = begin_v_i;
        unsigned long word = active_in->data[WORD_OFFSET(v_i)];
        while (word != 0) {
          if (word & 1) {
            // std::cout << "deal src=" << v_i << std::endl;
            activated += F(v_i);
          }
          v_i++;
          word = word >> 1;
        }
      }
      std::swap(active_in, active_out);
    }

    value_t sum = 0;
    #pragma omp parallel for num_threads(FLAGS_thread_num) reduction(+:sum)
    for (vertex_t i = 0; i < graph_num; i++) {
      if (values[i] != DEFAULT_VALUE) {
        sum += values[i];
      }
      // std::cout << "vid=" << i << " values=" << values[i] << std::endl;
    }
    std::cout << " sum=" << sum << std::endl;

// std::cout << " find_all_iterator=" << find_all_iterator << std::endl;
// std::cout << " find_trav_comp_time=" << find_trav_comp_time << std::endl;


  delete active_in;
  delete active_out;
  scan.report("cc");
  lsmgraph::SSTDataCache::ReportScanMappings(std::cout, "cc");
  return 0;
}
