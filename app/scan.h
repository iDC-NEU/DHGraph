//
// Created by yusong on 2023/8/5.
//
#include <assert.h>
#include <set>
#include <algorithm>
#include "core/LSMGraph.h"
#include "core/config.h"
#include "util/atomic.hpp"
#include "core/flags.h"

using value_t = int64_t;

int run_scan(lsmgraph::LSMGraph *gStore, const lsmgraph::SequenceNumber_t seq = lsmgraph::MAX_SEQ_ID) {
    vertex_t graph_num = gStore->get_max_vertex_num();

    std::function<void(vertex_t)> F;

// std::chrono::steady_clock::time_point t1;
// std::chrono::steady_clock::time_point t2;
// double all_iter_time = 0;
// std::chrono::steady_clock::time_point t3;
// std::chrono::steady_clock::time_point t4;
// double all_trav_time = 0;

    F = [&](vertex_t src){
// t1 = std::chrono::steady_clock::now();
          auto it_A = gStore->get_edges(src, seq);
// t2 = std::chrono::steady_clock::now();
// all_iter_time += 
//     std::chrono::duration_cast<std::chrono::duration<double>>(t2 - t1).count();
// t3 = std::chrono::steady_clock::now();
        for( ; it_A.valid(); it_A.next()) {
          // pass
        }
// t4 = std::chrono::steady_clock::now();
// all_trav_time += 
//     std::chrono::duration_cast<std::chrono::duration<double>>(t4 - t3).count();
    };

    #pragma omp parallel for schedule(dynamic, 64) num_threads(FLAGS_thread_num)
    for (vertex_t v_i = 0; v_i < graph_num; v_i++) {
      F(v_i);
    }

    // std::cout << " all_iter_time=" << all_iter_time << std::endl;
    // std::cout << " all_trav_time=" << all_trav_time << std::endl;

  return 0;
}