//
// Created by yusong on 2023/7/12.
//
#include <assert.h>
#include <set>
#include <algorithm>
#include "core/LSMGraph.h"
#include "core/config.h"
#include "util/atomic.hpp"
#include "core/flags.h"

using value_t = int64_t;

//assumes sorted neighbor lists
template<typename Trans>
uint64_t countCommon2(Trans &tx, vertex_t a, vertex_t b) {

    std::vector<vertex_t> a_ngh;
    std::vector<vertex_t> b_ngh;

    for(auto it_A = tx.get_edges(a); it_A.valid() ;it_A.next())
        a_ngh.push_back(it_A.dst_id());

    for(auto it_B = tx.get_edges(b); it_B.valid() ;it_B.next())
        b_ngh.push_back(it_B.dst_id());

    // std::sort(a_ngh.begin(),a_ngh.end());
    // std::sort(b_ngh.begin(),b_ngh.end());

    uint64_t ans=0;
    vertex_t it_A = 0, it_B = 0;
    while (it_A<a_ngh.size() && it_B<b_ngh.size() && a_ngh[it_A] < a && b_ngh[it_B] < b) { //count "directed" triangles
        if (a_ngh[it_A] == b_ngh[it_B]) ++it_A, ++it_B, ans++;
        else if (a_ngh[it_A] < b_ngh[it_B]) ++it_A;
        else ++it_B;
    }
    a_ngh.clear();
    b_ngh.clear();
    return ans;
}

template<typename Trans>
uint64_t countCommon(Trans &tx, vertex_t a, vertex_t b) {
    uint64_t ans=0;
    auto it_A = tx.get_edges(a);
    auto it_B = tx.get_edges(b);

    while (it_A.valid() && it_B.valid() && it_A.dst_id() < a && it_B.dst_id() < b) {
      if (it_A.dst_id() == it_B.dst_id()) {
        it_A.next();
        it_B.next();
        ans++;
      } else if (it_A.dst_id() < it_B.dst_id()) {
        it_A.next();
      } else {
        it_B.next();
      }
    }
    return ans;
}

int run_tc(lsmgraph::LSMGraph *gStore, const lsmgraph::SequenceNumber_t seq = lsmgraph::MAX_SEQ_ID) {
    vertex_t graph_num = gStore->get_max_vertex_num();
    std::vector<value_t> values(graph_num, 0);

    std::function<void(lsmgraph::VertexId_t)> F;

    if (FLAGS_get_edges_type == "vector") {
      // F = [&](lsmgraph::VertexId_t src){
      //     std::vector<lsmgraph::Edge> adj; 
      //     gStore->get_edges(src, adj);  // return vector
      //     for (auto e : adj) {
      //       lsmgraph::VertexId_t dst = e.destination();
            
      //     }
      // };
    } else if (FLAGS_get_edges_type == "iterator") {
      F = [&](lsmgraph::VertexId_t src){
          for(auto it_A = gStore->get_edges(src, seq); it_A.valid(); it_A.next()) {
            lsmgraph::VertexId_t dst = it_A.dst_id();
            // std::cout << "  src=" << src << " dst=" << dst 
            //           << " values[src]=" << values[src]
            //           << std::endl;
            if (src > dst) {
              values[src] += countCommon(*gStore, src, dst);
            }
          }
      };
    } else {
      std::cout << "no this type: FLAGS_get_edges_type=" 
                << FLAGS_get_edges_type << std::endl;
    }

    #pragma omp parallel for schedule(dynamic, 64) num_threads(FLAGS_thread_num)
    for (lsmgraph::VertexId_t v_i = 0; v_i < graph_num; v_i++) {
      F(v_i);
    }

    value_t sum = 0;
    #pragma omp parallel for num_threads(FLAGS_thread_num) reduction(+:sum)
    for (vertex_t i = 0; i < graph_num; i++) {
      sum += values[i];
      // std::cout << "vid=" << i << " values=" << values[i] << std::endl;
    }
    std::cout << " sum=" << sum << std::endl;

  return 0;
}
