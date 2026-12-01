//
// Created by yusong on 2023/12/11.
//  ref: GraphStorageExp/sys/livegraph/include/algorithms/LP.h
//

#include <assert.h>
#include <set>
#include <algorithm>
#include "core/LSMGraph.h"
#include "core/config.h"
#include "util/bitmap.hpp"
#include "util/atomic.hpp"
#include "core/flags.h"

int run_lp(lsmgraph::LSMGraph& transaction, const lsmgraph::SequenceNumber_t seq = lsmgraph::MAX_SEQ_ID) {
    const vertex_t num_vertices = transaction.get_max_vertex_num();
    int num_iterations = 10;
    const int LABEL = 5;

    std::unique_ptr<uint32_t[]> label{ new uint32_t[num_vertices]() }; // avoid memory leaks
    uint32_t** lb_cnt = new uint32_t*[LABEL];
    for (vertex_t i = 0; i < LABEL; i++) {
        lb_cnt[i] = new uint32_t[num_vertices];
    }

    // init
    #pragma omp parallel for num_threads(FLAGS_thread_num)
    for (vertex_t i = 0; i < num_vertices; i++) {
        label[i] = (i%LABEL+LABEL)%LABEL;
        // std::cout << "i=" << i << ", lp=" << label[i] << std::endl;
    }

    auto reset = [&] (vertex_t src) {
        for(uint32_t ilb = 0; ilb < LABEL; ilb++){
            lb_cnt[ilb][src] = 0;
        }
    };

    auto F = [&] (vertex_t src) {
        auto iterator = transaction.get_edges(src, seq);
        while(iterator.valid()){
            vertex_t u = iterator.dst_id();
            // lb_cnt[label[src]][u]++;
            // write_add(&lb_cnt[label[src]][u], 1);
            __sync_fetch_and_add(&lb_cnt[label[src]][u], 1);
            iterator.next();
        }
    };

    auto G = [&] (vertex_t src) {
        uint32_t max_lb = 0;
        uint32_t max_cnt = lb_cnt[0][src];
        // std::cout << "  lp ilb=" << max_lb << ", cnt=" << lb_cnt[0][src]<< std::endl;
        for(uint32_t ilb = 1; ilb < LABEL; ilb++){
            // std::cout << "  lp ilb=" << ilb << ", cnt=" << lb_cnt[ilb][src] << std::endl;
            if(max_cnt < lb_cnt[ilb][src]){
                max_cnt = lb_cnt[ilb][src];
                max_lb = ilb;
            }
        }
        label[src] = max_lb;
        // std::cout << "i=" << src << ", lp=" << label[src] << std::endl;
    };

    for (int step = 0; step < num_iterations; step++) {
        // std::cout << "-----" << std::endl;
        #pragma omp parallel for num_threads(FLAGS_thread_num)
        for (vertex_t i = 0; i < num_vertices; i++) {
            reset(i);
        }
        #pragma omp parallel for schedule(dynamic, 64) num_threads(FLAGS_thread_num)
        for (vertex_t i = 0; i < num_vertices; i++) {
            F(i);
        }
        #pragma omp parallel for num_threads(FLAGS_thread_num)
        for (vertex_t i = 0; i < num_vertices; i++) {
            G(i);
        }
    }

    value_t sum = 0;
    #pragma omp parallel for num_threads(FLAGS_thread_num) reduction(+:sum)
    for (vertex_t i = 0; i < num_vertices; i++) {
        sum += label[i];
        // std::cout << "vid=" << i << " values=" << label[i] << std::endl;
    }
    std::cout << " sum=" << sum << std::endl;

    for (vertex_t i = 0; i < LABEL; i++) {
        delete[] lb_cnt[i];
    }
    delete[] lb_cnt;

  return 0;
}
