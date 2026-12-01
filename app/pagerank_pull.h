//
// Created by yusong on 2023/7/4.
//  ref: gfe_driver/library/livegraph/livegraph_driver.cpp
//

#include <assert.h>
#include <set>
#include <algorithm>
#include "core/LSMGraph.h"
#include "core/config.h"
#include "util/bitmap.hpp"
#include "util/atomic.hpp"
#include "core/flags.h"

int run_pagerank(lsmgraph::LSMGraph& transaction) {
    vertex_t num_vertices = transaction.get_max_vertex_num();
    int num_iterations = 5;
    uint64_t max_vertex_id = num_vertices;
    const double damping_factor = 0.8;
    const double init_score = 1.0 / num_vertices;
    const double base_score = (1.0 - damping_factor) / num_vertices;

    std::unique_ptr<double[]> ptr_scores{ new double[max_vertex_id]() }; // avoid memory leaks
    std::unique_ptr<uint64_t[]> ptr_degrees{ new uint64_t[max_vertex_id]() }; // avoid memory leaks
    double* scores = ptr_scores.get();
    uint64_t* __restrict degrees = ptr_degrees.get();


    #pragma omp parallel for schedule(dynamic, 64) num_threads(FLAGS_thread_num)
    for(uint64_t v = 0; v < max_vertex_id; v++){
        scores[v] = init_score;

        // compute the outdegree of the vertex
        // if(!transaction.get_vertex(v).empty()){ // check the vertex exists
            uint64_t degree = 0;
            auto iterator = transaction.get_edges(v);
            while(iterator.valid()){ degree++; iterator.next(); }
            degrees[v] = degree;
        // } else {
        //     degrees[v] = std::numeric_limits<uint64_t>::max();
        // }
    }

   std::vector<double> outgoing_contrib(max_vertex_id, 0.0);

    // pagerank iterations
    for(uint64_t iteration = 0; iteration < num_iterations; iteration++){
        double dangling_sum = 0.0;

        // for each node, precompute its contribution to all of its outgoing neighbours and, if it's a sink,
        // add its rank to the `dangling sum' (to be added to all nodes).
        #pragma omp parallel for num_threads(FLAGS_thread_num) reduction(+:dangling_sum)
        for(uint64_t v = 0; v < max_vertex_id; v++){
            uint64_t out_degree = degrees[v];
            if(out_degree == std::numeric_limits<uint64_t>::max()){
                continue; // the vertex does not exist
            } else if (out_degree == 0){ // this is a sink
                dangling_sum += scores[v];
            } else {
                outgoing_contrib[v] = scores[v] / out_degree;
            }
        }

        dangling_sum /= num_vertices;

        // compute the new score for each node in the graph
        #pragma omp parallel for schedule(dynamic, 64) num_threads(FLAGS_thread_num)
        for(uint64_t v = 0; v < max_vertex_id; v++){
            if(degrees[v] == std::numeric_limits<uint64_t>::max()){ continue; } // the vertex does not exist

            double incoming_total = 0;
            auto iterator = transaction.get_edges(v); // fixme: incoming edges for directed graphs
            while(iterator.valid()){
                uint64_t u = iterator.dst_id();
                incoming_total += outgoing_contrib[u];
                iterator.next();
            }

            // update the score
            scores[v] = base_score + damping_factor * (incoming_total + dangling_sum);
        }
    }

    double sum = 0;
    #pragma omp parallel for num_threads(FLAGS_thread_num) reduction(+:sum)
    for (vertex_t i = 0; i < max_vertex_id; i++) {
      sum += scores[i];
      // std::cout << "vid=" << i << " values=" << values[i] << std::endl;
    }
    std::cout << "sum=" << sum << std::endl;

  return 0;
}
