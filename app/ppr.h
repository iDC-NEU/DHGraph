#include <assert.h>
#include <set>
#include <algorithm>
#include "core/LSMGraph.h"
#include "app/scan_prefetch.h"
#include "core/config.h"
#include "util/bitmap.hpp"
#include "util/atomic.hpp"
#include "core/flags.h"

//
// Created by yusong on 2023/11/10.
//

int run_ppr(lsmgraph::LSMGraph& transaction, const lsmgraph::SequenceNumber_t seq = lsmgraph::MAX_SEQ_ID)
{
  vertex_t max_vertex_id = transaction.get_max_vertex_num();
  int thread_num = FLAGS_thread_num;
  const auto grain = lsmgraph::scan_tile_grain(transaction, "ppr", thread_num, FLAGS_ppr_degree_chunk_vertices);
  const auto degree_chunk = grain ? grain : FLAGS_ppr_degree_chunk_vertices;
  const auto frontier_words = grain ? grain / 64 : FLAGS_ppr_dynamic_chunk_words;
  if (!degree_chunk || !frontier_words)
    throw std::invalid_argument("PPR scheduling chunk sizes must be positive");
  const double init_source_score = 1.0;
  const double damping_factor = 0.85;
  const double base_score = (1.0 - damping_factor) / max_vertex_id;

  std::unique_ptr<double[]> ptr_residues{ new double[max_vertex_id]() }; 
  std::unique_ptr<int32_t[]> ptr_degrees{ new int32_t[max_vertex_id]() };
  double* residues = ptr_residues.get();
  int32_t* __restrict degrees = ptr_degrees.get();

  lsmgraph::ScanReadAhead scan(transaction, max_vertex_id, thread_num);
  const double degree_start = omp_get_wtime();
  #pragma omp parallel for schedule(dynamic, degree_chunk) num_threads(thread_num)
  for(vertex_t v = 0; v < max_vertex_id; v++){
    scan.look_ahead(v);
    residues[v] = 0;
    int32_t degree = 0;
    //--------------------------------------
    {
      auto iterator = transaction.get_scan_edges(v, seq);
      while(iterator.valid()){
        degree++;
        iterator.next();
      }
    }
    //--------------------------------------
    degrees[v] = degree;
  }

  const double degree_end = omp_get_wtime();
  std::vector<double> outgoing_contrib(max_vertex_id, 0.0);
  std::vector<double> reserves(max_vertex_id, 0.0);

  // vertex_t root = 0;
  vertex_t root = FLAGS_source;
  size_t basic_chunk = 64;
  Bitmap* active_out = new Bitmap(max_vertex_id);
  Bitmap* active_in = new Bitmap(max_vertex_id);
  active_in->clear();
  active_in->set_bit(root);
  vertex_t activated = 1;
  residues[root] = init_source_score;
  double threshold = FLAGS_ppr_threshold; //1e-4;
  double threshold_to_reject = threshold / max_vertex_id;

  auto F = [&](vertex_t src){
    // std::cout << "src=" << src << std::endl;
    if (degrees[src] == 0) {
      write_add(&outgoing_contrib[root], residues[src]);
      reserves[src] += (1 - damping_factor) * residues[src];
      residues[src] = 0;
      return ;
    } else {
      double increment = residues[src] / degrees[src];

      //--------------------------------------
      auto iterator = transaction.get_scan_edges(src, seq);
      while(iterator.valid()){
        vertex_t dst = iterator.dst_id();
        write_add(&outgoing_contrib[dst], increment);
        iterator.next();
      }
      reserves[src] += (1 - damping_factor) * residues[src];
      residues[src] = 0;
      //--------------------------------------
    }
  };

  int step = 0;
  // pagerank iterations
  while (activated > 0 && step < FLAGS_ppr_maxstep) {
    step++;
    activated = 0;
    active_out->clear();

    #pragma omp parallel for schedule(dynamic, frontier_words) num_threads(thread_num)
    for (vertex_t begin_v_i = 0; begin_v_i < max_vertex_id; 
         begin_v_i += basic_chunk) {
      scan.look_ahead(begin_v_i, active_in->data);
      vertex_t v_i = begin_v_i;
      if(degrees[v_i] == std::numeric_limits<int32_t>::max()){ continue; } // the vertex does not exist
      unsigned long word = active_in->data[WORD_OFFSET(v_i)];
      while (word != 0) {
        if (word & 1) {
          F(v_i);
        }
        v_i++;
        word = word >> 1;
      }
    }
    
    #pragma omp parallel for num_threads(thread_num) reduction(+:activated)
    for (vertex_t v = 0; v < max_vertex_id; v++) {
      if (outgoing_contrib[v] == 0)
        continue;
      residues[v] += outgoing_contrib[v] * damping_factor;
      outgoing_contrib[v] = 0;
      if (residues[v] > threshold_to_reject) {
        active_out->set_bit(v);
        activated++;
      }
    }

    std::swap(active_in, active_out);
  
    std::cout << "step=" << step << " activated=" << activated << std::endl;
  }
  
  double sum = 0;
  #pragma omp parallel for num_threads(thread_num) reduction(+:sum)
  for (vertex_t i = 0; i < max_vertex_id; i++) {
    sum += reserves[i];
  }
  std::cout << "sum=" << sum << std::endl;

  delete active_in;
  delete active_out;
  std::cout << "[PPR_SUBPHASE] degree_seconds=" << degree_end - degree_start
            << " propagation_and_finish_seconds=" << omp_get_wtime() - degree_end << '\n';
  scan.report("ppr");
  lsmgraph::SSTDataCache::ReportScanMappings(std::cout, "ppr");
  return 0;
}