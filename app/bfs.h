//
// Created by yusong on 2023/7/4.
//
#include <assert.h>
#include <omp.h>
#include <set>
#include <stdexcept>
#include <algorithm>
#include "core/LSMGraph.h"
#include "core/config.h"
#include "util/bitmap.hpp"
#include "util/atomic.hpp"
#include "core/flags.h"
#include "app/bfs_diagnostic.h"
#include <type_traits>

using value_t = int64_t;

int run_bfs(lsmgraph::LSMGraph *gStore,const lsmgraph::SequenceNumber_t seq = lsmgraph::MAX_SEQ_ID, std::vector<int64_t>* result = nullptr) {
#ifdef LSMG_HAS_EDGE_PROJECTION
    if (FLAGS_bfs_topology_only && FLAGS_get_edges_type != "iterator") {
      throw std::invalid_argument("bfs_topology_only requires get_edges_type=iterator");
    }
    const auto projection = FLAGS_bfs_topology_only
        ? lsmgraph::EdgeProjection::kTopologyOnly : lsmgraph::EdgeProjection::kFull;
    std::cout << "[BFS_PROJECTION] topology_only="
              << (FLAGS_bfs_topology_only ? "true" : "false") << std::endl;
#endif
    vertex_t graph_num = gStore->get_max_vertex_num();
    value_t DEFAULT_VALUE = std::numeric_limits<value_t>::max();
    // lsmgraph::VertexId_t root = 0;
    lsmgraph::VertexId_t root = FLAGS_source;
    std::vector<value_t> values(graph_num, DEFAULT_VALUE);
    constexpr size_t basic_chunk = 64;
    const size_t words = (size_t(graph_num) + basic_chunk - 1) / basic_chunk;
    const size_t dynamic_words = FLAGS_bfs_dynamic_chunk_words;
    Bitmap* visited = new Bitmap(graph_num);
    Bitmap* active_out = new Bitmap(graph_num);
    Bitmap* active_in = new Bitmap(graph_num);
    visited->clear();
    visited->set_bit(root);
    active_in->clear();
    active_in->set_bit(root);
    int32_t activated = 1;
    values[root] = 0;

// double find_all_iterator = 0;
// double find_trav_comp_time = 0;

    const bool profile = FLAGS_diag_bfs_threads;
    const bool count_work = FLAGS_bfs_count_work;
    if ((profile || count_work) && FLAGS_get_edges_type != "iterator")
      throw std::invalid_argument("BFS work counters require iterator reads");
    struct alignas(64) Totals { uint64_t vertices = 0, edges = 0; };
    std::vector<Totals> work(count_work ? FLAGS_thread_num : 0);
    std::function<int32_t(lsmgraph::VertexId_t)> F;

    if (FLAGS_get_edges_type == "vector") {
      F = [&](lsmgraph::VertexId_t src){
          value_t src_value = values[src];
          int32_t activated = 0;
          std::vector<lsmgraph::Edge> adj; 
          gStore->get_edges(src, adj);  // return vector
          for (auto e : adj) {
            lsmgraph::VertexId_t dst = e.destination();
            if (!visited->get_bit(dst)) {
              // std::cout << "  src=" << src << " dst=" << dst 
              //           << " values[src]=" << values[src]
              //           << std::endl;
              cas(&values[dst], DEFAULT_VALUE, values[src]+1);
              visited->set_bit(dst);
              active_out->set_bit(dst);
              activated++;
            }
          }
          return activated;
      };
    } else if (FLAGS_get_edges_type == "iterator") {
      auto iterator_visit = [&](lsmgraph::VertexId_t src, auto count_edges){
          uint64_t degree = 0;
          value_t src_value = values[src];
          int32_t activated = 0;
// std::chrono::steady_clock::time_point find_all_iterator_t1 = std::chrono::steady_clock::now();
#ifdef LSMG_HAS_EDGE_PROJECTION
          auto it_A = gStore->get_edges(src, seq, projection);
#else
          auto it_A = gStore->get_edges(src, seq);
#endif
// std::chrono::steady_clock::time_point find_all_iterator_t2 = std::chrono::steady_clock::now();
// std::chrono::duration<double> find_all_iterator_time_span = std::chrono::duration_cast<std::chrono::duration<double>>(find_all_iterator_t2 - find_all_iterator_t1);
// find_all_iterator += find_all_iterator_time_span.count();

// std::chrono::steady_clock::time_point find_trav_comp_time_t1 = std::chrono::steady_clock::now();
          for(; it_A.valid(); it_A.next()) {
            if constexpr (decltype(count_edges)::value) ++degree;
            lsmgraph::VertexId_t dst = it_A.dst_id();
            if (!visited->get_bit(dst)) {
              // std::cout << "  src=" << src << " dst=" << dst 
              //           << " values[src]=" << values[src]
              //           << std::endl;
              cas(&values[dst], DEFAULT_VALUE, values[src]+1);
              visited->set_bit(dst);
              active_out->set_bit(dst);
              activated++;
            }
          }
// std::chrono::steady_clock::time_point find_trav_comp_time_t2 = std::chrono::steady_clock::now();
// std::chrono::duration<double> find_trav_comp_time_span = std::chrono::duration_cast<std::chrono::duration<double>>(find_trav_comp_time_t2 - find_trav_comp_time_t1);
// find_trav_comp_time += find_trav_comp_time_span.count();
          if constexpr (decltype(count_edges)::value) bfs_diagnostic::observed_degree = degree;
          return activated;
      };
      if (count_work) F = [iterator_visit, &work](auto src) {
          auto& worker = work[omp_get_thread_num()];
          const auto result = iterator_visit(src, std::true_type{});
          ++worker.vertices;
          worker.edges += bfs_diagnostic::observed_degree;
          return result;
      };
      else if (profile) F = [iterator_visit](auto src) { return iterator_visit(src, std::true_type{}); };
      else F = [iterator_visit](auto src) { return iterator_visit(src, std::false_type{}); };
    } else {
      std::cout << "no this type: FLAGS_get_edges_type=" 
                << FLAGS_get_edges_type << std::endl;
    }

    // std::vector<lsmgraph::Edge> adj; 
    // gStore->get_edges(0, adj);
    // for (auto e : adj) {
    //     std::cout << " dst=" << e.destination() << std::endl;        
    // }


    int step = 0;
    // Look ahead in the contiguous range owned by this worker.
    const bool prefetch = FLAGS_frontier_prefetch;
    const size_t prefetch_batch = std::max<size_t>(1, FLAGS_frontier_prefetch_batch);
    const uint64_t prefetch_ahead = FLAGS_frontier_prefetch_ahead;
    const size_t prefetch_gap = size_t(FLAGS_frontier_prefetch_gap_kb) << 10;
    uint64_t prefetch_vertices = 0, prefetch_ranges = 0, prefetch_bytes = 0;
    const bool prefetch_buckets = prefetch && FLAGS_bfs_prefetch_large_vertices;
    uint64_t bucket_vertices = 0, bucket_ranges = 0, bucket_bytes = 0;
    while (activated > 0) {
      std::cout << "step=" << (++step) << " activated=" << activated << std::endl;
      activated = 0;
      active_out->clear();
      assert(step <= graph_num);
      std::vector<bfs_diagnostic::Worker> workers(profile ? FLAGS_thread_num : 0);
      const uint64_t layer_start = profile ? bfs_diagnostic::now_ns() : 0;
      if (!prefetch && !profile) {
        auto visit_word = [&](size_t w) {
          int32_t found = 0;
          lsmgraph::VertexId_t v = w * basic_chunk;
          for (unsigned long bits = active_in->data[w]; bits; ++v, bits >>= 1) {
            if (bits & 1) found += F(v);
          }
          return found;
        };
        if (dynamic_words) {
          #pragma omp parallel for num_threads(FLAGS_thread_num) schedule(dynamic, 1) reduction(+:activated)
          for (size_t begin = 0; begin < words; begin += dynamic_words) {
            const size_t end = std::min(words, begin + dynamic_words);
            for (size_t w = begin; w < end; ++w) activated += visit_word(w);
          }
        } else {
          #pragma omp parallel for num_threads(FLAGS_thread_num) reduction(+:activated)
          for (size_t w = 0; w < words; ++w) activated += visit_word(w);
        }
      } else {
        #pragma omp parallel num_threads(FLAGS_thread_num) reduction(+:activated, prefetch_vertices, prefetch_ranges, prefetch_bytes, bucket_vertices, bucket_ranges, bucket_bytes)
        {
          const size_t threads = omp_get_num_threads(), self = omp_get_thread_num();
          std::vector<lsmgraph::VertexId_t> ids;
          ids.reserve(prefetch_batch + basic_chunk);
          lsmgraph::EdgePrefetchStats requested;
          lsmgraph::EdgePrefetchStats bucket_requested;
          auto visit_range = [&](size_t word_begin, size_t word_end) {
            int32_t found = 0;
            uint64_t last = UINT64_MAX;
            if (profile) {
              for (size_t i = word_end; i > word_begin; --i) {
                const unsigned long bits = active_in->data[i-1];
                if (bits) { last = (i-1)*basic_chunk + basic_chunk-1-__builtin_clzl(bits); break; }
              }
            }
            size_t next = word_begin;          // first word not yet requested
            uint64_t issued = 0, done = 0;     // frontier vertices requested / processed
            for (size_t w = word_begin; w < word_end; ++w) {
              if (prefetch && next < word_end && (next <= w || issued - done < prefetch_ahead)) {
                ids.clear();
                for (; next < word_end && ids.size() < prefetch_batch; ++next) {
                  unsigned long bits = active_in->data[next];
                  for (lsmgraph::VertexId_t v = next * basic_chunk; bits != 0; ++v, bits >>= 1) {
                    if (bits & 1) ids.push_back(v);
                  }
                }
                if (!ids.empty()) {
                  gStore->prefetch_edges(ids.data(), ids.size(), prefetch_gap, &requested);
                  if (prefetch_buckets) {
                    gStore->prefetch_bucket_edges(ids.data(), ids.size(), prefetch_gap, &bucket_requested);
                  }
                  issued += ids.size();
                }
              }
              lsmgraph::VertexId_t v_i = w * basic_chunk;
              unsigned long word = active_in->data[w];
              while (word != 0) {
                if (word & 1) {
                  if (profile) {
                    auto& worker = workers[self];
                    const bool hub = gStore->DiagnosticLargeVertex(v_i);
                    const uint64_t begin = (hub || worker.vertices == 0) ? bfs_diagnostic::now_ns() : 0;
                    if (worker.vertices++ == 0) worker.begin = begin;
                    found += F(v_i);
                    const uint64_t end = (hub || v_i == last) ? bfs_diagnostic::now_ns() : 0;
                    const uint64_t degree = bfs_diagnostic::observed_degree;
                    worker.edges += degree;
                    if (v_i == last) worker.end = end;
                    if (hub) worker.record_hub({v_i, degree, end-begin});
                  } else {
                    found += F(v_i);
                  }
                  ++done;
                }
                v_i++;
                word = word >> 1;
              }
            }
            return found;
          };
          if (dynamic_words) {
            #pragma omp for schedule(dynamic, 1) nowait
            for (size_t begin = 0; begin < words; begin += dynamic_words) {
              activated += visit_range(begin, std::min(words, begin + dynamic_words));
            }
          } else {
            activated += visit_range(words * self / threads, words * (self + 1) / threads);
          }
          prefetch_vertices += requested.vertices;
          prefetch_ranges += requested.ranges;
          prefetch_bytes += requested.bytes;
          bucket_vertices += bucket_requested.vertices;
          bucket_ranges += bucket_requested.ranges;
          bucket_bytes += bucket_requested.bytes;
        }
      }
      if (profile) bfs_diagnostic::emit(step, bfs_diagnostic::now_ns()-layer_start, workers);
      std::swap(active_in, active_out);
    }
    if (count_work) {
      uint64_t vertices = 0, edges = 0;
      for (const auto& worker : work) { vertices += worker.vertices; edges += worker.edges; }
      std::cout << "[BFS_WORK] " << step << ' ' << vertices << ' ' << edges << std::endl;
    }
    if (prefetch) {
      std::cout << "[FRONTIER_PREFETCH] vertices=" << prefetch_vertices
                << " ranges=" << prefetch_ranges << " bytes=" << prefetch_bytes
                << " ahead=" << prefetch_ahead << " batch=" << prefetch_batch
                << " gap_kb=" << FLAGS_frontier_prefetch_gap_kb << std::endl;
    }

    if (prefetch_buckets) {
      std::cout << "[BFS_BUCKET_PREFETCH] vertices=" << bucket_vertices
                << " ranges=" << bucket_ranges << " bytes=" << bucket_bytes << std::endl;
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


  if (result) *result = std::move(values);
  delete visited;
  delete active_in;
  delete active_out;
  return 0;
}
