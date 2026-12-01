#pragma once

#include "core/LSMGraph.h"
#include "core/flags.h"
#include "app/scan_prefetch.h"
#include "util/atomic.hpp"
#include <algorithm>
#include <array>
#include <memory>
#include <sys/resource.h>
#include <vector>

namespace lsmgraph {

struct PageRankWork {
  int64_t rounds = 0, scans = 0, edges = 0;
};

namespace pagerank_detail {
using Vertex = VertexId_t;
constexpr int kRounds = 5;

struct Hub {
  Vertex src;
  std::vector<Vertex> cuts;
};

// An ordinary job covers [src, end). For a shard end == src and dst selects
// one disjoint range. The first shard owns this vertex's logical scan and hint.
struct Job {
  Vertex src, end;
  BucketDstRange dst;
};

inline std::vector<Job> make_jobs(Vertex n, Vertex chunk, std::vector<Hub>& hubs) {
  std::sort(hubs.begin(), hubs.end(), [](const Hub& a, const Hub& b) { return a.src < b.src; });
  std::vector<Job> jobs;
  size_t capacity = n / chunk + 1;
  for (const auto& hub : hubs) capacity += hub.cuts.size() + 2;
  jobs.reserve(capacity);
  size_t h = 0;
  for (Vertex block = 0; block < n;) {
    const Vertex end = block + std::min(chunk, n - block);
    Vertex first = block;
    while (h < hubs.size() && hubs[h].src < end) {
      const auto& hub = hubs[h++];
      if (first < hub.src) jobs.push_back({first, hub.src, {}});
      Vertex low = 0;
      for (auto next : hub.cuts) {
        jobs.push_back({hub.src, hub.src, {low, next}});
        low = next;
      }
      jobs.push_back({hub.src, hub.src, {low, BucketDstRange{}.end}});
      first = hub.src + 1;
    }
    if (first < end) jobs.push_back({first, end, {}});
    block = end;
  }
  return jobs;
}

struct alignas(64) Worker {
  int64_t edges = 0, scans = 0, shard_edges = 0, shards = 0;
  double finish = 0, cpu = 0;
  long minor = 0, major = 0;
  rusage before{};
  void start(bool enabled) {
    if (enabled) getrusage(RUSAGE_THREAD, &before);
  }
  void stop(bool enabled, double start_time) {
    if (!enabled) return;
    finish = omp_get_wtime() - start_time;
    rusage after{};
    getrusage(RUSAGE_THREAD, &after);
    auto seconds = [](timeval t) { return double(t.tv_sec) + t.tv_usec * 1e-6; };
    cpu = seconds(after.ru_utime) + seconds(after.ru_stime)
        - seconds(before.ru_utime) - seconds(before.ru_stime);
    minor = after.ru_minflt - before.ru_minflt;
    major = after.ru_majflt - before.ru_majflt;
  }
};

inline int64_t push(EdgeIterator& edges, double* out, double contribution) {
  int64_t count = 0;
  for (; edges.valid(); edges.next(), ++count) write_add(&out[edges.dst_id()], contribution);
  return count;
}
} // namespace pagerank_detail
} // namespace lsmgraph

inline int run_pagerank(lsmgraph::LSMGraph& graph, lsmgraph::SequenceNumber_t seq = lsmgraph::MAX_SEQ_ID,
                        std::unique_ptr<double[]>* result = nullptr, lsmgraph::PageRankWork* work = nullptr) {
  using namespace lsmgraph::pagerank_detail;
  const Vertex n = graph.get_max_vertex_num();
  const int threads = FLAGS_thread_num;
  const auto scan_grain = lsmgraph::scan_tile_grain(graph, "pagerank", threads, FLAGS_pagerank_vertex_chunk);
  const Vertex chunk = scan_grain ? scan_grain : FLAGS_pagerank_vertex_chunk;
  const uint64_t grain = FLAGS_pagerank_shard_edges;
  const bool diagnostics = FLAGS_pagerank_worker_stats;
  if (chunk == 0 || threads <= 0) throw std::invalid_argument("invalid PageRank scheduling parameters");
  lsmgraph::ScanReadAhead scan(graph, n, threads, FLAGS_pagerank_bucket_prefetch);
  std::unique_ptr<double[]> scores(new double[n]);
  std::unique_ptr<uint32_t[]> degrees(new uint32_t[n]);
  const double initial = n ? 1.0 / n : 0.0;
  const double damping = 0.8;
  const double base = n ? (1.0 - damping) / n : 0.0;

  std::array<std::vector<Worker>, kRounds + 1> samples;
  for (auto& phase : samples) phase.resize(threads);
  std::vector<std::vector<Hub>> local_hubs(threads);
  std::array<double, kRounds + 1> elapsed{}, update{};
  double start = omp_get_wtime();
  #pragma omp parallel num_threads(threads)
  {
    const auto tid = omp_get_thread_num();
    auto& s = samples[0][tid];
    s.start(diagnostics);
    #pragma omp for schedule(dynamic, chunk) nowait
    for (Vertex v = 0; v < n; ++v) {
      scan.look_ahead(v);
      scores[v] = initial;
      uint64_t degree = 0;
      auto it = graph.get_scan_edges(v, seq);
      if (grain) {
        uint64_t next_cut = grain;
        Hub* hub = nullptr;
        for (; it.valid(); it.next(), ++degree) {
          if (degree != next_cut) continue;
          if (!hub) {
            if (!graph.can_scan_bucket_ranges(v)) continue;
            local_hubs[tid].push_back({v, {}});
            hub = &local_hubs[tid].back();
          }
          hub->cuts.push_back(it.dst_id());
          next_cut += grain;
        }
      } else {
        for (; it.valid(); it.next()) ++degree;
      }
      degrees[v] = degree;
      s.edges += degree;
      ++s.scans;
    }
    s.stop(diagnostics, start);
  }
  elapsed[0] = omp_get_wtime() - start;
  const double plan_start = omp_get_wtime();
  std::vector<Hub> hubs;
  for (auto& local : local_hubs)
    for (auto& hub : local) hubs.push_back(std::move(hub));
  auto jobs = make_jobs(n, chunk, hubs);
  const auto hub_count = hubs.size();
  size_t shard_count = 0;
  for (const auto& hub : hubs) shard_count += hub.cuts.size() + 1;
  std::vector<Hub>().swap(hubs);
  const double plan_seconds = omp_get_wtime() - plan_start;
  std::vector<double> outgoing(n, 0.0);
  for (int round = 1; round <= kRounds; ++round) {
    start = omp_get_wtime();
    double dangling = 0;
    #pragma omp parallel num_threads(threads) reduction(+:dangling)
    {
      auto& s = samples[round][omp_get_thread_num()];
      s.start(diagnostics);
      #pragma omp for schedule(dynamic, 1) nowait
      for (size_t j = 0; j < jobs.size(); ++j) {
        const auto& job = jobs[j];
        if (job.src == job.end) {
          if (job.dst.begin == 0) { scan.look_ahead(job.src); ++s.scans; }
          auto it = graph.get_bucket_scan_range(job.src, seq, job.dst);
          const auto count = push(it, outgoing.data(), scores[job.src] / degrees[job.src]);
          s.edges += count;
          s.shard_edges += count;
          ++s.shards;
          continue;
        }
        for (Vertex v = job.src; v < job.end; ++v) {
          scan.look_ahead(v);
          if (!degrees[v]) { dangling += scores[v]; continue; }
          auto it = graph.get_scan_edges(v, seq);
          s.edges += push(it, outgoing.data(), scores[v] / degrees[v]);
          ++s.scans;
        }
      }
      s.stop(diagnostics, start);
    }
    elapsed[round] = omp_get_wtime() - start;
    const double update_start = omp_get_wtime();
    #pragma omp parallel for num_threads(threads)
    for (Vertex v = 0; v < n; ++v) {
      scores[v] = base + damping * (outgoing[v] + dangling / n);
      outgoing[v] = 0;
    }
    update[round] = omp_get_wtime() - update_start;
  }
  double sum = 0;
  #pragma omp parallel for num_threads(threads) reduction(+:sum)
  for (Vertex v = 0; v < n; ++v) sum += scores[v];

  lsmgraph::PageRankWork total{kRounds, 0, 0};
  for (int round = 0; round <= kRounds; ++round) {
    if (diagnostics) std::cout << "[PR_ROUND] round=" << round << " scan_s=" << elapsed[round]
                               << " update_s=" << update[round] << '\n';
    for (int t = 0; t < threads; ++t) {
      const auto& s = samples[round][t];
      total.edges += s.edges;
      total.scans += s.scans;
      if (diagnostics)
        std::cout << "[PR_WORKER] round=" << round << " worker=" << t << " edges=" << s.edges
            << " scans=" << s.scans << " shards=" << s.shards << " shard_edges=" << s.shard_edges
            << " finish_s=" << s.finish << " cpu_s=" << s.cpu
            << " minor_faults=" << s.minor << " major_faults=" << s.major << '\n';
    }
  }
  if (diagnostics) std::cout << "[PR_PLAN] chunk=" << chunk << " grain=" << grain << " hubs=" << hub_count
      << " shards=" << shard_count << " plan_s=" << plan_seconds << " jobs=" << jobs.size() << '\n';
  std::cout << "sum=" << sum << '\n';
  scan.report("pagerank");
  lsmgraph::SSTDataCache::ReportScanMappings(std::cout, "pagerank");
  if (result) *result = std::move(scores);
  if (work) *work = total;
  return 0;
}
