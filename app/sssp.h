#pragma once

#include <algorithm>
#include <atomic>
#include <charconv>
#include <chrono>
#include <cstdint>
#include <iostream>
#include <limits>
#include <memory>
#include <string>
#include <string_view>
#include <vector>
#include <omp.h>
#include "core/LSMGraph.h"
#include "core/config.h"
#include "core/flags.h"
#include "util/bitmap.hpp"

using value_t = int64_t;

// Distance-prioritized label correction, with frozen source distances per
// round. This is not delta-stepping's separate light/heavy-edge algorithm.
int run_sssp(lsmgraph::LSMGraph* gStore,
             const lsmgraph::SequenceNumber_t seq = lsmgraph::MAX_SEQ_ID,
             std::vector<value_t>* result = nullptr) {
    using Vertex = lsmgraph::VertexId_t;
    const Vertex count = gStore->get_max_vertex_num();
    const value_t infinity = std::numeric_limits<value_t>::max();
    const auto root = FLAGS_source;
    const std::string mode = FLAGS_sssp_frontier_mode;
    if (result) result->clear();
    if (root >= count || FLAGS_thread_num == 0 ||
        (FLAGS_get_edges_type != "iterator" && FLAGS_get_edges_type != "vector") ||
        (mode != "legacy" && mode != "snapshot" && mode != "bucket") ||
        (mode == "bucket" && FLAGS_sssp_bucket_width == 0)) {
        std::cerr << "SSSP: invalid source, threads, adjacency, frontier mode or bucket width\n";
        return 1;
    }
    // get_edges(src, vector) always reads the latest state.
    if (FLAGS_get_edges_type == "vector" && seq != lsmgraph::MAX_SEQ_ID) {
        std::cerr << "SSSP: vector adjacency cannot read a snapshot sequence\n";
        return 1;
    }
    std::cout << " source=" << root << " sssp_frontier_mode=" << mode
              << " bucket_width=" << FLAGS_sssp_bucket_width << std::endl;

    std::vector<value_t> values(count, infinity);
    auto pending = std::make_unique<Bitmap>(count);
    auto next = std::make_unique<Bitmap>(count);
    values[root] = 0;
    pending->set_bit(root);
    std::atomic<bool> invalid{false};
    uint64_t rounds = 0, visits = 0, edges = 0, updates = 0, activated = 1;
    struct Task { Vertex vertex; value_t distance; };
    // O(pending vertices); do not copy the complete distance array each round.
    std::vector<std::vector<Task>> tasks(FLAGS_thread_num);
    // Per-round phase clocks only; they do not change scheduling or work.
    using Clock = std::chrono::steady_clock;
    const auto ms = [](Clock::time_point a, Clock::time_point b) {
        return std::chrono::duration<double, std::milli>(b - a).count();
    };
    std::vector<double> owner_ms(FLAGS_thread_num);
    double capture_total = 0, select_total = 0, relax_total = 0;
    double relax_max_total = 0, relax_avg_total = 0;
    // --frontier_prefetch (snapshot and bucket modes): same rounds, same
    // sources and same per-thread order; each thread first asks the store to
    // start reading what the sources ahead of its cursor need. Edge bodies
    // are requested up to prefetch_ahead sources ahead. The weights lie in
    // property pages whose position is written in those edge bodies, so they
    // are requested once the cursor has moved one batch past the edge-body
    // request (those pages have arrived by then), or reaches the source.
    const size_t dynamic_sources = FLAGS_sssp_dynamic_chunk;
    std::vector<size_t> chunk_ends(FLAGS_thread_num);
    const bool prefetch = FLAGS_frontier_prefetch;
    const bool prefetch_weights = prefetch && FLAGS_frontier_prefetch_properties;
    const size_t prefetch_batch = std::max<size_t>(1, FLAGS_frontier_prefetch_batch);
    const size_t prefetch_ahead = FLAGS_frontier_prefetch_ahead;
    // Not BFS's join distance: most rounds touch few vertices per file region.
    const size_t prefetch_gap = size_t(FLAGS_frontier_prefetch_sssp_gap_kb) << 10;
    struct Requested { size_t begin, end, at; };  // sources [begin, end), cursor when asked
    std::vector<std::vector<Vertex>> prefetch_ids(FLAGS_thread_num);
    std::vector<std::vector<Requested>> prefetch_waiting(FLAGS_thread_num);
    uint64_t prefetch_vertices = 0, prefetch_ranges = 0, prefetch_bytes = 0;
    uint64_t weight_ranges = 0, weight_bytes = 0;

    const auto visit = [&](Vertex src, value_t source_distance,
                           uint64_t& scanned, Bitmap* output) {
        uint64_t changed = 0;
        const auto relax = [&](Vertex dst, std::string_view payload) {
            ++scanned;
            value_t weight = 0;
            if (payload.empty()) { invalid.store(true, std::memory_order_relaxed); return; }
            const auto parsed = std::from_chars(payload.data(), payload.data()+payload.size(), weight);
            if (parsed.ec != std::errc{} || parsed.ptr != payload.data()+payload.size() ||
                weight < 0 || dst >= count || source_distance == infinity ||
                source_distance >= infinity-weight) {
                invalid.store(true, std::memory_order_relaxed);
                return;
            }
            const value_t candidate = source_distance + weight;
            value_t current = __atomic_load_n(&values[dst], __ATOMIC_RELAXED);
            while (candidate < current) {
                if (__atomic_compare_exchange_n(&values[dst], &current, candidate, true,
                                                __ATOMIC_RELAXED, __ATOMIC_RELAXED)) {
                    output->set_bit(dst);
                    ++changed;
                    break;
                }
            }
        };
        if (FLAGS_get_edges_type == "vector") {
            std::vector<lsmgraph::Edge> adjacent;
            gStore->get_edges(src, adjacent);
            for (const auto& edge : adjacent) {
                // Vector reads return deletion markers; the iterator drops them.
                if (edge.marker()) continue;
                const auto payload = edge.property();
                relax(edge.destination(), payload);
            }
        } else {
            for (auto it = gStore->get_edges(src, seq); it.valid(); it.next()) {
#ifdef LSMG_HAS_EDGE_PROJECTION
                if (FLAGS_sssp_property_view) {
                    const char* data = nullptr; size_t size = 0;
                    it.property_view(&data, &size);
                    relax(it.dst_id(), data ? std::string_view(data, size) : std::string_view());
                } else
#endif
                {
                    const auto payload = it.edge_data();
                    relax(it.dst_id(), payload);
                }
            }
        }
        return changed;
    };

    if (mode == "legacy") {
        while (activated) {
            std::cout << "step=" << (++rounds) << " activated=" << activated << std::endl;
            activated = 0;
            next->clear();
            uint64_t round_visits = 0, round_edges = 0;
            #pragma omp parallel for num_threads(FLAGS_thread_num) reduction(+:activated,round_visits,round_edges)
            for (Vertex begin = 0; begin < count; begin += 64) {
                auto word = pending->data[WORD_OFFSET(begin)];
                while (word) {
                    const unsigned bit = __builtin_ctzl(word);
                    const Vertex src = begin + bit;
                    const auto distance = __atomic_load_n(&values[src], __ATOMIC_RELAXED);
                    activated += visit(src, distance, round_edges, next.get());
                    ++round_visits;
                    word &= word-1;
                }
            }
            visits += round_visits; edges += round_edges; updates += activated;
            if (invalid.load(std::memory_order_relaxed)) break;
            std::swap(pending, next);
        }
    } else {
        for (;;) {
            value_t minimum = infinity;
            uint64_t pending_vertices = 0;
            const auto capture_begin = Clock::now();
            for (auto& local : tasks) local.clear();
            // No relaxation runs until every worker has captured its sources.
            #pragma omp parallel num_threads(FLAGS_thread_num) reduction(min:minimum) reduction(+:pending_vertices)
            {
                auto& local = tasks[omp_get_thread_num()];
                #pragma omp for schedule(static)
                for (Vertex begin = 0; begin < count; begin += 64) {
                    auto word = pending->data[WORD_OFFSET(begin)];
                    while (word) {
                        const unsigned bit = __builtin_ctzl(word);
                        const Vertex src = begin + bit;
                        const value_t distance = values[src];
                        local.push_back({src, distance});
                        minimum = std::min(minimum, distance);
                        ++pending_vertices;
                        word &= word-1;
                    }
                }
            }
            if (!pending_vertices) break;
            const auto select_begin = Clock::now();
            const uint64_t bucket = mode == "bucket" ?
                static_cast<uint64_t>(minimum) / FLAGS_sssp_bucket_width : 0;
            uint64_t selected = 0;
            // Each frontier word belongs to one worker. Clear selected bits
            // before any destination CAS can enqueue a new improvement.
            #pragma omp parallel for num_threads(FLAGS_thread_num) schedule(static) reduction(+:selected)
            for (size_t owner = 0; owner < tasks.size(); ++owner) {
                auto& local = tasks[owner];
                size_t keep = 0;
                for (const auto task : local) {
                    if (mode == "snapshot" || static_cast<uint64_t>(task.distance) /
                        FLAGS_sssp_bucket_width == bucket) {
                        pending->data[WORD_OFFSET(task.vertex)] &= ~(1ul << BIT_OFFSET(task.vertex));
                        local[keep++] = task;
                    }
                }
                local.resize(keep);
                selected += keep;
            }
            uint64_t round_edges = 0, round_updates = 0;
            const auto relax_begin = Clock::now();
            if (dynamic_sources) {
                size_t chunks = 0;
                for (size_t owner = 0; owner < tasks.size(); ++owner) {
                    const size_t size = tasks[owner].size();
                    chunks += size / dynamic_sources + (size % dynamic_sources != 0);
                    chunk_ends[owner] = chunks;
                }
            }
            std::fill(owner_ms.begin(), owner_ms.end(), 0.0);
            #pragma omp parallel num_threads(FLAGS_thread_num) reduction(+:round_edges,round_updates,prefetch_vertices,prefetch_ranges,prefetch_bytes,weight_ranges,weight_bytes)
            {
                const size_t worker = omp_get_thread_num();
                double working_ms = 0;
                auto relax_range = [&](const std::vector<Task>& local, size_t first, size_t stop) {
                    const auto start = Clock::now();
                    if (!prefetch) {
                        for (size_t i = first; i < stop; ++i)
                            round_updates += visit(local[i].vertex, local[i].distance, round_edges, pending.get());
                    } else {
                        auto& ids = prefetch_ids[worker];
                        auto& waiting = prefetch_waiting[worker];
                        waiting.clear();
                        lsmgraph::EdgePrefetchStats bodies, weights;
                        size_t next = first;   // first source whose edge bodies are not requested
                        size_t head = 0;   // first entry of waiting whose weights are not requested
                        const auto collect = [&](size_t begin, size_t end) {
                            ids.clear();
                            for (size_t k = begin; k < end; ++k) ids.push_back(local[k].vertex);
                        };
                        for (size_t i = first; i < stop; ++i) {
                            if (next < stop && (next <= i || next - i < prefetch_ahead)) {
                                const size_t end = std::min(stop, next + prefetch_batch);
                                collect(next, end);
                                gStore->prefetch_edges(ids.data(), ids.size(), prefetch_gap, &bodies);
                                if (prefetch_weights) waiting.push_back({next, end, i});
                                next = end;
                            }
                            while (head < waiting.size() &&
                                   (i >= waiting[head].begin || i - waiting[head].at >= prefetch_batch)) {
                                collect(waiting[head].begin, waiting[head].end);
                                gStore->prefetch_properties(ids.data(), ids.size(), prefetch_gap, &weights);
                                ++head;
                            }
                            round_updates += visit(local[i].vertex, local[i].distance, round_edges, pending.get());
                        }
                        prefetch_vertices += bodies.vertices;
                        prefetch_ranges += bodies.ranges;
                        prefetch_bytes += bodies.bytes;
                        weight_ranges += weights.ranges;
                        weight_bytes += weights.bytes;
                    }
                    working_ms += ms(start, Clock::now());
                };
                if (dynamic_sources) {
                    #pragma omp for schedule(dynamic,1) nowait
                    for (size_t c = 0; c < chunk_ends.back(); ++c) {
                        const size_t owner = std::upper_bound(chunk_ends.begin(), chunk_ends.end(), c) - chunk_ends.begin();
                        const auto& local = tasks[owner];
                        const size_t first = (c - (owner ? chunk_ends[owner-1] : 0)) * dynamic_sources;
                        relax_range(local, first, std::min(local.size(), first + dynamic_sources));
                    }
                } else {
                    #pragma omp for schedule(static) nowait
                    for (size_t owner = 0; owner < tasks.size(); ++owner)
                        relax_range(tasks[owner], 0, tasks[owner].size());
                }
                owner_ms[worker] = working_ms;
            }
            const auto relax_end = Clock::now();
            // Per-worker time in relaxation, including storage waits inside its slices.
            double owner_max = 0, owner_sum = 0;
            for (const double t : owner_ms) { owner_max = std::max(owner_max, t); owner_sum += t; }
            const double owner_avg = owner_sum / owner_ms.size();
            const double capture = ms(capture_begin, select_begin);
            const double select = ms(select_begin, relax_begin);
            const double relax = ms(relax_begin, relax_end);
            capture_total += capture; select_total += select; relax_total += relax;
            relax_max_total += owner_max; relax_avg_total += owner_avg;
            ++rounds; visits += selected; edges += round_edges; updates += round_updates;
            std::cout << "step=" << rounds << " active_vertices=" << selected
                      << " pending_vertices=" << pending_vertices << " bucket=" << bucket
                      << " scanned_edges=" << round_edges << " updates=" << round_updates
                      << " capture_ms=" << capture << " select_ms=" << select
                      << " relax_ms=" << relax << " relax_thread_max_ms=" << owner_max
                      << " relax_thread_avg_ms=" << owner_avg << std::endl;
            if (invalid.load(std::memory_order_relaxed)) break;
        }
    }
    if (invalid.load(std::memory_order_relaxed)) {
        std::cerr << "SSSP: invalid non-negative integer weight, destination or distance overflow\n";
        return 1;
    }
    unsigned __int128 sum = 0;
    #pragma omp parallel for num_threads(FLAGS_thread_num) reduction(+:sum)
    for (Vertex i = 0; i < count; ++i)
        if (values[i] != infinity) sum += static_cast<uint64_t>(values[i]);
    if (sum > static_cast<uint64_t>(infinity)) {
        std::cerr << "SSSP: distance sum exceeds int64_t\n";
        return 1;
    }
    std::cout << " sum=" << static_cast<value_t>(sum) << std::endl;
    std::cout << "[SSSP_WORK] {\"mode\":\"" << mode << "\",\"rounds\":" << rounds
              << ",\"vertex_visits\":" << visits << ",\"scanned_edges\":" << edges
              << ",\"successful_updates\":" << updates << ",\"bucket_width\":"
              << FLAGS_sssp_bucket_width << ",\"property_view\":"
              << (FLAGS_sssp_property_view ? "true" : "false")
              << ",\"capture_ms\":" << capture_total << ",\"select_ms\":" << select_total
              << ",\"relax_ms\":" << relax_total << ",\"relax_thread_max_ms\":" << relax_max_total
              << ",\"relax_thread_avg_ms\":" << relax_avg_total << "}" << std::endl;
    if (prefetch && mode != "legacy") {
        std::cout << "[SSSP_FRONTIER_PREFETCH] vertices=" << prefetch_vertices
                  << " ranges=" << prefetch_ranges << " bytes=" << prefetch_bytes
                  << " property_ranges=" << weight_ranges << " property_bytes=" << weight_bytes
                  << " ahead=" << prefetch_ahead << " batch=" << prefetch_batch
                  << " gap_kb=" << FLAGS_frontier_prefetch_sssp_gap_kb << std::endl;
    }
    if (result) *result = std::move(values);
    return 0;
}
