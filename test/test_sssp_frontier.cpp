// SSSP (app/sssp.h) against an independent Dijkstra, full distance vectors.
// Part 1 is the 10-29 regression on small vertices (MemTable, flushed and
// compacted, multi-source). Part 2 runs a large vertex in the bucket layer:
// zero-copy disjoint runs, a buffer overlapping its base (materialized), and
// a snapshot cut taken before overwrites, deletes and a new shortcut.
#include <chrono>
#include <filesystem>
#include <iostream>
#include <limits>
#include <map>
#include <memory>
#include <queue>
#include <stdexcept>
#include <tuple>
#include <unistd.h>
#include "core/lsmstore.h"
#include "core/edge_iterator.h"
#include "app/sssp.h"

namespace {

using Adjacency = std::map<uint64_t, std::map<uint64_t, int64_t>>;
constexpr int64_t kInfinity = std::numeric_limits<int64_t>::max();

void Check(bool condition, const std::string& message) {
    if (!condition) throw std::runtime_error(message);
}

std::vector<int64_t> Dijkstra(const Adjacency& adjacent, size_t count, uint64_t root) {
    std::vector<int64_t> expected(count, kInfinity);
    using Entry = std::pair<int64_t, uint64_t>;
    std::priority_queue<Entry, std::vector<Entry>, std::greater<Entry>> queue;
    expected[root] = 0;
    queue.emplace(0, root);
    while (!queue.empty()) {
        auto [distance, u] = queue.top();
        queue.pop();
        if (distance != expected[u]) continue;
        const auto found = adjacent.find(u);
        if (found == adjacent.end()) continue;
        for (auto [v, weight] : found->second) {
            if (distance + weight < expected[v]) {
                expected[v] = distance + weight;
                queue.emplace(expected[v], v);
            }
        }
    }
    return expected;
}

// Every frontier mode, bucket width, property path and thread count.
void RunAll(lsmgraph::LSMGraph* store, lsmgraph::SequenceNumber_t seq,
            const std::vector<int64_t>& expected, const std::string& where,
            bool with_vector = true) {
    for (const auto& mode : {"legacy", "snapshot", "bucket"}) {
        FLAGS_sssp_frontier_mode = mode;
        for (auto width : {1u, 16u, 64u}) {
            if (width != 16 && std::string(mode) != "bucket") continue;
            FLAGS_sssp_bucket_width = width;
            for (bool view : {false, true}) {
                FLAGS_sssp_property_view = view;
                for (const auto& type : {"iterator", "vector"}) {
                    if (!with_vector && std::string(type) == "vector") continue;
                    FLAGS_get_edges_type = type;
                    for (auto threads : {1u, 4u}) {
                        FLAGS_thread_num = threads;
                        std::vector<int64_t> actual;
                        const std::string label = where + " mode=" + mode + " width=" +
                            std::to_string(width) + " view=" + std::to_string(view) +
                            " type=" + type + " threads=" + std::to_string(threads);
                        Check(run_sssp(store, seq, &actual) == 0, label + ": SSSP returned error");
                        if (actual != expected) {
                            size_t v = 0;
                            while (v < actual.size() && v < expected.size() && actual[v] == expected[v]) ++v;
                            Check(false, label + ": distances differ from Dijkstra, first at vertex " +
                                  std::to_string(v) + " actual=" + (v < actual.size() ? std::to_string(actual[v]) : "-") +
                                  " expected=" + (v < expected.size() ? std::to_string(expected[v]) : "-"));
                        }
                    }
                }
            }
        }
    }
    FLAGS_sssp_frontier_mode = "bucket";
    FLAGS_sssp_bucket_width = 16;
    FLAGS_sssp_property_view = true;
    FLAGS_get_edges_type = "iterator";
    FLAGS_thread_num = 4;
    const bool saved_prefetch = FLAGS_frontier_prefetch;
    for (unsigned chunk : {1u, 7u, 512u}) {
        FLAGS_sssp_dynamic_chunk = chunk;
        for (bool prefetch : {false, true}) {
            FLAGS_frontier_prefetch = prefetch;
            std::vector<int64_t> actual;
            Check(run_sssp(store, seq, &actual) == 0 && actual == expected,
                  where + ": dynamic SSSP differs from Dijkstra");
        }
    }
    FLAGS_frontier_prefetch = saved_prefetch;
    FLAGS_sssp_dynamic_chunk = 0;
}

void SmallVertices() {
    const auto path = std::filesystem::temp_directory_path() /
        ("lsmg_sssp_" + std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
    std::filesystem::create_directory(path);
    FLAGS_db_path = path.string();
    FLAGS_mmap_path = (path / "index.mmap").string();
    FLAGS_large_vertex = 0;
    FLAGS_release_sst_pages_interval_ms = 0;
    FLAGS_release_write_memory = false;
    FLAGS_source = 0;
    constexpr size_t count = 130;
    using WeightedEdge = std::tuple<uint64_t, uint64_t, int64_t>;
    std::vector<WeightedEdge> edges{{0, 1, 63}, {0, 2, 17}, {2, 1, 0},
                                  {1, 3, 8}, {2, 3, 40}, {3, 4, 0}, {4, 3, 0},
                                  {0, 128, 123456789012345678LL}};
    // Sources in different bitmap words compete to improve vertex 127.
    for (uint64_t i = 5; i < 127; ++i) {
        edges.emplace_back(0, i, 200 - i);
        edges.emplace_back(i, 127, i % 7);
    }
    Adjacency adjacent;
    for (const auto& [u, v, w] : edges) adjacent[u][v] = w;
    const auto expected = Dijkstra(adjacent, count, 0);
    {
        lsmgraph::LSMStore store(path.string(), count, 2, 2);
        for (size_t i = 0; i < count; ++i) store.new_vertex(false);
        store.put_edge(129, 129, "0");
        for (const auto& [u, v, w] : edges) store.put_edge(u, v, std::to_string(w));
        for (int storage = 0; storage < 3; ++storage) {
            if (storage == 1) {
                // OnlineCheckpoint alone left the edges in the MemTable here
                // (L0 was empty when ForceCompactL0 ran): flush first.
                store.OnlineCheckpoint();
                store.ForceFlushMemTable(); store.WaitForBackgroundFlush();
                store.ForceCompactL0(); store.WaitForBackgroundFlush();
            }
            if (storage == 2) {
                // The same winner in a new MemTable forces multi-source
                // materialization without changing the reference graph.
                store.put_edge(2, 1, "0");
                store.put_edge(2, 3, "40");
            }
            RunAll(&store, lsmgraph::MAX_SEQ_ID, expected, "small storage=" + std::to_string(storage));
            // The frontier prefetch only issues read requests. A batch of one
            // requests every source on its own; without the property step the
            // weights are simply read by faults.
            FLAGS_frontier_prefetch = true;
            for (const auto batch : {1u, 2048u}) {
                for (const bool properties : {true, false}) {
                    FLAGS_frontier_prefetch_batch = batch;
                    FLAGS_frontier_prefetch_properties = properties;
                    RunAll(&store, lsmgraph::MAX_SEQ_ID, expected, "small storage=" +
                           std::to_string(storage) + " prefetch batch=" + std::to_string(batch) +
                           " properties=" + std::to_string(properties));
                }
            }
            FLAGS_frontier_prefetch = false;
            FLAGS_frontier_prefetch_batch = 2048;
            FLAGS_frontier_prefetch_properties = true;
            if (storage >= 1) {
                // Compacted fragments exist: both steps must find them.
                std::vector<lsmgraph::VertexId_t> all(count);
                for (size_t i = 0; i < count; ++i) all[i] = i;
                lsmgraph::EdgePrefetchStats bodies, weights;
                store.prefetch_edges(all.data(), all.size(), 0, &bodies);
                store.prefetch_properties(all.data(), all.size(), 0, &weights);
                Check(bodies.vertices > 0 && bodies.ranges > 0 && bodies.bytes > 0,
                      "edge-body prefetch found no compacted fragment");
                Check(weights.vertices == bodies.vertices && weights.ranges > 0 && weights.bytes > 0,
                      "property prefetch found no property range");
            }
        }
        for (const auto& bad : {"", "x", "12x", "-1", "9223372036854775808"}) {
            store.put_edge(0, 128, bad);
            for (const auto& type : {"iterator", "vector"}) {
                FLAGS_get_edges_type = type;
                std::vector<int64_t> actual{123};
                Check(run_sssp(&store, lsmgraph::MAX_SEQ_ID, &actual) != 0, "invalid weight accepted");
                Check(actual.empty(), "failed SSSP returned partial distances");
            }
        }
        store.put_edge(0, 128, "9223372036854775806");
        store.put_edge(128, 1, "2");
        Check(run_sssp(&store) != 0, "distance overflow accepted");
        FLAGS_source = count;
        Check(run_sssp(&store) != 0, "out-of-range source accepted");
        FLAGS_source = 0;
        FLAGS_get_edges_type = "unknown";
        Check(run_sssp(&store) != 0, "unknown adjacency type accepted");
        FLAGS_get_edges_type = "iterator";
        FLAGS_sssp_frontier_mode = "bucket";
        FLAGS_sssp_bucket_width = 0;
        Check(run_sssp(&store) != 0, "zero bucket width accepted");
        FLAGS_sssp_bucket_width = 16;
        FLAGS_sssp_frontier_mode = "unknown";
        Check(run_sssp(&store) != 0, "unknown frontier mode accepted");
        FLAGS_sssp_frontier_mode = "bucket";
    }
    std::filesystem::remove_all(path);
    std::cout << "[TEST] SSSP small vertices PASS\n";
}

// Source is a large vertex whose out-edges span all 64 bucket dst ranges.
void LargeVertex(bool mmap) {
    using namespace lsmgraph;
    constexpr VertexId_t kHub = 7, kCount = 4096;
    const auto root = std::filesystem::temp_directory_path() /
        ("lsmg_sssp_large_" + std::to_string(getpid()) + "_" + std::to_string(mmap));
    std::filesystem::create_directories(root);
    FLAGS_db_path = root.string(); FLAGS_mmap_path = (root / "index.mmap").string();
    FLAGS_LOAD_OLD_DATA = false; FLAGS_support_mulversion = true; FLAGS_OPEN_SSTDATA_CACHE = mmap;
    FLAGS_thread_num = 2; FLAGS_memtable_num = 4; FLAGS_max_subcompactions = 1;
    FLAGS_large_vertex = 64; FLAGS_bucket_count = 64; FLAGS_bucket_buffer_capacity = 100000;
    FLAGS_bucket_delta_threshold = 100000; FLAGS_bucket_read_compaction = false;
    FLAGS_bucket_compaction_interval_ms = 60000; FLAGS_release_write_memory = false;
    FLAGS_bucket_only_read = true; FLAGS_source = kHub;
    {
        LSMGraph* raw = nullptr;
        LSMGraph::open(root.string(), kCount, &raw);
        std::unique_ptr<LSMGraph> owner(raw);
        LSMGraph& graph = *owner;
        for (VertexId_t i = 0; i < kCount; ++i) graph.new_vertex();
        graph.register_large_vertex(kHub);

        Adjacency model;
        const auto put = [&](uint64_t u, uint64_t v, int64_t w) {
            model[u][v] = w;
            graph.put_edge(u, v, std::to_string(w));
        };
        // Hub reaches every 3rd vertex with a long edge; small chains (out
        // degree < 64) later find shorter routes, so labels are corrected.
        for (VertexId_t dst = 0; dst < kCount; dst += 3)
            if (dst != kHub) put(kHub, dst, 40 + (dst * 7) % 64);
        for (VertexId_t v = 0; v + 1 < kCount; ++v) {
            if (v == kHub) continue;
            put(v, v + 1, v % 5);
            if (v % 17 == 0) put(v, (v * 13 + 5) % kCount, v % 3);
        }
        const auto cut = graph.OnlineCheckpoint();
        const auto at_cut = Dijkstra(model, kCount, kHub);

        // After the cut: overwrite, delete and add hub edges (new versions in
        // the same bucket files), plus a new zero-weight shortcut.
        for (VertexId_t dst = 0; dst < kCount; dst += 15)
            if (dst != kHub) put(kHub, dst, (dst * 3) % 11);
        for (VertexId_t dst = 6; dst < kCount; dst += 21) {
            if (dst == kHub || !model[kHub].count(dst)) continue;
            model[kHub].erase(dst);
            graph.put_edge(kHub, dst, "~DELETED~");
        }
        put(kHub, kCount - 1, 0);
        graph.ConsolidateLargeVertices();
        auto latest = Dijkstra(model, kCount, kHub);
        Check(latest != at_cut, "post-cut writes must change the reference distances");

        // Vector reads cannot honor a snapshot.
        FLAGS_get_edges_type = "vector";
        Check(run_sssp(&graph, cut) != 0, "vector SSSP accepted a snapshot sequence");
        FLAGS_get_edges_type = "iterator";

        const std::string tag = " mmap=" + std::to_string(mmap);
        reset_edge_counters();
        RunAll(&graph, MAX_SEQ_ID, latest, "consolidated latest" + tag);
        RunAll(&graph, cut, at_cut, "consolidated cut" + tag, false);
        Check(g_iter_disjoint_runs.load() > 0, "consolidated hub did not take the zero-copy path");
        // Large vertices are skipped by the prefetch; the rounds must not change.
        FLAGS_frontier_prefetch = true;
        RunAll(&graph, MAX_SEQ_ID, latest, "consolidated latest prefetch" + tag);
        RunAll(&graph, cut, at_cut, "consolidated cut prefetch" + tag, false);
        FLAGS_frontier_prefetch = false;

        // An unflushed overwrite overlaps its bucket's base run.
        put(kHub, 300, 1);
        latest = Dijkstra(model, kCount, kHub);
        reset_edge_counters();
        RunAll(&graph, MAX_SEQ_ID, latest, "buffer over base" + tag);
        RunAll(&graph, cut, at_cut, "buffer over base cut" + tag, false);
        Check(g_iter_materialized.load() > 0, "overlapping hub runs were not materialized");
        graph.ReleaseCheckpoint(cut);
    }
    std::error_code ignored;
    std::filesystem::remove_all(root, ignored);
    std::cout << "[TEST] SSSP large vertex mmap=" << mmap << " PASS\n";
}

}  // namespace

int main(int argc, char** argv) {
    google::ParseCommandLineFlags(&argc, &argv, true);
    try {
        SmallVertices();
        // Mapped SSTs only, as in the experiments: with OPEN_SSTDATA_CACHE=false
        // the iterator currently returns no small-vertex edges from SSTs.
        LargeVertex(true);
        std::cout << "[TEST] SSSP correctness PASS\n";
        return 0;
    } catch (const std::exception& error) {
        std::cerr << "[TEST] SSSP correctness FAIL: " << error.what() << '\n';
        return 1;
    }
}
