#include <algorithm>
#include <atomic>
#include <chrono>
#include <filesystem>
#include <iostream>
#include <mutex>
#include <random>
#include <stdexcept>
#include <string>
#include <thread>
#include <unordered_set>
#include <vector>

#include <gflags/gflags.h>

#include "core/LSMGraph.h"
#include "core/bucket.h"
#include "core/flags.h"
#include "util/loader.h"

DEFINE_bool(checkpoint_use_dataset, false,
            "load --dataset_path and run the parameterized read/write test");
DEFINE_uint64(checkpoint_max_edges, 0,
              "maximum dataset edges to write; 0 writes the whole dataset");
DEFINE_uint64(checkpoint_interval_edges, 1000000,
              "trigger one online checkpoint after this many new edges; "
              "0 disables intermediate checkpoints");
DEFINE_uint32(checkpoint_writer_threads, 4, "concurrent writer threads");
DEFINE_uint32(checkpoint_reader_threads, 2, "concurrent random reader threads");
DEFINE_uint32(checkpoint_batch_size, 1024, "edges per put_edges_batch call");
DEFINE_uint32(checkpoint_verify_samples, 1000,
              "sampled point reads checked after the final checkpoint");
DEFINE_uint32(checkpoint_max_count, 0,
              "maximum intermediate checkpoints; 0 means unlimited");
DEFINE_uint64(checkpoint_synthetic_vertices, 4096,
              "vertex count in synthetic regression mode");
DEFINE_uint64(checkpoint_synthetic_small_edges, 16,
              "small-vertex edges in synthetic regression mode");
DEFINE_uint64(checkpoint_synthetic_large_edges, 128,
              "initial large-vertex edges in synthetic regression mode");
DEFINE_uint64(checkpoint_synthetic_concurrent_edges, 512,
              "edges written concurrently with checkpoint in synthetic mode");

namespace {

size_t LatestCount(lsmgraph::LSMGraph* graph, lsmgraph::VertexId_t src) {
  std::vector<lsmgraph::Edge> edges;
  graph->get_edges(src, edges);
  std::unordered_set<lsmgraph::VertexId_t> destinations;
  for (const auto& edge : edges) destinations.insert(edge.destination());
  if (destinations.size() != edges.size()) {
    throw std::runtime_error("latest adjacency contains duplicate dst");
  }
  return edges.size();
}

size_t SnapshotCount(lsmgraph::LSMGraph* graph, lsmgraph::VertexId_t src,
                     lsmgraph::SequenceNumber_t sequence) {
  std::unordered_set<lsmgraph::VertexId_t> destinations;
  for (auto it = graph->get_edges(src, sequence); it.valid(); it.next()) {
    if (!it.marker()) destinations.insert(it.dst_id());
  }
  return destinations.size();
}

}  // namespace

int RunSynthetic() {
  const lsmgraph::VertexId_t kVertexCount =
      static_cast<lsmgraph::VertexId_t>(FLAGS_checkpoint_synthetic_vertices);
  constexpr lsmgraph::VertexId_t kSmallSrc = 10;
  constexpr lsmgraph::VertexId_t kLargeSrc = 20;
  const size_t kSmallEdges = FLAGS_checkpoint_synthetic_small_edges;
  const size_t kInitialLargeEdges = FLAGS_checkpoint_synthetic_large_edges;
  const size_t kConcurrentEdges = FLAGS_checkpoint_synthetic_concurrent_edges;
  const uint64_t required_vertices = std::max<uint64_t>(
      {100 + kSmallEdges, 1000 + kInitialLargeEdges,
       2000 + kConcurrentEdges});

  if (FLAGS_large_vertex == 0 || kSmallEdges >= FLAGS_large_vertex ||
      kInitialLargeEdges <= FLAGS_large_vertex || kConcurrentEdges == 0 ||
      kVertexCount <= required_vertices) {
    std::cerr << "[TEST] invalid synthetic parameters: require small_edges < "
                 "large_vertex < large_edges, concurrent_edges > 0, and "
                 "enough destination vertices"
              << std::endl;
    return 2;
  }

  const auto nonce = std::chrono::steady_clock::now()
                         .time_since_epoch().count();
  const std::filesystem::path data_path =
      std::filesystem::temp_directory_path() /
      ("lsmg_online_checkpoint_" + std::to_string(nonce));
  std::filesystem::create_directories(data_path);

  FLAGS_LOAD_OLD_DATA = false;
  FLAGS_support_mulversion = true;
  FLAGS_OPEN_SSTDATA_CACHE = true;
  FLAGS_release_write_memory = true;
  // Regression coverage for Seal: the old reclaimer used sleep_for(30s), so
  // joining it immediately after a short test blocked for almost 30 seconds.
  FLAGS_release_sst_pages_interval_ms = 30000;
  FLAGS_db_path = data_path.string();
  FLAGS_mmap_path = (data_path / "block.mmap").string();

  lsmgraph::LSMGraph* graph = nullptr;
  int result = 0;
  try {
    lsmgraph::LSMGraph::open(data_path.string(), kVertexCount, &graph);
    for (lsmgraph::VertexId_t vertex = 0; vertex < kVertexCount; ++vertex) {
      if (graph->new_vertex() != vertex) {
        throw std::runtime_error("non-contiguous vertex initialization");
      }
    }

    for (size_t i = 0; i < kSmallEdges; ++i) {
      graph->put_edge(kSmallSrc, 100 + i, "small-" + std::to_string(i));
    }
    for (size_t i = 0; i < kInitialLargeEdges; ++i) {
      graph->put_edge(kLargeSrc, 1000 + i,
                      "large-" + std::to_string(i));
    }

    const lsmgraph::SequenceNumber_t first_cut = graph->OnlineCheckpoint();
    if (LatestCount(graph, kSmallSrc) != kSmallEdges ||
        SnapshotCount(graph, kSmallSrc, first_cut) != kSmallEdges ||
        LatestCount(graph, kLargeSrc) != kInitialLargeEdges ||
        SnapshotCount(graph, kLargeSrc, first_cut) != kInitialLargeEdges) {
      throw std::runtime_error("first checkpoint lost small or large edges");
    }

    std::atomic<bool> writer_started{false};
    std::atomic<bool> writer_done{false};
    std::atomic<bool> reader_failed{false};
    std::thread writer([&]() {
      for (size_t i = 0; i < kConcurrentEdges; ++i) {
        graph->put_edge(kLargeSrc, 2000 + i,
                        "concurrent-" + std::to_string(i));
        if (i == 0) writer_started.store(true, std::memory_order_release);
      }
      writer_done.store(true, std::memory_order_release);
    });
    std::thread reader([&]() {
      while (!writer_done.load(std::memory_order_acquire)) {
        try {
          if (LatestCount(graph, kSmallSrc) < kSmallEdges ||
              LatestCount(graph, kLargeSrc) < kInitialLargeEdges) {
            reader_failed.store(true, std::memory_order_release);
            return;
          }
        } catch (...) {
          reader_failed.store(true, std::memory_order_release);
          return;
        }
      }
    });

    while (!writer_started.load(std::memory_order_acquire)) {
      std::this_thread::yield();
    }
    const lsmgraph::SequenceNumber_t overlapping_cut =
        graph->OnlineCheckpoint();
    writer.join();
    reader.join();
    if (reader_failed.load(std::memory_order_acquire)) {
      throw std::runtime_error("read visibility regressed during checkpoint");
    }

    // A stable cut must not acquire any later edge, even after more flushes.
    if (SnapshotCount(graph, kLargeSrc, first_cut) != kInitialLargeEdges) {
      throw std::runtime_error("first snapshot changed after later writes");
    }
    const size_t overlap_count =
        SnapshotCount(graph, kLargeSrc, overlapping_cut);
    if (overlap_count < kInitialLargeEdges ||
        overlap_count > kInitialLargeEdges + kConcurrentEdges) {
      throw std::runtime_error("overlapping checkpoint has invalid cut");
    }

    const lsmgraph::SequenceNumber_t final_cut = graph->OnlineCheckpoint();
    const size_t expected_final = kInitialLargeEdges + kConcurrentEdges;
    if (LatestCount(graph, kLargeSrc) != expected_final ||
        SnapshotCount(graph, kLargeSrc, final_cut) != expected_final) {
      throw std::runtime_error("final checkpoint is incomplete");
    }

    // Exercise the same terminal lifecycle as the distributed Seal RPC. The
    // timer must stop promptly, queued LSM compactions must drain, and all
    // bucket delta chains must converge before the write phase is released.
    const auto seal_wait_begin = std::chrono::steady_clock::now();
    graph->WaitForBackgroundFlush();
    const auto seal_wait_elapsed = std::chrono::duration_cast<
        std::chrono::milliseconds>(std::chrono::steady_clock::now() -
                                  seal_wait_begin);
    if (seal_wait_elapsed > std::chrono::seconds(5)) {
      throw std::runtime_error("Seal waited too long for page reclaimer: " +
                               std::to_string(seal_wait_elapsed.count()) +
                               "ms");
    }
    graph->SaveLargeMemTable();
    const lsmgraph::SequenceNumber_t sealed_cut = graph->get_sequence();
    if (sealed_cut < final_cut ||
        SnapshotCount(graph, kSmallSrc, sealed_cut) != kSmallEdges ||
        SnapshotCount(graph, kLargeSrc, sealed_cut) != expected_final) {
      throw std::runtime_error("terminal seal returned a stale read cut");
    }
    const lsmgraph::MaintenanceStats maintenance =
        graph->GetMaintenanceStats();
    if (maintenance.background_flush_count == 0) {
      throw std::runtime_error("background flush metrics were not recorded");
    }
    if (maintenance.current_delta_count != 0) {
      throw std::runtime_error("terminal seal left bucket deltas behind");
    }
    std::cout << "[TEST] maintenance background_flushes="
              << maintenance.background_flush_count
              << " background_compactions="
              << maintenance.background_compaction_count
              << " max_delta_chain=" << maintenance.max_delta_chain
              << " seal_tail_flush_us="
              << maintenance.seal_tail_flush_time_us
              << " seal_delta_compaction_us="
              << maintenance.seal_delta_compaction_time_us
              << " seal_wait_background_ms=" << seal_wait_elapsed.count()
              << std::endl;
  } catch (const std::exception& error) {
    std::cerr << "[TEST] exception=" << error.what() << std::endl;
    result = 1;
  }

  delete graph;
  std::error_code cleanup_error;
  std::filesystem::remove_all(data_path, cleanup_error);
  if (cleanup_error) {
    std::cerr << "[TEST] cleanup warning=" << cleanup_error.message()
              << std::endl;
  }
  std::cout << "[TEST] online checkpoint status="
            << (result == 0 ? "PASS" : "FAIL") << std::endl;
  return result;
}

int RunDataset() {
  using VertexId = lsmgraph::VertexId_t;
  if (FLAGS_dataset_path.empty() || FLAGS_dataset_path == "/data/path") {
    std::cerr << "[BENCH] --dataset_path is required in dataset mode"
              << std::endl;
    return 2;
  }
  if (FLAGS_db_path.empty()) {
    std::cerr << "[BENCH] --db_path is required" << std::endl;
    return 2;
  }
  if (FLAGS_checkpoint_writer_threads == 0 ||
      FLAGS_checkpoint_batch_size == 0) {
    std::cerr << "[BENCH] writer_threads and batch_size must be positive"
              << std::endl;
    return 2;
  }

  GraphData<VertexId> graph_data;
  graph_data.load(FLAGS_dataset_path);
  const uint64_t edge_limit =
      FLAGS_checkpoint_max_edges == 0
          ? graph_data.edges_pairs.size()
          : std::min<uint64_t>(FLAGS_checkpoint_max_edges,
                               graph_data.edges_pairs.size());
  if (edge_limit == 0 || graph_data.node_num == 0) {
    std::cerr << "[BENCH] dataset is empty" << std::endl;
    return 2;
  }

  std::filesystem::create_directories(FLAGS_db_path);
  if (FLAGS_mmap_path.empty()) {
    FLAGS_mmap_path =
        (std::filesystem::path(FLAGS_db_path) / "block.mmap").string();
  }
  FLAGS_release_write_memory = false;

  lsmgraph::LSMGraph* graph = nullptr;
  lsmgraph::LSMGraph::open(FLAGS_db_path, graph_data.node_num, &graph);
  if (!FLAGS_LOAD_OLD_DATA) {
    const auto vertex_begin = std::chrono::steady_clock::now();
    for (VertexId vertex = 0; vertex < graph_data.node_num; ++vertex) {
      if (graph->new_vertex() != vertex) {
        delete graph;
        throw std::runtime_error("non-contiguous vertex initialization");
      }
    }
    const std::chrono::duration<double> vertex_elapsed =
        std::chrono::steady_clock::now() - vertex_begin;
    std::cout << "[BENCH] vertices=" << graph_data.node_num
              << " init_seconds=" << vertex_elapsed.count() << std::endl;
  } else {
    std::cout << "[BENCH] LOAD_OLD_DATA=true; appending the selected dataset "
                 "edges to the recovered graph"
              << std::endl;
  }

  std::cout << "[BENCH] mode=dataset edges=" << edge_limit
            << " writer_threads=" << FLAGS_checkpoint_writer_threads
            << " reader_threads=" << FLAGS_checkpoint_reader_threads
            << " batch_size=" << FLAGS_checkpoint_batch_size
            << " checkpoint_interval_edges="
            << FLAGS_checkpoint_interval_edges << std::endl;

  std::atomic<uint64_t> next_edge{0};
  std::atomic<uint64_t> written_edges{0};
  std::atomic<uint32_t> finished_writers{0};
  std::atomic<bool> stop_readers{false};
  std::atomic<bool> worker_failed{false};
  std::mutex worker_error_mu;
  std::string worker_error;
  std::atomic<uint64_t> read_queries{0};
  std::atomic<uint64_t> read_hits{0};

  auto record_worker_error = [&](const std::exception& error) {
    worker_failed.store(true, std::memory_order_release);
    std::lock_guard<std::mutex> lock(worker_error_mu);
    if (worker_error.empty()) worker_error = error.what();
  };

  const auto workload_begin = std::chrono::steady_clock::now();
  std::vector<std::thread> writers;
  writers.reserve(FLAGS_checkpoint_writer_threads);
  for (uint32_t thread_id = 0;
       thread_id < FLAGS_checkpoint_writer_threads; ++thread_id) {
    writers.emplace_back([&, thread_id]() {
      try {
        std::vector<lsmgraph::LSMGraph::BatchEdge> batch;
        batch.reserve(FLAGS_checkpoint_batch_size *
                      (FLAGS_directed ? 1u : 2u));
        for (;;) {
          const uint64_t begin = next_edge.fetch_add(
              FLAGS_checkpoint_batch_size, std::memory_order_relaxed);
          if (begin >= edge_limit) break;
          const uint64_t end = std::min<uint64_t>(
              begin + FLAGS_checkpoint_batch_size, edge_limit);
          batch.clear();
          for (uint64_t index = begin; index < end; ++index) {
            const auto& pair = graph_data.edges_pairs[index];
            const std::string property =
                std::to_string((pair.first + pair.second) % 64);
            batch.push_back({pair.first, pair.second, property});
            if (!FLAGS_directed) {
              batch.push_back({pair.second, pair.first, property});
            }
          }
          graph->put_edges_batch(batch);
          written_edges.fetch_add(end - begin, std::memory_order_release);
        }
      } catch (const std::exception& error) {
        record_worker_error(error);
      }
      finished_writers.fetch_add(1, std::memory_order_release);
    });
  }

  std::vector<std::thread> readers;
  readers.reserve(FLAGS_checkpoint_reader_threads);
  for (uint32_t thread_id = 0;
       thread_id < FLAGS_checkpoint_reader_threads; ++thread_id) {
    readers.emplace_back([&, thread_id]() {
      try {
        std::mt19937_64 random(0x5eedULL + thread_id);
        std::uniform_int_distribution<uint64_t> distribution(0,
                                                              edge_limit - 1);
        uint64_t local_queries = 0;
        uint64_t local_hits = 0;
        while (!stop_readers.load(std::memory_order_acquire)) {
          const auto& pair = graph_data.edges_pairs[distribution(random)];
          std::string property;
          if (graph->get_edge(pair.first, pair.second, &property) ==
              lsmgraph::Status::kOk) {
            ++local_hits;
          }
          ++local_queries;
        }
        read_queries.fetch_add(local_queries, std::memory_order_relaxed);
        read_hits.fetch_add(local_hits, std::memory_order_relaxed);
      } catch (const std::exception& error) {
        record_worker_error(error);
      }
    });
  }

  uint64_t next_checkpoint = FLAGS_checkpoint_interval_edges;
  uint32_t checkpoint_count = 0;
  bool checkpoint_failed = false;
  std::vector<double> checkpoint_seconds;
  std::vector<lsmgraph::SequenceNumber_t> checkpoint_sequences;
  while (finished_writers.load(std::memory_order_acquire) <
         FLAGS_checkpoint_writer_threads) {
    const uint64_t completed =
        written_edges.load(std::memory_order_acquire);
    const bool under_count_limit =
        FLAGS_checkpoint_max_count == 0 ||
        checkpoint_count < FLAGS_checkpoint_max_count;
    if (FLAGS_checkpoint_interval_edges != 0 && under_count_limit &&
        completed >= next_checkpoint) {
      try {
        const auto checkpoint_begin = std::chrono::steady_clock::now();
        const lsmgraph::SequenceNumber_t sequence =
            graph->OnlineCheckpoint();
        const std::chrono::duration<double> elapsed =
            std::chrono::steady_clock::now() - checkpoint_begin;
        ++checkpoint_count;
        checkpoint_seconds.push_back(elapsed.count());
        checkpoint_sequences.push_back(sequence);
        std::cout << "[CHECKPOINT] id=" << checkpoint_count
                  << " written_edges=" << completed
                  << " sequence=" << sequence
                  << " seconds=" << elapsed.count() << std::endl;
        next_checkpoint = completed + FLAGS_checkpoint_interval_edges;
      } catch (const std::exception& error) {
        record_worker_error(error);
        checkpoint_failed = true;
        break;
      }
    } else {
      std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
  }

  for (std::thread& writer : writers) writer.join();
  lsmgraph::SequenceNumber_t final_sequence = 0;
  double final_checkpoint_seconds = 0.0;
  if (!checkpoint_failed) {
    try {
      const auto final_checkpoint_begin = std::chrono::steady_clock::now();
      final_sequence = graph->OnlineCheckpoint();
      const std::chrono::duration<double> final_checkpoint_elapsed =
          std::chrono::steady_clock::now() - final_checkpoint_begin;
      final_checkpoint_seconds = final_checkpoint_elapsed.count();
    } catch (const std::exception& error) {
      record_worker_error(error);
      checkpoint_failed = true;
    }
  }
  stop_readers.store(true, std::memory_order_release);
  for (std::thread& reader : readers) reader.join();
  const std::chrono::duration<double> workload_elapsed =
      std::chrono::steady_clock::now() - workload_begin;

  uint32_t verify_failures = 0;
  const uint32_t verify_samples = static_cast<uint32_t>(
      std::min<uint64_t>(FLAGS_checkpoint_verify_samples, edge_limit));
  std::mt19937_64 verify_random(0xc0ffeeULL);
  std::uniform_int_distribution<uint64_t> verify_distribution(0,
                                                               edge_limit - 1);
  for (uint32_t sample = 0; sample < verify_samples; ++sample) {
    const auto& pair = graph_data.edges_pairs[verify_distribution(verify_random)];
    const std::string expected =
        std::to_string((pair.first + pair.second) % 64);
    std::string property;
    const lsmgraph::Status status =
        graph->get_edge(pair.first, pair.second, &property);
    if (status != lsmgraph::Status::kOk || property != expected) {
      ++verify_failures;
      if (verify_failures <= 10) {
        std::cerr << "[VERIFY_FAIL] src=" << pair.first
                  << " dst=" << pair.second
                  << " expected=" << expected
                  << " actual=" << property << std::endl;
      }
    }
  }

  const uint64_t completed = written_edges.load(std::memory_order_acquire);
  const uint64_t queries = read_queries.load(std::memory_order_relaxed);
  const uint64_t hits = read_hits.load(std::memory_order_relaxed);
  std::cout << "[RESULT] logical_edges_written=" << completed
            << " edge_operations=" << (FLAGS_directed ? completed
                                                       : completed * 2)
            << " elapsed_seconds=" << workload_elapsed.count()
            << " write_DPS=" << completed / workload_elapsed.count()
            << std::endl;
  std::cout << "[RESULT] read_queries=" << queries
            << " read_hits=" << hits
            << " read_QPS=" << queries / workload_elapsed.count()
            << std::endl;
  std::cout << "[RESULT] intermediate_checkpoints=" << checkpoint_count
            << " final_sequence=" << final_sequence
            << " final_checkpoint_seconds="
            << final_checkpoint_seconds << std::endl;
  for (size_t index = 0; index < checkpoint_seconds.size(); ++index) {
    std::cout << "[RESULT] checkpoint_" << index + 1
              << "_sequence=" << checkpoint_sequences[index]
              << " checkpoint_" << index + 1
              << "_seconds=" << checkpoint_seconds[index] << std::endl;
  }
  std::cout << "[RESULT] verify_samples=" << verify_samples
            << " verify_failures=" << verify_failures << std::endl;

  if (worker_failed.load(std::memory_order_acquire)) {
    std::cerr << "[BENCH] worker exception=" << worker_error << std::endl;
  }
  delete graph;
  return worker_failed.load(std::memory_order_acquire) || verify_failures != 0
             ? 1
             : 0;
}

int main(int argc, char** argv) {
  google::ParseCommandLineFlags(&argc, &argv, true);
  int result = 0;
  try {
    result = FLAGS_checkpoint_use_dataset ? RunDataset() : RunSynthetic();
  } catch (const std::exception& error) {
    std::cerr << "[TEST] fatal exception=" << error.what() << std::endl;
    result = 1;
  }
  google::ShutDownCommandLineFlags();
  return result;
}
