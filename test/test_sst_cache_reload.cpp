#include <filesystem>
#include <fstream>
#include <iostream>
#include <stdexcept>
#include <string>
#include <memory>
#include <fcntl.h>
#include <unistd.h>
#include <sys/resource.h>
#include <gflags/gflags.h>
#include "core/LSMGraph.h"
#include "core/flags.h"

namespace {
void require(bool ok, const std::string& message) {
  if (!ok) throw std::runtime_error(message);
}
int descriptors() {
  int result = 0;
  for (int fd = 0; fd < 256; ++fd) result += fcntl(fd, F_GETFD) != -1;
  return result;
}
int mappings(const std::string& path) {
  int result = 0;
  std::ifstream maps("/proc/self/maps");
  std::string line;
  while (std::getline(maps, line)) result += line.find(path) != std::string::npos;
  return result;
}
void verify(lsmgraph::LSMGraph* graph) {
  for (uint64_t src = 0; src < 128; ++src) {
    int seen = 0;
    for (auto it = graph->get_edges(src); it.valid(); it.next()) {
      const auto dst = it.dst_id();
      require(dst == (src + 1) % 128 || dst == (src + 17) % 128 || dst == (src + 31) % 128,
              "unexpected neighbor after cache preload");
      ++seen;
    }
    require(seen == 3, "adjacency lost or duplicated after cache preload");
    for (uint64_t delta : {1, 17, 31}) {
      std::string property;
      graph->get_edge(src, (src + delta) % 128, &property);
      require(property == "0", "point query damaged after cache preload");
    }
  }
}
void reload(lsmgraph::LSMGraph* graph, const std::string& path) {
  require(mappings(FLAGS_mmap_path) == 0, "legacy block cache was mapped");
  const int before = descriptors();
  const int maps_before = mappings(path);
  verify(graph);
  for (int n = 0; n < 40; ++n) {
    graph->load_sstdatacache();
    require(descriptors() == before, "preload increased descriptor count");
    require(mappings(path) == maps_before, "preload increased mapping count");
  }
  verify(graph);
}
}  // namespace

int main(int argc, char** argv) {
  google::ParseCommandLineFlags(&argc, &argv, true);
  rlimit limit;
  if (getrlimit(RLIMIT_NOFILE, &limit) != 0) return 2;
  limit.rlim_cur = 256;
  if (setrlimit(RLIMIT_NOFILE, &limit) != 0) return 2;
  auto directory = std::filesystem::temp_directory_path() /
      ("db4-cache-reload-" + std::to_string(getpid()));
  std::filesystem::create_directory(directory);
  FLAGS_db_path = directory.string();
  FLAGS_mmap_path = (directory / "block.mmap").string();
  FLAGS_thread_num = 2;
  FLAGS_memtable_num = 1;
  FLAGS_reserve_node = 4;
  FLAGS_support_mulversion = true;
  FLAGS_release_write_memory = true;
  FLAGS_large_vertex = 1000;
  FLAGS_LOAD_OLD_DATA = false;
  int result = 0;
  try {
    lsmgraph::LSMGraph* raw = nullptr;
    lsmgraph::LSMGraph::open(directory.string(), 128, &raw);
    std::unique_ptr<lsmgraph::LSMGraph> graph(raw);
    require(!std::filesystem::exists(FLAGS_mmap_path), "fresh open created the legacy block cache");
    for (uint64_t src = 0; src < 128; ++src) require(graph->new_vertex() == src, "vertex creation failed");
    for (uint64_t src = 0; src < 128; ++src)
      for (uint64_t delta : {1, 17, 31}) graph->put_edge(src, (src + delta) % 128, "0");
    graph->WaitForBackgroundFlush();
    graph->ConsolidateLargeVertices();
    graph->WaitForBackgroundFlush();
    graph->ForceCompactL0();
    reload(graph.get(), directory.string());
    graph.reset();
    // Older databases may already have this scratch file.
    require(std::ofstream(FLAGS_mmap_path).put('x').good(), "could not create legacy scratch fixture");
    FLAGS_LOAD_OLD_DATA = true;
    lsmgraph::LSMGraph::open(directory.string(), 128, &raw);
    graph.reset(raw);
    require(std::ifstream(FLAGS_mmap_path).get() == 'x', "reopen truncated the legacy scratch file");
    reload(graph.get(), directory.string());
    graph.reset();
    std::cout << "[PASS] fresh/reopened DB: 40 preloads each, 384 edges intact, no FD/mapping growth" << std::endl;
  } catch (const std::exception& error) {
    std::cerr << "[FAIL] " << error.what() << std::endl;
    result = 1;
  }
  std::filesystem::remove_all(directory);
  google::ShutDownCommandLineFlags();
  return result;
}
