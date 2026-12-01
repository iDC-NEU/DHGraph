#pragma once
#include <algorithm>
#include <array>
#include <chrono>
#include <cstdint>
#include <iostream>
#include <vector>

namespace bfs_diagnostic {
using Clock = std::chrono::steady_clock;
inline uint64_t now_ns() {
  return std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now().time_since_epoch()).count();
}
struct Hub {
  uint64_t id = 0, degree = 0, ns = 0;
};
struct alignas(64) Worker {
  uint64_t vertices = 0, edges = 0, begin = 0, end = 0, hubs = 0, hub_ns = 0;
  size_t used = 0;
  std::array<Hub, 10> top{};
  void record_hub(Hub hub) {
    ++hubs;
    hub_ns += hub.ns;
    auto better = [](const Hub& a, const Hub& b) {
      return a.degree != b.degree ? a.degree > b.degree : a.id < b.id;
    };
    if (used == top.size() && !better(hub, top.back())) return;
    const size_t pos = used < top.size() ? used++ : used - 1;
    top[pos] = hub;
    for (size_t i = pos; i && better(top[i], top[i-1]); --i) std::swap(top[i], top[i-1]);
  }
};
inline thread_local uint64_t observed_degree = 0;

inline void emit(int level, uint64_t ns, const std::vector<Worker>& workers) {
  uint64_t frontier = 0;
  for (const auto& w : workers) frontier += w.vertices;
  std::cout << "[DIAG_LEVEL] " << level << ' ' << frontier << ' ' << ns << '\n';
  for (size_t i = 0; i < workers.size(); ++i) {
    const auto& w = workers[i];
    std::cout << "[DIAG_WORKER] " << level << ' ' << i << ' ' << w.vertices << ' '
              << w.edges << ' ' << (w.end-w.begin) << ' ' << w.hubs << ' ' << w.hub_ns;
    for (size_t j = 0; j < w.used; ++j)
      std::cout << ' ' << w.top[j].id << ',' << w.top[j].degree << ',' << w.top[j].ns;
    std::cout << '\n';
  }
}
}  // namespace bfs_diagnostic
