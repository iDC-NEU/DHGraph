#include "core/scan_tile_workload.h"

#include <thread>
#include <vector>

int main() {
  using namespace lsmgraph;
  constexpr unsigned workers = 4;
  constexpr uint64_t tile = SourceTileWorkload::kTileVertices;
  constexpr uint64_t sources = 32 * tile;
  SourceTileWorkload balanced(sources, true), serial(sources, true);
  SourceTileWorkload skew(sources, true), disabled(sources, false);
  if (balanced.stats().choose(workers) || disabled.stats().tiles) return 1;

  std::vector<std::thread> writers;
  for (unsigned t = 0; t < workers; ++t) {
    writers.emplace_back([&, t] {
      for (uint64_t src = t; src < sources; src += workers) {
        for (uint64_t dst = 0; dst < 4; ++dst) balanced.observe(src, dst);
        skew.observe(src % tile, src);
        disabled.observe(src, 0);
      }
    });
  }
  for (auto& w : writers) w.join();
  for (uint64_t src = 0; src < sources; ++src)
    for (uint64_t dst = 0; dst < 4; ++dst) serial.observe(src, dst);
  const auto parallel = balanced.stats(), one = serial.stats(), heavy = skew.stats();
  if (parallel.samples != one.samples || parallel.largest != one.largest ||
      parallel.tiles != 32 || parallel.samples < 3000 || parallel.choose(workers) != 8192) return 2;
  if (heavy.samples != heavy.largest || heavy.choose(workers) != 64) return 3;
  if (disabled.stats().samples || one.choose(1) || one.choose(64)) return 4;
  return 0;
}
