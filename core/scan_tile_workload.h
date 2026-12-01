#pragma once

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>

namespace lsmgraph {

struct ScanTileStats {
  uint64_t samples = 0;
  uint64_t largest = 0;
  size_t tiles = 0;

  // Zero preserves the caller's configured grain on small or reopened graphs.
  unsigned choose(int workers) const {
    if (workers <= 1 || tiles < static_cast<size_t>(workers) ||
        samples < static_cast<uint64_t>(workers) * 64) return 0;
    return largest > samples / static_cast<unsigned>(workers) ? 64 : 8192;
  }
};

// A scheduling hint based on incoming writes, independent of graph contents,
// snapshot correctness, and vertex enumeration. No persistent format changes.
class SourceTileWorkload {
 public:
  static constexpr uint64_t kTileVertices = 8192;

  SourceTileWorkload(size_t capacity, bool enabled)
      : count_(enabled ? capacity / kTileVertices + (capacity % kTileVertices != 0) : 0),
        bins_(count_ ? new std::atomic<uint64_t>[count_] : nullptr) {
    for (size_t i = 0; i < count_; ++i) bins_[i].store(0, std::memory_order_relaxed);
  }

  void observe(uint64_t src, uint64_t dst) {
    if (!bins_) return;
    // SplitMix64 finalizer on a pair-dependent key. Update ~1 in 256 writes.
    uint64_t key = (src * UINT64_C(0x9e3779b97f4a7c15)) ^ dst;
    key = (key ^ (key >> 30)) * UINT64_C(0xbf58476d1ce4e5b9);
    key = (key ^ (key >> 27)) * UINT64_C(0x94d049bb133111eb);
    key ^= key >> 31;
    if ((key & 255) == 0) {
      const size_t tile = src / kTileVertices;
      if (tile < count_) bins_[tile].fetch_add(1, std::memory_order_relaxed);
    }
  }

  ScanTileStats stats() const {
    ScanTileStats result;
    result.tiles = count_;
    for (size_t i = 0; i < count_; ++i) {
      const auto sampled = bins_[i].load(std::memory_order_relaxed);
      result.samples += sampled;
      result.largest = std::max(result.largest, sampled);
    }
    return result;
  }

 private:
  const size_t count_;
  std::unique_ptr<std::atomic<uint64_t>[]> bins_;
};

}  // namespace lsmgraph
