#pragma once
#include <array>
#include <cstdint>
#include <set>
#include <vector>
#include "core/types.h"

namespace lsmgraph {
// One whole-SST compaction into a target level (L3 or L4): the sealed
// write-end pass (sum over its jobs) or one online job.
struct WholeFileCompactionResult {
  uint64_t trigger_vertices = 0;
  unsigned target_level = 0;      // last job's target
  uint64_t segments = 0;          // disjoint src ranges the jobs rewrote
  std::array<uint64_t, 4> input_files{};
  uint64_t output_files = 0, input_records = 0, output_records = 0;
  uint64_t input_bytes = 0, output_bytes = 0, dropped_stale_records = 0;
  uint64_t borrowed_slices = 0, borrowed_bytes = 0;  // --three_layer_merge=borrow
  double seconds = 0;
};

// One effective L1+ position of a small vertex: level, file, byte range.
struct ThreeLayerPosition {
  unsigned level = 0;
  FileId_t fid = 0;
  uint32_t begin = 0, end = 0;
};
using ThreeLayerPositions = std::array<ThreeLayerPosition, 4>;

// A slice a job reads from a file it does not rewrite.
struct ThreeLayerBorrow {
  VertexId_t src = 0;
  unsigned level = 0;
  FileId_t fid = 0;
  uint32_t begin = 0, end = 0;
};

// What a job compacts: whole L1-L4 files by level, plus borrowed slices.
struct ThreeLayerSelection {
  std::array<std::set<FileId_t>, 4> files;
  std::vector<ThreeLayerBorrow> borrows;
  uint64_t trigger_vertices = 0;
};

// Totals of the online jobs (--three_layer_online) since the store opened.
struct OnlineThreeLayerStats {
  uint64_t cycles = 0, scanned_vertices = 0, jobs = 0, trigger_vertices = 0;
  uint64_t jobs_to_l3 = 0, jobs_to_l4 = 0, target_level_files = 0;
  uint64_t borrowed_slices = 0, borrowed_bytes = 0;
  uint64_t input_files = 0, output_files = 0, input_bytes = 0, output_bytes = 0;
  double seconds = 0;
};
}
