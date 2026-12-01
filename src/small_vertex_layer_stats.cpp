#include "core/lsmstore.h"
#include "core/small_vertex_layer_stats.h"
#include <chrono>
#include <fstream>
#include <sstream>

namespace lsmgraph {
SmallVertexLayerStats LSMStore::CollectSmallVertexLayerStats() {
  if (FLAGS_open_rw_concurrent)
    throw std::runtime_error("small-vertex layer stats require externally quiesced writers (open_rw_concurrent=false)");
  WaitForBackgroundFlush();
  if (GetCompactionState()) throw std::runtime_error("layer stats require idle compaction");
  static_assert(LEVEL_INDEX_SIZE == SmallVertexLayerStats::kLevels, "update layer stats format");
  static_assert(sizeof(EdgeBody_t) == 16, "update layer stats byte accounting");
  SmallVertexLayerStats stats;
  stats.l0_files = fileMetaCache[0]->size();
  for (unsigned i = 0; i < stats.sst_files.size(); ++i)
    if (i + 1 < fileMetaCache.size()) stats.sst_files[i] = fileMetaCache[i + 1]->size();
  std::shared_lock<std::shared_mutex> routing(large_vertex_set_mtx_);
  const auto vertices = std::min<VertexId_t>(vertex_id_.load(), max_vertex_num_);
  for (VertexId_t src = 0; src < vertices; ++src) {
    if ((vertex_state_[src].load(std::memory_order_relaxed) & kLargeVertexFlagBit) ||
        large_vertex_set_.count(src)) { stats.AddLarge(); continue; }
    std::array<uint64_t, SmallVertexLayerStats::kLevels> records{};
    unsigned mask = 0, slots = 0;
    vertex_rwlocks_[src].ReadLock();
    try {
#ifdef MMAP_DIFF_SIZE_LEVEL_INDEX
      int count = 0;
      char* ptr = vid_to_mullevelIndex_.get_level_index_ptr_by_vid(src, count);
      if (count < 0 || count > LEVEL_INDEX_SIZE || (count && !ptr))
        throw std::runtime_error("invalid layer descriptor for vertex " + std::to_string(src));
      slots = unsigned(count);
      if (count) {
        MulLevelIndexWithDiffSize index(ptr, count);
        for (int i = 0; i < count; ++i) {
          if (index.get_fileID(i) == INVALID_File_ID) continue;
          const auto begin = index.get_offset(i), end = index.get_next_offset(i);
          if (end < begin || (end - begin) % sizeof(EdgeBody_t))
            throw std::runtime_error("invalid edge extent for vertex " + std::to_string(src));
          if (begin == end) continue; // allocated slot is not a live range
          const auto level = index.get_level_id(i);
          if (level < 1 || level > LEVEL_INDEX_SIZE || (mask & (1u << (level - 1))))
            throw std::runtime_error("invalid/duplicate effective level for vertex " + std::to_string(src));
          mask |= 1u << (level - 1);
          records[level - 1] = (end - begin) / sizeof(EdgeBody_t);
        }
      }
#else
      // Current DB4 uses the variable-size index. Refuse an unvalidated layout
      // instead of silently interpreting its descriptors with the wrong format.
      throw std::runtime_error("small-vertex layer stats require MMAP_DIFF_SIZE_LEVEL_INDEX");
#endif
    } catch (...) { vertex_rwlocks_[src].ReadUnlock(); throw; }
    vertex_rwlocks_[src].ReadUnlock();
    stats.AddSmall(mask, records, slots);
  }
  return stats;
}

void LSMStore::DumpSmallVertexLayerStats(const std::string& tag) {
  if (!FLAGS_small_vertex_layer_stats) return;
  const auto start = std::chrono::steady_clock::now();
  auto stats = CollectSmallVertexLayerStats();
  const double seconds = std::chrono::duration<double>(std::chrono::steady_clock::now() - start).count();
  std::ostringstream row;
  stats.Json(row, tag, FLAGS_large_vertex, seconds);
  if (!FLAGS_small_vertex_layer_stats_path.empty()) {
    std::ofstream out(FLAGS_small_vertex_layer_stats_path, std::ios::app | std::ios::binary);
    out << row.str() << '\n'; out.flush();
    if (!out) throw std::runtime_error("cannot append small-vertex layer stats: " + FLAGS_small_vertex_layer_stats_path);
  }
  std::cout << "[SMALL_VERTEX_LAYER_STATS] " << row.str() << std::endl;
}
}  // namespace lsmgraph
