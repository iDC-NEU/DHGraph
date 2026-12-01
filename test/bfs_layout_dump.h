// Diagnostic only (--bfs_layout_dump_dir): after the last timed BFS, writes the
// small-vertex adjacency layout together with each vertex's BFS distance, so a
// cache policy can be replayed offline (tools/bfs_cache_sim.cpp). Nothing here
// is timed and nothing in the store changes.
//
// <dir>/vertices.bin: per small vertex in ID order
//   u32 vid, i16 bfs distance (-1 = unreachable), u16 n,
//   n x {u32 file id, u32 begin, u32 end}  (byte range of its edge bodies)
// <dir>/coverage.jsonl: per BFS level, the edge-body bytes, fragments and
//   distinct 4 KiB pages its vertices cover, plus the property pages of
//   vertices with more than one fragment (those are materialized). Not
//   physical I/O: no readahead, index pages or buckets.
#pragma once
#include <array>
#include <cstdint>
#include <fstream>
#include <limits>
#include <stdexcept>
#include <string>
#include <unordered_map>
#include <vector>
#include "core/lsmstore.h"

namespace lsmgraph {
struct BfsLayoutDump {
  struct FilePages {
    unsigned level = 0;
    std::vector<uint64_t> depth_masks;
    std::vector<uint8_t> live;
  };
  static uint64_t Mark(FilePages& f, uint64_t begin, uint64_t end, int depth) {
    if (end <= begin) return 0;
    const uint64_t bit = depth >= 0 && depth < 64 ? uint64_t{1} << depth : 0;
    const size_t first = begin / 4096, last = (end - 1) / 4096;
    if (f.depth_masks.size() <= last) { f.depth_masks.resize(last + 1); f.live.resize(last + 1); }
    for (size_t p = first; p <= last; ++p) { f.depth_masks[p] |= bit; f.live[p] = 1; }
    return end - begin;
  }
  static void Count(const std::unordered_map<FileId_t, FilePages>& files,
                    std::vector<std::array<uint64_t, 5>>& pages, std::array<uint64_t, 5>& live) {
    for (const auto& entry : files) {
      const auto& f = entry.second;
      for (size_t p = 0; p < f.live.size(); ++p) {
        live[f.level] += f.live[p];
        auto mask = f.depth_masks[p];
        while (mask) { unsigned d = __builtin_ctzll(mask); ++pages[d][f.level]; mask &= mask - 1; }
      }
    }
  }
  static void Dump(LSMStore* s, const std::vector<int64_t>& distance, const std::string& dir) {
    s->WaitForBackgroundFlush();
    if (s->GetCompactionState() || s->fileMetaCache[0]->size() || FLAGS_open_rw_concurrent)
      throw std::runtime_error("BFS layout dump requires a quiescent store without L0 files");
    const auto vertices = std::min<VertexId_t>(s->vertex_id_.load(), s->max_vertex_num_);
    if (distance.size() < vertices) throw std::runtime_error("short BFS distance vector");
    // Page masks track up to 64 levels; deeper levels are still dumped.
    std::vector<std::array<uint64_t, 5>> bytes(64), fragments(64), pages(64), pbytes(64), ppages(64);
    std::vector<uint64_t> small_vertices(64), multi_vertices(64);
    std::unordered_map<FileId_t, FilePages> files, props;
    unsigned max_depth = 0;
    uint64_t all_bytes = 0, all_fragments = 0, dumped = 0;
    std::ofstream dump(dir + "/vertices.bin", std::ios::binary);
    if (!dump) throw std::runtime_error("cannot write " + dir + "/vertices.bin");
    std::shared_lock<std::shared_mutex> routing(s->large_vertex_set_mtx_);
    struct Piece { unsigned level; FileId_t fid; uint64_t begin, end; };
    std::vector<Piece> pieces;
    for (VertexId_t src = 0; src < vertices; ++src) {
      int depth = -1;
      if (distance[src] != std::numeric_limits<int64_t>::max()) {
        if (distance[src] < 0 || distance[src] > std::numeric_limits<int16_t>::max())
          throw std::runtime_error("BFS distance outside the dump format");
        depth = static_cast<int>(distance[src]);
        max_depth = std::max(max_depth, unsigned(depth));
      }
      if ((s->vertex_state_[src].load(std::memory_order_relaxed) & LSMStore::kLargeVertexFlagBit) ||
          s->large_vertex_set_.count(src)) continue;
      const bool tracked = depth >= 0 && depth < 64;
      if (tracked) ++small_vertices[depth];
      int count = 0;
      char* ptr = s->vid_to_mullevelIndex_.get_level_index_ptr_by_vid(src, count);
      if (count < 0 || count > LEVEL_INDEX_SIZE || (count && !ptr)) throw std::runtime_error("invalid routing descriptor");
      pieces.clear();
      if (count) {
        MulLevelIndexWithDiffSize index(ptr, count);
        for (int i = 0; i < count; ++i) {
          const auto fid = index.get_fileID(i);
          if (fid == INVALID_File_ID) continue;
          const uint64_t begin = index.get_offset(i), end = index.get_next_offset(i);
          if (end < begin || (end - begin) % sizeof(EdgeBody_t)) throw std::runtime_error("bad body extent");
          if (begin == end) continue;
          const auto level = index.get_level_id(i);
          if (level < 1 || level > 4) throw std::runtime_error("invalid storage level");
          if (fid > std::numeric_limits<uint32_t>::max() || end > std::numeric_limits<uint32_t>::max())
            throw std::runtime_error("extent outside the dump format");
          pieces.push_back({level, fid, begin, end});
        }
      }
      {
        const uint32_t vid = static_cast<uint32_t>(src);
        const int16_t dd = static_cast<int16_t>(depth);
        const uint16_t nn = static_cast<uint16_t>(pieces.size());
        dump.write(reinterpret_cast<const char*>(&vid), 4);
        dump.write(reinterpret_cast<const char*>(&dd), 2);
        dump.write(reinterpret_cast<const char*>(&nn), 2);
        for (const auto& p : pieces) {
          const uint32_t f = static_cast<uint32_t>(p.fid), b = static_cast<uint32_t>(p.begin),
                         e = static_cast<uint32_t>(p.end);
          dump.write(reinterpret_cast<const char*>(&f), 4);
          dump.write(reinterpret_cast<const char*>(&b), 4);
          dump.write(reinterpret_cast<const char*>(&e), 4);
        }
        ++dumped;
      }
      if (tracked && pieces.size() > 1) ++multi_vertices[depth];
      for (const auto& p : pieces) {
        auto& f = files[p.fid];
        if (f.level && f.level != p.level) throw std::runtime_error("one file in two storage levels");
        f.level = p.level;
        Mark(f, p.begin, p.end, tracked ? depth : -1);
        all_bytes += p.end - p.begin; ++all_fragments;
        if (tracked) { bytes[depth][p.level] += p.end - p.begin; ++fragments[depth][p.level]; }
        if (pieces.size() > 1) {
          SSTDataCache* c = s->sstdata_manager_.get_data(p.fid);
          if (!c || !c->GetEdgeData()) throw std::runtime_error("no SST data mapping");
          auto* body = reinterpret_cast<EdgeBody_t*>(c->GetEdgeData() + p.begin);
          const size_t n = (p.end - p.begin) / sizeof(EdgeBody_t);
          auto& pf = props[p.fid];
          pf.level = p.level;
          const uint64_t added = Mark(pf, body[0].get_prop_pointer(), body[n].get_prop_pointer(), tracked ? depth : -1);
          if (tracked) pbytes[depth][p.level] += added;
        }
      }
    }
    dump.flush();
    if (!dump) throw std::runtime_error("vertices.bin write failed");
    std::array<uint64_t, 5> live_pages{}, live_prop_pages{};
    Count(files, pages, live_pages);
    Count(props, ppages, live_prop_pages);
    std::ofstream out(dir + "/coverage.jsonl");
    if (!out) throw std::runtime_error("cannot write coverage output");
    out << "{\"type\":\"scope\",\"dumped_vertices\":" << dumped << ",\"all_indexed_body_bytes\":" << all_bytes
        << ",\"all_effective_fragments\":" << all_fragments << ",\"files\":" << files.size()
        << ",\"max_bfs_distance\":" << max_depth << "}\n";
    for (unsigned l = 1; l <= 4; ++l)
      out << "{\"type\":\"storage_level\",\"level\":" << l << ",\"live_body_pages\":" << live_pages[l]
          << ",\"multi_fragment_prop_pages\":" << live_prop_pages[l] << "}\n";
    for (unsigned d = 0; d <= std::min(max_depth, 63u); ++d) {
      uint64_t b = 0, f = 0, pg = 0, pbb = 0, ppg = 0;
      for (unsigned l = 1; l <= 4; ++l) {
        b += bytes[d][l]; f += fragments[d][l]; pg += pages[d][l]; pbb += pbytes[d][l]; ppg += ppages[d][l];
      }
      out << "{\"type\":\"frontier\",\"bfs_step\":" << d + 1 << ",\"small_vertices\":" << small_vertices[d]
          << ",\"multi_fragment_vertices\":" << multi_vertices[d] << ",\"body_bytes\":" << b
          << ",\"fragments\":" << f << ",\"body_pages\":" << pg << ",\"prop_bytes\":" << pbb
          << ",\"prop_pages\":" << ppg << "}\n";
    }
    out.flush();
    if (!out) throw std::runtime_error("coverage write failed");
    std::cout << "[BFS_LAYOUT_DUMP] {\"dir\":\"" << dir << "\",\"vertices\":" << dumped
              << ",\"fragments\":" << all_fragments << ",\"max_bfs_distance\":" << max_depth << "}" << std::endl;
  }
};
}
