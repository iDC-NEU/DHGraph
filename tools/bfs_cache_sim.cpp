// Offline replay of BFS adjacency reads under a memory budget.
//   g++ -O2 -std=gnu++17 -o bfs_cache_sim tools/bfs_cache_sim.cpp
//   ./bfs_cache_sim <run dir>/vertices.bin
// Input: vertices.bin from --bfs_layout_dump_dir (test/bfs_layout_dump.h): per small vertex {u32 vid, i16 depth,
// u16 n, n x {u32 fid, u32 begin, u32 end}} (depth -1 = unreachable).
// Order: level by level; within a level 16 static OpenMP chunks over the vertex
// ID space, interleaved round-robin. A vertex reads every 4 KiB page its
// fragments cover. No readahead, no properties, no buckets, no index pages.
//   lru   page cache with LRU eviction
//   dead  lru, and a page is dropped as soon as every vertex on it is processed
//   pack  no page cache: a read page is copied into a compact store, keeping
//         only pieces of unprocessed vertices (16 B overhead each); pieces of
//         vertices in this or the next level take priority over others
//   pack0 pack, keeping only pieces of vertices in this or the next level
#include <algorithm>
#include <cstdint>
#include <cstdio>
#include <deque>
#include <fstream>
#include <string>
#include <unordered_map>
#include <vector>

struct Piece { uint32_t v, page, bytes; };
static std::vector<Piece> pieces;
static std::vector<uint32_t> vstart;      // vertex -> first piece (CSR, by dense vertex idx)
static std::vector<int16_t> depth;
static std::vector<uint32_t> vid;
static std::vector<uint32_t> pstart, plist;  // page -> pieces (CSR)
static uint32_t pages = 0;

struct LRU {
  std::vector<int32_t> prev, next; std::vector<char> in;
  int32_t head = -1, tail = -1; uint64_t size = 0, cap;
  LRU(uint32_t n, uint64_t c) : prev(n, -1), next(n, -1), in(n, 0), cap(c) {}
  void unlink(int32_t p) {
    if (prev[p] >= 0) next[prev[p]] = next[p]; else head = next[p];
    if (next[p] >= 0) prev[next[p]] = prev[p]; else tail = prev[p];
    prev[p] = next[p] = -1;
  }
  void push_front(int32_t p) { next[p] = head; prev[p] = -1; if (head >= 0) prev[head] = p; head = p; if (tail < 0) tail = p; }
  bool touch(int32_t p) {  // true = hit
    if (in[p]) { unlink(p); push_front(p); return true; }
    if (size >= cap && tail >= 0) { int32_t t = tail; unlink(t); in[t] = 0; --size; }
    in[p] = 1; ++size; push_front(p); return false;
  }
  void drop(int32_t p) { if (in[p]) { unlink(p); in[p] = 0; --size; } }
};

static std::vector<std::vector<uint32_t>> order_levels() {
  int16_t maxd = 0; uint32_t maxvid = 0;
  for (size_t i = 0; i < depth.size(); ++i) { maxd = std::max(maxd, depth[i]); maxvid = std::max(maxvid, vid[i]); }
  std::vector<std::vector<uint32_t>> lv(maxd + 1);
  for (uint32_t i = 0; i < depth.size(); ++i) if (depth[i] >= 0) lv[depth[i]].push_back(i);  // dense idx in vid order
  const uint64_t n = uint64_t(maxvid) + 1;
  for (auto& l : lv) {
    std::vector<std::vector<uint32_t>> ch(16);
    for (auto i : l) ch[std::min<uint64_t>(15, uint64_t(vid[i]) * 16 / n)].push_back(i);
    std::vector<uint32_t> out; out.reserve(l.size());
    std::vector<size_t> pos(16, 0);
    for (bool any = true; any;) { any = false; for (int c = 0; c < 16; ++c) if (pos[c] < ch[c].size()) { out.push_back(ch[c][pos[c]++]); any = true; } }
    l.swap(out);
  }
  return lv;
}

static uint64_t run(const std::string& policy, uint64_t budget_pages, const std::vector<std::vector<uint32_t>>& lv) {
  uint64_t misses = 0;
  std::vector<uint32_t> seen; std::vector<uint32_t> mark(pages, UINT32_MAX); uint32_t stamp = 0;
  if (policy == "lru" || policy == "dead") {
    LRU c(pages, budget_pages);
    std::vector<uint32_t> remaining(pages, 0);
    for (auto& p : pieces) ++remaining[p.page];
    for (auto& l : lv) for (auto v : l) {
      ++stamp;
      for (uint32_t k = vstart[v]; k < vstart[v + 1]; ++k) {
        const uint32_t pg = pieces[k].page;
        if (mark[pg] == stamp) continue; mark[pg] = stamp;
        if (!c.touch(pg)) ++misses;
      }
      if (policy == "dead")
        for (uint32_t k = vstart[v]; k < vstart[v + 1]; ++k) if (--remaining[pieces[k].page] == 0) c.drop(pieces[k].page);
    }
    return misses;
  }
  // pack / pack0
  const bool only_near = policy == "pack0";
  const uint64_t budget = budget_pages * 4096;
  std::vector<char> stored(pieces.size(), 0), low(pieces.size(), 0);
  std::vector<char> processed(depth.size(), 0);
  std::deque<uint32_t> fifo;  // low-priority stored pieces, lazily cleaned
  uint64_t used = 0;
  const auto cost = [](const Piece& p) { return uint64_t(p.bytes) + 16; };
  for (int16_t d = 0; d < int16_t(lv.size()); ++d) for (auto v : lv[d]) {
    ++stamp;
    for (uint32_t k = vstart[v]; k < vstart[v + 1]; ++k) {
      if (stored[k]) { stored[k] = 0; used -= cost(pieces[k]); continue; }
      const uint32_t pg = pieces[k].page;
      if (mark[pg] == stamp) continue; mark[pg] = stamp;
      ++misses;
      for (uint32_t j = pstart[pg]; j < pstart[pg + 1]; ++j) {
        const uint32_t q = plist[j]; const uint32_t qv = pieces[q].v;
        if (qv == v || processed[qv] || stored[q]) continue;
        const bool near = depth[qv] == d || depth[qv] == d + 1;
        if (only_near && !near) continue;
        const uint64_t need = cost(pieces[q]);
        if (used + need > budget && near) {
          while (used + need > budget && !fifo.empty()) {
            const uint32_t e = fifo.front(); fifo.pop_front();
            if (stored[e] && low[e]) { stored[e] = 0; low[e] = 0; used -= cost(pieces[e]); }
          }
        }
        if (used + need > budget) continue;
        stored[q] = 1; used += need;
        if (!near) { low[q] = 1; fifo.push_back(q); } else low[q] = 0;
      }
    }
    processed[v] = 1;
  }
  return misses;
}

int main(int argc, char** argv) {
  std::ifstream in(argv[1], std::ios::binary);
  std::unordered_map<uint64_t, uint32_t> page_id;
  vstart.push_back(0);
  for (;;) {
    uint32_t v; int16_t d; uint16_t n;
    if (!in.read(reinterpret_cast<char*>(&v), 4)) break;
    in.read(reinterpret_cast<char*>(&d), 2); in.read(reinterpret_cast<char*>(&n), 2);
    const uint32_t idx = vid.size(); vid.push_back(v); depth.push_back(d);
    for (uint16_t i = 0; i < n; ++i) {
      uint32_t f, b, e; in.read(reinterpret_cast<char*>(&f), 4); in.read(reinterpret_cast<char*>(&b), 4); in.read(reinterpret_cast<char*>(&e), 4);
      for (uint64_t pg = b / 4096; pg <= (uint64_t(e) - 1) / 4096; ++pg) {
        const uint64_t lo = std::max<uint64_t>(b, pg * 4096), hi = std::min<uint64_t>(e, (pg + 1) * 4096);
        auto it = page_id.emplace((uint64_t(f) << 20) | pg, pages);
        if (it.second) ++pages;
        pieces.push_back({idx, it.first->second, uint32_t(hi - lo)});
      }
    }
    vstart.push_back(pieces.size());
  }
  pstart.assign(pages + 1, 0);
  for (auto& p : pieces) ++pstart[p.page + 1];
  for (uint32_t i = 0; i < pages; ++i) pstart[i + 1] += pstart[i];
  plist.resize(pieces.size());
  { std::vector<uint32_t> fill(pstart.begin(), pstart.end() - 1); for (uint32_t k = 0; k < pieces.size(); ++k) plist[fill[pieces[k].page]++] = k; }
  uint64_t bytes = 0; for (auto& p : pieces) bytes += p.bytes;
  const auto lv = order_levels();
  printf("vertices %zu pieces %zu pages %u bodyMB %.1f levels %zu\n", vid.size(), pieces.size(), pages, bytes / 1e6, lv.size());
  const double fr[] = {0.5, 0.6, 0.7, 0.77, 0.85, 1.0, 10.0};
  printf("%-6s", "budget");
  for (auto f : fr) printf(" %9s", f >= 10 ? "inf" : (std::to_string(int(f * 100)) + "%").c_str());
  printf("\n");
  for (std::string pol : {"lru", "dead", "pack", "pack0"}) {
    printf("%-6s", pol.c_str());
    for (auto f : fr) printf(" %9lu", run(pol, uint64_t(f * pages), lv));
    printf("\n");
  }
}
