// A read at sequence s must show exactly the writes with sequence <= s.
// OnlineCheckpoint() returns the last reserved sequence as its (inclusive)
// cut, and del_edge_sep() reserves a fresh sequence, so "delete, then
// checkpoint" puts the delete exactly at the cut. Covers the boundary in the
// MemTable, after the checkpoint flush (L0 pruning by MemTable start time),
// with a MemTable + SST pair (dedup_and_finalize), and after L0 compaction.
#include <chrono>
#include <cstdint>
#include <filesystem>
#include <iostream>
#include <map>
#include <stdexcept>
#include <string>

#include <gflags/gflags.h>

#include "core/LSMGraph.h"
#include "core/config.h"
#include "core/flags.h"

namespace {

using lsmgraph::SequenceNumber_t;
using lsmgraph::VertexId_t;

struct Seen {
  bool marker;
  std::string property;
};

// dst -> what the snapshot iterator returned (markers included, so a leaked
// tombstone is visible to the checks).
std::map<VertexId_t, Seen> Read(lsmgraph::LSMGraph* graph, VertexId_t src,
                                SequenceNumber_t seq) {
  std::map<VertexId_t, Seen> out;
  for (auto it = graph->get_edges(src, seq); it.valid(); it.next()) {
    if (!out.emplace(it.dst_id(), Seen{it.marker() != 0, it.edge_data()}).second) {
      throw std::runtime_error("dst returned twice at seq " + std::to_string(seq));
    }
  }
  return out;
}

bool Live(const std::map<VertexId_t, Seen>& view, VertexId_t dst,
          const std::string& property) {
  const auto found = view.find(dst);
  return found != view.end() && !found->second.marker &&
         found->second.property == property;
}

void Expect(const std::map<VertexId_t, Seen>& view,
            const std::map<VertexId_t, std::string>& expected,
            const std::string& what) {
  bool ok = view.size() == expected.size();
  for (const auto& [dst, property] : expected) ok = ok && Live(view, dst, property);
  if (ok) return;
  std::string got;
  for (const auto& [dst, seen] : view) {
    got += " " + std::to_string(dst) + (seen.marker ? "(marker)" : "") +
           "=" + seen.property;
  }
  throw std::runtime_error(what + ": got {" + got + " }");
}

// Smallest seq at which the not-yet-deleted edge src->dst is visible.
SequenceNumber_t FirstVisible(lsmgraph::LSMGraph* graph, VertexId_t src,
                              VertexId_t dst, const std::string& property) {
  SequenceNumber_t lo = 0, hi = lsmgraph::MAX_SEQ_ID - 1;
  if (!Live(Read(graph, src, hi), dst, property)) {
    throw std::runtime_error("edge not visible at all");
  }
  while (lo < hi) {
    const SequenceNumber_t mid = lo + (hi - lo) / 2;
    if (Live(Read(graph, src, mid), dst, property)) hi = mid; else lo = mid + 1;
  }
  return lo;
}

}  // namespace

int main(int argc, char** argv) {
  google::ParseCommandLineFlags(&argc, &argv, true);
  const auto nonce = std::chrono::steady_clock::now().time_since_epoch().count();
  const std::filesystem::path path = std::filesystem::temp_directory_path() /
      ("lsmg_snapshot_cut_" + std::to_string(nonce));
  std::filesystem::create_directories(path);

  FLAGS_LOAD_OLD_DATA = false;
  FLAGS_support_mulversion = true;
  FLAGS_large_vertex = 1u << 30;  // small-vertex (MemTable/LSM) path only
  FLAGS_memtable_num = 2;
  FLAGS_thread_num = 1;
  FLAGS_release_write_memory = false;
  FLAGS_db_path = path.string();
  FLAGS_mmap_path = (path / "block.mmap").string();

  constexpr VertexId_t kVertices = 64;
  lsmgraph::LSMGraph* graph = nullptr;
  int result = 0;
  try {
    lsmgraph::LSMGraph::open(path.string(), kVertices, &graph);
    for (VertexId_t v = 0; v < kVertices; ++v) {
      if (graph->new_vertex() != v) throw std::runtime_error("vertex ids not contiguous");
    }

    // Marker delete in the MemTable. The first edge is the table's first
    // slot, so it is visible from the table's start time on.
    graph->put_edge(1, 2, "5");
    graph->put_edge(1, 3, "6");
    const SequenceNumber_t a2 = FirstVisible(graph, 1, 2, "5");
    const SequenceNumber_t a3 = FirstVisible(graph, 1, 3, "6");
    if (a3 != a2 + 1) {
      throw std::runtime_error("consecutive writes first visible at " +
                               std::to_string(a2) + " and " + std::to_string(a3));
    }
    if (graph->del_edge(1, 2) != lsmgraph::kOk) throw std::runtime_error("del_edge failed");
    SequenceNumber_t marker = a3 + 1;
    while (Live(Read(graph, 1, marker), 2, "5")) {
      if (++marker > a3 + 16) throw std::runtime_error("marker delete never applied");
    }
    const auto check_marker = [&](const std::string& where) {
      Expect(Read(graph, 1, a2), {{2, "5"}}, where + ": at first edge");
      Expect(Read(graph, 1, marker - 1), {{2, "5"}, {3, "6"}}, where + ": before marker");
      Expect(Read(graph, 1, marker), {{3, "6"}}, where + ": at marker");
    };
    check_marker("memtable");

    // Separate delete, then checkpoint: the delete time is the cut.
    graph->put_edge(4, 5, "7");
    graph->put_edge(4, 6, "8");
    if (graph->del_edge_sep(4, 5) != lsmgraph::kOk) throw std::runtime_error("del_edge_sep failed");
    const SequenceNumber_t cut = graph->OnlineCheckpoint();
    Expect(Read(graph, 4, cut - 1), {{5, "7"}, {6, "8"}}, "before cut");
    Expect(Read(graph, 4, cut), {{6, "8"}}, "at cut (flushed)");
    check_marker("flushed");

    // A post-cut write puts vertex 4 in two sources: new MemTable + L0 SST.
    graph->put_edge(4, 7, "9");
    Expect(Read(graph, 4, cut), {{6, "8"}}, "at cut (memtable + sst)");
    Expect(Read(graph, 4, lsmgraph::MAX_SEQ_ID), {{6, "8"}, {7, "9"}}, "latest");

    graph->ForceCompactL0();
    Expect(Read(graph, 4, cut), {{6, "8"}}, "at cut (after L0 compaction)");
    Expect(Read(graph, 1, cut), {{3, "6"}}, "vertex 1 at cut (after L0 compaction)");
    graph->ReleaseCheckpoint(cut);
  } catch (const std::exception& error) {
    std::cerr << "[TEST] " << error.what() << std::endl;
    result = 1;
  }

  delete graph;
  std::error_code ignored;
  std::filesystem::remove_all(path, ignored);
  google::ShutDownCommandLineFlags();
  std::cout << "[TEST] snapshot cut status=" << (result == 0 ? "PASS" : "FAIL") << std::endl;
  return result;
}
