// BFS's opt-in projection must preserve visible topology and must not turn
// later full/point/SSSP reads into property-free reads. Uses the checkpoint
// fixture pattern from test_snapshot_cut: retained cuts, inline/separate
// deletes, and a MemTable over flushed SSTs rather than mocked iterators.
#include <chrono>
#include <cstdint>
#include <filesystem>
#include <iostream>
#include <limits>
#include <map>
#include <memory>
#include <stdexcept>
#include <string>
#include <vector>

#include <gflags/gflags.h>

#include "core/LSMGraph.h"
#include "core/config.h"
#include "core/edge_iterator.h"
#include "core/flags.h"
using vertex_t = lsmgraph::VertexId_t;
#include "app/bfs.h"
#include "app/sssp.h"

namespace {
using lsmgraph::EdgeProjection;
using lsmgraph::SequenceNumber_t;
using lsmgraph::VertexId_t;
constexpr VertexId_t kVertices = 64;
constexpr VertexId_t kProperties = 16;
constexpr int64_t kInfinity = std::numeric_limits<int64_t>::max();

struct Seen {
  SequenceNumber_t seq;
  bool marker;
  std::string property;
};
using View = std::map<VertexId_t, Seen>;
using Properties = std::map<VertexId_t, std::string>;

void Check(bool condition, const std::string& message) {
  if (!condition) throw std::runtime_error(message);
}

View Consume(lsmgraph::EdgeIterator& iterator, bool topology,
             const std::string& label) {
  View view;
  for (; iterator.valid(); iterator.next()) {
    const auto property = iterator.edge_data();
    const char* bytes = nullptr;
    size_t size = 0;
    iterator.property_view(&bytes, &size);
    if (topology) {
      Check(property.empty() && bytes == nullptr && size == 0,
            label + ": topology exposed a property payload");
    } else {
      Check(size == property.size() &&
                (size == 0 || (bytes != nullptr &&
                 std::string(bytes, size) == property)),
            label + ": full string/view properties differ");
    }
    Check(view.emplace(iterator.dst_id(),
              Seen{iterator.sequence(), iterator.marker() != 0, property}).second,
          label + ": returned a destination twice");
  }
  return view;
}

void Expect(const View& view, const Properties& expected,
            const std::string& label) {
  bool matches = view.size() == expected.size();
  for (const auto& [dst, property] : expected) {
    const auto found = view.find(dst);
    matches = matches && found != view.end() && !found->second.marker &&
              found->second.property == property;
  }
  if (!matches) {
    std::cout << "[ADJACENCY_FAILURE] " << label << " actual_edges=" << view.size()
              << " expected_edges=" << expected.size() << '\n';
    for (const auto& [dst, seen] : view)
      std::cout << "[ACTUAL_EDGE] dst=" << dst << " seq=" << seen.seq
                << " marker=" << unsigned(seen.marker)
                << " property_bytes=" << seen.property.size() << '\n';
    for (const auto& [dst, property] : expected)
      std::cout << "[EXPECTED_EDGE] dst=" << dst
                << " property_bytes=" << property.size() << '\n';
  }
  Check(view.size() == expected.size(), label + ": edge count differs");
  for (const auto& [dst, property] : expected) {
    const auto found = view.find(dst);
    Check(found != view.end() && !found->second.marker &&
              found->second.property == property,
          label + ": wrong visible winner at destination " + std::to_string(dst));
  }
}

// Reset counters only around this read, so the materialization assertion
// cannot accidentally be satisfied by another source/algorithm.
void Compare(lsmgraph::LSMGraph* graph, VertexId_t src, SequenceNumber_t seq,
             const Properties& expected, bool require_materialized,
             const std::string& label) {
  lsmgraph::reset_edge_counters();
  auto full = graph->get_edges(src, seq, EdgeProjection::kFull);
  const uint64_t full_bytes = full.materialized_property_bytes();
  const auto full_view = Consume(full, false, label + " full");
  Expect(full_view, expected, label + " full");
  if (require_materialized) {
    Check(lsmgraph::g_iter_materialized.load() > 0,
          label + ": fixture did not enter multi-source materialization");
    Check(full_bytes > 0, label + ": full materialization copied no properties");
  }

  auto topology = graph->get_edges(src, seq, EdgeProjection::kTopologyOnly);
  Check(topology.materialized_property_bytes() == 0,
        label + ": topology copied property bytes");
  const auto topology_view = Consume(topology, true, label + " topology");
  Check(topology_view.size() == full_view.size(), label + ": projection changed size");
  for (const auto& [dst, seen] : full_view) {
    const auto found = topology_view.find(dst);
    Check(found != topology_view.end() && found->second.seq == seen.seq &&
              found->second.marker == seen.marker,
          label + ": projection changed dst/sequence/marker");
  }

  // The flag remains enabled while a two-argument API call requests the
  // default full projection. Also exercises thread-local scratch reuse after
  // topology materialization without clearing the retained full iterator.
  FLAGS_bfs_topology_only = true;
  auto default_full = graph->get_edges(src, seq);
  Expect(Consume(default_full, false, label + " default"), expected,
         label + ": default full after topology");
  std::cout << "[PROJECTION] " << label << " full_property_bytes=" << full_bytes
            << " topology_property_bytes=" << topology.materialized_property_bytes()
            << " edges=" << full_view.size() << '\n';
}

std::vector<int64_t> Distances(
    std::initializer_list<std::pair<VertexId_t, int64_t>> values) {
  std::vector<int64_t> result(kVertices, kInfinity);
  for (const auto& [vertex, value] : values) result[vertex] = value;
  return result;
}

void Algorithms(lsmgraph::LSMGraph* graph, SequenceNumber_t seq,
                const std::vector<int64_t>& bfs_expected,
                const std::vector<int64_t>& sssp_expected,
                const std::string& label) {
  for (const auto threads : {1u, 4u}) {
    FLAGS_thread_num = threads;
    std::vector<int64_t> full, topology;
    FLAGS_bfs_topology_only = false;
    Check(run_bfs(graph, seq, &full) == 0 && full == bfs_expected,
          label + ": full BFS distance vector differs");
    FLAGS_bfs_topology_only = true;
    Check(run_bfs(graph, seq, &topology) == 0 && topology == full,
          label + ": topology BFS distance vector differs");
    // The frontier prefetch only issues read-ahead requests; a batch of one
    // also covers the request path for every single frontier vertex.
    for (const auto batch : {1u, 2048u}) {
      std::vector<int64_t> prefetched;
      FLAGS_frontier_prefetch = true;
      FLAGS_frontier_prefetch_batch = batch;
      const bool ok = run_bfs(graph, seq, &prefetched) == 0 && prefetched == full;
      FLAGS_frontier_prefetch = false;
      FLAGS_frontier_prefetch_batch = 2048;
      Check(ok, label + ": BFS with frontier prefetch differs");
    }
    for (const auto words : {1u, 256u}) {
      FLAGS_bfs_dynamic_chunk_words = words;
      for (const bool prefetch : {false, true}) {
        FLAGS_frontier_prefetch = prefetch;
        std::vector<int64_t> actual;
        Check(run_bfs(graph, seq, &actual) == 0 && actual == full,
              label + ": dynamically scheduled BFS distance vector differs");
      }
    }
    FLAGS_bfs_dynamic_chunk_words = 0;
    FLAGS_frontier_prefetch = false;
    // Leave the BFS flag on. Both SSSP property interfaces must still fetch
    // numeric weights, including winners copied from the multi-source read.
    for (bool property_view : {false, true}) {
      FLAGS_sssp_property_view = property_view;
      std::vector<int64_t> actual;
      Check(run_sssp(graph, seq, &actual) == 0 && actual == sssp_expected,
            label + ": SSSP after topology BFS differs");
    }
  }
  FLAGS_thread_num = 1;
}

using PointView = std::map<VertexId_t, std::pair<lsmgraph::Status, std::string>>;

PointView PointBaseline(lsmgraph::LSMGraph* graph, const Properties& properties,
                        const std::string& label) {
  FLAGS_bfs_topology_only = false;
  PointView baseline;
  for (const auto& [dst, expected] : properties) {
    std::string property = "point-sentinel";
    const auto status = graph->get_edge(kProperties, dst, &property);
    const bool saved_point_mapping = FLAGS_point_random_mmap;
    FLAGS_point_random_mmap = true;
    std::string random_property = "point-sentinel";
    const auto random_status = graph->get_edge(kProperties, dst, &random_property);
    FLAGS_point_random_mmap = saved_point_mapping;
    Check(random_status == status && random_property == property,
          label + ": separate point mapping changed status or property");
    baseline.emplace(dst, std::make_pair(status, property));
    if (expected.empty())
      std::cout << "[POINT_EMPTY] " << label << " phase=before dst=" << dst
                << " status=" << static_cast<unsigned>(status)
                << " payload='" << property << "'\n";
    if (status != lsmgraph::kOk || property != expected) {
      std::cout << "[POINT_FAILURE_FULL_VIEW] " << label << " src=" << kProperties
                << " queried_dst=" << dst << " point_status="
                << static_cast<unsigned>(status) << " expected_property_bytes="
                << expected.size() << " point_property_bytes=" << property.size() << '\n';
      for (auto it = graph->get_edges(kProperties, lsmgraph::MAX_SEQ_ID,
                                      EdgeProjection::kFull); it.valid(); it.next())
        std::cout << "[POINT_FAILURE_FULL_EDGE] dst=" << it.dst_id()
                  << " seq=" << it.sequence() << " marker=" << unsigned(it.marker())
                  << " property_bytes=" << it.edge_data().size() << '\n';
    }
    Check(status == lsmgraph::kOk && property == expected,
          label + ": baseline point property differs at " + std::to_string(dst));
  }
  return baseline;
}

void PointReads(lsmgraph::LSMGraph* graph, const Properties& properties,
                const PointView& baseline, const std::string& label,
                const std::string& expected_weight = "2") {
  Check(FLAGS_bfs_topology_only, "point checks must leave BFS flag enabled");
  for (const auto& [dst, expected] : properties) {
    std::string property = "point-sentinel";
    const auto status = graph->get_edge(kProperties, dst, &property);
    Check(baseline.at(dst) == std::make_pair(status, property),
          label + ": point status/payload changed after topology at " + std::to_string(dst));
    // A successful zero-length SST point lookup must clear the caller's
    // sentinel, just as MemTable and iterator reads return an empty payload.
    if (expected.empty())
      std::cout << "[POINT_EMPTY] " << label << " phase=after dst=" << dst
                << " status=" << static_cast<unsigned>(status)
                << " payload='" << property << "'\n";
    Check(status == lsmgraph::kOk && property == expected,
          label + ": point property differs at " + std::to_string(dst));
  }
  std::string weight;
  Check(graph->get_edge(0, 2, &weight) == lsmgraph::kOk && weight == expected_weight,
        label + ": numeric point read after BFS differs");
}

// A registered large source writes directly to real bucket buffers. Exercise
// both cache-flag settings; RegisterBucketSST still creates mappings, so a
// disabled flag does not establish coverage of the iterator file-I/O fallback.
void LargeVertex(const std::filesystem::path& path, bool cache_flag) {
  std::filesystem::create_directories(path);
  FLAGS_db_path = path.string();
  FLAGS_mmap_path = (path / "block.mmap").string();
  FLAGS_LOAD_OLD_DATA = false;
  FLAGS_OPEN_SSTDATA_CACHE = cache_flag;
  FLAGS_large_vertex = 8;
  FLAGS_bucket_count = 4;
  FLAGS_bucket_buffer_capacity = 100000;
  FLAGS_bucket_delta_threshold = 100000;
  FLAGS_bucket_read_compaction = false;
  FLAGS_bucket_compaction_interval_ms = 60000;
  FLAGS_bucket_only_read = true;
  FLAGS_thread_num = 1;
  FLAGS_memtable_num = 4;
  lsmgraph::LSMGraph* raw = nullptr;
  lsmgraph::LSMGraph::open(path.string(), kVertices, &raw);
  std::unique_ptr<lsmgraph::LSMGraph> owner(raw);
  for (VertexId_t v = 0; v < kVertices; ++v)
    Check(raw->new_vertex() == v, "large fixture vertex ids not contiguous");
  raw->register_large_vertex(0);
  Properties at_cut;
  for (VertexId_t dst = 2; dst < kVertices; dst += 2) {
    at_cut[dst] = std::to_string(dst);
    raw->put_edge(0, dst, at_cut[dst]);
  }
  const std::string label = cache_flag ? "bucket cache flag on" : "bucket cache flag off";
  const auto check_bucket_hints = [&](size_t files) {
    // Only 0 has bucket records. Check duplicate, ordinary and invalid IDs
    // together, and ensure one tiny span in each mapped file costs one page.
    const VertexId_t frontier[] = {kVertices, 0, 1, 0};
    lsmgraph::EdgePrefetchStats hints;
    raw->prefetch_bucket_edges(frontier, 4, 65536, &hints);
    Check(hints.vertices == (files ? 1u : 0u) && hints.ranges == files &&
              hints.bytes == files * static_cast<size_t>(getpagesize()),
          label + ": wrong bucket page coverage");
  };
  check_bucket_hints(0);
  Compare(raw, 0, lsmgraph::MAX_SEQ_ID, at_cut, false, label + " initial buffer");
  const auto cut = raw->OnlineCheckpoint();
  raw->ConsolidateLargeVertices();
  {
    auto full = raw->get_edges(0, cut, EdgeProjection::kFull);
    std::cout << "[BUCKET_BASE_PROPERTY_BYTES] " << label
              << " owned_bytes=" << full.materialized_property_bytes() << '\n';
  }
  check_bucket_hints(4);
  Compare(raw, 0, cut, at_cut, false, label + " base only");
  Check(lsmgraph::g_iter_disjoint_runs.load() > 0 &&
            lsmgraph::g_iter_materialized.load() == 0,
        label + ": base files did not exercise disjoint bucket runs");

  // A repeated update and tombstone overlap existing base records. This
  // forces buffer+SST materialization while the old checkpoint remains live.
  raw->put_edge(0, 2, "7");
  raw->put_edge(0, 2, "1");
  raw->put_edge(0, 4, "~DELETED~");
  raw->put_edge(0, 3, "9");
  Properties latest = at_cut;
  latest[2] = "1"; latest.erase(4); latest[3] = "9";
  const auto algorithms = [&](SequenceNumber_t seq, const Properties& properties,
                              const std::string& phase) {
    auto bfs = Distances({{0, 0}}), sssp = bfs;
    for (const auto& [dst, weight] : properties) {
      bfs[dst] = 1; sssp[dst] = std::stoll(weight);
    }
    Algorithms(raw, seq, bfs, sssp, label + phase);
    for (const auto& [dst, expected] : latest) {
      std::string actual;
      Check(raw->get_edge(0, dst, &actual) == lsmgraph::kOk && actual == expected,
            label + phase + ": full point weight changed after topology BFS");
    }
  };
  Compare(raw, 0, cut, at_cut, true, label + " buffer over base snapshot");
  Compare(raw, 0, lsmgraph::MAX_SEQ_ID, latest, true, label + " buffer over base latest");
  algorithms(cut, at_cut, " buffer snapshot");
  algorithms(lsmgraph::MAX_SEQ_ID, latest, " buffer latest");

  // After an ordinary checkpoint the same versions reside in base+delta
  // files. This checks the persistent counterpart, not a transient flushing
  // snapshot: no claim is made about catching the asynchronous flush window.
  const auto second = raw->OnlineCheckpoint();
  check_bucket_hints(5);
  Compare(raw, 0, cut, at_cut, true, label + " delta over base snapshot");
  Compare(raw, 0, second, latest, true, label + " delta over base latest");
  algorithms(second, latest, " delta latest");
  raw->ReleaseCheckpoint(cut);
  raw->ReleaseCheckpoint(second);
}
// A large run ends just before a page boundary. Its trailing body crosses
// that boundary; two other sources share a page beyond it in the same SST.
void BucketPageRanges(const std::filesystem::path& path) {
  using namespace lsmgraph;
  const size_t page = static_cast<size_t>(getpagesize());
  const size_t chunk = std::max<size_t>(page, 1u << 20);
  const size_t edges = (chunk + page - sizeof(Header) - sizeof(EdgeBody_t)) / sizeof(EdgeBody_t);
  std::filesystem::create_directories(path);
  FLAGS_db_path = path.string();
  FLAGS_mmap_path = (path / "block.mmap").string();
  FLAGS_LOAD_OLD_DATA = false;
  FLAGS_OPEN_SSTDATA_CACHE = true;
  FLAGS_bucket_count = 1;
  FLAGS_bucket_buffer_capacity = edges + 10;
  FLAGS_point_bucket_fences = true;
  LSMGraph* raw = nullptr;
  LSMGraph::open(path.string(), edges + 4, &raw);
  std::unique_ptr<LSMGraph> owner(raw);
  for (size_t v = 0; v < edges + 4; ++v) raw->new_vertex();
  for (VertexId_t src : {0, 1, 2, 3}) raw->register_large_vertex(src);
  raw->put_edge(0, 0, "w");
  const auto payload = [](size_t dst) { return std::string("\0:",2) + std::to_string(dst); };
  for (size_t dst = 0; dst < edges; ++dst) raw->put_edge(1, dst, payload(dst));
  raw->put_edge(2, 0, "w");
  raw->put_edge(3, 0, "w");
  const auto cut = raw->OnlineCheckpoint();
  const auto check = [&](std::initializer_list<VertexId_t> batch, size_t sources,
                         size_t ranges, size_t bytes) {
    EdgePrefetchStats hints;
    raw->prefetch_bucket_edges(batch.begin(), batch.size(), 0, &hints);
    Check(hints.vertices == sources && hints.ranges == ranges && hints.bytes == bytes,
          "bucket prefetch spans, coalescing or chunk boundary differs");
  };
  check({1}, 1, 2, chunk + 2 * page);
  check({3, 0, 3}, 2, 2, 2 * page);
  check({3, 2}, 2, 1, 2 * page);
  for (bool indexed : {false,true}) for (bool alias : {false,true}) {
    FLAGS_point_use_bucket_fences = indexed;
    FLAGS_point_random_mmap = alias;
    for (size_t dst : std::vector<size_t>{0,1,254,255,256,257,510,511,512,edges/2,edges-1}) {
      std::string property;
      Check(raw->get_edge(1,dst,&property)==kOk && property==payload(dst),
            "point lookup returned the wrong binary value near a sampled destination");
    }
    std::string property;
    Check(raw->get_edge(1,edges+1,&property)==kNotFound, "point lookup returned a missing destination");
  }
  raw->ReleaseCheckpoint(cut);
}

}  // namespace

int main(int argc, char** argv) {
  google::ParseCommandLineFlags(&argc, &argv, true);
  const auto nonce = std::chrono::steady_clock::now().time_since_epoch().count();
  const auto path = std::filesystem::temp_directory_path() /
      ("lsmg_bfs_topology_" + std::to_string(nonce));
  std::filesystem::create_directories(path);
  FLAGS_LOAD_OLD_DATA = false;
  FLAGS_support_mulversion = true;
  FLAGS_large_vertex = 1u << 30;
  FLAGS_memtable_num = 2;
  FLAGS_thread_num = 1;
  FLAGS_max_subcompactions = 1;
  FLAGS_OPEN_SSTDATA_CACHE = true;
  FLAGS_release_write_memory = false;
  FLAGS_release_sst_pages_interval_ms = 0;
  FLAGS_db_path = path.string();
  FLAGS_mmap_path = (path / "block.mmap").string();
  FLAGS_source = 0;
  FLAGS_get_edges_type = "iterator";
  FLAGS_sssp_frontier_mode = "bucket";
  FLAGS_sssp_bucket_width = 16;

  int result = 0;
  std::unique_ptr<lsmgraph::LSMGraph> owner;
  try {
    Check(!FLAGS_bfs_topology_only, "topology optimization must default off");
    Check(FLAGS_bfs_dynamic_chunk_words == 0, "BFS scheduling must default to static");
    lsmgraph::LSMGraph* raw = nullptr;
    lsmgraph::LSMGraph::open(path.string(), kVertices, &raw);
    owner.reset(raw);
    for (VertexId_t v = 0; v < kVertices; ++v)
      Check(raw->new_vertex() == v, "vertex ids not contiguous");

    const std::string large(150000, 'p'), binary("b\0x\xff", 4);
    const std::string newest("n\0v", 3);
    Properties at_first{{17,""}, {18,large}, {19,binary}, {20,"old"},
                        {21,"inline victim"}, {22,"separate victim"}};
    for (const auto& [dst, property] : at_first)
      raw->put_edge(kProperties, dst, property);
    raw->put_edge(0, 1, "5"); raw->put_edge(0, 2, "20");
    raw->put_edge(0, 4, "100"); raw->put_edge(1, 2, "3");
    raw->put_edge(2, 3, "2");
    const auto first = raw->OnlineCheckpoint();
    const auto first_points = PointBaseline(raw, at_first, "single SST at first cut");
    {
      // Unlike the bucket iterator, small-SST point lookup explicitly selects
      // its file helper when this flag is false. Cover both empty-output fixes.
      std::string property = "point-sentinel";
      const bool old_cache_flag = FLAGS_OPEN_SSTDATA_CACHE;
      FLAGS_OPEN_SSTDATA_CACHE = false;
      const auto status = raw->get_edge(kProperties, 17, &property);
      FLAGS_OPEN_SSTDATA_CACHE = old_cache_flag;
      std::cout << "[POINT_EMPTY] single SST explicit file lookup status="
                << unsigned(status) << " payload='" << property << "'\n";
      Check(status == lsmgraph::kOk && property.empty(),
            "file helper must clear caller's payload for an empty property");
    }
    Compare(raw, kProperties, first, at_first, false, "single SST at first cut");
    PointReads(raw, at_first, first_points, "single SST at first cut", "20");

    // The second version is flushed separately. A third remains in MemTable,
    // so both historical cuts and latest require the same winner rules.
    raw->put_edge(kProperties, 20, "middle");
    raw->put_edge(kProperties, 23, "fresh");
    raw->put_edge(0, 2, "4"); raw->put_edge(0, 5, "9");
    raw->put_edge(2, 3, "1");
    Check(raw->del_edge(0, 4) == lsmgraph::kOk, "numeric marker delete failed");
    Check(raw->del_edge(kProperties, 21) == lsmgraph::kOk, "marker delete failed");
    Check(raw->del_edge_sep(kProperties, 22) == lsmgraph::kOk, "separate delete failed");
    const auto second = raw->OnlineCheckpoint();
    Properties before_delete{{17,""}, {18,large}, {19,binary}, {20,"middle"},
                             {22,"separate victim"}, {23,"fresh"}};
    Properties at_second = before_delete; at_second.erase(22);
    raw->put_edge(kProperties, 20, newest);
    raw->put_edge(kProperties, 24, "");
    raw->put_edge(0, 2, "2"); raw->put_edge(0, 6, "6");
    Properties latest = at_second; latest[20] = newest; latest[24] = "";

    const auto check = [&](const std::string& phase, bool require_materialized) {
      const auto point_baseline = PointBaseline(raw, latest, phase);
      Compare(raw, kProperties, first, at_first, false, phase + " first");
      Compare(raw, kProperties, second - 1, before_delete, false,
              phase + " before separate delete");
      Compare(raw, kProperties, second, at_second, false, phase + " at delete cut");
      Compare(raw, kProperties, lsmgraph::MAX_SEQ_ID, latest,
              require_materialized, phase + " latest");
      Algorithms(raw, first, Distances({{0,0},{1,1},{2,1},{3,2},{4,1}}),
                 Distances({{0,0},{1,5},{2,8},{3,10},{4,100}}), phase + " first");
      Algorithms(raw, second, Distances({{0,0},{1,1},{2,1},{3,2},{5,1}}),
                 Distances({{0,0},{1,5},{2,4},{3,5},{5,9}}), phase + " second");
      Algorithms(raw, lsmgraph::MAX_SEQ_ID,
                 Distances({{0,0},{1,1},{2,1},{3,2},{5,1},{6,1}}),
                 Distances({{0,0},{1,5},{2,2},{3,3},{5,9},{6,6}}), phase + " latest");
      PointReads(raw, latest, point_baseline, phase);
    };
    check("SST plus MemTable", true);
    raw->ForceCompactL0();
    check("after L0 compaction", false);
    raw->ReleaseCheckpoint(first);
    raw->ReleaseCheckpoint(second);
    owner.reset();
    LargeVertex(path / "bucket-cache-on", true);
    LargeVertex(path / "bucket-cache-off", false);
    BucketPageRanges(path / "bucket-page-ranges");
  } catch (const std::exception& error) {
    std::cerr << "[TEST] BFS topology FAIL: " << error.what() << '\n';
    result = 1;
  }
  owner.reset();
  std::error_code ignored;
  std::filesystem::remove_all(path, ignored);
  google::ShutDownCommandLineFlags();
  std::cout << "[TEST] BFS topology status=" << (result == 0 ? "PASS" : "FAIL") << '\n';
  return result;
}
