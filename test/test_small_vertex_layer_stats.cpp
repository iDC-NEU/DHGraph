#include "core/lsmstore.h"
#include "core/flags.h"
#include <filesystem>
#include <iostream>
#include <map>
#include <memory>
#include <sstream>
#include <unistd.h>

DEFINE_string(layer_stats_test_dataset, "", "Optional unique-edge binary dataset for full adjacency/statistics validation");
DEFINE_uint64(layer_stats_test_vertices, 65536, "Vertex count for layer_stats_test_dataset");

namespace {
void Require(bool condition, const char* message) {
  if (!condition) throw std::runtime_error(message);
}
void Unit() {
  lsmgraph::SmallVertexLayerStats stats;
  stats.AddSmall(0, {0,0,0,0}, 4); // allocated empty slots are not fragments
  stats.AddSmall(1, {2,0,0,0}, 1);
  stats.AddSmall(3, {3,5,0,0}, 2);
  stats.AddSmall(7, {7,11,13,0}, 3);
  stats.AddSmall(11, {17,19,0,23}, 3); // three levels, not L1+L2+L3
  stats.AddSmall(15, {29,31,37,41}, 4);
  stats.AddLarge();
  Require(stats.total_vertices==7 && stats.small_vertices==6 && stats.large_vertices==1, "route counts");
  Require(stats.nonempty_small_vertices==5 && stats.effective_ranges==13 && stats.allocated_slots==17, "live ranges vs slots");
  Require(stats.indexed_records==238 && stats.by_count[3].records==90, "weighted records");
  Require(stats.by_count[3].vertices==2 && stats.by_mask[7].vertices==1 && stats.by_mask[11].records==59, "exact masks vs count");
  Require(stats.by_count[3].level_records[0]==24 && stats.by_count[3].level_records[3]==23, "per-layer weights");
  std::ostringstream json; stats.Json(json, "quote\"\\\n", 1000, 0.25);
  Require(json.str().find("quote\\\"\\\\\\u000a")!=std::string::npos, "JSON escaping");
  bool threw=false;
  try {stats.AddSmall(1,{0,0,0,0},1);} catch(const std::runtime_error&) {threw=true;}
  Require(threw,"inconsistent masks rejected");
  lsmgraph::SmallVertexLayerStats empty;
  std::ostringstream zero;empty.Json(zero,"empty",1000,0);
  Require(zero.str().find("nan")==std::string::npos,"empty denominators");
  std::cout << "[STATS_UNIT_JSON] " << json.str() << '\n';
}
void Verify(lsmgraph::LSMStore& graph, const std::vector<std::map<uint64_t,std::string>>& expected) {
  for(size_t src=0;src<expected.size();++src) {
    std::map<uint64_t,std::string> actual;
    for(auto it=graph.get_edges(src);it.valid();it.next())
      Require(actual.emplace(it.dst_id(),it.edge_data()).second,"duplicate adjacency");
    Require(actual==expected[src],"observer changed adjacency/properties");
    for(const auto& edge:expected[src]) {
      std::string property;graph.get_edge(src,edge.first,&property);
      Require(property==edge.second,"observer changed point read");
    }
  }
}
void Dataset() {
  Require(!FLAGS_db_path.empty() && !FLAGS_mmap_path.empty(),"explicit dataset fixture paths required");
  Require(!FLAGS_LOAD_OLD_DATA,"dataset validation requires a fresh database");
  FLAGS_open_rw_concurrent=false;FLAGS_support_mulversion=true;FLAGS_OPEN_SSTDATA_CACHE=true;
  FLAGS_large_vertex=1000;FLAGS_immediate_promotion=true;FLAGS_release_write_memory=true;
  FLAGS_thread_num=2;FLAGS_memtable_num=4;FLAGS_max_subcompactions=1;FLAGS_reserve_node=4;
  const uint64_t vertices=FLAGS_layer_stats_test_vertices;
  std::vector<std::vector<uint64_t>> expected(vertices);
  lsmgraph::LSMGraph* raw=nullptr;
  lsmgraph::LSMGraph::open(FLAGS_db_path,vertices,&raw);
  std::unique_ptr<lsmgraph::LSMGraph> owner(raw);
  auto& graph=*static_cast<lsmgraph::LSMStore*>(raw);
  for(uint64_t src=0;src<vertices;++src)graph.new_vertex();
  std::ifstream input(FLAGS_layer_stats_test_dataset,std::ios::binary);
  Require(bool(input),"dataset open");
  uint64_t edge[2],records=0;
  while(input.read(reinterpret_cast<char*>(edge),sizeof(edge))) {
    Require(edge[0]<vertices && edge[1]<vertices,"dataset bounds");
    graph.put_edge(edge[0],edge[1],std::to_string((edge[0]+edge[1])%64));
    expected[edge[0]].push_back(edge[1]);++records;
  }
  Require(input.eof() && input.gcount()==0,"truncated dataset");
  for(auto& neighbors:expected) {
    std::sort(neighbors.begin(),neighbors.end());
    Require(std::adjacent_find(neighbors.begin(),neighbors.end())==neighbors.end(),"dataset must have unique edges");
    Require(neighbors.size()<1000,"this full-dataset fixture expects small vertices");
  }
  graph.WaitForBackgroundFlush();graph.ConsolidateLargeVertices();graph.WaitForBackgroundFlush();graph.ForceCompactL0();
  auto first=graph.CollectSmallVertexLayerStats();
  Require(first.total_vertices==vertices && first.large_vertices==0 && first.indexed_records==records && first.l0_files==0,"full-dataset record accounting");
  graph.DumpSmallVertexLayerStats("dataset_oracle");
  if (FLAGS_three_layer_file_compaction) {
    auto result = graph.CompactThreeLayerFilesToBottom();
    Require(result.trigger_vertices>0,"full dataset must exercise three-layer trigger");
  }
  uint64_t checked=0;
  for(uint64_t src=0;src<vertices;++src) {
    std::vector<uint64_t> actual;
    for(auto it=graph.get_edges(src);it.valid();it.next()) {
      const auto dst=it.dst_id();
      Require(it.edge_data()==std::to_string((src+dst)%64),"full-dataset property mismatch");
      actual.push_back(dst);++checked;
    }
    std::sort(actual.begin(),actual.end());
    Require(actual==expected[src],"full-dataset adjacency mismatch");
  }
  auto last=graph.CollectSmallVertexLayerStats();
  Require(checked==records && last.indexed_records==first.indexed_records,"full-dataset stability");
  if (FLAGS_three_layer_file_compaction) {
    Require(last.by_count[3].vertices==0 && last.by_count[4].vertices==0,"full-dataset three-layer removal");
    graph.DumpSmallVertexLayerStats("dataset_after_file_compaction");
    Require(graph.CompactThreeLayerFilesToBottom().trigger_vertices==0,"repeat is a no-op");
  } else Require(last.effective_ranges==first.effective_ranges,"observer range stability");
  std::cout << "[DATASET_ORACLE] vertices=" << vertices << " records=" << records << " errors=0\n";
}
}
int main(int argc,char** argv) {
  google::ParseCommandLineFlags(&argc,&argv,true);
  const auto root=std::filesystem::temp_directory_path()/("db4-layer-stats-"+std::to_string(getpid()));
  try {
    Unit();
    if (!FLAGS_layer_stats_test_dataset.empty()) {
      Dataset();std::cout << "[PASS] full-dataset adjacency, properties and layer weights\n";return 0;
    }
    std::filesystem::create_directories(root);
    FLAGS_db_path=root.string();FLAGS_mmap_path=(root/"block.mmap").string();
    FLAGS_thread_num=2;FLAGS_memtable_num=1;FLAGS_max_subcompactions=1;FLAGS_reserve_node=4;
    FLAGS_large_vertex=8;FLAGS_immediate_promotion=true;FLAGS_release_write_memory=true;
    FLAGS_open_rw_concurrent=false;FLAGS_support_mulversion=true;FLAGS_OPEN_SSTDATA_CACHE=true;FLAGS_LOAD_OLD_DATA=false;
    FLAGS_small_vertex_layer_stats=true;FLAGS_small_vertex_layer_stats_path=(root/"stats.jsonl").string();
    lsmgraph::LSMGraph* raw=nullptr;
    lsmgraph::LSMGraph::open(root.string(),128,&raw);
    std::unique_ptr<lsmgraph::LSMGraph> owner(raw);
    auto& graph=*static_cast<lsmgraph::LSMStore*>(raw);
    for(uint64_t src=0;src<128;++src)graph.new_vertex();
    auto empty=graph.CollectSmallVertexLayerStats();
    Require(empty.small_vertices==128 && empty.indexed_records==0,"empty integration");
    std::vector<std::map<uint64_t,std::string>> expected(128);
    auto put=[&](uint64_t src,uint64_t dst){auto property=std::to_string((src+dst)%64);graph.put_edge(src,dst,property);expected[src][dst]=property;};
    for(uint64_t src=0;src<120;++src)for(uint64_t delta:{1,17,31})put(src,(src+delta)%128);
    for(uint64_t delta=1;delta<=12;++delta)put(125,(125+delta)%128);
    graph.WaitForBackgroundFlush();graph.ConsolidateLargeVertices();graph.WaitForBackgroundFlush();graph.ForceCompactL0();
    Verify(graph,expected);
    auto before=graph.CollectSmallVertexLayerStats();
    Require(before.total_vertices==128 && before.small_vertices==127 && before.large_vertices==1,"large route excluded");
    // Include duplicate, reverse-order and out-of-bounds IDs in one window.
    const lsmgraph::VertexId_t hints[] = {6, 2, 6, 0, 128, 31, 62};
    lsmgraph::ScanPrefetchStats scan;
    graph.prefetch_scan_edges(hints, sizeof(hints)/sizeof(hints[0]), 0, scan);
    Require(scan.windows == 1 && scan.ranges > 0 && scan.bytes > 0 &&
            scan.bytes <= 2 * 1024 * 1024 && scan.errors == 0, "file-backed scan prefetch");
    const lsmgraph::VertexId_t missing[] = {128, 129};
    const auto ranges = scan.ranges;
    graph.prefetch_scan_edges(missing, 2, 0, scan);
    Require(scan.windows == 2 && scan.ranges == ranges, "empty scan hints");
    Require(before.indexed_records==360 && before.nonempty_small_vertices==120 && before.l0_files==0,"integration weights");
    graph.DumpSmallVertexLayerStats("integration");
    auto after=graph.CollectSmallVertexLayerStats();
    Require(after.indexed_records==before.indexed_records && after.effective_ranges==before.effective_ranges,"repeat stability");
    Verify(graph,expected);
    std::ifstream file(FLAGS_small_vertex_layer_stats_path);std::string row;
    Require(bool(std::getline(file,row)) && row.find("\"indexed_records\":360")!=std::string::npos,"JSONL output");
    owner.reset();
    std::filesystem::remove_all(root);
    std::cout << "[PASS] layer counts, mask weights, empty/large routes, unchanged full adjacency and point reads\n";
    return 0;
  } catch(const std::exception& error) {
    std::cerr << "[FAIL] " << error.what() << " fixture=" << root << '\n';return 1;
  }
}
