#include "core/lsmstore.h"
#include <filesystem>
#include <map>
#include <memory>
#include <tuple>
#include <unistd.h>

DEFINE_string(whole_test_mode,"normal","normal, crash-outputs, crash-manifest, recover-old or recover-new");
DEFINE_bool(whole_test_separate_delete,false,"Check separate deletion-time remapping in the live process");
DEFINE_string(whole_test_root,"","Explicit fixture path for crash/recovery tests");

namespace lsmgraph {
struct WholeFileCompactionTestAccess {
  struct Record {VertexId_t src,dst;SequenceNumber_t seq;std::string property;bool marker=false;};
  static void File(LSMStore& graph,unsigned level,const std::vector<Record>& records) {
    auto fid=graph.currentTime++;
    auto path=graph.dataDir+"/"+std::to_string(fid)+".sst";
    std::ofstream out(path,std::ios::binary),props(path+"_p",std::ios::binary);
    std::vector<Index> indexes;uint32_t offset=0,prop_offset=0;
    VertexId_t previous=INVALID_VERTEX_ID;
    for (auto& r:records) {
      if (r.src!=previous) indexes.emplace_back(r.src,offset);
      EdgeBody_t body(r.dst,r.seq,prop_offset,r.marker);
      out.write(reinterpret_cast<const char*>(&body),sizeof(body));
      props.write(r.property.data(),r.property.size());
      previous=r.src;offset+=sizeof(body);prop_offset+=r.property.size();
    }
    EdgeBody_t sentinel(INVALID_VERTEX_ID,0,prop_offset,false);
    out.write(reinterpret_cast<const char*>(&sentinel),sizeof(sentinel));
    indexes.emplace_back(INVALID_VERTEX_ID,offset);
    out.write(reinterpret_cast<const char*>(indexes.data()),indexes.size()*sizeof(Index));
    Header h;h.timeStamp=fid;h.size=records.size()+1;h.index_size=indexes.size();
    h.minKey=records.front().src;h.maxKey=records.back().src;
    out.write(reinterpret_cast<const char*>(&h),sizeof(h));out.close();props.close();
    auto* cache=new SSTableCache(path,graph.sstdata_manager_);
    graph.fileMetaCache[level]->push_back(cache);
    for (size_t j=0;j+1<indexes.size();++j) {
      VertexId_t src=indexes[j].key,array=0;int n=0;
      char* old=graph.vid_to_mullevelIndex_.get_level_index_ptr_by_vid(src,n);
      char* ptr=graph.vid_to_mullevelIndex_.get_new_level_index_ptr_by_vid_and_level_num(src,n+1,array);
      MulLevelIndexWithDiffSize updated(ptr,n+1);updated.set_min_level_0_fid(0);
      if(n) {MulLevelIndexWithDiffSize index(old,n);for(int i=0;i<n;++i)
        updated.set_level_data(i,index.get_level_id(i),index.get_fileID(i),index.get_offset(i),index.get_next_offset(i));}
      updated.set_level_data(n,level,fid,indexes[j].offset,indexes[j+1].offset);
      if(n)graph.vid_to_mullevelIndex_.recycle_array_id(src,n);
      graph.vid_to_mullevelIndex_.set_level_num_by_vid(src,n+1);
      graph.vid_to_mullevelIndex_.set_array_id_by_vid(src,array);
      graph.vertex_max_level_[src]=std::max<int>(graph.vertex_max_level_[src],level+1);
    }
    if(FLAGS_whole_test_separate_delete && level==2 && records[0].src==0)
      graph.del_record_manager_.put_fid_and_record(fid,102,150);
  }
  static void Setup(LSMStore& g) {
    File(g,1,{{0,1,101,std::string("a\0b",3)},{1,10,111,"ten"}});
    File(g,1,{{100,21,121,"21"}});
    File(g,1,{{125,31,131,"large1"}});
    File(g,2,{{0,2,102,"two"}});
    File(g,2,{{1,11,112,"eleven"}}); // Must remain: not a seed or target file.
    File(g,2,{{100,22,122,"22"}});
    File(g,2,{{125,32,132,"large2"}});
    File(g,3,{{0,3,104,"",true},{0,3,103,"historical"}});
    File(g,3,{{125,33,133,"large3"}});
    File(g,4,{{0,4,105,std::string(150000,'p')}});
    File(g,4,{{2,30,130,"unselected-target"}});
    g.large_vertex_set_.insert(125);g.vertex_state_[125].fetch_or(g.kLargeVertexFlagBit);
    g.SetLastSequence(200);
  }
  // Two three-layer vertices (10, 90) on L1/L2/L3 in separate src segments,
  // an unselected L3 file (50) in the gap, a vertex (11) carried along with
  // older data on L4, and an unrelated L4 file (95).
  static void SetupDeepest(LSMStore& g) {
    File(g,1,{{10,1,201,"a1"},{11,5,211,"b5"}});
    File(g,1,{{90,1,290,"c1"}});
    File(g,2,{{10,2,202,"a2"}});
    File(g,2,{{90,2,291,"c2"}});
    File(g,3,{{10,3,203,"a3"}});
    File(g,3,{{50,9,150,"gap"}});
    File(g,3,{{90,3,292,"c3"}});
    File(g,4,{{11,6,106,"b6"}});
    File(g,4,{{95,1,100,"d1"}});
    g.SetLastSequence(300);
  }
  // --three_layer_trigger=ahead: L1 files [10,12] and [90,90]. Vertex 10 and 90
  // are on three levels; 11 is only on L2, in a file no candidate selects.
  static void SetupAhead(LSMStore& g) {
    File(g,1,{{10,1,201,"a1"},{12,5,211,"b5"}});
    File(g,1,{{90,1,290,"c1"}});
    File(g,2,{{10,2,202,"a2"}});
    File(g,2,{{11,4,204,"e4"}});
    File(g,2,{{90,2,291,"c2"}});
    File(g,3,{{10,3,203,"a3"}});
    File(g,3,{{50,9,150,"gap"}});
    File(g,3,{{90,3,292,"c3"}});
    g.SetLastSequence(300);
  }
  static void ForgetAheadPointer(LSMStore& g) {g.ahead_scanned_=false;}
  static auto NextL1Ranges(LSMStore& g,size_t n) {return g.compactor_.NextL1Ranges(n);}
  static void AdvanceL1Pointer(LSMStore& g) {g.compactor_.PickCompactioFile(1,false);}
  // minKey of the file a step at this level would take.
  static VertexId_t Pick(LSMStore& g,int level,bool main_pick=true) {
    auto& c=g.compactor_;
    c.compact_pointer_[level]=c.MAX_GLOBAL_SEQ;
    c.inputs_[0].clear();c.inputs_[1].clear();
    c.PickCompactioFile(level,main_pick);
    const auto key=c.inputs_[0].front()->header.minKey;
    c.inputs_[0].clear();c.inputs_[1].clear();
    return key;
  }
  // L2 file [90,94] overlaps two L3 files, [50,50] one, [10,10] none; L1 file
  // [90,90] overlaps more L2 data than the first L1 file, [10,10].
  static void SetupOverlap(LSMStore& g) {
    File(g,1,{{10,1,201,"a"}});
    File(g,1,{{90,1,202,"b"}});
    File(g,2,{{10,2,203,"c"}});
    File(g,2,{{50,2,204,"d"}});
    File(g,2,{{90,2,205,"e"},{92,2,206,"f"},{94,2,207,"g"}});
    File(g,3,{{50,3,101,"h"}});
    File(g,3,{{90,3,102,"i"}});
    File(g,3,{{94,3,103,"j"}});
    g.SetLastSequence(300);
  }
  static auto Stats(LSMStore& g) {return g.compactor_.GetL1StepStats();}
  static auto ReorderIndex(LSMStore& g) {return g.vid_to_mullevelIndex_.ReorderSlotsByVertex();}
  // Slot id of each vertex with this many layers, in vertex order.
  static std::vector<VertexId_t> SlotIds(LSMStore& g,int level_num,VertexId_t vertices) {
    std::vector<VertexId_t> ids;
    for(VertexId_t v=0;v<vertices;++v) {
      int n=0;char* p=g.vid_to_mullevelIndex_.get_level_index_ptr_by_vid(v,n);
      if(n==level_num&&p) ids.push_back(g.vid_to_mullevelIndex_.get_array_id_by_vid(v));
    }
    return ids;
  }
  // An overlap pick jumps to the high file [75,110], whose L2 inputs widen the
  // step to [40,120]; L1 is over its cap, so the coordinator reserves extra
  // parallel tasks, which wrap to the low file [30,50]. Vertex 42 is on L1 and
  // on an L2 file of the first task. Runs the real parallel compaction.
  static void ParallelWrapStep(LSMStore& g) {
    File(g,1,{{30,1,201,"a"},{42,2,202,"upper"},{50,1,203,"b"}});
    for(unsigned u=51;u<75;++u) File(g,1,{{u,1,210,"filler"}});
    File(g,1,{{75,1,220,"f"},{110,1,221,"f"}});
    File(g,2,{{20,1,101,"h"},{39,1,102,"h"}});
    File(g,2,{{40,1,103,"g"},{42,1,104,"lower"},{80,1,105,"g"}});
    std::vector<Record> high;
    for(unsigned u=90;u<=100;++u) high.push_back({u,1,106,"j"});
    high.push_back({120,1,107,"j"});
    File(g,2,high);
    g.SetLastSequence(300);
    auto& c=g.compactor_;
    FLAGS_compaction_pick="overlap";FLAGS_compaction_pick_l1_every=3;
    c.l1_pick_turn_=2;
    c.inputs_[0].clear();c.inputs_[1].clear();
    c.PickCompactioFile(1,true);
    for(int k=0;k<2;++k) {
      c.merged_fids_[k].clear();
      for(auto* f:c.inputs_[k]) c.merged_fids_[k].insert(f->header.timeStamp);
    }
    c.DoGeneralCompactionWork(1);
  }
  // Files of a level, sorted, must not overlap.
  static bool LevelDisjoint(LSMStore& g,unsigned level) {
    auto files=*g.fileMetaCache[level];
    std::sort(files.begin(),files.end(),[](auto* a,auto* b){return a->header.minKey<b->header.minKey;});
    for(size_t i=1;i<files.size();++i) if(files[i-1]->header.maxKey>=files[i]->header.minKey) return false;
    return true;
  }
  // One online cycle, run the way the compactor's after-compaction hook runs
  // it: inside the compactor's busy slot.
  static void OnlineTick(LSMStore& g) {
    g.online_three_layer_.store(true);
    if(!g.compactor_.SetState(false,true)) throw std::runtime_error("compactor busy");
    try {g.OnlineThreeLayerTick();} catch(...) {g.compactor_.SetState(true,false);throw;}
    g.compactor_.SetState(true,false);
  }
  static size_t Files(LSMStore& g,unsigned level) {return g.fileMetaCache[level]->size();}
  // Physical edge records (stale copies included) in a level's files.
  static uint64_t LevelRecords(LSMStore& g,unsigned level) {
    uint64_t n=0;for(auto* f:*g.fileMetaCache[level])n+=f->header.size-1;return n;
  }
  // What an L1->L2 compaction step reports to the dirty-range trigger.
  static void NoteL1Step(LSMStore& g,VertexId_t first,VertexId_t last) {
    g.online_three_layer_.store(true);g.NoteLevelStep(1,first,last);
  }
  static void FlushAndCompactL0(LSMStore& g) {
    g.ForceFlushMemTable();g.WaitForBackgroundFlush();g.ForceCompactL0();g.WaitForBackgroundFlush();
  }
};
}
namespace {
void Require(bool condition,const char* message){if(!condition)throw std::runtime_error(message);}
using Adjacency=std::map<uint64_t,std::string>;
Adjacency Read(lsmgraph::LSMStore& graph,uint64_t src,uint64_t seq) {
  Adjacency result;
  for(auto it=graph.get_edges(src,seq);it.valid();it.next())
    Require(result.emplace(it.dst_id(),it.edge_data()).second,"duplicate adjacency");
  return result;
}
void Verify(lsmgraph::LSMStore& graph) {
  auto current=Read(graph,0,200);
  Require(current.count(1)&&current.at(1)==std::string("a\0b",3),"binary property");
  Require(!current.count(3),"tombstone retained");
  Require(current.at(4)==std::string(150000,'p'),"large property");
  Require(current.count(2)==!FLAGS_whole_test_separate_delete,"separate delete time");
  auto historical=Read(graph,0,103);
  Require(historical.count(2)&&historical.at(2)=="two","historical version before delete");
  Require(Read(graph,1,200)==Adjacency({{10,"ten"},{11,"eleven"}}),"unselected upper adjacency retained");
  Require(Read(graph,100,200)==Adjacency({{21,"21"},{22,"22"}}),"unrelated two-layer vertex retained");
  Require(Read(graph,2,200)==Adjacency({{30,"unselected-target"}}),"unselected bottom file retained");
}
void VerifyDeepest(lsmgraph::LSMStore& graph) {
  Require(Read(graph,10,300)==Adjacency({{1,"a1"},{2,"a2"},{3,"a3"}}),"candidate 10 adjacency");
  Require(Read(graph,90,300)==Adjacency({{1,"c1"},{2,"c2"},{3,"c3"}}),"candidate 90 adjacency");
  Require(Read(graph,11,300)==Adjacency({{5,"b5"},{6,"b6"}}),"carried vertex keeps its L4 data");
  Require(Read(graph,50,300)==Adjacency({{9,"gap"}}),"gap file retained");
  Require(Read(graph,95,300)==Adjacency({{1,"d1"}}),"unrelated L4 file retained");
}
// Borrowed slices (--three_layer_merge=borrow) on SetupDeepest: L2+L3 merged
// whole into L3, the candidates' L1 slices read from the untouched L1 files.
// The *-stale modes then write a new edge for vertex 10 and run L0->L1 (one
// or four subcompactions): its stale L1 copy must be dropped, not republished.
int RunBorrow(lsmgraph::LSMStore& graph,std::unique_ptr<lsmgraph::LSMGraph>& owner,
              const std::filesystem::path& root) {
  using Access=lsmgraph::WholeFileCompactionTestAccess;
  const std::string mode=FLAGS_whole_test_mode;
  FLAGS_three_layer_target="deepest";FLAGS_three_layer_merge="borrow";
  FLAGS_three_layer_trigger=mode=="borrow-dirty"?"dirty":"scan";
  Access::SetupDeepest(graph);
  auto before=graph.CollectSmallVertexLayerStats();VerifyDeepest(graph);
  const uint64_t l1_records=Access::LevelRecords(graph,1);
  if(mode=="borrow-online"||mode=="borrow-dirty") {
    FLAGS_three_layer_online_windows=1;FLAGS_three_layer_online_min_vertices=1;
    if(mode=="borrow-dirty") {
      Access::OnlineTick(graph);
      Require(graph.GetOnlineThreeLayerStats().cycles==0,"no dirty range, no scan");
      Access::NoteL1Step(graph,0,127);
    }
    Access::OnlineTick(graph);
    auto s=graph.GetOnlineThreeLayerStats();
    Require(s.jobs==1&&s.jobs_to_l3==1&&s.trigger_vertices==2&&s.input_files==4&&s.borrowed_slices==2,
            "one online job: L2/L3 files whole, two L1 slices borrowed");
  } else {
    auto r=graph.CompactThreeLayerFilesToBottom();
    Require(r.trigger_vertices==2&&r.target_level==3&&r.segments==2&&r.output_files==2,"one job into L3, two segments");
    Require(r.input_files==std::array<uint64_t,4>{0,2,2,0}&&r.borrowed_slices==2,"L2/L3 whole, L1 slices borrowed");
  }
  Require(Access::Files(graph,1)==2&&Access::LevelRecords(graph,1)==l1_records,"L1 files untouched");
  Require(Access::Files(graph,2)==0&&Access::Files(graph,3)==3&&Access::Files(graph,4)==2,
          "L2 merged away; L3 holds the gap file and two outputs");
  auto after=graph.CollectSmallVertexLayerStats();VerifyDeepest(graph);
  Require(after.by_count[3].vertices==0&&after.by_count[2].vertices==1,"candidates on one level; carried vertex 11 unchanged");
  Require(after.indexed_records==before.indexed_records,"indexed record conservation");
  if(mode=="borrow-stale"||mode=="borrow-stale-parallel") {
    graph.put_edge(10,7,"n7");
    Access::FlushAndCompactL0(graph);
    // L0 [10,10] overlaps L1 file [10,11]: rewritten with 11's edge and the
    // new one; 10's borrowed edge to 1 is dropped. File [90,90] keeps 90's
    // stale slice until a compaction touches it.
    Require(Access::LevelRecords(graph,1)==l1_records,"stale L1 copy dropped, new edge added");
    {
      auto got=Read(graph,10,400);std::string dump;
      for(auto& [d,p]:got)dump+=" "+std::to_string(d)+":"+p;
      Require(got==Adjacency({{1,"a1"},{2,"a2"},{3,"a3"},{7,"n7"}}),("vertex 10 after L0->L1, got"+dump).c_str());
    }
    Require(Read(graph,11,400)==Adjacency({{5,"b5"},{6,"b6"}}),"vertex 11 after L0->L1");
    auto cleaned=graph.CollectSmallVertexLayerStats();
    Require(cleaned.indexed_records==after.indexed_records+1,"only the new edge joins the indexed records");
  } else {
    Require(graph.CompactThreeLayerFilesToBottom().trigger_vertices==0,"repeat no-op");
  }
  owner.reset();
  FLAGS_LOAD_OLD_DATA=true;lsmgraph::LSMGraph* raw=nullptr;lsmgraph::LSMGraph::open(root.string(),128,&raw);
  owner.reset(raw);
  auto& reopened=*static_cast<lsmgraph::LSMStore*>(raw);
  Require(Read(reopened,90,400)==Adjacency({{1,"c1"},{2,"c2"},{3,"c3"}}),"reopened vertex 90");
  if(mode=="borrow-stale"||mode=="borrow-stale-parallel")
    Require(Read(reopened,10,400)==Adjacency({{1,"a1"},{2,"a2"},{3,"a3"},{7,"n7"}}),"reopened vertex 10");
  else VerifyDeepest(reopened);
  owner.reset();
  std::cout<<"[PASS] "<<mode<<": L2/L3 whole, L1 slices borrowed, L1 untouched, stale copy handling and reopen\n";
  std::filesystem::remove_all(root);return 0;
}
// --three_layer_trigger=ahead on SetupAhead: a cycle looks only at the next L1
// file, takes every L2 file of that range and skips an unmoved pointer.
int RunAhead(lsmgraph::LSMStore& graph,std::unique_ptr<lsmgraph::LSMGraph>& owner,
             const std::filesystem::path& root) {
  using Access=lsmgraph::WholeFileCompactionTestAccess;
  FLAGS_three_layer_target="deepest";FLAGS_three_layer_merge="borrow";FLAGS_three_layer_trigger="ahead";
  FLAGS_three_layer_online_windows=1;FLAGS_three_layer_online_min_vertices=1;FLAGS_three_layer_ahead_files=1;
  Access::SetupAhead(graph);
  auto verify=[&](lsmgraph::LSMStore& g) {
    Require(Read(g,10,300)==Adjacency({{1,"a1"},{2,"a2"},{3,"a3"}}),"candidate 10 adjacency");
    Require(Read(g,11,300)==Adjacency({{4,"e4"}}),"L2-only vertex 11 adjacency");
    Require(Read(g,12,300)==Adjacency({{5,"b5"}}),"L1-only vertex 12 adjacency");
    Require(Read(g,50,300)==Adjacency({{9,"gap"}}),"gap file retained");
    Require(Read(g,90,300)==Adjacency({{1,"c1"},{2,"c2"},{3,"c3"}}),"candidate 90 adjacency");
  };
  auto before=graph.CollectSmallVertexLayerStats();verify(graph);
  Require(Access::NextL1Ranges(graph,1).size()==1,"one L1 file ahead");
  Access::OnlineTick(graph);
  auto s=graph.GetOnlineThreeLayerStats();
  Require(s.jobs==1&&s.trigger_vertices==1&&s.borrowed_slices==1,"only the next L1 file's candidate");
  Require(Access::Files(graph,2)==1&&Access::Files(graph,1)==2,"both L2 files of the range merged, L1 untouched");
  Require(graph.CollectSmallVertexLayerStats().by_count[3].vertices==1,"vertex 90 is still on three levels");
  verify(graph);
  Access::OnlineTick(graph);
  Require(graph.GetOnlineThreeLayerStats().cycles==s.cycles,"unmoved pointer: no scan");
  // Two ranges in one cycle; the first has no candidate left.
  Access::ForgetAheadPointer(graph);FLAGS_three_layer_ahead_files=2;
  Require(Access::NextL1Ranges(graph,2).size()==2,"two separate L1 ranges");
  Access::OnlineTick(graph);
  s=graph.GetOnlineThreeLayerStats();
  Require(s.jobs==2&&s.trigger_vertices==2,"second range merged");
  auto after=graph.CollectSmallVertexLayerStats();verify(graph);
  Require(after.by_count[3].vertices==0&&after.indexed_records==before.indexed_records,"no three-layer vertex left, records conserved");
  graph.put_edge(10,7,"n7");
  Access::FlushAndCompactL0(graph);
  Require(Read(graph,10,400)==Adjacency({{1,"a1"},{2,"a2"},{3,"a3"},{7,"n7"}}),"stale L1 slice dropped by L0->L1");
  owner.reset();
  FLAGS_LOAD_OLD_DATA=true;lsmgraph::LSMGraph* raw=nullptr;lsmgraph::LSMGraph::open(root.string(),128,&raw);
  owner.reset(raw);
  Require(Read(*static_cast<lsmgraph::LSMStore*>(raw),10,400)==Adjacency({{1,"a1"},{2,"a2"},{3,"a3"},{7,"n7"}}),"reopened vertex 10");
  owner.reset();
  std::cout<<"[PASS] ahead: next L1 range only, L2 closure, unmoved pointer, stale copy and reopen\n";
  std::filesystem::remove_all(root);return 0;
}
// Ascending adjacent L1 files still coalesce; a gap stays a separate range.
int RunAheadRanges(lsmgraph::LSMStore& graph,std::unique_ptr<lsmgraph::LSMGraph>& owner,
                   const std::filesystem::path& root) {
  using Access=lsmgraph::WholeFileCompactionTestAccess;
  Access::File(graph,1,{{10,1,201,"a1"},{12,5,211,"b5"}});
  Access::File(graph,1,{{13,6,212,"adjacent"}});
  Access::File(graph,1,{{90,1,290,"c1"}});
  using Ranges=std::vector<std::pair<lsmgraph::VertexId_t,lsmgraph::VertexId_t>>;
  Require(Access::NextL1Ranges(graph,0).empty(),"zero ahead files gives no ranges");
  Require(Access::NextL1Ranges(graph,1)==Ranges{{10,12}},"one ahead file retains its bounds");
  Require(Access::NextL1Ranges(graph,2)==Ranges{{10,13}},"ascending adjacent files coalesce");
  Require(Access::NextL1Ranges(graph,3)==Ranges{{10,13},{90,90}},"ascending gap stays separate");
  owner.reset();
  std::cout<<"[PASS] ahead-ranges: ascending adjacency coalesces and gaps stay separate\n";
  std::filesystem::remove_all(root);return 0;
}
// The next L1 files cross the end of the key space. Both segments must be
// scanned in pick order; merging the low segment into the high one loses it.
int RunAheadWrap(lsmgraph::LSMStore& graph,std::unique_ptr<lsmgraph::LSMGraph>& owner,
                 const std::filesystem::path& root) {
  using Access=lsmgraph::WholeFileCompactionTestAccess;
  FLAGS_three_layer_target="deepest";FLAGS_three_layer_merge="borrow";FLAGS_three_layer_trigger="ahead";
  FLAGS_three_layer_online_windows=1;FLAGS_three_layer_online_min_vertices=1;FLAGS_three_layer_ahead_files=2;
  Access::SetupAhead(graph);
  const auto before=graph.CollectSmallVertexLayerStats();
  // Plan the first ordinary L1 step to advance the real compaction pointer
  // past [10,12], without removing either of the two L1 files.
  Access::AdvanceL1Pointer(graph);
  const auto ranges=Access::NextL1Ranges(graph,2);
  const std::vector<std::pair<lsmgraph::VertexId_t,lsmgraph::VertexId_t>> expected={{90,90},{10,12}};
  Require(ranges==expected,"wrapped ahead ranges preserve both high and low segments in pick order");
  Require(Access::NextL1Ranges(graph,20)==expected,"wrapping visits each L1 file at most once");
  Access::OnlineTick(graph);
  const auto jobs=graph.GetOnlineThreeLayerStats();
  Require(jobs.jobs==2&&jobs.trigger_vertices==2&&jobs.borrowed_slices==2,
          "wrapped ahead cycle merges both candidates");
  Require(Access::Files(graph,1)==2&&Access::Files(graph,2)==0,
          "L1 untouched and both ranges' L2 files merged");
  const auto after=graph.CollectSmallVertexLayerStats();
  Require(after.by_count[3].vertices==0&&after.indexed_records==before.indexed_records,
          "wrapped cycle removes three-layer vertices and conserves indexed records");
  auto verify=[](lsmgraph::LSMStore& g) {
    Require(Read(g,10,300)==Adjacency({{1,"a1"},{2,"a2"},{3,"a3"}}),"low-range candidate adjacency");
    Require(Read(g,90,300)==Adjacency({{1,"c1"},{2,"c2"},{3,"c3"}}),"high-range candidate adjacency");
    Require(Read(g,11,300)==Adjacency({{4,"e4"}}),"L2-only vertex adjacency");
    Require(Read(g,12,300)==Adjacency({{5,"b5"}}),"L1-only vertex adjacency");
    Require(Read(g,50,300)==Adjacency({{9,"gap"}}),"gap file retained");
  };
  verify(graph);
  Access::OnlineTick(graph);
  Require(graph.GetOnlineThreeLayerStats().cycles==jobs.cycles,"wrapped unmoved pointer skips repeat scan");
  owner.reset();
  FLAGS_LOAD_OLD_DATA=true;lsmgraph::LSMGraph* raw=nullptr;lsmgraph::LSMGraph::open(root.string(),128,&raw);
  owner.reset(raw);verify(*static_cast<lsmgraph::LSMStore*>(raw));owner.reset();
  std::cout<<"[PASS] ahead-wrap: both segments selected, L2 closure, adjacency conservation and reopen\n";
  std::filesystem::remove_all(root);return 0;
}
// Index slots moved into vertex order keep every adjacency, and leave the
// slots of each layer count ascending with the vertex id after earlier ids.
int RunIndexReorder(lsmgraph::LSMStore& graph,const std::filesystem::path& root) {
  using Access=lsmgraph::WholeFileCompactionTestAccess;
  Access::SetupDeepest(graph);
  // A vertex that moves between slot arrays leaves a hole, as in the writes.
  Access::File(graph,1,{{95,7,301,"d7"}});
  std::map<uint64_t,Adjacency> before;
  for(uint64_t v=0;v<128;++v) before[v]=Read(graph,v,400);
  const auto r=Access::ReorderIndex(graph);
  for(uint64_t v=0;v<128;++v) Require(Read(graph,v,400)==before[v],"adjacency kept after reorder");
  uint64_t moved=0;for(auto m:r.moved) moved+=m;
  Require(moved>0,"slots moved");
  for(int n=1;n<=4;++n) {
    auto ids=Access::SlotIds(graph,n,128);
    for(size_t i=0;i<ids.size();++i)
      Require(ids[i]==r.base[n-1]+i,"slots consecutive in vertex order after the old ones");
  }
  std::cout<<"[PASS] index-reorder: adjacency kept, slots in vertex order\n";
  std::filesystem::remove_all(root);return 0;
}
// --compaction_pick: the pointer takes the first file; overlap takes the file
// with the most next-level data, on L1 only every Nth main pick, and falls back
// to the pointer without overlap or on an extra parallel pick.
int RunOverlapPick(lsmgraph::LSMStore& graph,const std::filesystem::path& root) {
  using Access=lsmgraph::WholeFileCompactionTestAccess;
  Access::SetupOverlap(graph);
  FLAGS_compaction_pick="pointer";FLAGS_compaction_pick_l1_every=1;
  Require(Access::Pick(graph,2)==10&&Access::Pick(graph,1)==10,"pointer keeps the first file");
  FLAGS_compaction_pick="overlap";FLAGS_compaction_pick_l1_every=0;
  Require(Access::Pick(graph,2)==90,"L2 takes the file with the most L3 overlap");
  Require(Access::Pick(graph,2,false)==10,"an extra parallel pick follows the pointer");
  Require(Access::Pick(graph,1)==10,"L1 keeps the pointer by default");
  Require(Access::Pick(graph,3)==50,"no next-level overlap: the pointer");
  Require(Access::Stats(graph).overlap_picks==1,"overlap picks counted");
  FLAGS_compaction_pick_l1_every=2;
  Require(Access::Pick(graph,1)==10&&Access::Pick(graph,1)==90,"L1 picks by overlap every 2nd turn");
  FLAGS_compaction_pick="pointer";FLAGS_compaction_pick_l1_every=0;
  std::cout<<"[PASS] overlap-pick: L2 by overlap, L1 every Nth, pointer fallback\n";
  std::filesystem::remove_all(root);return 0;
}
// An overlap pick must not let a wrapped parallel task write a range the first
// task of the step also writes: that loses edges. Found in review of 48e2907.
int RunOverlapParallel(lsmgraph::LSMStore& graph,const std::filesystem::path& root) {
  using Access=lsmgraph::WholeFileCompactionTestAccess;
  Access::ParallelWrapStep(graph);
  auto v42=Read(graph,42,300);
  Require(v42==Adjacency({{1,"lower"},{2,"upper"}}),"vertex 42 keeps both edges");
  Require(Read(graph,30,300)==Adjacency({{1,"a"}})&&Read(graph,50,300)==Adjacency({{1,"b"}}),"low L1 vertices");
  Require(Read(graph,75,300)==Adjacency({{1,"f"}})&&Read(graph,110,300)==Adjacency({{1,"f"}}),"high L1 vertices");
  Require(Read(graph,40,300)==Adjacency({{1,"g"}})&&Read(graph,80,300)==Adjacency({{1,"g"}}),"L2 vertices of the step");
  Require(Read(graph,20,300)==Adjacency({{1,"h"}})&&Read(graph,120,300)==Adjacency({{1,"j"}}),"other L2 vertices");
  for(unsigned u=51;u<75;++u) Require(Read(graph,u,300)==Adjacency({{1,"filler"}}),"filler vertices");
  Require(Access::LevelDisjoint(graph,2),"L2 files stay disjoint");
  FLAGS_compaction_pick="pointer";FLAGS_compaction_pick_l1_every=0;
  std::cout<<"[PASS] overlap-pick-parallel: wrapped task kept apart from the first task\n";
  std::filesystem::remove_all(root);return 0;
}
// Two-deepest-level merges (--three_layer_merge=two) on SetupDeepest: L2+L3
// into L3, the L1 files stay; or, on the four-level fixture, two jobs.
int RunTwo(lsmgraph::LSMStore& graph,std::unique_ptr<lsmgraph::LSMGraph>& owner,
           const std::filesystem::path& root) {
  using Access=lsmgraph::WholeFileCompactionTestAccess;
  FLAGS_three_layer_target="deepest";FLAGS_three_layer_merge="two";
  if(FLAGS_whole_test_mode=="two-converge") {
    Access::Setup(graph);
    auto before=graph.CollectSmallVertexLayerStats();Verify(graph);
    auto r=graph.CompactThreeLayerFilesToBottom();
    // Vertex 0 on L1-L4: L3+L4 into L4 leaves L1/L2/L4, then L2+L4 into L4.
    Require(r.trigger_vertices==1&&r.target_level==4,"four-level vertex, L4 target");
    Require(r.input_files==std::array<uint64_t,4>{0,1,1,2},"two jobs: L3+L4, then L2+L4 output");
    auto after=graph.CollectSmallVertexLayerStats();Verify(graph);
    Require(after.by_count[3].vertices==0&&after.by_count[4].vertices==0,"converged below three layers");
    Require(after.by_count[2].vertices==before.by_count[2].vertices+1,"vertex 0 ends on two levels");
    Require(after.indexed_records==before.indexed_records,"indexed record conservation");
    Require(Access::Files(graph,1)==3,"L1 untouched");
  } else {
    const bool online=FLAGS_whole_test_mode=="two-online";
    Access::SetupDeepest(graph);
    auto before=graph.CollectSmallVertexLayerStats();VerifyDeepest(graph);
    if(online) {
      FLAGS_three_layer_online_windows=1;FLAGS_three_layer_online_min_vertices=1;
      Access::OnlineTick(graph);
      auto s=graph.GetOnlineThreeLayerStats();
      Require(s.jobs==1&&s.jobs_to_l3==1&&s.trigger_vertices==2&&s.input_files==4&&s.target_level_files==2,
              "one online job: the candidates' L2 and L3 files");
    } else {
      auto r=graph.CompactThreeLayerFilesToBottom();
      Require(r.trigger_vertices==2&&r.target_level==3&&r.segments==2&&r.output_files==2,"one job into L3, two segments");
      Require(r.input_files==std::array<uint64_t,4>{0,2,2,0},"only L2 and L3 inputs");
    }
    Require(Access::Files(graph,1)==2&&Access::Files(graph,2)==0&&Access::Files(graph,3)==3&&Access::Files(graph,4)==2,
            "L1 files and the gap file stay; L3 holds the gap file and two outputs");
    auto after=graph.CollectSmallVertexLayerStats();VerifyDeepest(graph);
    Require(after.by_count[3].vertices==0&&after.by_count[2].vertices==3,"candidates on L1 + L3; carried vertex unchanged");
    Require(after.indexed_records==before.indexed_records,"indexed record conservation");
    if(online) {Access::OnlineTick(graph);Require(graph.GetOnlineThreeLayerStats().jobs==1,"repeat cycle finds nothing");}
  }
  Require(graph.CompactThreeLayerFilesToBottom().trigger_vertices==0,"repeat no-op");
  owner.reset();
  FLAGS_LOAD_OLD_DATA=true;lsmgraph::LSMGraph* raw=nullptr;lsmgraph::LSMGraph::open(root.string(),128,&raw);
  owner.reset(raw);
  if(FLAGS_whole_test_mode=="two-converge") Verify(*static_cast<lsmgraph::LSMStore*>(raw));
  else VerifyDeepest(*static_cast<lsmgraph::LSMStore*>(raw));
  owner.reset();
  std::cout<<"[PASS] "<<FLAGS_whole_test_mode<<": two deepest levels merged, L1 untouched, conservation, repeat and reopen\n";
  std::filesystem::remove_all(root);return 0;
}
// Deepest-level target (and L4 with per-segment overlap) on SetupDeepest.
int RunDeepest(lsmgraph::LSMStore& graph,std::unique_ptr<lsmgraph::LSMGraph>& owner,
               const std::filesystem::path& root) {
  using Access=lsmgraph::WholeFileCompactionTestAccess;
  const bool online=FLAGS_whole_test_mode=="deepest-online";
  const bool bottom=FLAGS_whole_test_mode=="bottom-segments";
  FLAGS_three_layer_target=bottom?"bottom":"deepest";
  const unsigned target=bottom?4:3;
  Access::SetupDeepest(graph);
  auto before=graph.CollectSmallVertexLayerStats();VerifyDeepest(graph);
  Require(before.by_count[3].vertices==2&&before.by_count[2].vertices==1,"deepest fixture distribution");
  uint64_t input_files=0;
  if(online) {
    FLAGS_three_layer_online_windows=1;FLAGS_three_layer_online_min_vertices=1;
    Access::OnlineTick(graph);
    auto s=graph.GetOnlineThreeLayerStats();
    Require(s.jobs==1&&s.jobs_to_l3==1&&s.trigger_vertices==2&&s.target_level_files==2,"one online job into L3");
    input_files=s.input_files;
  } else {
    auto r=graph.CompactThreeLayerFilesToBottom();
    Require(r.trigger_vertices==2&&r.target_level==target&&r.segments==2,"one job, two segments");
    Require(r.input_files==(bottom?std::array<uint64_t,4>{2,2,2,1}:std::array<uint64_t,4>{2,2,2,0}),
            "per-segment overlap: only target files touching a segment are inputs");
    Require(r.output_files==2,"one output per segment");
    input_files=r.input_files[0]+r.input_files[1]+r.input_files[2]+r.input_files[3];
  }
  Require(input_files==(bottom?7u:6u),"input file count");
  // L3 keeps the gap file; the outputs land in the target level only.
  Require(Access::Files(graph,1)==0&&Access::Files(graph,2)==0,"upper inputs retired");
  Require(Access::Files(graph,3)==(bottom?1u:3u)&&Access::Files(graph,4)==(bottom?3u:2u),
          "outputs in the target level, gap and unrelated files kept");
  auto after=graph.CollectSmallVertexLayerStats();VerifyDeepest(graph);
  Require(after.by_count[3].vertices==0&&after.by_count[4].vertices==0,"three layers removed");
  Require(after.by_count[2].vertices==(bottom?0u:1u),"carried vertex: L3 + L4 (deepest) or L4 only (bottom)");
  Require(after.indexed_records==before.indexed_records,"indexed record conservation");
  if(online) {Access::OnlineTick(graph);Require(graph.GetOnlineThreeLayerStats().jobs==1,"repeat cycle finds nothing");}
  Require(graph.CompactThreeLayerFilesToBottom().trigger_vertices==0,"repeat no-op");
  owner.reset();
  FLAGS_LOAD_OLD_DATA=true;lsmgraph::LSMGraph* raw=nullptr;lsmgraph::LSMGraph::open(root.string(),128,&raw);
  owner.reset(raw);VerifyDeepest(*static_cast<lsmgraph::LSMStore*>(raw));owner.reset();
  std::cout<<"[PASS] "<<FLAGS_whole_test_mode<<": target L"<<target
           <<", per-segment overlap, split outputs, carried vertex, conservation, repeat and reopen\n";
  std::filesystem::remove_all(root);return 0;
}
}
int main(int argc,char** argv) {
  google::ParseCommandLineFlags(&argc,&argv,true);
  auto root=std::filesystem::temp_directory_path()/("whole-file-test-"+std::to_string(getpid()));
  if(!FLAGS_whole_test_root.empty())root=FLAGS_whole_test_root;
  try {
    FLAGS_db_path=root.string();FLAGS_mmap_path=(root/"index.mmap").string();
    FLAGS_thread_num=2;FLAGS_memtable_num=4;FLAGS_reserve_node=4;
    // borrow-stale-parallel runs L0->L1 through the parallel subcompactions.
    FLAGS_max_subcompactions=(FLAGS_whole_test_mode=="borrow-stale-parallel"||
                              FLAGS_whole_test_mode=="overlap-pick-parallel")?4:1;
    FLAGS_open_rw_concurrent=false;FLAGS_support_mulversion=true;FLAGS_OPEN_SSTDATA_CACHE=true;
    FLAGS_large_vertex=1000;FLAGS_immediate_promotion=true;FLAGS_release_write_memory=true;
    FLAGS_release_sst_pages_interval_ms=0;FLAGS_small_vertex_layer_stats=true;
    bool recover=FLAGS_whole_test_mode.rfind("recover-",0)==0;
    FLAGS_LOAD_OLD_DATA=recover;
    std::filesystem::create_directories(root);
    lsmgraph::LSMGraph* raw=nullptr;lsmgraph::LSMGraph::open(root.string(),128,&raw);
    std::unique_ptr<lsmgraph::LSMGraph> owner(raw);
    auto& graph=*static_cast<lsmgraph::LSMStore*>(raw);
    if(recover) {
      Verify(graph);auto stats=graph.CollectSmallVertexLayerStats();
      // The DB4 route for the synthetic large vertex is not persisted as a
      // fake route by this fixture. Check exact masks for vertex 0 via totals:
      Require(stats.by_count[4].vertices==(FLAGS_whole_test_mode=="recover-old"?1u:0u),"atomic manifest recovery");
      std::cout<<"[PASS] manifest recovery "<<FLAGS_whole_test_mode<<std::endl;return 0;
    }
    for(unsigned i=0;i<128;++i)graph.new_vertex();
    Require(graph.CompactThreeLayerFilesToBottom().trigger_vertices==0,"empty no-op");
    // Fixture modes drive jobs directly; only borrow-dirty uses dirty ranges.
    FLAGS_three_layer_trigger="scan";
    if(FLAGS_whole_test_mode.rfind("borrow",0)==0)
      return RunBorrow(graph,owner,root);
    if(FLAGS_whole_test_mode=="ahead")
      return RunAhead(graph,owner,root);
    if(FLAGS_whole_test_mode=="overlap-pick")
      return RunOverlapPick(graph,root);
    if(FLAGS_whole_test_mode=="index-reorder")
      return RunIndexReorder(graph,root);
    if(FLAGS_whole_test_mode=="overlap-pick-parallel")
      return RunOverlapParallel(graph,root);
    if(FLAGS_whole_test_mode=="ahead-wrap")
      return RunAheadWrap(graph,owner,root);
    if(FLAGS_whole_test_mode=="ahead-ranges")
      return RunAheadRanges(graph,owner,root);
    if(FLAGS_whole_test_mode=="two"||FLAGS_whole_test_mode=="two-online"||
       FLAGS_whole_test_mode=="two-converge")
      return RunTwo(graph,owner,root);
    // Every other mode checks plans that merge all of a vertex's levels.
    FLAGS_three_layer_merge="all";
    if(FLAGS_whole_test_mode=="deepest"||FLAGS_whole_test_mode=="deepest-online"||
       FLAGS_whole_test_mode=="bottom-segments")
      return RunDeepest(graph,owner,root);
    lsmgraph::WholeFileCompactionTestAccess::Setup(graph);
    auto before=graph.CollectSmallVertexLayerStats();Verify(graph);
    Require(before.by_count[4].vertices==1&&before.by_count[2].vertices==2,"fixture distribution");
    if(FLAGS_whole_test_mode=="online") {
      using Access=lsmgraph::WholeFileCompactionTestAccess;
      FLAGS_three_layer_online_windows=1;FLAGS_three_layer_online_min_vertices=2;
      Access::OnlineTick(graph);
      Require(graph.GetMaintenanceStats().whole_file_compaction.count==0,"below the candidate threshold no job runs");
      Require(graph.CollectSmallVertexLayerStats().by_count[4].vertices==1,"no-job cycle leaves the layout");
      FLAGS_three_layer_online_min_vertices=1;
      Access::OnlineTick(graph);
      auto online=graph.GetOnlineThreeLayerStats();
      Require(online.jobs==1&&online.trigger_vertices==1&&online.cycles==2,"one online job");
      Require(online.input_files==4,"online job plans the same whole files as the sealed pass");
      Require(Access::Files(graph,1)==2&&Access::Files(graph,2)==3&&Access::Files(graph,3)==1&&
              Access::Files(graph,4)==2,"inputs retired, one L4 output added");
      auto after=graph.CollectSmallVertexLayerStats();Verify(graph);
      Require(after.by_count[3].vertices==0&&after.by_count[4].vertices==0,"online job removes three/four layers");
      Require(after.by_count[2].vertices==2&&after.by_count[2].records==4,"two-layer records retained");
      Require(after.indexed_records==before.indexed_records,"indexed record conservation");
      Access::OnlineTick(graph);
      Require(graph.GetOnlineThreeLayerStats().jobs==1,"repeat cycle finds no candidates");
      Require(graph.CompactThreeLayerFilesToBottom().trigger_vertices==0,"final pass has nothing left");
      owner.reset();
      FLAGS_LOAD_OLD_DATA=true;lsmgraph::LSMGraph::open(root.string(),128,&raw);owner.reset(raw);
      Verify(*static_cast<lsmgraph::LSMStore*>(raw));owner.reset();
      std::cout<<"[PASS] online job: threshold, plan, retirement, layers, versions, properties, repeat and reopen\n";
      std::filesystem::remove_all(root);return 0;
    }
    if(FLAGS_whole_test_mode=="crash-outputs")setenv("LSMG_THREE_LAYER_CRASH","outputs",1);
    if(FLAGS_whole_test_mode=="crash-manifest")setenv("LSMG_THREE_LAYER_CRASH","manifest",1);
    auto result=graph.CompactThreeLayerFilesToBottom();
    Require(result.trigger_vertices==1&&result.output_records==6,"whole file includes nontrigger vertex");
    Require(result.input_files==std::array<uint64_t,4>{1,1,1,1},"targeted file plan");
    const auto io = graph.GetMaintenanceStats().whole_file_compaction;
    Require(io.count==1 && io.read_bytes==result.input_bytes &&
            io.write_bytes==result.output_bytes && io.write_bytes>0,
            "cumulative whole-file I/O matches actual file sizes");
    auto after=graph.CollectSmallVertexLayerStats();Verify(graph);
    Require(after.by_count[3].vertices==0&&after.by_count[4].vertices==0,"three/four layers removed");
    Require(after.by_count[2].vertices==2&&after.by_count[2].records==4,"two-layer records retained");
    Require(graph.CompactThreeLayerFilesToBottom().trigger_vertices==0,"repeat no-op");
    Require(graph.GetMaintenanceStats().whole_file_compaction.count==1,"no-op is not a merge");
    owner.reset();
    if(!FLAGS_whole_test_separate_delete) {
      FLAGS_LOAD_OLD_DATA=true;lsmgraph::LSMGraph::open(root.string(),128,&raw);owner.reset(raw);
      Verify(*static_cast<lsmgraph::LSMStore*>(raw));owner.reset();
    }
    std::cout<<"[PASS] whole-file plan, selected/unselected ranges, versions, deletion, properties, repeat and reopen\n";
    std::filesystem::remove_all(root);return 0;
  } catch(const std::exception& e) {std::cerr<<"[FAIL] "<<e.what()<<" fixture="<<root<<std::endl;return 1;}
}
