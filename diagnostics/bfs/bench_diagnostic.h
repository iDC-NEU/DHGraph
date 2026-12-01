#pragma once
#include "major_fault_sampler.h"
#include <atomic>
#include <chrono>
#include <thread>
#include <malloc.h>

namespace bfs_study {
inline std::string mode() {
  const char* v=std::getenv("COMPARISON_BFS_DIAG");
  return v ? v : "";
}
inline fs::path group() {
  std::ifstream in("/proc/self/cgroup");
  for (std::string s;std::getline(in,s);)
    if (s.rfind("0::/",0)==0) return fs::path("/sys/fs/cgroup")/s.substr(4);
  throw std::runtime_error("missing unified cgroup");
}
inline uint64_t anon() {
  std::ifstream in(group()/"memory.stat");
  std::string k; uint64_t v;
  while (in>>k>>v) if(k=="anon") return v;
  throw std::runtime_error("missing cgroup anon");
}
inline uint64_t time_ns() { return bfs_diagnostic::now_ns(); }

inline void memory(lsmgraph::LSMStore& store,const std::string& tag,uint64_t progress=0) {
  const auto p="diagnostic/"+tag;
  const auto start=time_ns();
  capture(group(),p+".begin");
  copy_text("/proc/self/smaps_rollup",p+".smaps_rollup");
  const auto heap=mallinfo2();
  std::ofstream out(p+".objects");
  out<<"allocator "<<heap.arena<<' '<<heap.hblkhd<<' '<<heap.uordblks<<' '<<heap.fordblks<<'\n';
  store.DumpLiveDiagnosticMemory(out);
  if (tag=="pre-bfs") {
    std::ofstream old(p+".quiescent.jsonl");
    store.DumpMemoryObjects(old);
  }
  capture(group(),p+".end");
  out<<"interval "<<start<<' '<<time_ns()<<' '<<progress<<'\n';
  if (!out) throw std::runtime_error("failed to write object accounting");
}

class SettleMonitor {
  std::atomic<bool> stop_{false};
  std::thread worker_;
  std::exception_ptr error_;
public:
  SettleMonitor(lsmgraph::LSMStore& store,bool enabled) {
    if (!enabled) return;
    worker_=std::thread([this,&store] {
      try {
        std::ofstream timeline("diagnostic/settle-timeline.txt");
        uint64_t high=0;
        unsigned count=0;
        do {
          const auto a=anon();
          timeline<<time_ns()<<' '<<a<<std::endl;
          if(!count || a>=high+(16ull<<20)) {
            high=std::max(high,a);
            memory(store,"settle-"+std::to_string(++count));
          }
          if (!stop_.load()) std::this_thread::sleep_for(std::chrono::milliseconds(300));
        } while(!stop_.load());
      } catch (...) {error_=std::current_exception();}
    });
  }
  void join() {stop_=true; if(worker_.joinable()) worker_.join();}
  void finish() {join(); if(error_) std::rethrow_exception(error_);}
  ~SettleMonitor() {join();}
};

struct OutputScope {
  std::streambuf* previous=nullptr;
  explicit OutputScope(std::ostream* file) { if(file) previous=std::cout.rdbuf(file->rdbuf()); }
  ~OutputScope() { if(previous) std::cout.rdbuf(previous); }
};

inline void pass(lsmgraph::LSMStore& store,const Metadata& meta,const std::string& name,
                 unsigned fresh=0,bool sample_faults=true) {
  const std::string prefix="diagnostic/"+name;
  const auto cg=group();
  std::array<MajorFaultSampler,16> samplers{};
  std::array<bool,16> ok{};
  if (sample_faults) {
    #pragma omp parallel num_threads(16)
    {
      if(omp_get_num_threads()==16) ok[omp_get_thread_num()]=samplers[omp_get_thread_num()].open_for_thread();
    }
    if(!std::all_of(ok.begin(),ok.end(),[](bool v){return v;})) throw std::runtime_error("perf sampling unavailable");
  }
  std::vector<int64_t> distances;
  const auto sequence=store.get_sequence();
  std::unique_ptr<Phase> phase;
  std::ofstream app;
  if(fresh) {
    phase=std::make_unique<Phase>("bfs",fresh);
    std::cout<<"[NATIVE_APP] bfs sequence="<<sequence<<std::endl;
  } else {
    app.open(prefix+".app.log");
    if (!app) throw std::runtime_error("cannot create BFS log");
  }
  capture(cg,prefix+".begin");
  if (sample_faults) for(auto& s:samplers) s.start();
  double seconds;
  int rc;
  {
    OutputScope logs(fresh ? nullptr : &app);
    auto t=Clock::now();
    rc=::run_bfs(&store,sequence,&distances);
    seconds=std::chrono::duration<double>(Clock::now()-t).count();
  }
  if (sample_faults) for(auto& s:samplers) s.stop();
  capture(cg,prefix+".end");
  if(phase) phase->end();
  const auto digest=distances_digest(distances);
  if(rc || !(digest==meta.bfs)) throw std::runtime_error("BFS distance mismatch "+name);
  if(fresh) verify("bfs",digest,meta.bfs);
  if (sample_faults) {
    copy_text("/proc/self/maps",prefix+".maps");
    std::ofstream faults(prefix+".faults");
    for(size_t i=0;i<samplers.size();++i) samplers[i].dump(faults,i);
  }
  std::ofstream report("diagnostic/test.log",std::ios::app);
  report<<"[MEASUREMENT] "<<name<<" seconds="<<std::setprecision(12)<<seconds<<" sampled="<<sample_faults<<'\n';
  report<<"[REFERENCE] "<<name<<' '<<digest<<'\n';
  std::cout<<"[DIAG_BFS] "<<name<<" seconds="<<std::setprecision(12)<<seconds<<std::endl;
}

inline void schedule_trials(lsmgraph::LSMStore& store, const Metadata& meta) {
  FLAGS_bfs_topology_only = true;
  const size_t mappings = store.AdviseSSTReads(MADV_RANDOM);
  if (!mappings) throw std::runtime_error("no ordinary SST mapping advised");
  unsigned group_number = 0;
  auto run_group = [&](unsigned words, bool profile) {
    FLAGS_bfs_dynamic_chunk_words = words;
    FLAGS_diag_bfs_threads = profile;
    const auto name = std::string(profile ? "profile-" : "time-") +
        std::to_string(++group_number) + (words ? "-dynamic" + std::to_string(words) : "-static");
    store.DropReadSSTPagesForDiagnostic();
    std::ofstream("diagnostic/" + name + ".config")
        << "chunk_words=" << words << " topology=1 advice=random mappings=" << mappings
        << " thread_profile=" << profile << '\n';
    for (unsigned n = 1; n <= (profile ? 1u : 2u); ++n)
      pass(store, meta, name + "-" + std::to_string(n), 0, false);
  };
  for (unsigned words : {0u, 1u, 256u, 256u, 1u, 0u}) run_group(words, false);
  for (unsigned words : {0u, 1u, 256u}) run_group(words, true);
  FLAGS_bfs_dynamic_chunk_words = 0;
  FLAGS_diag_bfs_threads = false;
  FLAGS_bfs_topology_only = false;
}

inline void experiments(lsmgraph::LSMStore& store,const Metadata& meta,unsigned repeats) {
  if(repeats!=2 || !FLAGS_frontier_prefetch || !FLAGS_bfs_prefetch_large_vertices ||
     FLAGS_bfs_topology_only || FLAGS_diag_bfs_threads || FLAGS_bfs_dynamic_chunk_words || FLAGS_thread_num!=16)
    throw std::runtime_error("unexpected diagnostic BFS configuration");
  FLAGS_source=meta.root;
  const bool schedule = mode()=="schedule";
  for(unsigned passno=1;passno<=2;++passno)
    pass(store,meta,"fresh-"+std::to_string(passno),passno,!schedule);
  if (schedule) { schedule_trials(store,meta); return; }
  const bool twitter=mode()!="it";
  for(unsigned exp=1;exp<=(twitter?2u:1u);++exp) {
    unsigned trial=0;
    for(bool enabled:{false,true,true,false}) {
      ++trial;
      FLAGS_bfs_topology_only=exp==2 || enabled;
      FLAGS_diag_bfs_threads=twitter && exp==1 && enabled;
      const int advice=(exp==2 && enabled) ? MADV_NORMAL : MADV_RANDOM;
      const size_t mappings=store.AdviseSSTReads(advice);
      if (!mappings) throw std::runtime_error("no ordinary SST mapping advised");
      store.DropReadSSTPagesForDiagnostic();
      const std::string variant=exp==1 ? (enabled?"topo":"full") : (enabled?"normal":"random");
      const std::string tag="e"+std::to_string(exp)+"-"+std::to_string(trial)+"-"+variant;
      std::ofstream("diagnostic/"+tag+".config")<<"topology="<<FLAGS_bfs_topology_only<<" advice="<<advice
          <<" mappings="<<mappings<<" thread_profile="<<FLAGS_diag_bfs_threads<<'\n';
      for(unsigned n=1;n<=2;++n) pass(store,meta,tag+"-"+std::to_string(n));
    }
  }
  FLAGS_diag_bfs_threads=false;
  FLAGS_bfs_topology_only=false;
  store.AdviseSSTReads(MADV_RANDOM);
}
}  // namespace bfs_study
