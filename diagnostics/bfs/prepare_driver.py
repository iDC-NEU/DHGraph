"""Install opt-in probes on the frozen fresh-build T0 benchmark driver."""
from pathlib import Path
import sys

suite = Path(sys.argv[1])
engine = Path(sys.argv[2])
def edit(file, old, new):
    path = suite/file
    s = path.read_text()
    if s.count(old) != 1:
        raise ValueError(f"{file} expected one {old[:80]!r}, saw {s.count(old)}")
    path.write_text(s.replace(old, new))

edit("lsm.cc", 'using namespace comparison;', 'using namespace comparison;\n#include "diagnostics/bfs/bench_diagnostic.h"')
edit("lsm.cc", '        FLAGS_db_path =', '''        if (!bfs_study::mode().empty()) {
            if (bfs_study::mode()!="twitter" && bfs_study::mode()!="fixture" &&
                bfs_study::mode()!="it" && bfs_study::mode()!="schedule")
                throw std::runtime_error("unknown BFS diagnostic mode");
            fs::create_directory("diagnostic");
            FLAGS_diag_memory_objects=bfs_study::mode()!="schedule";
        }
        FLAGS_db_path =''')
edit("lsm.cc", '        workers.run([&](int worker) {', '''        const bool midpoint=FLAGS_diag_memory_objects && bfs_study::mode()!="it" && begin==0;
        std::atomic<size_t> completed{0};
        workers.run([&](int worker) {''')
edit("lsm.cc", '                store_->put_edges_batch(batch);', '''                store_->put_edges_batch(batch);
                if (midpoint) {
                    auto prior=completed.fetch_add(batch.size(),std::memory_order_relaxed);
                    if (prior<end/2 && prior+batch.size()>=end/2)
                        bfs_study::memory(*static_cast<lsmgraph::LSMStore*>(store_.get()),"mid-write",prior+batch.size());
                }''')
edit("lsm.cc", '        store_->WaitForBackgroundFlush();\n#ifdef COMPARISON_OURS',
     '''        bfs_study::SettleMonitor monitor(*static_cast<lsmgraph::LSMStore*>(store_.get()),FLAGS_diag_memory_objects && bfs_study::mode()!="it");
        store_->WaitForBackgroundFlush();
#ifdef COMPARISON_OURS''')
edit("lsm.cc", '        engine->DumpSmallVertexLayerStats("before_algorithms");',
     '''        engine->DumpSmallVertexLayerStats("before_algorithms");
        monitor.finish();''')
edit("lsm.cc", '    void close() { store_.reset(); }', '''    bool diagnostic() const {return !bfs_study::mode().empty();}
    void diagnostic_bfs(const Metadata& meta,unsigned repeats) {
        auto& engine=*static_cast<lsmgraph::LSMStore*>(store_.get());
        if (FLAGS_diag_memory_objects) {
            bfs_study::memory(engine,"pre-bfs");
            FLAGS_diag_memory_objects=false;
        }
        bfs_study::experiments(engine,meta,repeats);
    }
    void close() { store_.reset(); }''')
edit("workload.h", '        for (unsigned pass = 1; pass <= repeats; ++pass) {',
     '''#ifdef COMPARISON_OURS
        if (algorithm=="bfs" && db.diagnostic()) { db.diagnostic_bfs(metadata,repeats); continue; }
#endif
        for (unsigned pass = 1; pass <= repeats; ++pass) {''')
edit("workload.h", '    close.end();','''    close.end();
#ifdef COMPARISON_OURS
    if (db.diagnostic()) for (const auto* name:{"file.info","bucket.info"})
        fs::copy_file(directory/"store"/name,fs::path("diagnostic")/name);
#endif''')
edit("run.py", '("COMPARISON_ROCKS_CACHE_GIB",)', '("COMPARISON_ROCKS_CACHE_GIB","COMPARISON_BFS_DIAG")')
p=suite/"run.py"
s=p.read_text()
assert s.count('if args.workload.name == "twitter-2010":')==2
p.write_text(s.replace('if args.workload.name == "twitter-2010":','if os.environ.get("COMPARISON_BFS_DIAG") or args.workload.name=="twitter-2010":'))
