#include "core/lsmstore.h"
#include "core/flags.h"
#include <filesystem>
#include <iostream>
#include <memory>
#include <sstream>
#include <unistd.h>

namespace {
void Require(bool ok, const char* message) {
    if (!ok) throw std::runtime_error(message);
}
uint64_t FileBytes(const std::filesystem::path& root) {
    uint64_t bytes = 0;
    for (const auto& entry : std::filesystem::directory_iterator(root))
        if (entry.path().extension()==".sst") bytes += lsmgraph::SSTPairBytes(entry.path().string());
    return bytes;
}
}
int main(int argc, char** argv) {
    google::ParseCommandLineFlags(&argc, &argv, true);
    const auto root = std::filesystem::temp_directory_path() / ("maintenance-io-"+std::to_string(getpid()));
    try {
        std::filesystem::create_directories(root);
        FLAGS_db_path=root.string(); FLAGS_mmap_path=(root/"index.mmap").string();
        FLAGS_LOAD_OLD_DATA=false; FLAGS_support_mulversion=true; FLAGS_OPEN_SSTDATA_CACHE=true;
        FLAGS_thread_num=2; FLAGS_memtable_num=4; FLAGS_max_subcompactions=1;
        FLAGS_large_vertex=64; FLAGS_bucket_count=8; FLAGS_bucket_buffer_capacity=100000;
        FLAGS_bucket_delta_threshold=100000; FLAGS_bucket_read_compaction=false;
        FLAGS_bucket_compaction_interval_ms=60000; FLAGS_release_write_memory=false;
        lsmgraph::LSMGraph* raw=nullptr;
        lsmgraph::LSMGraph::open(root.string(),256,&raw);
        std::unique_ptr<lsmgraph::LSMGraph> owner(raw);
        auto& graph=*static_cast<lsmgraph::LSMStore*>(raw);
        for (unsigned i=0;i<256;++i) graph.new_vertex();
        graph.register_large_vertex(7);
        Require(graph.GetMaintenanceStats().memtable_l0.count==0,"initial counters");
        for (unsigned round=0;round<2;++round) {
            for (unsigned dst=10;dst<50;++dst) {
                graph.put_edge(0,dst,"small-"+std::to_string(round));
                graph.put_edge(7,dst,"bucket-"+std::to_string(round));
            }
            graph.OnlineCheckpoint();
        }
        graph.ForceCompactL0();
        graph.SaveLargeMemTable();
        const auto stats=graph.GetMaintenanceStats();
        Require(stats.memtable_l0.count>=2 && stats.memtable_l0.write_bytes>0 && stats.memtable_l0.read_bytes==0,"MemTable flush accounting");
        Require(stats.leveled[1].count>0 && stats.leveled[1].read_bytes==stats.memtable_l0.write_bytes && stats.leveled[1].write_bytes>0,"L1 merge accounts each flushed input once");
        Require(stats.bucket_flush.count>=2 && stats.bucket_flush.write_bytes>0 && stats.bucket_flush.read_bytes==0,"bucket flush accounting");
        Require(stats.bucket_compaction.count>0 && stats.bucket_compaction.read_bytes>0 && stats.bucket_compaction.write_bytes>0,"bucket merge accounting");
        Require(stats.bucket_compaction.read_bytes==stats.bucket_flush.write_bytes,"bucket merge accounts each input once");
        uint64_t written=stats.memtable_l0.write_bytes+stats.bucket_flush.write_bytes+stats.bucket_compaction.write_bytes;
        for (const auto& io:stats.leveled) written+=io.write_bytes;
        Require(written>=FileBytes(root),"cumulative writes cover every produced SST pair");
        std::ostringstream json;
        lsmgraph::WriteMaintenanceIOJson(json,stats,80*2*sizeof(lsmgraph::VertexId_t));
        Require(json.str().find("\"write_amplification\":")!=std::string::npos,"write summary JSON");
        std::cout << "[TEST] maintenance_io=" << json.str() << '\n';
        owner.reset();
        std::filesystem::remove_all(root);
        std::cout << "[TEST] maintenance I/O status=PASS\n";
        return 0;
    } catch (const std::exception& error) {
        std::cerr << "[FAIL] " << error.what() << " fixture=" << root << '\n';
        return 1;
    }
}
