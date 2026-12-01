#include "core/lsmstore.h"
#include "core/flags.h"
#include <filesystem>
#include <map>
#include <memory>
#include <stdexcept>
#include <thread>
#include <unistd.h>

namespace lsmgraph {
struct BucketSnapshotTestAccess {
    static SequenceNumber_t Min(const LSMStore& graph) {
        return graph.min_retained_seq_.load(std::memory_order_acquire);
    }
    static std::vector<SSTableCache*> Files(LSMStore& graph) {
        std::vector<Bucket*> buckets;
        graph.bucket_manager_.GetBucketsBySrc(7,buckets);
        std::vector<SSTableCache*> files, part;
        for (auto* bucket:buckets) {
            bucket->GetAllSSTsFast(part);
            files.insert(files.end(),part.begin(),part.end());
        }
        return files;
    }
    // Read physical records, not the logical deduplicated adjacency.
    static std::vector<Edge> Records(LSMStore& graph) {
        std::vector<Edge> records;
        for (auto* file:Files(graph)) {
            std::ifstream input(file->path,std::ios::binary);
            input.seekg(sizeof(Header));
            std::vector<EdgeBody_t> bodies(file->header.size);
            input.read(reinterpret_cast<char*>(bodies.data()),bodies.size()*sizeof(EdgeBody_t));
            std::ifstream props(file->path+"_p",std::ios::binary);
            for (size_t i=0;i+1<bodies.size();++i) {
                const auto& body=bodies[i];
                std::string property(bodies[i+1].get_prop_pointer()-body.get_prop_pointer(),'\0');
                props.seekg(body.get_prop_pointer());
                props.read(property.data(),property.size());
                if (i && (body.get_dst()<bodies[i-1].get_dst() ||
                    (body.get_dst()==bodies[i-1].get_dst() && body.get_seq()>=bodies[i-1].get_seq())))
                    throw std::runtime_error("physical dst/seq order or duplicate sequence");
                records.emplace_back(body.get_dst(),body.get_seq(),body.get_marker(),std::move(property));
            }
        }
        return records;
    }
    // One header-first bucket SST exercises the raw single-input iterator.
    // A second file exercises the materialized multi-input path on the same data.
    static void Fixture(LSMStore& graph,const std::vector<Edge>& records,bool second_file) {
        std::ofstream manifest(graph.dataDir+"/bucket.info");
        manifest << '0';
        auto write=[&](const std::vector<Edge>& edges) {
            const auto fid=graph.currentTime++;
            const auto path=graph.dataDir+"/"+std::to_string(fid)+".sst";
            Header h; h.timeStamp=fid; h.size=edges.size()+1;
            h.index_size=2; h.minKey=7; h.maxKey=7;
            std::ofstream out(path,std::ios::binary), props(path+"_p",std::ios::binary);
            out.write(reinterpret_cast<const char*>(&h),sizeof(h));
            uint32_t offset=0;
            for (const auto& edge:edges) {
                EdgeBody_t body(edge.destination(),edge.sequence(),offset,edge.marker());
                out.write(reinterpret_cast<const char*>(&body),sizeof(body));
                props.write(edge.property().data(),edge.property().size());
                offset+=edge.property().size();
            }
            EdgeBody_t tail(INVALID_VERTEX_ID,0,offset,false);
            out.write(reinterpret_cast<const char*>(&tail),sizeof(tail));
            for (const auto& entry:std::vector<Index>{{7,0},{INVALID_VERTEX_ID,static_cast<EdgeOffset_t>(edges.size()*sizeof(EdgeBody_t))}}) {
                out.write(reinterpret_cast<const char*>(&entry.key),sizeof(entry.key));
                out.write(reinterpret_cast<const char*>(&entry.offset),sizeof(entry.offset));
            }
            manifest << ' ' << fid;
        };
        write(records);
        if (second_file) write({Edge(70,100,false,"extra")});
        manifest << '\n'; manifest.close();
        graph.bucket_manager_.LoadManifest(graph.dataDir);
    }
};
} // namespace lsmgraph

namespace {
using namespace lsmgraph;
using Adjacency=std::map<VertexId_t,std::string>;
void Require(bool ok,const std::string& message) {
    if (!ok) throw std::runtime_error(message);
}
Adjacency Read(LSMGraph& graph,SequenceNumber_t cut) {
    Adjacency result;
    for (auto it=graph.get_edges(7,cut);it.valid();it.next()) {
        if (it.marker()) continue;
        Require(result.emplace(it.dst_id(),it.edge_data()).second,"duplicate iterator dst");
    }
    return result;
}
void Latest(LSMGraph& graph,const Adjacency& expected) {
    Require(Read(graph,MAX_SEQ_ID)==expected,"latest iterator");
    std::vector<Edge> edges;
    graph.get_edges(7,edges);
    Adjacency actual;
    for (const auto& edge:edges) {
        if (edge.marker()) continue;
        Require(actual.emplace(edge.destination(),edge.property()).second,"duplicate vector dst");
    }
    Require(actual==expected,"latest vector");
}
struct Fixture {
    std::filesystem::path root;
    std::unique_ptr<LSMGraph> owner;
    Fixture(const std::string& suffix,bool mmap) {
        root=std::filesystem::temp_directory_path()/("bucket-snapshot-"+std::to_string(getpid())+suffix);
        std::filesystem::create_directories(root);
        FLAGS_db_path=root.string(); FLAGS_mmap_path=(root/"index.mmap").string();
        FLAGS_LOAD_OLD_DATA=false; FLAGS_support_mulversion=true; FLAGS_OPEN_SSTDATA_CACHE=mmap;
        FLAGS_thread_num=2; FLAGS_memtable_num=4; FLAGS_max_subcompactions=1;
        FLAGS_large_vertex=64; FLAGS_bucket_count=1; FLAGS_bucket_buffer_capacity=100000;
        FLAGS_bucket_delta_threshold=100000; FLAGS_bucket_read_compaction=false;
        FLAGS_bucket_compaction_interval_ms=60000; FLAGS_release_write_memory=false;
        LSMGraph* graph=nullptr;
        LSMGraph::open(root.string(),256,&graph); owner.reset(graph);
        for (unsigned i=0;i<256;++i) graph->new_vertex();
        graph->register_large_vertex(7);
    }
    ~Fixture() {
        owner.reset();
        std::error_code error;
        std::filesystem::remove_all(root,error);
    }
    LSMStore& Graph() { return *static_cast<LSMStore*>(owner.get()); }
};
void Raw(bool mmap,bool multifile) {
    Fixture fixture("-raw-"+std::to_string(mmap)+std::to_string(multifile),mmap);
    auto& graph=fixture.Graph();
    BucketSnapshotTestAccess::Fixture(graph,{
        Edge(5,400,false,"new-first"),Edge(5,100,false,"old-first"),
        Edge(10,100,false,"ten"),Edge(20,400,false,"new-mid"),
        Edge(20,300,false,"middle"),Edge(20,100,false,"old-mid"),
        Edge(25,350,true,""),Edge(25,100,false,"alive-before-delete"),
        Edge(30,150,true,""),Edge(30,100,false,"deleted"),
        Edge(40,400,false,"future-only"),Edge(50,400,false,"new-last"),
        Edge(50,100,false,"old-last"),Edge(60,400,false,"future-tail")},multifile);
    Adjacency old{{5,"old-first"},{10,"ten"},{20,"old-mid"},{25,"alive-before-delete"},{50,"old-last"}};
    Adjacency latest{{5,"new-first"},{10,"ten"},{20,"new-mid"},{40,"future-only"},{50,"new-last"},{60,"future-tail"}};
    if (multifile) {old[70]="extra";latest[70]="extra";}
    Require(Read(graph,200)==old,"raw old snapshot, first/middle/last dst and deletes");
    Require(Read(graph,0).empty(),"cut before all records");
    auto equal=old; equal[20]="middle";
    Require(Read(graph,300)==equal,"inclusive visible update sequence");
    Latest(graph,latest);
    std::cout << "[TEST] raw snapshot mmap=" << mmap << " multifile=" << multifile << " PASS\n";
}
void Retention(bool mmap) {
    Fixture fixture("-retention-"+std::to_string(mmap),mmap);
    auto& graph=fixture.Graph();
    graph.ReleaseCheckpoint(123); // Never issued.
    Require(BucketSnapshotTestAccess::Min(graph)==kNoRetainedCheckpoint,"empty registry");
    for (auto dst:{10,20,30}) graph.put_edge(7,dst,"obsolete");
    auto obsolete=graph.OnlineCheckpoint(); graph.ReleaseCheckpoint(obsolete);
    const Adjacency first{{10,"cut-a-10"},{20,"cut-a-20"},{30,"cut-a-30"}};
    for (const auto& [dst,prop]:first) graph.put_edge(7,dst,prop);
    auto cut_a=graph.OnlineCheckpoint();
    graph.put_edge(7,10,"cut-b-10"); graph.put_edge(7,20,"cut-b-20");
    graph.put_edge(7,30,"~DELETED~");
    auto cut_b=graph.OnlineCheckpoint();
    graph.put_edge(7,10,"post-b-10"); graph.put_edge(7,40,"new-40");
    graph.SaveLargeMemTable();
    Require(BucketSnapshotTestAccess::Min(graph)==cut_a,"oldest of two checkpoints");
    Require(Read(graph,cut_a)==first,"old checkpoint survived overwrite/delete/compaction");
    const Adjacency second{{10,"cut-b-10"},{20,"cut-b-20"}};
    Require(Read(graph,cut_b)==second,"second checkpoint survived compaction");
    Latest(graph,{{10,"post-b-10"},{20,"cut-b-20"},{40,"new-40"}});
    auto records=BucketSnapshotTestAccess::Records(graph);
    Require(records.size()==8,"retain all newer versions plus one boundary per dst");
    for (const auto& record:records) Require(record.property()!="obsolete","prune pre-boundary history");
    Require(BucketSnapshotTestAccess::Files(graph).size()==1,"one compacted SST exercises raw iterator");
    std::string property;
    graph.get_edge(7,10,&property);
    Require(property=="post-b-10","point read picks newest among retained versions in one SST");

    // Ignore unknown cuts and serialize repeated releases safely.
    graph.ReleaseCheckpoint(cut_a-1);
    std::thread release_a([&]{graph.ReleaseCheckpoint(cut_a);});
    std::thread repeat_a([&]{graph.ReleaseCheckpoint(cut_a);});
    release_a.join(); repeat_a.join();
    Require(BucketSnapshotTestAccess::Min(graph)==cut_b,"release advances oldest cut");
    graph.put_edge(7,10,"later-10"); graph.SaveLargeMemTable();
    Require(Read(graph,cut_b)==second,"remaining checkpoint is still retained");
    Require(BucketSnapshotTestAccess::Records(graph).size()==6,"advance boundary prunes older anchors");

    graph.ReleaseCheckpoint(cut_b); graph.ReleaseCheckpoint(cut_b);
    graph.ReleaseCheckpoint(MAX_SEQ_ID);
    Require(BucketSnapshotTestAccess::Min(graph)==kNoRetainedCheckpoint,"all checkpoints released");
    // A new delta triggers the existing base+delta merge policy. Release
    // itself does not introduce compaction work or a base-only rewrite.
    graph.put_edge(7,10,"latest-10"); graph.put_edge(7,50,"new-50");
    graph.SaveLargeMemTable();
    Latest(graph,{{10,"latest-10"},{20,"cut-b-20"},{40,"new-40"},{50,"new-50"}});
    records=BucketSnapshotTestAccess::Records(graph);
    Require(records.size()==5,"no checkpoint restores one physical version per dst, including marker");
    graph.get_edge(7,10,&property); Require(property=="latest-10","point read picks newest in same SST");
    fixture.owner.reset();
    FLAGS_LOAD_OLD_DATA = true;
    LSMGraph* reopened = nullptr;
    LSMGraph::open(fixture.root.string(), 256, &reopened);
    fixture.owner.reset(reopened);
    Latest(*reopened, {{10,"latest-10"},{20,"cut-b-20"},{40,"new-40"},{50,"new-50"}});
    reopened->get_edge(7,50,&property);
    Require(property=="new-50","last property after reopening streamed SST");
    std::cout << "[TEST] checkpoint retention/release mmap=" << mmap << " PASS\n";
}
void BufferAndFlush(bool mmap) {
    Fixture fixture("-buffer-"+std::to_string(mmap),mmap);
    auto& graph=fixture.Graph();
    Adjacency expected;
    for (unsigned round=0;round<40;++round) {
        for (auto dst:{10,20,30}) {
            const auto property="buffer-"+std::to_string(round)+"-"+std::to_string(dst);
            graph.put_edge(7,dst,property);
            expected[dst]=property;
        }
    }
    // A single buffer iterator also needs newest-first order within dst.
    Latest(graph,expected);
    const auto cut=graph.OnlineCheckpoint();
    Require(Read(graph,cut)==expected,"snapshot of overwritten buffer after flush");
    Latest(graph,expected);
    Require(BucketSnapshotTestAccess::Records(graph).size()==120,"flush keeps and orders all physical versions");
    graph.ReleaseCheckpoint(cut);
    std::cout << "[TEST] buffer/flush version order mmap=" << mmap << " PASS\n";
}

void BufferedReadPhase(bool mmap) {
    Fixture fixture("-read-tails-" + std::to_string(mmap), mmap);
    auto& graph = fixture.Graph();
    graph.put_edge(7, 10, "on-disk");
    graph.ReleaseCheckpoint(graph.OnlineCheckpoint());
    graph.put_edge(1, 2, "ordinary-tail");
    graph.put_edge(7, 10, "newer-bucket-tail");
    graph.put_edge(7, 20, "bucket-only-tail");
    FLAGS_release_write_memory = true;
    FLAGS_migrate_large_vertex = true;
    const auto before = graph.GetMaintenanceStats();
    graph.WaitForBackgroundFlush();
    graph.SetOnlineThreeLayer(false);
    graph.PrepareForBufferedReads();
    const auto after = graph.GetMaintenanceStats();
    Require(after.memtable_l0.count == before.memtable_l0.count &&
            after.bucket_flush.count == before.bucket_flush.count, "read boundary flushed a tail");
    const auto verify = [](LSMGraph& db) {
        std::string value;
        Require(db.get_edge(1, 2, &value) == kOk && value == "ordinary-tail", "ordinary tail point");
        {
            auto it = db.get_edges(1, MAX_SEQ_ID);
            Require(it.valid() && it.dst_id() == 2 && it.edge_data() == "ordinary-tail", "ordinary tail scan");
        }
        Require(db.get_edge(7, 10, &value) == kOk && value == "newer-bucket-tail", "bucket overwrote SST");
        Latest(db, {{10, "newer-bucket-tail"}, {20, "bucket-only-tail"}});
    };
    verify(graph);
    for (int reopen = 0; reopen < 2; ++reopen) {
        fixture.owner.reset();
        FLAGS_LOAD_OLD_DATA = true;
        LSMGraph* reopened = nullptr;
        LSMGraph::open(fixture.root.string(), 256, &reopened);
        fixture.owner.reset(reopened);
        verify(*reopened);
    }
}
} // namespace

int main(int argc,char** argv) {
    google::ParseCommandLineFlags(&argc,&argv,true);
    try {
        for (bool mmap:{false,true}) {
            Raw(mmap,false); Raw(mmap,true); Retention(mmap); BufferAndFlush(mmap); BufferedReadPhase(mmap);
        }
        std::cout << "[TEST] bucket snapshot status=PASS\n";
        return 0;
    } catch (const std::exception& error) {
        std::cerr << "[TEST] bucket snapshot status=FAIL error=" << error.what() << '\n';
        return 1;
    }
}
