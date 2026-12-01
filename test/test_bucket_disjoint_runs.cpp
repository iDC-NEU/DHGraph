// Regression for the zero-copy read of large vertices: when every bucket run
// of a src covers a disjoint dst range, the iterator walks the runs in place
// instead of materializing them. Overlapping runs (buffer or delta over base)
// must still take the copying dedup path, and files a live iterator reads must
// survive a compaction that replaces them.
#include "core/lsmstore.h"
#include "core/edge_iterator.h"
#include "core/flags.h"
#include "app/pagerank.h"
#include <cmath>
#include <filesystem>
#include <iostream>
#include <map>
#include <memory>
#include <set>
#include <stdexcept>
#include <unistd.h>

namespace {
using namespace lsmgraph;
using Adjacency=std::map<VertexId_t,std::string>;
constexpr VertexId_t kHub=7;
constexpr VertexId_t kVertexCount=4096;
constexpr size_t kBuckets=64;

void Require(bool ok,const std::string& message) {
    if (!ok) throw std::runtime_error(message);
}
// Iterator read at cut: dst strictly ascending, one newest visible version.
Adjacency Read(LSMGraph& graph,SequenceNumber_t cut) {
    Adjacency result;
    bool first=true;
    VertexId_t previous=0;
    for (auto it=graph.get_edges(kHub,cut);it.valid();it.next()) {
        Require(first || it.dst_id()>previous,"iterator dst not strictly ascending");
        first=false; previous=it.dst_id();
        if (it.marker()) continue;
        result.emplace(it.dst_id(),it.edge_data());
    }
    return result;
}
void CheckRanges(LSMGraph& graph, SequenceNumber_t cut, const Adjacency& expected) {
    Require(graph.can_scan_bucket_ranges(kHub), "hub must be eligible");
    const VertexId_t bounds[] = {0, 1, 63, 64, 65, 299, 300, 301, 999, 4095, 4096, INVALID_VERTEX_ID};
    Adjacency seen;
    for (size_t i = 1; i < std::size(bounds); ++i) {
        BucketDstRange range{bounds[i - 1], bounds[i]};
        for (auto it = graph.get_bucket_scan_range(kHub, cut, range); it.valid(); it.next()) {
            Require(range.contains(it.dst_id()), "destination outside shard");
            Require(seen.emplace(it.dst_id(), it.edge_data()).second, "duplicate visible edge in shards");
        }
    }
    Require(seen == expected, "union of shard adjacency differs at snapshot");
    Require(!graph.get_bucket_scan_range(kHub, cut, {300, 300}).valid(), "empty range");
}

void CheckPageRank(LSMGraph& graph, SequenceNumber_t cut, size_t edges) {
    FLAGS_pagerank_vertex_chunk = 64;
    FLAGS_pagerank_shard_edges = 0;
    std::unique_ptr<double[]> before, after;
    PageRankWork a, b;
    run_pagerank(graph, cut, &before, &a);
    FLAGS_pagerank_shard_edges = 17;
    run_pagerank(graph, cut, &after, &b);
    Require(a.rounds == 5 && a.scans == kVertexCount + 5 && a.edges == 6 * edges,
            "unexpected PageRank reference work");
    Require(a.scans == b.scans && a.edges == b.edges && a.rounds == b.rounds, "sharded PageRank work");
    for (size_t v = 0; v < kVertexCount; ++v)
        Require(std::isfinite(after[v]) && std::abs(before[v] - after[v]) < 1e-12, "sharded rank mismatch");
    FLAGS_pagerank_shard_edges = 0;
}

Adjacency Vector(LSMGraph& graph) {
    std::vector<Edge> edges;
    graph.get_edges(kHub,edges);
    Adjacency result;
    for (const auto& edge:edges) {
        if (edge.marker()) continue;
        Require(result.emplace(edge.destination(),edge.property()).second,"duplicate vector dst");
    }
    return result;
}
// Reads `reads` iterators and requires each to take exactly the given path.
void CheckPath(LSMGraph& graph,const std::vector<std::pair<SequenceNumber_t,const Adjacency*>>& reads,
               bool disjoint,const std::string& label) {
    reset_edge_counters();
    for (const auto& [cut,expected]:reads)
        Require(Read(graph,cut)==*expected,label+": iterator adjacency");
    const uint64_t want=reads.size();
    Require(g_iter_disjoint_runs.load()==(disjoint ? want : 0),label+": disjoint-run count");
    Require(g_iter_materialized.load()==(disjoint ? 0 : want),label+": materialized count");
}
std::set<std::string> SSTFiles(const std::filesystem::path& root) {
    std::set<std::string> files;
    for (const auto& entry:std::filesystem::recursive_directory_iterator(root))
        if (entry.path().extension()==".sst") files.insert(entry.path().string());
    return files;
}
size_t Missing(const std::set<std::string>& files) {
    size_t missing=0;
    for (const auto& file:files) missing+=!std::filesystem::exists(file);
    return missing;
}

struct Fixture {
    std::filesystem::path root;
    std::unique_ptr<LSMGraph> owner;
    Fixture(const std::string& suffix,bool mmap) {
        root=std::filesystem::temp_directory_path()/
            ("bucket-disjoint-"+std::to_string(getpid())+"-"+suffix+std::to_string(mmap));
        std::filesystem::create_directories(root);
        FLAGS_db_path=root.string(); FLAGS_mmap_path=(root/"index.mmap").string();
        FLAGS_LOAD_OLD_DATA=false; FLAGS_support_mulversion=true; FLAGS_OPEN_SSTDATA_CACHE=mmap;
        FLAGS_thread_num=2; FLAGS_memtable_num=4; FLAGS_max_subcompactions=1;
        FLAGS_large_vertex=64; FLAGS_bucket_count=kBuckets; FLAGS_bucket_buffer_capacity=100000;
        FLAGS_bucket_delta_threshold=100000; FLAGS_bucket_read_compaction=false;
        FLAGS_bucket_compaction_interval_ms=60000; FLAGS_release_write_memory=false;
        FLAGS_bucket_only_read=true;
        LSMGraph* graph=nullptr;
        LSMGraph::open(root.string(),kVertexCount,&graph); owner.reset(graph);
        for (VertexId_t i=0;i<kVertexCount;++i) graph->new_vertex();
        graph->register_large_vertex(kHub);
    }
    ~Fixture() {
        owner.reset();
        std::error_code error;
        std::filesystem::remove_all(root,error);
    }
    LSMGraph& Graph() { return *owner; }
};

void Paths(bool mmap) {
    Fixture fixture("paths-",mmap);
    auto& graph=fixture.Graph();
    // Every 3rd dst touches all 64 dst ranges.
    Adjacency expected;
    for (VertexId_t dst=0;dst<kVertexCount;dst+=3) {
        expected[dst]="v1-"+std::to_string(dst);
        graph.put_edge(kHub,dst,expected[dst]);
    }
    const auto cut=graph.OnlineCheckpoint();
    const Adjacency at_cut=expected;
    // Overwrites and deletes after the cut leave retained versions inside the
    // one consolidated file per bucket; new dsts appear only in the latest view.
    for (VertexId_t dst=0;dst<kVertexCount;dst+=15) {
        expected[dst]="v2-"+std::to_string(dst);
        graph.put_edge(kHub,dst,expected[dst]);
    }
    for (VertexId_t dst=6;dst<kVertexCount;dst+=21) {
        expected.erase(dst);
        graph.put_edge(kHub,dst,"~DELETED~");
    }
    for (VertexId_t dst=1;dst<kVertexCount;dst+=33) {
        expected[dst]="new-"+std::to_string(dst);
        graph.put_edge(kHub,dst,expected[dst]);
    }
    Require(!graph.can_scan_bucket_ranges(kHub), "unconsolidated source must use full scan");
    graph.ConsolidateLargeVertices();
    Require(!graph.can_scan_bucket_ranges(kHub + 1), "ordinary source must use full scan");
    CheckRanges(graph, cut, at_cut);
    CheckRanges(graph, MAX_SEQ_ID, expected);

    // 64 disjoint single-file runs: zero-copy, latest and snapshot.
    CheckPath(graph,{{MAX_SEQ_ID,&expected},{cut,&at_cut}},true,"consolidated disjoint");
    Require(Vector(graph)==expected,"consolidated vector");

    // An unflushed overwrite overlaps its bucket's base run.
    expected[300]="buffer-300";
    graph.put_edge(kHub,300,expected[300]);
    CheckPath(graph,{{MAX_SEQ_ID,&expected},{cut,&at_cut}},false,"buffer over base");

    CheckRanges(graph, cut, at_cut);
    CheckRanges(graph, MAX_SEQ_ID, expected);
    CheckPageRank(graph, cut, at_cut.size());
    CheckPageRank(graph, MAX_SEQ_ID, expected.size());

    // Flushed, it becomes a delta overlapping the base run.
    const auto second_cut=graph.OnlineCheckpoint();
    CheckPath(graph,{{MAX_SEQ_ID,&expected},{second_cut,&expected},{cut,&at_cut}},false,"delta over base");
    Require(Vector(graph)==expected,"delta over base vector");
    CheckRanges(graph, cut, at_cut);
    CheckRanges(graph, second_cut, expected);
    graph.ReleaseCheckpoint(cut); graph.ReleaseCheckpoint(second_cut);
    std::cout << "[TEST] disjoint/materialized paths mmap=" << mmap << " PASS\n";
}

// A zero-copy iterator reads the bucket files in place. A compaction that
// replaces them while the iterator is open must keep them (and their mmap)
// until the iterator is destroyed; afterwards they are deleted.
void PinnedAcrossCompaction(bool mmap) {
    Fixture fixture("pins-",mmap);
    auto& graph=fixture.Graph();
    Adjacency old_view;
    for (VertexId_t dst=0;dst<kVertexCount;dst+=3) {
        old_view[dst]="v1-"+std::to_string(dst);
        graph.put_edge(kHub,dst,old_view[dst]);
    }
    graph.ReleaseCheckpoint(graph.OnlineCheckpoint());  // one base per bucket
    const auto old_files=SSTFiles(fixture.root);

    reset_edge_counters();
    {
        auto it=graph.get_edges(kHub,MAX_SEQ_ID);
        Require(g_iter_disjoint_runs.load()==1,"base-only buckets take the zero-copy path");
        Adjacency seen;
        auto take=[&](size_t count) {
            for (size_t i=0;i<count && it.valid();++i,it.next())
                if (!it.marker()) seen.emplace(it.dst_id(),it.edge_data());
        };
        take(old_view.size()/2);

        // Overwrite every edge, flush deltas, and merge every bucket.
        Adjacency new_view;
        for (const auto& kv:old_view) {
            new_view[kv.first]="v2-"+std::to_string(kv.first);
            graph.put_edge(kHub,kv.first,new_view[kv.first]);
        }
        graph.ReleaseCheckpoint(graph.OnlineCheckpoint());
        graph.SaveLargeMemTable();
        Require(Read(graph,MAX_SEQ_ID)==new_view,"new reads see the merged files");
        Require(Missing(old_files)==0,"files pinned by a live iterator were deleted");

        take(old_view.size());
        Require(seen==old_view,"live iterator lost its view across compaction");
    }
    Require(Missing(old_files)>=kBuckets,"replaced files were not released after the last unpin");
    std::cout << "[TEST] pinned across compaction mmap=" << mmap << " PASS\n";
}
} // namespace

int main(int argc,char** argv) {
    google::ParseCommandLineFlags(&argc,&argv,true);
    try {
        for (bool mmap:{false,true}) { Paths(mmap); PinnedAcrossCompaction(mmap); }
        std::cout << "[TEST] bucket disjoint runs status=PASS\n";
        return 0;
    } catch (const std::exception& error) {
        std::cerr << "[TEST] bucket disjoint runs status=FAIL error=" << error.what() << '\n';
        return 1;
    }
}
