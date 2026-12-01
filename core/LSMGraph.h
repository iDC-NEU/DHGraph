#pragma once

#include <cstdint>
#include <ostream>
#include "core/maintenance_io.h"
#include "core/scan_tile_workload.h"
#include <string>
#include "core/types.h"
#include "core/graph/edge.h"
#include "core/SSTable.h"
#include "core/edge_iterator.h"
#include "core/superversion.h"
#include <vector>

namespace lsmgraph {

struct MaintenanceStats {
    MaintenanceIOStats memtable_l0;
    std::array<MaintenanceIOStats, MAX_LEVEL> leveled;
    MaintenanceIOStats bucket_flush, bucket_compaction, whole_file_compaction;
    uint64_t background_flush_count = 0;
    uint64_t background_flush_time_us = 0;
    uint64_t background_compaction_count = 0;
    uint64_t background_compaction_time_us = 0;
    uint64_t max_delta_chain = 0;
    uint64_t current_delta_count = 0;
    uint64_t seal_wait_background_time_us = 0;
    uint64_t seal_tail_flush_time_us = 0;
    uint64_t seal_delta_compaction_time_us = 0;
    uint64_t seal_release_memory_time_us = 0;
    uint64_t bucket_read_triggered_compactions = 0;
    // FLAGS_bucket_read_prefetch: vertex reads hinted, hints issued, bytes hinted.
    uint64_t bucket_read_prefetch_vertices = 0;
    uint64_t bucket_read_prefetch_ranges = 0;
    uint64_t bucket_read_prefetch_bytes = 0;
};

inline void WriteMaintenanceIOJson(std::ostream& out, const MaintenanceStats& stats,
                                   uint64_t input_edge_bytes) {
    uint64_t total_read = 0, total_write = 0;
    auto source = [&](const MaintenanceIOStats& io) {
        total_read += io.read_bytes;
        total_write += io.write_bytes;
        out << "{\"read_bytes\":" << io.read_bytes
            << ",\"write_bytes\":" << io.write_bytes << ",\"count\":" << io.count << '}';
    };
    out << "{\"memtable_l0\":"; source(stats.memtable_l0);
    out << ",\"leveled\":{";
    for (size_t level = 1; level < stats.leveled.size(); ++level) {
        out << (level > 1 ? "," : "") << "\"L" << level << "\":";
        source(stats.leveled[level]);
    }
    out << "},\"bucket_flush\":"; source(stats.bucket_flush);
    out << ",\"bucket_compaction\":"; source(stats.bucket_compaction);
    out << ",\"whole_file_compaction\":"; source(stats.whole_file_compaction);
    out << ",\"total_read_bytes\":" << total_read
        << ",\"total_write_bytes\":" << total_write
        << ",\"input_edge_bytes\":" << input_edge_bytes << ",\"write_amplification\":";
    if (input_edge_bytes) out << static_cast<double>(total_write) / input_edge_bytes;
    else out << "null";
    out << '}';
}

class LSMGraph {
public:
    // Advisory read-ahead for an algorithm that knows which vertices it reads
    // next: starts the reads of the L1+ edge bodies of these vertices without
    // waiting for them. Never changes what get_edges returns. Default: no-op.
    virtual void prefetch_edges(const VertexId_t* /*ids*/, size_t /*n*/,
                                size_t /*gap_bytes*/,
                                EdgePrefetchStats* /*stats*/ = nullptr) {}
    // Advisory only. The iterator remains responsible for snapshot visibility.
    virtual void prefetch_scan_edges(const VertexId_t*, size_t, size_t, ScanPrefetchStats&) {}

    // Request the mapped bucket edge bodies of promoted frontier vertices.
    virtual void prefetch_bucket_edges(const VertexId_t* /*ids*/, size_t /*n*/,
                                       size_t /*gap_bytes*/,
                                       EdgePrefetchStats* /*stats*/ = nullptr) {}
    // The second step for a reader that also needs the edge properties (SSSP
    // weights): starts the reads of the property bytes of the same fragments.
    // Where they lie is written in the edge bodies, so this reads two bodies
    // per fragment and waits for those pages if they are still being read:
    // call it for vertices whose edge bodies were requested a while ago.
    virtual void prefetch_properties(const VertexId_t* /*ids*/, size_t /*n*/,
                                     size_t /*gap_bytes*/,
                                     EdgePrefetchStats* /*stats*/ = nullptr) {}

//    LSMGraph(const std::string &dir){}
//    LSMGraph() = delete;

    static void open(const std::string &dir, const size_t max_vertex_num, LSMGraph **db);

    virtual void load_sstdatacache () = 0;

    virtual Status del_edge(VertexId_t src, VertexId_t dis) = 0;

    virtual Status del_edge_sep(VertexId_t src, VertexId_t dis) = 0;

    virtual ScanTileStats scan_tile_stats() const { return {}; }
    virtual VertexId_t get_max_vertex_num() = 0;

		virtual VertexId_t new_vertex(bool use_recycled_vertex = false) = 0;

    virtual void put_vertex(VertexId_t vertex_id, std::string_view data) = 0;

    /**
     * Insert/Update the edge.
     * No return values for simplicity.
     */
    virtual void put_edge(VertexId_t src, VertexId_t dis, const EdgeProperty_t &s) = 0;
    // Batch write entry: routes each edge and amortizes per-src promotion
    // counting (one atomic publish per src per batch instead of per edge).
    struct BatchEdge {
        VertexId_t src;
        VertexId_t dst;
        EdgeProperty_t prop;
    };
    virtual void put_edges_batch(const std::vector<BatchEdge>& edges) = 0;

    // Register a globally large vertex before a distributed shard starts
    // receiving edges. Local degree alone is insufficient after vertex-cut.
    virtual void register_large_vertex(VertexId_t vertex_id) = 0;
    virtual bool DiagnosticLargeVertex(VertexId_t) const { return false; }

		/**
		 * Returns the edge.
		 * An empty string indicates not found.
		 */
    virtual Status get_edge(VertexId_t src, VertexId_t dis, std::string* property) = 0;

    virtual Status find_edge(VertexId_t src, VertexId_t dis, std::string* property, SSTableCache* it) = 0;

    virtual Status find_edge_by_levelindex(VertexId_t src, VertexId_t dst,
                                           std::string* property,
                                           SuperVersion& sv) = 0;

		/**
		 * Returns the all adj edge of vertex src.
		 * An empty vector indicates not found.
		 */
    virtual bool get_edges(VertexId_t src, std::vector<Edge>& edges,
                           SSTReadPattern pattern = SSTReadPattern::kDefault) = 0;

    virtual EdgeIterator get_edges(VertexId_t src, SequenceNumber_t seq = MAX_SEQ_ID,
                                   EdgeProjection projection = EdgeProjection::kFull,
                                   SSTReadPattern pattern = SSTReadPattern::kDefault) = 0;

    virtual bool can_scan_bucket_ranges(VertexId_t) const { return false; }
    virtual EdgeIterator get_bucket_scan_range(VertexId_t, SequenceNumber_t, BucketDstRange) {
        throw std::logic_error("bucket range scans require a consolidated bucket source");
    }
    EdgeIterator get_scan_edges(VertexId_t src, SequenceNumber_t seq) {
        return get_edges(src, seq, EdgeProjection::kFull, SSTReadPattern::kScan);
    }
    bool get_scan_edges(VertexId_t src, std::vector<Edge>& edges) {
        return get_edges(src, edges, SSTReadPattern::kScan);
    }

    virtual void print_memTable(std::string label) = 0;

    /**
     * Binary search target vertex in file.
     */
    virtual bool find(VertexId_t target, uint32_t s_offset, uint32_t e_offset,
            uint32_t step_offset, std::ifstream& file,
            uint32_t& obj_offset) = 0;

    virtual ~LSMGraph() {};

    virtual bool GetCompactionState() = 0;
    virtual void WaitForBackgroundFlush() = 0;
    // Persist a stable sequence cut while keeping the graph readable and
    // writable. Reads at the returned sequence form a repeatable snapshot.
    virtual SequenceNumber_t OnlineCheckpoint() = 0;
    // Release the retention of a cut issued by OnlineCheckpoint(). A cut is
    // registered once per distinct value; repeated/unknown releases are no-ops.
    // Call only after all readers using that cut have finished.
    virtual void ReleaseCheckpoint(SequenceNumber_t cut) = 0;
    virtual void SaveLargeMemTable() = 0;
    virtual double GetLastDeltaCompactionSeconds() const = 0;
    virtual MaintenanceStats GetMaintenanceStats() const = 0;
    // Consolidate large vertices: migrate their time-domain (LSM) copies into
    // the bucket layer, flush+compact, and flip to bucket-only reads.
    virtual void ConsolidateLargeVertices() = 0;

    virtual void ForceCompactL0() = 0;
    virtual void MigrateAllLargeVertexEdges() = 0;
    virtual void print_all_file_info() = 0;
    // A sequence at which every write that has returned is visible, whether
    // or not the MemTable is still live. It is not a fence: while writers are
    // running, later writes can still land at or below it (a MemTable fills
    // the range it reserved, a large-vertex writer uses up its batch), so two
    // reads at this value may differ. Use OnlineCheckpoint() for a cut that
    // later writes cannot enter.
    virtual SequenceNumber_t get_sequence() const = 0;

    virtual void debug() = 0;

    void breakdown(const std::string& label);

    virtual void PrintSSTable() = 0;
};

}  // namespace lsmgraph
