#pragma once
#include "core/maintenance_io.h"

#include <mutex>
#include <shared_mutex>
#include <fstream>
#include <string>
#include <vector>
#include <unordered_map>
#include <unordered_set>
#include <algorithm>
#include <atomic>
#include <chrono>
#include <thread>
#include <memory>
#include <condition_variable>
#include "core/types.h"
#include "core/SSTable.h"
#include "core/config.h"
#include "core/flags.h"
#include "core/DataStructs.h"
#include "core/graph/edge.h"
#include "util/arena.h"
#include "core/neighbors.h"
#include "util/ConcurrentHashMap.h"
#include "util/livegraph/futex.hpp"
#include <gflags/gflags_declare.h>

DECLARE_uint32(bucket_count);
DECLARE_uint32(bucket_delta_threshold);
DECLARE_uint32(bucket_compaction_interval_ms);
DECLARE_uint32(bucket_buffer_capacity);
DECLARE_uint32(bucket_compaction_threads);
DECLARE_uint32(bucket_compaction_memory_mib);
DECLARE_bool(bucket_read_compaction);
DECLARE_double(bucket_read_compaction_ratio);
DECLARE_bool(bucket_parts);
DECLARE_uint64(bucket_part_max_kib);
DECLARE_uint64(bucket_part_min_kib);
DECLARE_uint64(bucket_init_base_kib);
DECLARE_double(bucket_major_ratio);
DECLARE_double(bucket_forced_major_ratio);
DECLARE_uint32(bucket_tier_fanout);
DECLARE_uint32(bucket_part_max_deltas);
DECLARE_double(bucket_heat_skew);
DECLARE_bool(bucket_read_prefetch);
DECLARE_uint64(bucket_read_prefetch_min_kib);

class ThreadPool;

namespace lsmgraph {

constexpr SequenceNumber_t kNoRetainedCheckpoint =
    std::numeric_limits<SequenceNumber_t>::max();

// Bucket SST lifetime. Readers pin the files they capture (GetAllSSTsFast with
// pin=true) and unpin them once they no longer touch the files or their mmap
// views; compaction retires the files it replaces. A retired file is unmapped
// and deleted by whichever of the retire or the last unpin happens later.
void UnpinBucketSSTs(const std::vector<SSTableCache*>& ssts);

// Bounded thread-local file-handle cache. Bucket reads keep per-thread
// std::ifstream handles; without a bound, 8 threads x (up to 128+ bucket
// files per thread) exhausts the process fd limit (ulimit -n, often 1024),
// which makes file opens and ofstream writes fail. When the cache exceeds
// max_files it is cleared (all handles closed) before opening a new file.
inline std::ifstream* OpenFileCachedTL(
    std::unordered_map<std::string, std::unique_ptr<std::ifstream>>& cache,
    const std::string& path, size_t max_files = 32) {
    auto it = cache.find(path);
    if (it != cache.end()) return it->second.get();
    if (cache.size() >= max_files) {
        cache.clear();
    }
    auto& slot = cache[path];
    slot = std::make_unique<std::ifstream>(path,
                                           std::ios::binary | std::ios::in);
    return slot.get();
}

// ===== Defaults =====
constexpr uint32_t kDefaultBucketCount = 64;
constexpr uint32_t kDefaultDeltaThreshold = 4;
constexpr uint32_t kDefaultCompactionIntervalMs = 5000;
constexpr uint32_t kDefaultBucketBufferCapacity = 300000;

// ===== Page index entry =====
struct PageIndexEntry {
    VertexId_t min_src;
    EdgeOffset_t page_offset;

    PageIndexEntry() : min_src(0), page_offset(0) {}
    PageIndexEntry(VertexId_t src, EdgeOffset_t off)
        : min_src(src), page_offset(off) {}
};

// ===== Bucket: manages a contiguous range of dst vertices =====
// Each Bucket owns an in-memory edge buffer and a persistent
// base + deltas chain on disk.
class Bucket {
public:
    Bucket(VertexId_t dst_start, VertexId_t dst_end,
           livegraph::Futex* vertex_futexes);
    ~Bucket() {
        Arena<NeighBors>* arena =
            edge_arena_.exchange(nullptr, std::memory_order_acq_rel);
        delete arena;
    }

    void SetMaintenanceCounters(MaintenanceIOCounters* io) { maintenance_io_ = io; }
    void SetRetainedSequence(const std::atomic<SequenceNumber_t>* sequence) {
        min_retained_seq_ = sequence;
    }
    Bucket(const Bucket&) = delete;
    Bucket& operator=(const Bucket&) = delete;

    // Range check
    bool Contains(VertexId_t dst) const {
        return dst >= dst_start_ && dst < dst_end_;
    }
    VertexId_t GetDstStart() const { return dst_start_; }
    VertexId_t GetDstEnd()   const { return dst_end_; }

    // === Write ===
    // Returns true when this call created src's adjacency list in the current
    // buffer, i.e. src may be new to this bucket (BucketManager membership).
    bool PutEdge(VertexId_t src, VertexId_t dst,
                 const EdgeProperty_t& prop,
                 SequenceNumber_t seq, Marker_t marker);

    bool NeedFlush() const {
        return edge_count_.load(std::memory_order_relaxed) >= buffer_capacity_;
    }
    size_t GetBufferEdgeCount() const {
        return edge_count_.load(std::memory_order_relaxed);
    }

    // === Flush ===
    void Flush(const std::string& dir, uint64_t& current_time,
               std::vector<SSTableCache*>* level_0_cache,
               SSTDataManager& sstdata_manager);
    // True only while the flush's buffer swap is in progress (the flag is
    // cleared before the flush's disk I/O, so waiting writers resume as soon
    // as the arena is recycled and never wait for I/O).
    bool IsSwapping() const {
        return flushing_.load(std::memory_order_relaxed);
    }
    // Atomically mark a background flush as scheduled; returns false when one
    // is already scheduled/in-flight (cheap re-enqueue guard).
    bool TryScheduleFlush() {
        bool expected = false;
        return flush_scheduled_.compare_exchange_strong(
            expected, true, std::memory_order_acq_rel);
    }
    void ClearFlushScheduled() {
        flush_scheduled_.store(false, std::memory_order_release);
    }
    // Free the preallocated in-memory buffer arena (safe only after the write
    // phase ends and the buffer has been flushed; reads serve from SSTs).
    void ReleaseArena() {
        Arena<NeighBors>* arena =
            edge_arena_.exchange(nullptr, std::memory_order_acq_rel);
        delete arena;
    }

    // === Read ===
    void GetEdges(VertexId_t src, std::vector<Edge>& edges,
                  SSTDataManager& sstdata_manager,
                  std::unordered_map<std::string, std::ifstream*>& file_cache);
    bool GetEdge(VertexId_t src, VertexId_t dst, std::string* property,
                SSTDataManager& sstdata_manager);
    // Copy the in-memory buffered edges of a src (for iterator construction).
    void GetBufferedEdges(VertexId_t src, std::vector<Edge>& out,
                          bool include_properties = true, const BucketDstRange* range = nullptr) const;

    // pin: also pin every returned file; release with UnpinBucketSSTs.
    std::vector<SSTableCache*>& GetAllSSTsFast(std::vector<SSTableCache*>& out,
                                               bool pin = false) const;
    std::vector<SSTableCache*>& GetAllSSTsReverseFast(std::vector<SSTableCache*>& out,
                                                      bool pin = false) const;
    // Only the files that can hold src: oldest first, or newest first. Without
    // source parts this equals GetAllSSTsFast / GetAllSSTsReverseFast.
    std::vector<SSTableCache*>& GetSSTsForSrc(VertexId_t src,
                                              std::vector<SSTableCache*>& out,
                                              bool pin, bool newest_first) const;

    // ===== Source parts (FLAGS_bucket_parts) =====
    // The bucket's disk files are split by source range into parts. A flush
    // cuts its sorted buffer at part boundaries and appends one delta to each
    // part it touches; each part decides its own merges.
    bool PartsMode() const { return parts_mode_; }
    size_t MaxPartChain() const;                  // longest delta chain of a part
    struct PartFiles {
        VertexId_t lo = 0, hi = 0;               // sources [lo, hi)
        std::vector<SSTableCache*> files;        // oldest first
    };
    // pin: every listed file is pinned once; `pinned` receives them all.
    void GetPartFiles(std::vector<PartFiles>& out,
                      std::vector<SSTableCache*>& pinned) const;

    enum class PartJobKind { kNone, kMinor, kMajor, kResolve };
    struct PartJob {
        PartJobKind kind = PartJobKind::kNone;
        double priority = 0;
        VertexId_t part_lo = 0;
        size_t first = 0, last = 0;               // minor: deltas [first, last)
        // Filled by ClaimPartJob.
        std::vector<SSTableCache*> inputs;        // oldest first
        size_t captured_deltas = 0;               // major: deltas [0, n)
        bool had_base = false;
        std::vector<VertexId_t> child_los;        // resolve: one output per child
        const void* frozen = nullptr;             // resolve: identity of the group
        bool finished = false;                    // claim already published it
    };
    // Highest-priority job of this bucket, without claiming it. force: merge
    // every part that still has more than one file (end of the write phase).
    bool BestPartJob(bool force, PartJob* job) const;
    // Revalidates and claims; a major may install a split here.
    bool ClaimPartJob(PartJob& job);
    void RunPartJob(PartJob& job, const std::string& dir, uint64_t& current_time,
                    SSTDataManager& sstdata_manager, size_t budget_bytes);

    struct RestoredPart {
        VertexId_t lo = 0;
        SSTableCache* base = nullptr;
        int frozen_group = -1;                    // index into frozen_groups
        std::vector<std::pair<SSTableCache*, uint32_t>> deltas;  // file, tier
    };
    // Parts sorted by lo, the first at 0. A frozen group is an unfinished
    // split; it is merged again by the scheduler.
    void RestoreParts(std::vector<RestoredPart>& parts,
                      const std::vector<std::vector<SSTableCache*>>& frozen_groups);
    void WriteParts(std::ostream& out, size_t bucket_index) const;

    // === Compaction ===
    bool NeedsCompaction(size_t threshold) const;
    // Read-driven (rent-or-buy) trigger. A read that finds src in >= 2 of this
    // bucket's SSTs re-merges those edges; once the accumulated merge work
    // reaches ratio x the bucket's stored edges (~ one compaction's cost),
    // compacting is cheaper than paying for the next fragmented reads.
    void RecordFragmentedRead(uint64_t merged_edges) {
      read_merge_debt_.fetch_add(merged_edges, std::memory_order_relaxed);
    }
    bool NeedsReadDrivenCompaction(double ratio) const;
    size_t GetDeltaCount() const;
    size_t GetMaxDeltaCount() const {
      return max_delta_count_.load(std::memory_order_relaxed);
    }

    void Compact(const std::string& dir, uint64_t& current_time,
                 SSTDataManager& sstdata_manager,
                 std::unordered_map<std::string, std::ifstream*>& file_cache,
                 size_t budget_bytes = 0);

    // === Page index ===
    void BuildPageIndex(SSTableCache* sst);
    void DiagnosticRanges(DiagnosticMemory& m) const;

    // === Src set ===
    bool HasSrc(VertexId_t src) const;
    void AddSrc(VertexId_t src);
    const std::unordered_set<VertexId_t>& GetSrcSet() const { return src_set_; }

    // Recovery: attach a previously persisted SST (first becomes base,
    // subsequent ones become deltas).
    void RestoreSST(SSTableCache* sst);

private:
    MaintenanceIOCounters* maintenance_io_ = nullptr;
    const std::atomic<SequenceNumber_t>* min_retained_seq_ = nullptr;
    VertexId_t dst_start_;
    VertexId_t dst_end_;
    size_t buffer_capacity_ = kDefaultBucketBufferCapacity;

    // In-memory buffer: per-src adjacency lists, structurally identical to the
    // baseline MemTable (src -> NeighBors*). edge_arena_ preallocates the
    // NeighBors objects; writers to the same src serialize on its futex, while
    // writers to different srcs in the same bucket proceed fully in parallel.
    // buffer_mu_ is taken shared by writers and exclusive only during the
    // (fast) flush swap, so a full-bucket flush never blocks on disk I/O.
    mutable std::shared_mutex buffer_mu_;
    mutable ConcurrentHashMap<VertexId_t, uintptr_t> vertex_adjs_;
    // A flush publishes its immutable buffer snapshot here before clearing
    // vertex_adjs_, and removes it only after the replacement SST is visible.
    // Readers therefore never fall into the clear-to-SST visibility gap.
    mutable std::shared_mutex flushing_snapshots_mu_;
    std::vector<std::shared_ptr<const std::unordered_map<
        VertexId_t, std::vector<Edge>>>> flushing_snapshots_;
    // Lazily allocated on the bucket's first write so the open-time footprint
    // is ~0 (work14's unordered_map was also lazy). After the write phase the
    // arena is released (ReleaseArena) to hand the memory back to the OS.
    // Published through an atomic pointer: several write threads can first
    // touch the same bucket simultaneously, and exactly one thread's arena
    // must win (losers free their own never-published arena). A non-atomic
    // unique_ptr here let a later assignment delete the earlier arena while
    // its slots were still referenced by vertex_adjs_ (intermittent SIGSEGV
    // in the bucket write path / SkipList::put_edge).
    std::atomic<Arena<NeighBors>*> edge_arena_{nullptr};
    livegraph::Futex* vertex_futexes_;
    // Guards against concurrent Flush on the same bucket.
    std::atomic<bool> flushing_{false};
    // Set while a background flush task is enqueued (see TryScheduleFlush).
    std::atomic<bool> flush_scheduled_{false};
    // Guards against concurrent Compact on the same bucket.
    std::atomic<bool> compacting_{false};
    std::atomic<size_t> edge_count_{0};

    // Src vertices that reference this bucket
    mutable std::shared_mutex src_set_mu_;
    std::unordered_set<VertexId_t> src_set_;

    // Persistent storage
    mutable std::shared_mutex storage_mu_;
    SSTableCache* base_ = nullptr;
    std::vector<SSTableCache*> deltas_;
    std::atomic<size_t> max_delta_count_{0};
    // Merge work paid by fragmented reads since the last compaction.
    std::atomic<uint64_t> read_merge_debt_{0};

    // Page index (maps page offset -> min src)
    mutable std::shared_mutex page_index_mu_;
    std::vector<PageIndexEntry> page_index_;

    // Source parts, all guarded by storage_mu_. parts_ is sorted by lo and
    // parts_[0].lo == 0; part i covers [parts_[i].lo, parts_[i + 1].lo).
    struct FrozenInputs {
        // A split in flight: the parent's base and deltas (oldest first) serve
        // the children's reads until the split merge publishes their bases.
        std::vector<SSTableCache*> files;
        bool resolving = false;
    };
    struct Part {
        VertexId_t lo = 0;
        SSTableCache* base = nullptr;
        uint64_t base_bytes = 0;
        std::vector<SSTableCache*> deltas;        // oldest first
        std::vector<uint64_t> delta_bytes;
        std::vector<uint32_t> tiers;
        std::shared_ptr<FrozenInputs> frozen;
        bool compacting = false;
    };
    const bool parts_mode_;
    std::vector<Part> parts_;
    // Taken shared by a flush from reading the part boundaries until its
    // deltas are attached, and exclusively to install a split.
    mutable std::shared_mutex layout_mu_;

    size_t PartIndex(VertexId_t src) const;       // storage_mu_ held
    VertexId_t PartEnd(size_t i) const;           // storage_mu_ held
    void AppendPartFiles(const Part& p, std::vector<SSTableCache*>& out) const;
    void NotePartChain(const Part& p);
    PartJob EvaluatePart(const Part& p, bool force) const;
    std::vector<VertexId_t> ChooseSplit(const Part& p, VertexId_t hi) const;
    void FlushParts(const std::string& dir, uint64_t first_fid, uint64_t& current_time,
                    SSTDataManager& sstdata_manager,
                    const std::unordered_map<VertexId_t, std::vector<Edge>>& buffer);

    // Internal helpers
    void EnsureArena();
    void WriteBufferToSST(const std::string& dir, uint64_t fid,
                          SSTDataManager& sstdata_manager,
                          SSTableCache*& out_cache,
                          std::unordered_map<VertexId_t,
                              std::vector<Edge>>& buffer);
    using SortedSources = std::vector<std::pair<VertexId_t, std::vector<Edge>>>;
    void WriteSortedToSST(const std::string& dir, uint64_t fid,
                          SSTDataManager& sstdata_manager, SSTableCache*& out_cache,
                          SortedSources& sorted, size_t begin, size_t end);
};


// ===== BucketManager: orchestrates multiple Buckets =====
// Routes edges by dst, manages per-bucket flush and compaction.
class BucketManager {
public:
    BucketManager(SSTDataManager& sstdata_manager,
                  std::unordered_map<std::string, std::ifstream*>& file_cache,
                  std::mutex& level_0_mux,
                  std::vector<std::vector<SSTableCache*>*>& file_meta_cache);
    ~BucketManager();

    BucketManager(const BucketManager&) = delete;
    BucketManager& operator=(const BucketManager&) = delete;

    // Initialize buckets by dst range
    void Initialize(VertexId_t max_dst_id, livegraph::Futex* vertex_futexes);
    // Remember the data dir and currentTime so write-path flush can trigger
    // automatically once a bucket buffer is full.
    // worker_pool receives background flush tasks so the write thread never
    // does bucket disk I/O (mirrors LSM memtable -> background L0 flush).
    void SetRuntime(const std::string& dir, uint64_t& current_time,
                    ThreadPool* worker_pool);

    // Persist / reload the per-bucket base+delta file lists.
    void WriteManifest(const std::string& dir) const;
    void LoadManifest(const std::string& dir);
    // Union of all buckets' src sets (rebuild large_vertex_set_ after restart).
    void CollectLargeVertices(std::unordered_set<VertexId_t>& out) const;

    // Route an edge to the appropriate bucket by dst
    void PutEdge(VertexId_t src, VertexId_t dst, const EdgeProperty_t& prop,
                 SequenceNumber_t seq, Marker_t marker);

    // Flush buckets whose buffer is full
    void FlushIfNeeded(const std::string& dir, uint64_t& current_time);
    void FlushAll(const std::string& dir, uint64_t& current_time);
    void WaitForBackgroundWrites() const;
    size_t BufferedEdgeCount() const;
    // Online checkpoint temporarily pauses new automatic flush scheduling so
    // FlushAll waits only a bounded set of pre-existing tasks. Writers keep
    // appending to the active bucket buffers.
    void PauseAutomaticFlushes() {
      checkpoint_flush_paused_.store(true, std::memory_order_release);
    }
    void ResumeAutomaticFlushes() {
      checkpoint_flush_paused_.store(false, std::memory_order_release);
    }
    // Free all per-bucket in-memory buffer arenas (end of write phase).
    void ReleaseBufferArenas();
    void DiagnosticRanges(DiagnosticMemory& m) const;

    // Read all edges for a src from relevant buckets
    void GetEdges(VertexId_t src, std::vector<Edge>& edges);
    bool GetEdge(VertexId_t src, VertexId_t dst,
                std::string* property);

    // Find which buckets contain edges for src
    void GetBucketsBySrc(VertexId_t src, std::vector<Bucket*>& out);
    // Sources are sorted and unique. Each file stays pinned through its hints.
    void PrefetchEdgeBodies(const std::vector<VertexId_t>& sources, size_t gap_bytes,
                            EdgePrefetchStats* stats);
    // One read of one large vertex (FLAGS_bucket_read_prefetch): hint the edge
    // bodies of src in every file of `buckets` that holds it, when they total
    // at least bucket_read_prefetch_min_kib.
    void PrefetchVertexFragments(VertexId_t src, const std::vector<Bucket*>& buckets);
    uint64_t GetReadPrefetchVertices() const {
      return read_prefetch_vertices_.load(std::memory_order_relaxed);
    }
    uint64_t GetReadPrefetchRanges() const {
      return read_prefetch_ranges_.load(std::memory_order_relaxed);
    }
    uint64_t GetReadPrefetchBytes() const {
      return read_prefetch_bytes_.load(std::memory_order_relaxed);
    }

    // Compaction: start background timer
    void StartCompactionTimer(const std::string& dir, uint64_t& current_time);
    void StopCompactionTimer();
    // Prevent a new timer-driven compaction and wait for one that already
    // passed the timer gate. Used to make checkpoint manifest publication a
    // stable, bounded operation while writers continue in active buffers.
    void PauseBackgroundCompactionsAndWait();
    void ResumeBackgroundCompactions();
    // threshold == 0 -> use FLAGS_bucket_delta_threshold.
    void CompactIfNeeded(const std::string& dir, uint64_t& current_time,
                         size_t threshold = 0,
                         bool background = false);

    // Threshold helpers
    static size_t GetDeltaThreshold();
    static void SetDeltaThreshold(size_t t);

    // Statistics
    void SetMaintenanceCounters(MaintenanceIOCounters* io) {
        for (auto& bucket : buckets_) bucket->SetMaintenanceCounters(io);
    }
    void SetRetainedSequence(const std::atomic<SequenceNumber_t>* sequence) {
        for (auto& bucket : buckets_) bucket->SetRetainedSequence(sequence);
    }
    size_t GetBucketCount() const { return buckets_.size(); }
    size_t GetTotalDeltaCount() const;
    uint64_t GetBackgroundFlushCount() const {
      return background_flush_count_.load(std::memory_order_relaxed);
    }
    uint64_t GetBackgroundFlushTimeUs() const {
      return background_flush_time_us_.load(std::memory_order_relaxed);
    }
    uint64_t GetBackgroundCompactionCount() const {
      return background_compaction_count_.load(std::memory_order_relaxed);
    }
    uint64_t GetBackgroundCompactionTimeUs() const {
      return background_compaction_time_us_.load(std::memory_order_relaxed);
    }
    uint64_t GetMaxDeltaChain() const;
    uint64_t GetReadTriggeredCompactionCount() const {
      return read_triggered_compaction_count_.load(std::memory_order_relaxed);
    }

private:
    std::vector<std::unique_ptr<Bucket>> buckets_;
    VertexId_t bucket_range_size_ = 0;
    std::string dir_;
    uint64_t* current_time_ptr_ = nullptr;

    SSTDataManager& sstdata_manager_;
    std::unordered_map<std::string, std::ifstream*>& file_cache_;
    std::mutex& level_0_mux_;
    std::vector<std::vector<SSTableCache*>*>& file_meta_cache_;

    mutable std::shared_mutex manager_mu_;

    std::atomic<bool> compaction_timer_running_{false};
    std::thread compaction_thread_;
    std::mutex compaction_timer_mu_;
    std::condition_variable compaction_timer_cv_;
    std::atomic<bool> compaction_timer_paused_{false};
    ThreadPool* worker_pool_ = nullptr;
    // Number of background flush tasks in flight (memory backpressure).
    std::atomic<int> pending_flushes_{0};
    std::atomic<int> diagnostic_pending_peak_{0};
    std::atomic<bool> checkpoint_flush_paused_{false};
    std::atomic<uint64_t> background_flush_count_{0};
    std::atomic<uint64_t> background_flush_time_us_{0};
    std::atomic<uint64_t> background_compaction_count_{0};
    std::atomic<uint64_t> background_compaction_time_us_{0};
    std::atomic<uint64_t> read_triggered_compaction_count_{0};
    std::atomic<uint64_t> read_prefetch_vertices_{0};
    std::atomic<uint64_t> read_prefetch_ranges_{0};
    std::atomic<uint64_t> read_prefetch_bytes_{0};

    // Source-part scheduling: workers pull the best job across all buckets
    // instead of waiting for a fixed round of candidates.
    // on_demand: a single-worker pass requested by a flush whose part chain
    // reached bucket_part_max_deltas; it runs also while the timer is
    // stopped (end-of-write migration) and stops only when paused.
    void CompactParts(const std::string& dir, uint64_t& current_time, bool force,
                      bool background, bool on_demand = false);
    void RequestPartsPass(Bucket* bucket);
    std::atomic<bool> parts_pass_queued_{false};
    std::atomic<int> parts_passes_in_flight_{0};
    void LoadPartsManifest(const std::string& dir);

    // Per-src bucket membership: bit i set <=> buckets_[i] holds edges of src.
    // Membership only grows. It is updated on the rare "first edge of src in
    // a bucket buffer" path and on manifest recovery, so a large-vertex read
    // takes one shared lock here instead of probing every bucket's src set.
    mutable std::shared_mutex membership_mu_;
    std::unordered_map<VertexId_t, std::vector<uint64_t>> src_buckets_;
    void MarkSrcInBucket(VertexId_t src, size_t bucket_index);

    size_t GetBucketIndex(VertexId_t dst) const;
};

}  // namespace lsmgraph
