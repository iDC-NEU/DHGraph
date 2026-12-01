#ifndef LSMGRAPH_KVSTORE_H
#define LSMGRAPH_KVSTORE_H

#include "core/superversion.h"
#include "core/small_vertex_layer_stats.h"
#include "core/whole_file_compaction.h"
#include "core/commonfunc.h"
#include "core/commonfunc2.h"
#include "core/LSMGraph.h"
#include "core/SSTable.h"
#include <vector>
#include "core/types.h"
#include "util/arena.h"
#include "util/lock.h"
#include "util/worker_pool.h"
#include "core/graph/edge.h"
#include <limits>
#include "core/utils.h"
#include <string>
#include <algorithm>
#include <fstream>
#include <iostream>
#include "core/file.h"
#include "core/MemTable.h"
#include "core/LargeMemTable.h"
#include <thread>
#include <queue>
#include <mutex>
#include <condition_variable>
#include <map>
#include <set>
#include <unordered_map>
#include <unordered_set>
#include <deque>
#include <chrono>
#include <tbb/concurrent_queue.h>
#include <tbb/enumerable_thread_specific.h>
#include <mutex>
#include "core/cache/SSTDataCache.h"
#include "core/compaction.h"
#include "core/version_set.h"
#include "core/superversion.h"
#include "util/livegraph/allocator.hpp"
#include "util/livegraph/futex.hpp"
#include "util/leveldb/port/port_stdcxx.h"
#include "util/leveldb/port/mutexlock.h"
#include "core/cache/SSTDataManager.h"
#include "core/del_record_manage.h"
#include "core/bucket.h"

using Futex = livegraph::Futex;


namespace lsmgraph {

class LSMStore : public LSMGraph {
    friend struct WholeFileCompactionTestAccess;
    friend struct BucketSnapshotTestAccess;
    friend struct BfsLayoutDump;
private:
    MaintenanceIOCounters maintenance_io_;
    // MemTable *newmemTable;
    std::atomic<MemTable*> memTable_;
    std::atomic<LargeMemTable*> largeMemTable_;
    // MemTable *im_newmemTable; // ToDo: 閻熸粎澧楅幐鍛婃櫠閻樼鍋撻崷顓炰户妤犵偛娲顔炬崉閸濆嫮顦版繛鎴炴尵鐏忓窇_mem闂佹眹鍔岀€氼參宕曡箛娑樼?
    leveldb::port::Mutex mu_;
    // port::Mutex version_mu_;  // 婵烇絽娲︾换鍡涙儊婵夌ざm, im_mem, versionset闂佸搫瀚烽崹浼村箖閹惧鈻旈柍褜鍓氱粙澶愵敂閸℃鏆梺?
    leveldb::port::CondVar memtabl_state_cv_ GUARDED_BY(mu_);

    std::vector<MemTable*> memTable_list_;
    std::vector<LargeMemTable*> largeMemTable_list_;
    std::queue<MemTable*> free_menTables;
    std::queue<LargeMemTable*> free_largeMemTables;
    // tbb::concurrent_bounded_queue<MemTable*> free_menTables;
    std::mutex memtable_mux_; // 婵炲濮撮幊宥囧垝鎼淬劍鍋ㄩ柕濞垮€楅懝鍓х磼閻欏懐纾块柟顔碱洶emtable闂佹眹鍔岀€氼噣鍩為弽顓熲拻闁圭粯甯掗悘娆撴偠?
    std::mutex memtable_insert_mux_;  // 闂佹椿娼块崝瀣姳椤掑倻涓嶉柨娑樺閸婄偛顭块懜鍨殤闁搞倕娴风划娆戔偓锝庡亜缁插鏌涜箛锝嗙彺emtable
    std::condition_variable memtable_cv_; // 缂備焦绋戦ˇ顖滄閻旂厧绠甸柟鐑樺灥瀵娊鏌￠崒婊勵仸emtable

    std::mutex largeMemtable_mux_; // 婵炲濮撮幊宥囧垝鎼淬劍鍋ㄩ柕濞垮€楅懝鍓х磼閻欏懐纾块柟顔碱洰argeMemtable闂佹眹鍔岀€氼噣鍩為弽顓熲拻闁圭粯甯掗悘娆撴偠?
    std::mutex largeMemtable_insert_mux_;  // 闂佹椿娼块崝瀣姳椤掑倻涓嶉柨娑樺閸婄偛顭块懜鍨殤闁搞倕娴风划娆戔偓锝庡亜缁插鏌涜箛锝嗙彸argeMemtable
    std::condition_variable largeMemtable_cv_; // 缂備焦绋戦ˇ顖滄閻旂厧绠甸柟鐑樺灥瀵娊鏌￠崒婊勵仯argeMemtable

    // 婵烇絽娲︾换鍡涙儊婵夌ざm, im_mem, versionset闂佸搫瀚烽崹浼村箖閹惧鈻旈柍褜鍓氱粙澶愵敂閸℃鏆梺?
    std::mutex level_0_mux_; // update level-0 file in fileMetaCache[0]
    std::vector<std::vector<SSTableCache*>*> fileMetaCache; // Each level has some SSTableCache
    //闂佸湱顭堥ˇ閬嶅矗鎼淬劌绫嶉柛顐ｆ礃閿涚喎顪冮妶鍛儓缂侇煈鍘界粭鐔封攽閸ヨ泛浠归梺鍛婄懄閻楁洟宕甸銏犵闁搞儺鍓氱€?
    std::vector<std::list<SSTableCache*>> index2cache_;
    std::vector<std::unordered_map<SSTableCache*,
                std::list<SSTableCache*>::iterator>> cache2index_;
    uint64_t currentTime;         // file id
    std::string dataDir;
    SequenceNumber_t global_seq;  // edge time
    SequenceNumber_t MAX_GLOBAL_SEQ = std::numeric_limits<SequenceNumber_t>::max();
    ThreadPool worker_pool;
    std::atomic<int> pending_bg_tasks_{0};
    // Epoch gate used only when an online checkpoint establishes its cut.
    // Normal writes use two atomics and never take a shared mutex: even gate
    // values admit writers, odd values make new writers wait; alternating
    // counters let the checkpoint drain precisely the previous epoch.
    std::atomic<uint64_t> write_gate_epoch_{0};
    std::atomic<uint64_t> active_writers_[2]{{0}, {0}};
    std::mutex checkpoint_mu_;
    // Protected by checkpoint_mu_. Compaction reads only the published atomic,
    // so checkpoint's wait for the compaction manager cannot deadlock on it.
    std::set<SequenceNumber_t> retained_checkpoints_;
    std::atomic<SequenceNumber_t> min_retained_seq_{kNoRetainedCheckpoint};
    void PublishMinRetainedSequence();
    std::atomic<uint64_t> sequence_generation_{0};
    static thread_local uint32_t tl_write_depth_;
    static thread_local uint32_t tl_writer_slot_;
    void EnterWrite();
    void ExitWrite();
    class ScopedWriter {
     public:
      explicit ScopedWriter(LSMStore* store) : store_(store) {
        store_->EnterWrite();
      }
      ~ScopedWriter() { store_->ExitWrite(); }
      ScopedWriter(const ScopedWriter&) = delete;
      ScopedWriter& operator=(const ScopedWriter&) = delete;
     private:
      LSMStore* store_;
    };
    void RotateMemTableForCheckpoint();
    void DrainBackgroundFlushes(bool wait_for_compaction = true);
    void FinishWritePhase(bool migrate_large_vertices, bool flush_tails);
    void StopSSTPageReclaimer();
    SourceTileWorkload scan_tiles_;
    const size_t max_vertex_num_;        // max vertex_id supported by the system
    std::atomic<VertexId_t> vertex_id_;  // max vertex_id actually used
    std::unordered_map<std::string, std::ifstream*> file_handle_cache_;  // cache read file head
    std::unordered_set<VertexId_t> large_vertex_set_;  // 濠㈠爢鍐唺闁绘劕缍婇妴濠囨倷瑜版帗鑲犻柛?
    std::shared_mutex large_vertex_set_mtx_;                   // 濞ｅ洦绻冩慨銏ゆ⒖閸℃鍊?
    // Set once ConsolidateLargeVertices() finishes: large vertices are then
    // bucket-only (their LSM copies are obsolete and skipped by reads).
    std::atomic<bool> consolidation_done_{false};
    std::atomic<double> last_delta_compaction_seconds_{0.0};
    std::atomic<uint64_t> background_memtable_flush_count_{0};
    std::atomic<uint64_t> background_memtable_flush_time_us_{0};
    std::atomic<uint64_t> pending_bg_compaction_tasks_{0};
    std::atomic<uint64_t> seal_wait_background_time_us_{0};
    std::atomic<uint64_t> seal_tail_flush_time_us_{0};
    std::atomic<uint64_t> seal_delta_compaction_time_us_{0};
    std::atomic<uint64_t> seal_release_memory_time_us_{0};
    // Set once the write-phase memtables have been flushed and released (see
    // ReleaseWritePhaseMemory): the live memtable is empty, so read paths can
    // skip the memtable stage entirely.
    std::atomic<bool> memtable_released_{false};
    std::atomic<bool> write_memory_released_{false};
    // Background write-phase SST page reclaimer (see
    // FLAGS_release_sst_pages_interval_ms). Runs only while the write phase
    // is active (memtable_released_ == false); exits once the final release
    // has run so the read phase keeps its pages.
    std::thread sst_page_release_thread_;
    std::atomic<bool> sst_page_release_stop_{false};
    std::mutex sst_page_release_mu_;
    std::condition_variable sst_page_release_cv_;
    // Lock-free write-path promotion tracking. Each vertex is one atomic
    // uint64_t: bits 0-31 hold the edge count, bit 63 is the "large" flag.
    // Keeping both in a single cache line halves the random-access traffic of
    // the write hot path (one relaxed load / fetch_add instead of touching two
    // separate arrays); this is charged per edge for every vertex that never
    // reaches the promotion threshold, so it is the dominant fixed cost for
    // low-degree vertices. large_vertex_set_ is still used by recovery,
    // migration and compaction, and is only mutated on the rare threshold
    // crossing; the read path checks the flag instead (IsLargeVertexFlagSet).
    // Per-vertex promotion state, packed into 16 bits: bit 15 is the "large"
    // flag, bits 0-14 hold the edge count (threshold is FLAGS_large_vertex,
    // typically <= a few thousand, far below the 32767 ceiling). uint16
    // halves the write-path footprint vs uint64 (330MB -> 82MB for it-2004).
    std::atomic<uint16_t>* vertex_state_ = nullptr;
    static constexpr uint16_t kLargeVertexFlagBit = (uint16_t)(1u << 15);
    // Read-path large-vertex check without large_vertex_set_mtx_. Every
    // insertion into large_vertex_set_ (promotion, batch publish, recovery,
    // register_large_vertex) sets this flag under that lock, and the set is
    // never erased, so the flag answers the same question with one load.
    bool IsLargeVertexFlagSet(VertexId_t src) const {
      return src < max_vertex_num_ &&
             (vertex_state_[src].load(std::memory_order_acquire) &
              kLargeVertexFlagBit) != 0;
    }
    // When non-null, put_edge's promotion counting is deferred into this map
    // (batch mode); put_edges_batch publishes it once per src at batch end.
    static thread_local std::unordered_map<VertexId_t, uint32_t>*
        tl_pending_counts;
    // Publish per-src deltas into vertex_state_ and promote threshold
    // crossings (used by the batch path).
    void PublishPromotionCounts(
        const std::unordered_map<VertexId_t, uint32_t>& counts);
    SSTDataManager sstdata_manager_;

    DelRecordManage del_record_manager_;
    // 澶у害鐐?SST 蹇€熺储寮曪細鎸?src_vid 鈫?[SST鏂囦欢鍒楄〃] 缁勭粐锛岀粫杩?L0 鎵弿
    BucketManager bucket_manager_;

    //level file index
    livegraph::SparseArrayAllocator<void> array_allocator;
    Futex *vertex_futexes_;
    RWLock_t *vertex_rwlocks_;            // read and update level_index
    LevelIndex *vid_to_levelIndex_;       // vid to level_index: v_num*(level-1)
  #ifdef MMAP_LEVEL_INDEX
    MulLevelIndexSharedArray vid_to_mullevelIndex_;
  #elif defined(MMAP_DIFF_SIZE_LEVEL_INDEX)
    MulLevelIndexArrayWrapper vid_to_mullevelIndex_;
  #elif defined(MMAP_COLD_HOT_LEVEL_INDEX)
    MulLevelIndexWrapper vid_to_mullevelIndex_;
  #else
    MulLevelIndex *vid_to_mullevelIndex_; // vid to mullevel_index: v_num * 1
  #endif

    // vertex max level
    Level_t* vertex_max_level_;  // max level of a vertex's edge exist, here, mem is level-0, eq., L_0=1

    VersionSet *l0_versionset_;
    SuperVersion sv_;

    std::atomic<SequenceNumber_t> global_version_id_ = 0;
    struct ThreadReadView {
        SuperVersion view;
        SequenceNumber_t version = -1;
    };
    // Worker threads may outlive this database, including across reopen.
    tbb::enumerable_thread_specific<ThreadReadView, tbb::cache_aligned_allocator<ThreadReadView>,
                                    tbb::ets_key_per_instance> read_views_;
    void RefreshReadView(ThreadReadView& reader);

    // about compacton
//     bool in_compaction_ = false;
    Compaction compactor_;

    // Online three-layer compaction (src/whole_file_compaction.cpp).
    std::atomic<bool> online_three_layer_{false};
    std::atomic<bool> write_phase_{false};   // until SetOnlineThreeLayer(false)
    VertexId_t online_cursor_ = 0;           // compactor thread only
    OnlineThreeLayerStats online_stats_;     // guarded by online_stats_mu_
    mutable std::mutex online_stats_mu_;
    // --three_layer_trigger=dirty: src ranges of recent L1->L2 steps, the only
    // places a vertex can newly reach three levels. Pushed and consumed by the
    // compactor thread; the mutex only guards against future callers.
    std::deque<std::pair<VertexId_t, VertexId_t>> dirty_ranges_;
    std::mutex dirty_ranges_mu_;
    // --three_layer_trigger=ahead: the L1 pointer of the last cycle. A cycle
    // that finds it unmoved has nothing new to look at. Compactor thread only.
    SequenceNumber_t ahead_last_pointer_ = 0;
    bool ahead_scanned_ = false;
    std::chrono::steady_clock::time_point timeline_start_ = std::chrono::steady_clock::now();
    std::chrono::steady_clock::time_point timeline_last_{};
    void OnlineThreeLayerTick();
    void NoteLevelStep(int level, VertexId_t first, VertexId_t last);
    void SampleLayerTimeline();
    // Effective (valid, non-empty) L1+ positions of small vertex src; 0 for
    // large vertices. check_large_set also consults large_vertex_set_, which
    // is only safe while writers are stopped.
    unsigned SmallVertexPositions(VertexId_t src, bool check_large_set,
                                  ThreeLayerPositions& out);
    // Level a three-layer vertex is merged into (--three_layer_target): the
    // deepest level among the first count positions, or always L4.
    unsigned ThreeLayerTarget(const ThreeLayerPositions& positions, unsigned count) const;
    // Merges the selected whole SSTs at levels <= target (plus the target-level
    // files overlapping their src ranges) into new target-level files and
    // publishes them. Sealed: rewrites file.info and unlinks the inputs.
    // Online: retires the inputs like ordinary compaction (Unref).
    void MergeSelectedToLevel(ThreeLayerSelection& selection, unsigned target,
                              VertexId_t vertices, bool online, bool& committed,
                              WholeFileCompactionResult& result);


public:
    LSMStore(const std::string &dir, const size_t max_vertex_num,
             int num_threads, int memtable_num);

    ~LSMStore();

    // Metadata-only diagnostic. Caller must stop writers; never flushes extra
    // data or schedules compaction. Counts effective L1+ ranges, not slots.
    SmallVertexLayerStats CollectSmallVertexLayerStats();
    // Caller must stop readers and writers. Entire selected SSTs are inputs.
    WholeFileCompactionResult CompactThreeLayerFilesToBottom();
    // Start or stop the online three-layer jobs (--three_layer_online). They
    // run during the writes; readers must not run concurrently. Stopping
    // prints the totals ([THREE_LAYER_ONLINE_SUMMARY]).
    void SetOnlineThreeLayer(bool enabled);
    OnlineThreeLayerStats GetOnlineThreeLayerStats() const;
    Compaction::L1StepStats GetL1StepStats() const { return compactor_.GetL1StepStats(); }
    void DumpSmallVertexLayerStats(const std::string& tag);
    // Set the read-ahead hint (MADV_*) on every non-bucket SST mapping, now
    // and for files mapped later. Returns the number of mappings advised.
    size_t AdviseSSTReads(int advice) {
        return sstdata_manager_.advise_lsm_files(advice);
    }

    Status del_edge(VertexId_t src, VertexId_t dst) override;

    Status del_edge_sep(VertexId_t src, VertexId_t dis) override;

    VertexId_t new_vertex(bool use_recycled_vertex = false) override;

    void put_vertex(VertexId_t vertex_id, std::string_view data) override;

    void put_edge(VertexId_t src, VertexId_t dst, const EdgeProperty_t &s) override;
    void put_edges_batch(const std::vector<BatchEdge>& edges) override;
    void register_large_vertex(VertexId_t vertex_id) override;
    bool DiagnosticLargeVertex(VertexId_t id) const override { return IsLargeVertexFlagSet(id); }
    bool can_scan_bucket_ranges(VertexId_t src) const override;
    EdgeIterator get_bucket_scan_range(VertexId_t src, SequenceNumber_t seq,
                                       BucketDstRange range) override;
    void DumpLiveDiagnosticMemory(std::ostream& out);
  private:
    std::mutex diagnostic_memory_lifecycle_;
  public:

    void put_edge_in_largeMemTable(VertexId_t src, VertexId_t dst, const EdgeProperty_t &s);

    Status get_edge(VertexId_t src, VertexId_t dst, std::string* property) override;

    Status get_edge(VertexId_t src, VertexId_t dst,
                              FileId_t& fid, SequenceNumber_t& seq);

    Status find_edge(VertexId_t src, VertexId_t dst, std::string* property,
                     SSTableCache* it) override;

    Status find_edge(VertexId_t src, VertexId_t dst,
                               SequenceNumber_t& seq, SSTableCache* it);

    Status find_edge_by_levelindex(VertexId_t src, VertexId_t dst,
                            std::string* property, SuperVersion& sv) override;

    Status find_edge_by_levelindex(VertexId_t src, VertexId_t dst,
                                         FileId_t& fid, SequenceNumber_t& seq,
                                         SuperVersion& local_sv);

    bool get_edges(VertexId_t src, std::vector<Edge>& edges,
                   SSTReadPattern pattern = SSTReadPattern::kDefault) override;

    EdgeIterator get_edges(VertexId_t src, SequenceNumber_t seq = MAX_SEQ_ID,
                           EdgeProjection projection = EdgeProjection::kFull,
                           SSTReadPattern pattern = SSTReadPattern::kDefault) override;

    // madvise(WILLNEED) on the page runs that hold the L1+ edge bodies of
    // these small vertices; runs of one call closer than gap_bytes are joined.
    // Large vertices and MemTable/L0 data are not covered; property bytes
    // are a separate call. Like the algorithms themselves, this assumes no
    // compaction retires an L1+ file meanwhile (readers do not pin those
    // files yet).
    void prefetch_edges(const VertexId_t* ids, size_t n, size_t gap_bytes,
                        EdgePrefetchStats* stats = nullptr) override;
    void prefetch_scan_edges(const VertexId_t* ids, size_t n, size_t gap_bytes,
                             ScanPrefetchStats& stats) override;
    void prefetch_bucket_edges(const VertexId_t* ids, size_t n, size_t gap_bytes,
                               EdgePrefetchStats* stats = nullptr) override;
    // The same for the property bytes of those fragments. It reads the first
    // body and the body after the last of each fragment for the property
    // offsets, so it touches (and may wait for) those edge-body pages.
    void prefetch_properties(const VertexId_t* ids, size_t n, size_t gap_bytes,
                             EdgePrefetchStats* stats = nullptr) override;
  private:
    struct IndexedEdgeRange { FileId_t fid; uint32_t begin, end; };
    int CopySmallEdgeRanges(VertexId_t src, IndexedEdgeRange (&ranges)[LEVEL_INDEX_SIZE]);

  public:
    void PrefetchFragments(const VertexId_t* ids, size_t n, size_t gap_bytes,
                           bool properties, EdgePrefetchStats* stats);

    void print_memTable(std::string label) override;

    SequenceNumber_t automic_get_global_seq(SequenceNumber_t num);

    SequenceNumber_t LastSequence();

    void SetLastSequence(SequenceNumber_t last_sequence);

    bool find(VertexId_t target, uint32_t s_offset, uint32_t e_offset,
            uint32_t step_offset, std::ifstream& file,
            uint32_t& obj_offset) override;

    Status find_edge_from_file_with_cache(VertexId_t target, uint32_t s_offset,
            uint32_t e_offset, std::ifstream* file,
            std::string& path, std::string* property);

    Status find_edge_from_file_with_cache_by_directed_IO(
                                    VertexId_t src, VertexId_t dst,
                                    uint32_t s_offset, uint32_t e_offset,
                                    uint32_t fileID, SequenceNumber_t& seq);

    Status find_edge_from_file_with_cache(VertexId_t target,
                                                uint32_t s_offset,
                                                uint32_t e_offset,
                                                std::ifstream* file,
                                                std::string& path,
                                                SequenceNumber_t& seq);

    Status find_edges_from_file_with_cache(uint32_t s_offset, uint32_t e_offset,
            std::ifstream* file, SSTableCache* sst, std::vector<Edge>& edges);

    Status find_edge_from_sstdata_cache(VertexId_t src, VertexId_t dst, uint32_t s_offset,
            uint32_t e_offset, uint32_t fileID, std::string* property);

    Status find_edge_from_sstdata_cache(VertexId_t src, VertexId_t dst,
                                    uint32_t s_offset, uint32_t e_offset,
                                    uint32_t fileID, SequenceNumber_t& seq);

    Status find_edges_from_sstdata_cache(uint32_t s_offset, uint32_t e_offset,
            uint32_t fileID, std::vector<Edge>& edges, SSTReadPattern pattern);

    MemTable* get_newmemTable();

    LargeMemTable* get_newLargeMemTable();

    void recycle_memTable(MemTable* table);

    void recycle_LargeMemTable(LargeMemTable* table);

    void check_vertex_id(VertexId_t vertex_id);

    void load_sstdatacache () override;

    ScanTileStats scan_tile_stats() const override { return scan_tiles_.stats(); }
    VertexId_t get_max_vertex_num() override;

    void compact();

    // ===== 澶у害鐐?Delta 閾惧悎骞?=====
    // 灏?delta_count >= threshold 鐨勯《鐐圭殑 base + deltas 鍚堝苟涓烘柊鐨?base SST
    void CompactLargeVertexDeltas(size_t delta_threshold);
    // Trigger historical edge migration for a newly promoted large vertex
    void MigrateLargeVertexEdges(VertexId_t src);
    void MigrateAllLargeVertexEdges();  // batch migration after all writes
    // Read a vertex's edges from the time-domain layer only (memtable + L0 +
    // levels), used by migration so bucket edges are not re-read/re-written.
    void get_edges_from_lsm(VertexId_t src, std::vector<Edge>& edges);

    // Force compaction of all remaining L0 files until L0 is empty
    void ForceCompactL0() override;

    bool GetCompactionState() override;

    void WaitForBackgroundFlush() override;
    SequenceNumber_t OnlineCheckpoint() override;
    void ReleaseCheckpoint(SequenceNumber_t cut) override;
    void SaveLargeMemTable() override;
    double GetLastDeltaCompactionSeconds() const override {
        return last_delta_compaction_seconds_.load(std::memory_order_relaxed);
    }
    MaintenanceStats GetMaintenanceStats() const override;
    void ConsolidateLargeVertices() override;
    // Writers have joined. Retain the active MemTable and bucket tails for reads.
    void PrepareForBufferedReads();
    // Free write-phase-only resident memory (mmap'd SST pages, bucket buffer
    // arenas) so the read phase has headroom under a tight memory cgroup.
    void ReleaseWritePhaseMemory();
    // Optional diagnostic cleanup; never invoked by the default seal path.
    // Caller must exclude new writes/checkpoints and invoke after terminal
    // SaveLargeMemTable + SetOnlineThreeLayer(false), before read workloads.
    // Returns logical delete[] bytes, not measured RSS reclaimed by libc.
    size_t ReleaseIdleCompactionBuffers();
    // JSONL of virtual ranges and owned capacities, not RSS. Caller excludes
    // writers/checkpoints/compaction; only a small fixed set of objects is read.
    void DumpMemoryObjects(std::ostream& out);
    // Optional diagnostics at the same exclusive terminal boundary as pool
    // trim. Index trim only requests smaller vector capacities; no mmap/layout
    // change. Dropping SST pages changes residency only, including bucket SSTs.
    ReadIndexMetadataTrimResult TrimReadIndexMetadata();
    // Diagnostic at the same boundary: move every vertex's index slot to a new
    // position in vertex-ID order (see ReorderSlotsByVertex). No SST changes.
    // Later compactions remain correct.
    IndexSlotReorderResult ReorderIndexSlotsForReads();
    void DropReadSSTPagesForDiagnostic();
    // Force the live LSM memtable to L0 (write-phase end, so its preallocated
    // arena can be released; see ReleaseWritePhaseMemory).
    void ForceFlushMemTable();
    // Release idle tables after writers and background flushes have stopped.
    void ReleaseMemTableMemory();
    bool IsConsolidated() const {
        return consolidation_done_.load(std::memory_order_relaxed);
    }

    void print_all_file_info() override;

    void static_edge_distribution();

    void get_superversion(SuperVersion& sv);

    void get_superversion();

    SequenceNumber_t get_sequence() const override;

    void debug() override;

    void PrintSSTable() override;

    void AwaitWrite();

    bool CheckState() const;
};

}  // namespace lsmgraph
#endif
