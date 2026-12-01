#include "core/bucket.h"
#include "core/cache/SSTDataManager.h"
#include "core/commonfunc.h"
#include <iostream>
#include <fstream>
#include <cstring>
#include <cassert>
#include <algorithm>
#include "bucket_merge.h"
#include "core/bucket_point_index.h"
#include "core/file_error.h"
#include <sstream>
#include <map>
#include <future>
#include <exception>
#include "utils.h"
#include "util/worker_pool.h"

DEFINE_uint32(bucket_count, 64,
              "Bucket count for dst-range partitioning of large-degree vertices");
DEFINE_uint32(bucket_delta_threshold, 4,
              "Delta count threshold to trigger per-bucket compaction");
DEFINE_uint32(bucket_compaction_interval_ms, 5000,
              "Background compaction check interval in milliseconds");
DEFINE_uint32(bucket_buffer_capacity, 300000,
              "Per-bucket in-memory buffer capacity (edge count)");
DEFINE_uint32(bucket_compaction_threads, 4,
              "Maximum number of buckets compacted in parallel");
DEFINE_uint32(bucket_compaction_memory_mib, 64,
              "Shared scratch memory in MiB for a round of bucket compactions");
DEFINE_bool(bucket_read_compaction, false,
            "Also compact a bucket once fragmented large-vertex reads have "
            "paid, in merge work, bucket_read_compaction_ratio x its edges");
DEFINE_double(bucket_read_compaction_ratio, 1.0,
              "Read-driven trigger: accumulated merged edges / stored edges");
DEFINE_bool(bucket_parts, false,
            "Split each bucket's disk files into source-range parts; flushes append "
            "per-part deltas and each part merges by its own size and chain length");
DEFINE_uint64(bucket_part_max_kib, 512 * 1024,
              "Part size (base + deltas, bodies + properties) above which a major "
              "merge splits the part into pieces of about half this size");
DEFINE_uint64(bucket_part_min_kib, 64 * 1024,
              "Smallest base for which a skewed write inflow splits a part");
DEFINE_uint64(bucket_init_base_kib, 8 * 1024,
              "Delta bytes that create a part's first base");
DEFINE_double(bucket_major_ratio, 1.0,
              "Merge a part's deltas into its base once delta bytes reach this "
              "ratio of the base bytes");
DEFINE_double(bucket_forced_major_ratio, 0.25,
              "When the chain is at bucket_part_max_deltas, prefer a major merge "
              "over a delta-only merge once delta bytes reach this ratio of the base");
DEFINE_uint32(bucket_tier_fanout, 4,
              "Delta-only merge of this many consecutive same-tier deltas");
DEFINE_uint32(bucket_part_max_deltas, 12,
              "Longest delta chain a part keeps before it must merge");
DEFINE_double(bucket_heat_skew, 0.8,
              "Split a part at its base median when at least this fraction of its "
              "pending inflow falls on one side (0 disables heat splits)");
DEFINE_bool(bucket_read_prefetch, false,
            "Before reading a large vertex, hint every on-disk fragment of it at once "
            "(MADV_WILLNEED), so a cold read waits for one batch instead of one page "
            "fault per fragment");
DEFINE_uint64(bucket_read_prefetch_min_kib, 32,
              "Smallest total fragment size (edge bodies) of a vertex that is prefetched");

namespace lsmgraph {

namespace {

// Upper bound on background flush tasks in flight. When exceeded, a full
// bucket falls back to a synchronous flush so the worker pool can never be
// the reason in-memory buffer usage grows without bound.
constexpr int kMaxPendingFlushes = 128;

// Register a bucket SST with the mmap-backed SSTDataManager so that reads
// (get_edge / get_edges / iterators) can serve from mapped memory instead of
// per-query file I/O. Bucket files keep their custom header-first layout; the
// readers already compute body offsets as HEADER_SIZE.
void RegisterBucketSST(SSTDataManager& sstdata_manager, SSTableCache* cache) {
    if (cache == nullptr) return;
    sstdata_manager.put_data(
        static_cast<FileId_t>(cache->header.timeStamp),
        cache->header.size,
        reinterpret_cast<uintptr_t>(cache),
        /*bucket_file=*/true);
}

// Load a Bucket SST written by WriteBufferToSST.
// Layout: [Header][EdgeBody...][Index...] (Header at the START, unlike regular
// LSMGraph SSTs whose Header lives at the END of the file).
SSTableCache* LoadBucketSSTFile(const std::string& path,
                                SSTDataManager& sstdata_manager) {
    std::ifstream file(path, std::ios::binary);
    if (!file) return nullptr;

    Header h;
    file.read(reinterpret_cast<char*>(&h), sizeof(Header));
    if (!file || h.index_size == 0 || h.size == 0) return nullptr;

    uint64_t index_offset = HEADER_SIZE
                            + h.size * sizeof(EdgeBody_t);
    file.seekg(static_cast<std::streamoff>(index_offset), std::ios::beg);

    auto cache = std::make_unique<SSTableCache>(sstdata_manager);
    cache->path = path;
    cache->header = h;
    // Bucket SST reads are index + binary search; no bloom filter is needed.
    cache->indexes.resize(h.index_size);
    static_assert(sizeof(Index) == sizeof(VertexId_t) + sizeof(EdgeOffset_t));
    if (!file.read(reinterpret_cast<char*>(cache->indexes.data()), h.index_size * sizeof(Index)))
        return nullptr;
    if (FLAGS_point_bucket_fences)
        cache->bucket_point_samples = bucket_point::Read(file, h.size - 1);
    file.close();
    RegisterBucketSST(sstdata_manager, cache.get());
    return cache.release();
}

// Bucket SSTs are owned exclusively by Buckets and never registered with
// SSTDataManager, so SSTableCache::Unref() must not be used (it would call
// del_data + remove files via FLAGS_mmap_path). Delete file + object directly.
void ReleaseBucketSST(SSTableCache* sst) {
    if (sst == nullptr) return;
    // Drop the mmap cache entry (munmap) before deleting the file/object.
    // Bucket SSTs are registered by RegisterBucketSST; guard in case a legacy
    // file was never registered.
    try {
        sst->sstdata_manager_.del_data(
            static_cast<FileId_t>(sst->header.timeStamp));
    } catch (...) {}
    if (!sst->path.empty()) {
        utils::rmfile(sst->path.c_str());
        utils::rmfile((sst->path + "_p").c_str());
    }
    delete sst;
}

constexpr uint64_t kBucketSSTRetired = uint64_t{1} << 63;

// Callers hold storage_mu_ (shared): a retire needs it exclusively, so a pin
// never lands on a retired file.
void PinBucketSST(SSTableCache* sst) {
    sst->bucket_pins.fetch_add(1, std::memory_order_relaxed);
}

// Called under storage_mu_ (exclusive) after the file left base_/deltas_.
void RetireBucketSST(SSTableCache* sst) {
    if (sst->bucket_pins.fetch_or(kBucketSSTRetired, std::memory_order_acq_rel) == 0)
        ReleaseBucketSST(sst);
}

// Unpins a captured file list when the reading scope ends.
struct UnpinOnExit {
    const std::vector<SSTableCache*>& ssts;
    ~UnpinOnExit() { UnpinBucketSSTs(ssts); }
};

template<class Visit>
void VisitMemberBuckets(const std::vector<uint64_t>& words, size_t count, Visit visit) {
    for (size_t w = 0; w < words.size(); ++w) {
        uint64_t bits = words[w];
        while (bits != 0) {
            const size_t i = w * 64 + static_cast<size_t>(__builtin_ctzll(bits));
            bits &= bits - 1;
            if (i < count) visit(i);
        }
    }
}

// Source indexes are in memory. Collect spans in on-disk source order so the
// hints themselves never read bodies or property offsets to plan more I/O.
void PrefetchBucketFile(SSTableCache& sst, const std::vector<VertexId_t>& sources,
                        const std::vector<size_t>& members, size_t gap_bytes,
                        std::vector<uint8_t>& matched, EdgePrefetchStats& requested) {
    auto* data = sst.sstdata_manager_.find_data(sst.header.timeStamp);
    if (data == nullptr) return;
    char* base = data->GetEdgeData();
    if (base == nullptr || base == MAP_FAILED) return;

    static const size_t page = static_cast<size_t>(getpagesize());
    const size_t max_request = std::max<size_t>(1u << 20, page);
    size_t begin = 0, end = 0;
    const auto issue = [&] {
        while (begin < end) {
            const size_t length = std::min(end - begin, max_request);
            if (madvise(base + begin, length, MADV_WILLNEED) == 0) {
                ++requested.ranges;
                requested.bytes += length;
            }
            begin += length;
        }
    };

    for (const size_t i : members) {
        const VertexId_t src = sources[i];
        if (src < sst.header.minKey || src > sst.header.maxKey) continue;
        const int pos = sst.get(src);
        if (pos < 0 || static_cast<size_t>(pos) + 1 >= sst.indexes.size()) continue;
        const size_t offset = sst.indexes[pos].offset;
        const size_t next = sst.indexes[pos + 1].offset;
        // The bucket iterator also reads bodies[edge_count] for its trailing
        // property offset. In the last fragment this is the sentinel body.
        const size_t stop = sizeof(Header) + next + sizeof(EdgeBody_t);
        if (next <= offset || stop > data->GetEdgeMappingSize()) continue;
        matched[i] = 1;
        const size_t lo = (sizeof(Header) + offset) / page * page;
        const size_t hi = (stop + page - 1) / page * page;
        if (end == 0 || (lo > end && lo - end > gap_bytes)) {
            issue();
            begin = lo;
        }
        end = std::max(end, hi);
    }
    issue();
}

}  // namespace

void UnpinBucketSSTs(const std::vector<SSTableCache*>& ssts) {
    for (SSTableCache* sst : ssts) {
        if (sst->bucket_pins.fetch_sub(1, std::memory_order_acq_rel) ==
            (kBucketSSTRetired | 1))
            ReleaseBucketSST(sst);
    }
}

// ===================================================================
//  Bucket implementation
// ===================================================================

Bucket::Bucket(VertexId_t dst_start, VertexId_t dst_end,
               livegraph::Futex* vertex_futexes)
    : dst_start_(dst_start),
      dst_end_(dst_end),
      vertex_adjs_(NULLPOINTER),
      vertex_futexes_(vertex_futexes),
      parts_mode_(FLAGS_bucket_parts) {
    buffer_capacity_ = FLAGS_bucket_buffer_capacity;
    if (parts_mode_) parts_.emplace_back();
    // The per-src NeighBors arena is allocated lazily on the first write
    // (EnsureArena), so a bucket that never receives edges costs ~0 memory.
}

void Bucket::EnsureArena() {
  // Lock-free publish of the lazily created arena. Multiple write threads can
  // first-touch the same bucket at the same time; the CAS guarantees exactly
  // one arena is published and every thread afterwards uses that single
  // arena. Without this, a second thread's assignment deleted the first
  // thread's arena while vertex_adjs_ still pointed into its slots (slots are
  // then either freed or reused by the next arena at the same addresses ->
  // two srcs sharing one slot / SkipList::put_edge on freed memory).
  if (edge_arena_.load(std::memory_order_acquire) == nullptr) {
    Arena<NeighBors>* arena = new Arena<NeighBors>(buffer_capacity_);
    Arena<NeighBors>* expected = nullptr;
    if (!edge_arena_.compare_exchange_strong(expected, arena)) {
      // Lost the race: another thread already published its arena. Free our
      // own (never published, never used) allocation.
      delete arena;
    }
  }
}

bool Bucket::PutEdge(VertexId_t src, VertexId_t dst,
                     const EdgeProperty_t& prop,
                     SequenceNumber_t seq, Marker_t marker) {
    // Fast path: the src already has an adjacency list in this bucket, so no
    // arena slot is needed. Only the per-src futex serializes writers to the
    // same src; writers to different srcs proceed fully in parallel. buffer_mu_
    // is taken shared purely as the flush gate (exclusive only during the
    // quick buffer swap, never during disk I/O).
    {
        // When the bucket is full and a flush is mid-swap, yield so the
        // exclusive swap is never starved by continuous shared-lock writers.
        // The wait ends as soon as the swap recycles the arena (edge_count_
        // drops), never at the end of the flush's disk I/O.
        while (flushing_.load(std::memory_order_relaxed)
               && edge_count_.load(std::memory_order_relaxed)
                      >= buffer_capacity_) {
            std::this_thread::yield();
        }
        std::shared_lock<std::shared_mutex> lock(buffer_mu_);
        vertex_futexes_[src].lock();
        uintptr_t ptr = NULLPOINTER;
        if (vertex_adjs_.find(src, ptr) && ptr != NULLPOINTER) {
            NeighBors* nb = reinterpret_cast<NeighBors*>(ptr);
            nb->put_edge(dst, seq, marker, prop);
            vertex_futexes_[src].unlock();
            edge_count_.fetch_add(1, std::memory_order_relaxed);
            return false;
        }
        vertex_futexes_[src].unlock();
    }

    // First edge for this src in the current buffer: allocate an arena slot.
    // Serialize with other new-src allocations so the arena capacity is never
    // overrun, and if the arena is full wait for a background flush's buffer
    // swap (the swap resets the arena before its disk I/O, so this wait is
    // short and never involves disk).
    while (true) {
        // Same anti-starvation gate as the fast path: while a flush swap is
        // pending on a full buffer, yield BEFORE taking the shared lock so
        // the exclusive swap is never starved by continuous slow-path
        // (brand-new src) shared-lock acquisitions. Linux's default
        // pthread_rwlock is reader-preferring; without this gate an
        // all-new-src write burst can starve the flusher forever.
        while (flushing_.load(std::memory_order_relaxed)
               && edge_count_.load(std::memory_order_relaxed)
                      >= buffer_capacity_) {
            std::this_thread::yield();
        }
        std::shared_lock<std::shared_mutex> lock(buffer_mu_);
        vertex_futexes_[src].lock();
        uintptr_t ptr = NULLPOINTER;
        if (vertex_adjs_.find(src, ptr) && ptr != NULLPOINTER) {
            // Another writer created the src's adjacency list while we were
            // waiting; just append (double-checked).
            NeighBors* nb = reinterpret_cast<NeighBors*>(ptr);
            nb->put_edge(dst, seq, marker, prop);
            vertex_futexes_[src].unlock();
            edge_count_.fetch_add(1, std::memory_order_relaxed);
            return false;
        }
        // Arena allocation is lock-free (CAS inside Arena::GetAnElement), so
        // no slot_mu_ is needed: holding futex(src) makes a same-src
        // collision impossible, and different srcs map to different keys in
        // the lock-free ConcurrentHashMap. Returns nullptr when the fixed
        // arena is full (buffer about to flush); retry below.
        EnsureArena();
        NeighBors* nb =
            edge_arena_.load(std::memory_order_acquire)->GetAnElement();
        if (nb != nullptr) {
            bool inserted = vertex_adjs_.insert(
                src, reinterpret_cast<uintptr_t>(nb));
            assert(inserted);
            nb->put_edge(dst, seq, marker, prop);
            vertex_futexes_[src].unlock();
            edge_count_.fetch_add(1, std::memory_order_relaxed);
            return true;
        }
        vertex_futexes_[src].unlock();
        // Arena full: release everything and wait for the flush's swap.
        std::this_thread::yield();
    }
}

bool Bucket::HasSrc(VertexId_t src) const {
    {
        std::shared_lock<std::shared_mutex> lock(src_set_mu_);
        if (src_set_.count(src) > 0) return true;
    }
    // src_set_ is rebuilt on flush, so a src written since the last flush may
    // not be in it yet; fall back to the in-memory per-src map.
    uintptr_t ptr = NULLPOINTER;
    return vertex_adjs_.find(src, ptr) && ptr != NULLPOINTER;
}

void Bucket::AddSrc(VertexId_t src) {
    std::unique_lock<std::shared_mutex> lock(src_set_mu_);
    src_set_.insert(src);
}

size_t Bucket::GetDeltaCount() const {
    std::shared_lock<std::shared_mutex> lock(storage_mu_);
    if (parts_mode_) {
        size_t total = 0;
        for (const Part& p : parts_) total += p.deltas.size();
        return total;
    }
    return deltas_.size();
}

bool Bucket::NeedsCompaction(size_t threshold) const {
    std::shared_lock<std::shared_mutex> lock(storage_mu_);
    return base_ != nullptr && deltas_.size() >= threshold;
}

bool Bucket::NeedsReadDrivenCompaction(double ratio) const {
    std::shared_lock<std::shared_mutex> lock(storage_mu_);
    if (base_ == nullptr || deltas_.empty()) return false;
    uint64_t stored_edges = base_->header.size;
    for (const SSTableCache* d : deltas_) stored_edges += d->header.size;
    return static_cast<double>(
               read_merge_debt_.load(std::memory_order_relaxed)) >=
           ratio * static_cast<double>(stored_edges);
}

std::vector<SSTableCache*>& Bucket::GetAllSSTsFast(
    std::vector<SSTableCache*>& out, bool pin) const {
    out.clear();
    std::shared_lock<std::shared_mutex> lock(storage_mu_);
    if (parts_mode_) {
        const FrozenInputs* last_frozen = nullptr;
        for (const Part& p : parts_) {
            // Siblings of one split share their frozen inputs (adjacent parts).
            if (p.frozen && p.frozen.get() != last_frozen) {
                last_frozen = p.frozen.get();
                out.insert(out.end(), p.frozen->files.begin(), p.frozen->files.end());
            }
            if (!p.frozen && p.base) out.push_back(p.base);
            out.insert(out.end(), p.deltas.begin(), p.deltas.end());
        }
        if (pin) for (SSTableCache* sst : out) PinBucketSST(sst);
        return out;
    }
    if (base_) out.push_back(base_);
    out.insert(out.end(), deltas_.begin(), deltas_.end());
    if (pin) for (SSTableCache* sst : out) PinBucketSST(sst);
    return out;
}

std::vector<SSTableCache*>& Bucket::GetAllSSTsReverseFast(
    std::vector<SSTableCache*>& out, bool pin) const {
    if (parts_mode_) {
        // Parts hold disjoint sources, so only the order inside a part matters
        // and reversing the whole list keeps every part newest first.
        GetAllSSTsFast(out, pin);
        std::reverse(out.begin(), out.end());
        return out;
    }
    out.clear();
    std::shared_lock<std::shared_mutex> lock(storage_mu_);
    for (auto it = deltas_.rbegin(); it != deltas_.rend(); ++it)
        out.push_back(*it);
    if (base_) out.push_back(base_);
    if (pin) for (SSTableCache* sst : out) PinBucketSST(sst);
    return out;
}

std::vector<SSTableCache*>& Bucket::GetSSTsForSrc(
    VertexId_t src, std::vector<SSTableCache*>& out, bool pin,
    bool newest_first) const {
    if (!parts_mode_) {
        return newest_first ? GetAllSSTsReverseFast(out, pin) : GetAllSSTsFast(out, pin);
    }
    out.clear();
    std::shared_lock<std::shared_mutex> lock(storage_mu_);
    AppendPartFiles(parts_[PartIndex(src)], out);
    if (newest_first) std::reverse(out.begin(), out.end());
    if (pin) for (SSTableCache* sst : out) PinBucketSST(sst);
    return out;
}

void Bucket::GetPartFiles(std::vector<PartFiles>& out,
                          std::vector<SSTableCache*>& pinned) const {
    out.clear();
    std::shared_lock<std::shared_mutex> lock(storage_mu_);
    for (size_t i = 0; i < parts_.size(); ++i) {
        PartFiles& pf = out.emplace_back();
        pf.lo = parts_[i].lo;
        pf.hi = PartEnd(i);
        AppendPartFiles(parts_[i], pf.files);
        for (SSTableCache* sst : pf.files) {
            // A frozen file listed by several siblings is pinned per listing.
            PinBucketSST(sst);
            pinned.push_back(sst);
        }
    }
}

size_t Bucket::PartIndex(VertexId_t src) const {
    auto it = std::upper_bound(parts_.begin(), parts_.end(), src,
                               [](VertexId_t s, const Part& p) { return s < p.lo; });
    return it == parts_.begin() ? 0 : static_cast<size_t>(it - parts_.begin()) - 1;
}

VertexId_t Bucket::PartEnd(size_t i) const {
    return i + 1 < parts_.size() ? parts_[i + 1].lo
                                 : std::numeric_limits<VertexId_t>::max();
}

void Bucket::AppendPartFiles(const Part& p, std::vector<SSTableCache*>& out) const {
    if (p.frozen) {
        out.insert(out.end(), p.frozen->files.begin(), p.frozen->files.end());
    } else if (p.base) {
        out.push_back(p.base);
    }
    out.insert(out.end(), p.deltas.begin(), p.deltas.end());
}

size_t Bucket::MaxPartChain() const {
    std::shared_lock<std::shared_mutex> lock(storage_mu_);
    size_t longest = 0;
    for (const Part& p : parts_) longest = std::max(longest, p.deltas.size());
    return longest;
}

void Bucket::NotePartChain(const Part& p) {
    const size_t chain = p.deltas.size() + (p.frozen ? p.frozen->files.size() : 0);
    size_t previous = max_delta_count_.load(std::memory_order_relaxed);
    while (previous < chain &&
           !max_delta_count_.compare_exchange_weak(previous, chain,
                                                   std::memory_order_relaxed,
                                                   std::memory_order_relaxed)) {
    }
}

// ===== Write in-memory buffer to an SST file =====
void Bucket::WriteBufferToSST(const std::string& dir, uint64_t fid,
                               SSTDataManager& sstdata_manager,
                               SSTableCache*& out_cache,
                               std::unordered_map<VertexId_t,
                                   std::vector<Edge>>& buffer) {
    // Collect and sort edges by src, then by dst
    std::vector<std::pair<VertexId_t, std::vector<Edge>>> sorted_vertices;
    for (auto& kv : buffer) {
        if (!kv.second.empty()) {
            sorted_vertices.emplace_back(kv.first, kv.second);
        }
    }

    if (sorted_vertices.empty()) {
        out_cache = nullptr;
        return;
    }

    std::sort(sorted_vertices.begin(), sorted_vertices.end(),
              [](const auto& a, const auto& b) { return a.first < b.first; });

    for (auto& sv : sorted_vertices) {
        std::sort(sv.second.begin(), sv.second.end(),
                  [](const Edge& a, const Edge& b) {
                      if (a.destination() != b.destination())
                          return a.destination() < b.destination();
                      return a.sequence() > b.sequence();
                  });
    }

    WriteSortedToSST(dir, fid, sstdata_manager, out_cache, sorted_vertices, 0,
                     sorted_vertices.size());
}

// Writes the sources sorted[begin, end) (each sorted by dst, newest first).
void Bucket::WriteSortedToSST(const std::string& dir, uint64_t fid,
                              SSTDataManager& sstdata_manager,
                              SSTableCache*& out_cache, SortedSources& all,
                              size_t begin, size_t end) {
    if (begin >= end) {
        out_cache = nullptr;
        return;
    }
    const auto first = all.begin() + static_cast<std::ptrdiff_t>(begin);
    const size_t vertex_count = end - begin;
    auto sorted_vertex = [&](size_t vi) -> auto& { return first[static_cast<std::ptrdiff_t>(vi)]; };
    size_t total_edges = 0;
    size_t property_size_sum = 0;
    for (size_t vi = 0; vi < vertex_count; ++vi) {
        auto& sv = sorted_vertex(vi);
        total_edges += sv.second.size();
        for (auto& e : sv.second) {
            property_size_sum += e.property().size();
        }
    }

    // Allocate SST cache
    SSTableCache* cache = new SSTableCache(sstdata_manager);
    cache->path = dir + "/" + std::to_string(fid) + ".sst";
    // No bloom filters for bucket SSTs (see LoadBucketSSTFile).
    cache->header.timeStamp = fid;
    cache->header.size = total_edges + 1;
    cache->header.index_size = vertex_count + 1;
    cache->header.minKey = sorted_vertex(0).first;
    cache->header.maxKey = sorted_vertex(vertex_count - 1).first;

    uint64_t real_efile_size = HEADER_SIZE
                               + sizeof(EdgeBody_t) * (total_edges + 1)
                               + (vertex_count + 1) * (sizeof(VertexId_t) + sizeof(EdgeOffset_t));

    char* efile_buffer = new char[real_efile_size];
    char* pfile_buffer = new char[property_size_sum];

    cache->indexes.resize(vertex_count + 1);  // +1 for sentinel
    const bool point_fences = FLAGS_point_bucket_fences;
    if (point_fences) cache->bucket_point_samples.reserve(bucket_point::samples(total_edges));

    char* body_ptr = efile_buffer;
    char* prop_ptr = pfile_buffer;
    EdgeOffset_t prop_offset = 0;

    for (size_t vi = 0; vi < vertex_count; ++vi) {
        VertexId_t src_id = sorted_vertex(vi).first;
        auto& edges = sorted_vertex(vi).second;

        EdgeOffset_t body_offset =
            static_cast<EdgeOffset_t>(body_ptr - efile_buffer);
        cache->indexes[vi].key = src_id;
        cache->indexes[vi].offset = body_offset;

        for (auto& be : edges) {
            EdgeBody_t body(be.destination(), be.sequence(), prop_offset,
                            be.marker());
            if (point_fences && ((body_ptr - efile_buffer) / sizeof(EdgeBody_t)) % bucket_point::stride == 0)
                cache->bucket_point_samples.push_back(body.get_dst());
            *(EdgeBody_t*)body_ptr = body;
            body_ptr += sizeof(EdgeBody_t);

            if (!be.property().empty()) {
                memcpy(prop_ptr, be.property().data(), be.property().size());
                prop_ptr += be.property().size();
                prop_offset += be.property().size();
            }
        }
    }
    // Sentinel entry in cache->indexes
    cache->indexes[vertex_count].key = std::numeric_limits<VertexId_t>::max();
    cache->indexes[vertex_count].offset = static_cast<EdgeOffset_t>(total_edges * sizeof(EdgeBody_t));

    // Sentinel EdgeBody. Its prop_pointer is the total property size so that
    // the last edge's property length can be derived as
    // sentinel.prop_pointer - last.prop_pointer. The body stores 48-bit
    // destinations: INVALID_VERTEX_ID is the largest one, and the bits a
    // release build stored for the former 64-bit max (set_dst asserts).
    EdgeBody_t tail(INVALID_VERTEX_ID, 0,
                    static_cast<EdgePropertyOffset_t>(property_size_sum), 0);
    *(EdgeBody_t*)body_ptr = tail;

    // Write index section
    char* index_ptr = efile_buffer + sizeof(EdgeBody_t) * (total_edges + 1);
    for (size_t vi = 0; vi < vertex_count; ++vi) {
        *(VertexId_t*)index_ptr = sorted_vertex(vi).first;
        index_ptr += sizeof(VertexId_t);
        *(EdgeOffset_t*)index_ptr = cache->indexes[vi].offset;
        index_ptr += sizeof(EdgeOffset_t);
    }
    // Sentinel index
    *(VertexId_t*)index_ptr = std::numeric_limits<VertexId_t>::max();
    index_ptr += sizeof(VertexId_t);
    *(EdgeOffset_t*)index_ptr =
        static_cast<EdgeOffset_t>(total_edges * sizeof(EdgeBody_t));

    // Write file
    size_t header_size = sizeof(Header);
    Header raw_header = cache->header;
    {
        errno = 0;
        std::ofstream efile(cache->path, std::ios::binary | std::ios::out);
        if (!efile) ThrowFileError("create bucket SST", cache->path, errno ? errno : EIO);
        efile.write(reinterpret_cast<const char*>(&raw_header), header_size);
        efile.write(efile_buffer, real_efile_size - header_size);
        if (point_fences) {
            const bucket_point::Header h{bucket_point::signature,cache->bucket_point_samples.size()};
            efile.write(reinterpret_cast<const char*>(&h),sizeof(h));
            efile.write(reinterpret_cast<const char*>(cache->bucket_point_samples.data()),h.count*sizeof(VertexId_t));
        }
        errno = 0;
        efile.close();
        if (!efile) ThrowFileError("write bucket SST", cache->path, errno ? errno : EIO);
    }
    {
        std::string prop_path = dir + "/" + std::to_string(fid) + ".sst_p";
        errno = 0;
        std::ofstream pfile(prop_path, std::ios::binary | std::ios::out);
        if (!pfile) ThrowFileError("create bucket SST property file", prop_path, errno ? errno : EIO);
        pfile.write(pfile_buffer, property_size_sum);
        errno = 0;
        pfile.close();
        if (!pfile) ThrowFileError("write bucket SST property file", prop_path, errno ? errno : EIO);
    }

    delete[] efile_buffer;
    delete[] pfile_buffer;

    // Bucket SSTs use a custom header-first format (unlike regular LSMGraph
    // SSTs whose header lives at the end), but they are registered with the
    // mmap-backed SSTDataManager anyway: readers compute body offsets as
    // HEADER_SIZE, and compaction never touches these
    // files (they are not in fileMetaCache).
    RegisterBucketSST(sstdata_manager, cache);
    out_cache = cache;
    if (maintenance_io_) maintenance_io_->bucket_flush.Complete(0, SSTPairBytes(cache->path));
}

void Bucket::BuildPageIndex(SSTableCache* sst) {
    if (!sst || sst->indexes.empty()) return;

    std::unique_lock<std::shared_mutex> lock(page_index_mu_);
    page_index_.clear();

    constexpr EdgeOffset_t kPageSize = 4096;
    EdgeOffset_t total_body_size = sst->indexes.back().offset;

    size_t num_pages = (total_body_size + kPageSize - 1) / kPageSize;
    if (num_pages == 0) num_pages = 1;

    for (size_t p = 0; p < num_pages; ++p) {
        EdgeOffset_t page_start = static_cast<EdgeOffset_t>(p * kPageSize);
        auto it = std::upper_bound(
            sst->indexes.begin(), sst->indexes.end(), page_start,
            [](EdgeOffset_t val, const Index& idx) {
                return val < idx.offset;
            });
        if (it == sst->indexes.begin()) {
            VertexId_t first_key = sst->indexes[0].key;
            page_index_.emplace_back(first_key, page_start);
        } else {
            --it;
            VertexId_t it_key = it->key;
            EdgeOffset_t it_off = it->offset;
            page_index_.emplace_back(it_key, it_off);
        }
    }
}

// ===== Flush in-memory buffer to a delta SST =====
void Bucket::Flush(const std::string& dir, uint64_t& current_time,
                   std::vector<SSTableCache*>* level_0_cache,
                   SSTDataManager& sstdata_manager) {
    if (flushing_.exchange(true)) {
        return;  // another thread is already flushing this bucket
    }
    uint64_t fid = __sync_fetch_and_add(&current_time, 1);
    SSTableCache* new_sst = nullptr;

    // Atomically take the whole buffer so that edges appended by concurrent
    // PutEdge calls between the snapshot and the clear cannot be lost.
    auto snapshot = std::make_shared<std::unordered_map<
        VertexId_t, std::vector<Edge>>>();
    {
        std::unique_lock<std::shared_mutex> lock(buffer_mu_);
        for (auto it = vertex_adjs_.begin(); it != vertex_adjs_.end(); ++it) {
            VertexId_t src = it->first;
            NeighBors* nb = reinterpret_cast<NeighBors*>(it->second);
            std::vector<Edge> edges;
            edges.reserve(nb->getEdgeNum());
            NeighBors::MemEdgeIterator eit(nb);
            for (; eit.valid(); eit.next()) {
                edges.emplace_back(eit.key());
            }
            if (!edges.empty()) {
                (*snapshot)[src] = std::move(edges);
            }
        }
        // Rebuild src_set_ from the flushed buffer (union: disk data from
        // previous flushes remains valid and is never removed).
        {
            std::unique_lock<std::shared_mutex> sl(src_set_mu_);
            for (auto& kv : *snapshot) {
                src_set_.insert(kv.first);
            }
        }
        if (!snapshot->empty()) {
            std::unique_lock<std::shared_mutex> snapshot_lock(
                flushing_snapshots_mu_);
            flushing_snapshots_.push_back(snapshot);
        }
        vertex_adjs_.clear();
        Arena<NeighBors>* arena =
            edge_arena_.load(std::memory_order_acquire);
        if (arena != nullptr) {
          arena->Reset();
        }
        edge_count_.store(0, std::memory_order_relaxed);
    }
    // Swap complete: writers may resume (the arena is recycled). Releasing the
    // flush gate here lets a new flush cycle for a refilled buffer overlap
    // this one's disk I/O; that is safe because each flush owns its own
    // snapshot and SSTs are attached under storage_mu_ after writing.
    flushing_.store(false);

    if (parts_mode_) {
        FlushParts(dir, fid, current_time, sstdata_manager, *snapshot);
    } else {
        WriteBufferToSST(dir, fid, sstdata_manager, new_sst, *snapshot);
    }

    if (new_sst != nullptr) {
        {
            std::unique_lock<std::shared_mutex> lock(storage_mu_);
            if (base_ == nullptr) {
                base_ = new_sst;
            } else {
                deltas_.push_back(new_sst);
                const size_t delta_count = deltas_.size();
                size_t previous_max =
                    max_delta_count_.load(std::memory_order_relaxed);
                while (previous_max < delta_count &&
                       !max_delta_count_.compare_exchange_weak(
                           previous_max, delta_count,
                           std::memory_order_relaxed,
                           std::memory_order_relaxed)) {
                }
            }
        }
        // [FIX] BucketManager SSTs are managed exclusively by BucketManager,
        // not added to fileMetaCache[0] to avoid format clash with regular SST reads.
        // if (level_0_cache) { level_0_cache->push_back(new_sst); }
    }

    // Publish storage before withdrawing the immutable snapshot. A reader
    // that overlaps this hand-off observes at least one representation (and
    // may safely observe both because GetEdges deduplicates by sequence).
    if (!snapshot->empty()) {
        std::unique_lock<std::shared_mutex> snapshot_lock(
            flushing_snapshots_mu_);
        auto found = std::find(flushing_snapshots_.begin(),
                               flushing_snapshots_.end(), snapshot);
        if (found != flushing_snapshots_.end()) {
            flushing_snapshots_.erase(found);
        }
    }

}

// Cuts the sorted buffer at the current part boundaries and appends one
// delta per touched part. layout_mu_ (shared) keeps the boundaries fixed from
// the cut until the deltas are attached, so each file lies inside one part.
void Bucket::FlushParts(const std::string& dir, uint64_t first_fid,
                        uint64_t& current_time, SSTDataManager& sstdata_manager,
                        const std::unordered_map<VertexId_t, std::vector<Edge>>& buffer) {
    SortedSources sorted;
    sorted.reserve(buffer.size());
    for (const auto& kv : buffer) {
        if (!kv.second.empty()) sorted.emplace_back(kv.first, kv.second);
    }
    if (sorted.empty()) return;
    std::sort(sorted.begin(), sorted.end(),
              [](const auto& a, const auto& b) { return a.first < b.first; });
    for (auto& sv : sorted) {
        std::sort(sv.second.begin(), sv.second.end(), [](const Edge& a, const Edge& b) {
            if (a.destination() != b.destination()) return a.destination() < b.destination();
            return a.sequence() > b.sequence();
        });
    }

    std::shared_lock<std::shared_mutex> layout(layout_mu_);
    std::vector<VertexId_t> los;
    {
        std::shared_lock<std::shared_mutex> lock(storage_mu_);
        los.reserve(parts_.size());
        for (const Part& p : parts_) los.push_back(p.lo);
    }
    struct Made { VertexId_t lo; SSTableCache* sst; uint64_t bytes; };
    std::vector<Made> made;
    bool first = true;
    for (size_t begin = 0; begin < sorted.size();) {
        const size_t pi =
            static_cast<size_t>(std::upper_bound(los.begin(), los.end(), sorted[begin].first) -
                                los.begin()) - 1;
        const VertexId_t hi =
            pi + 1 < los.size() ? los[pi + 1] : std::numeric_limits<VertexId_t>::max();
        size_t end = begin;
        while (end < sorted.size() && sorted[end].first < hi) ++end;
        const uint64_t fid = first ? first_fid : __sync_fetch_and_add(&current_time, 1);
        first = false;
        SSTableCache* sst = nullptr;
        WriteSortedToSST(dir, fid, sstdata_manager, sst, sorted, begin, end);
        if (sst != nullptr) made.push_back({los[pi], sst, SSTPairBytes(sst->path)});
        begin = end;
    }
    std::unique_lock<std::shared_mutex> lock(storage_mu_);
    for (const Made& m : made) {
        Part& p = parts_[PartIndex(m.lo)];
        p.deltas.push_back(m.sst);
        p.delta_bytes.push_back(m.bytes);
        p.tiers.push_back(0);
        NotePartChain(p);
    }
}

// ===== Read edges for a src from this bucket =====
void Bucket::GetEdges(VertexId_t src, std::vector<Edge>& edges,
                       SSTDataManager& sstdata_manager,
                       std::unordered_map<std::string, std::ifstream*>& file_cache) {
    // Buffer + flushing snapshots + base + delta chain may all contain the same
    // dst; keep the newest sequence per dst and append sorted by dst. Every
    // source is a dst-sorted run (in-memory runs are sorted here, SST runs are
    // sorted on disk), so a k-way merge does this with one Edge copy per
    // surviving edge -- no per-read hash table, no extra sort of the result.
    // Runs are scanned in the order buffer, snapshots, base, deltas and a later
    // run replaces the pick only with a strictly newer sequence (as before).
    auto by_dst = [](const Edge& a, const Edge& b) {
        return a.destination() < b.destination();
    };
    std::vector<std::vector<Edge>> mem_runs;

    // 1. Read in-memory buffer first
    {
        std::shared_lock<std::shared_mutex> lock(buffer_mu_);
        uintptr_t ptr = NULLPOINTER;
        if (vertex_adjs_.find(src, ptr) && ptr != NULLPOINTER) {
            NeighBors* nb = reinterpret_cast<NeighBors*>(ptr);
            // Writers and readers of the same src share the per-src futex
            // (buffer_mu_ is only a flush gate now); this serializes appends
            // against the iteration below.
            std::vector<Edge> run;
            vertex_futexes_[src].lock();
            NeighBors::MemEdgeIterator it(nb);
            for (; it.valid(); it.next()) {
                run.emplace_back(it.key());
            }
            vertex_futexes_[src].unlock();
            if (!run.empty()) mem_runs.push_back(std::move(run));
        }
    }

    // 2. Read immutable buffers currently being written to SST.
    {
        std::shared_lock<std::shared_mutex> lock(flushing_snapshots_mu_);
        for (const auto& snapshot : flushing_snapshots_) {
            auto found = snapshot->find(src);
            if (found == snapshot->end() || found->second.empty()) continue;
            mem_runs.push_back(found->second);
        }
    }
    for (auto& run : mem_runs) {
        std::sort(run.begin(), run.end(), by_dst);
    }

    // 3. Read persistent SSTs (base first, deltas old -> new)
    thread_local std::vector<SSTableCache*> tl_sst_list;
    GetSSTsForSrc(src, tl_sst_list, true, false);
    UnpinOnExit unpin{tl_sst_list};

    // Thread-local file caches to avoid per-call open (OOM with many threads)
    thread_local std::unordered_map<std::string, std::unique_ptr<std::ifstream>> tl_fc;
    thread_local std::unordered_map<std::string, std::unique_ptr<std::ifstream>> tl_pfc;

    // One src's slice of an SST: zero-copy over the mmap cache, or owned
    // buffers on the file-I/O fallback. Reserved up front and filled in place
    // so pointers into the owned buffers stay valid.
    struct SstRun {
        const EdgeBody_t* bodies = nullptr;
        size_t count = 0;
        const char* prop_mem = nullptr;
        EdgePropertyOffset_t prop_start = 0;
        EdgePropertyOffset_t prop_end = 0;
        std::vector<EdgeBody_t> file_bodies;
        std::string file_props;
    };
    std::vector<SstRun> sst_runs;
    sst_runs.reserve(tl_sst_list.size());

    size_t src_fragments = 0;
    uint64_t src_edges = 0;
    for (SSTableCache* sst : tl_sst_list) {
        int pos = sst->get(src);
        if (pos < 0) continue;

        uint32_t offset = sst->indexes[pos].offset;
        uint32_t next_offset = sst->indexes[pos + 1].offset;
        size_t edge_count = (next_offset - offset) / sizeof(EdgeBody_t);
        if (edge_count == 0) continue;
        ++src_fragments;
        src_edges += edge_count;

        // Read the src's edge bodies plus one boundary body (next src's first
        // edge, or the file sentinel) used to derive property lengths.
        // Prefer the mmap-backed cache; fall back to file I/O.
        SstRun& run = sst_runs.emplace_back();
        const EdgeBody_t* bodies = nullptr;
        std::vector<EdgeBody_t>& file_bodies = run.file_bodies;
        std::string& file_props = run.file_props;

        SSTDataCache* data = nullptr;
        try {
            data = sstdata_manager.get_data(sst->header.timeStamp);
        } catch (...) {}
        if (data != nullptr &&
            (data->GetEdgeData() == reinterpret_cast<char*>(MAP_FAILED) ||
             data->GetPropertyData() == reinterpret_cast<char*>(MAP_FAILED))) {
            data = nullptr;  // mmap failed; fall back to file I/O
        }
        if (data != nullptr) {
            bodies = reinterpret_cast<const EdgeBody_t*>(
                data->GetEdgeData() + sizeof(Header)
                + offset);
        } else {
            file_bodies.assign(edge_count + 1, EdgeBody_t());
            std::ifstream* file = OpenFileCachedTL(tl_fc, sst->path);
            if (!file->is_open()) {
                sst_runs.pop_back();
                continue;
            }
            file->clear();
            file->seekg(offset + HEADER_SIZE, std::ios::beg);
            file->read(reinterpret_cast<char*>(file_bodies.data()),
                       (edge_count + 1) * sizeof(EdgeBody_t));
            bodies = file_bodies.data();

            EdgePropertyOffset_t p0 = bodies[0].get_prop_pointer();
            EdgePropertyOffset_t p1 = bodies[edge_count].get_prop_pointer();
            if (p1 > p0) {
                file_props.resize(p1 - p0);
                std::ifstream* pfile = OpenFileCachedTL(tl_pfc, sst->path + "_p");
                if (pfile->is_open()) {
                    pfile->clear();
                    pfile->seekg(p0, std::ios::beg);
                    pfile->read(&file_props[0], p1 - p0);
                }
            }
        }

        run.bodies = bodies;
        run.prop_start = bodies[0].get_prop_pointer();
        run.prop_end = bodies[edge_count].get_prop_pointer();
        if (data != nullptr) {
            // property offsets in EdgeBody are absolute within the .sst_p
            // file; anchor the slice base so (off - prop_start) maps correctly.
            run.prop_mem = data->GetPropertyData() + run.prop_start;
        } else {
            run.prop_mem = file_props.data();
        }
        // The file sentinel (dst == max) ends a run early.
        size_t count = 0;
        while (count < edge_count &&
               bodies[count].get_dst() != std::numeric_limits<VertexId_t>::max()) {
            ++count;
        }
        run.count = count;
    }
    if (FLAGS_bucket_read_compaction && src_fragments >= 2) {
        RecordFragmentedRead(src_edges);
    }

    // 4. k-way merge (k = runs in this bucket for src, typically 1-6).
    std::vector<size_t> mem_pos(mem_runs.size(), 0);
    std::vector<size_t> sst_pos(sst_runs.size(), 0);
    // No exact reserve here: BucketManager::GetEdges appends bucket by bucket,
    // and an exact reserve per bucket would reallocate the whole vector each
    // time instead of growing it geometrically.
    while (true) {
        bool any = false;
        VertexId_t dst = 0;
        for (size_t r = 0; r < mem_runs.size(); ++r) {
            if (mem_pos[r] == mem_runs[r].size()) continue;
            const VertexId_t d = mem_runs[r][mem_pos[r]].destination();
            if (!any || d < dst) dst = d;
            any = true;
        }
        for (size_t r = 0; r < sst_runs.size(); ++r) {
            if (sst_pos[r] == sst_runs[r].count) continue;
            const VertexId_t d = sst_runs[r].bodies[sst_pos[r]].get_dst();
            if (!any || d < dst) dst = d;
            any = true;
        }
        if (!any) break;

        // Pick the newest version of dst, consuming it from every run.
        const Edge* mem_pick = nullptr;
        const SstRun* sst_pick = nullptr;
        size_t sst_pick_index = 0;
        SequenceNumber_t pick_seq = 0;
        bool picked = false;
        for (size_t r = 0; r < mem_runs.size(); ++r) {
            const auto& run = mem_runs[r];
            for (size_t& i = mem_pos[r];
                 i < run.size() && run[i].destination() == dst; ++i) {
                if (!picked || run[i].sequence() > pick_seq) {
                    mem_pick = &run[i];
                    sst_pick = nullptr;
                    pick_seq = run[i].sequence();
                    picked = true;
                }
            }
        }
        for (size_t r = 0; r < sst_runs.size(); ++r) {
            const SstRun& run = sst_runs[r];
            for (size_t& i = sst_pos[r];
                 i < run.count && run.bodies[i].get_dst() == dst; ++i) {
                if (!picked || run.bodies[i].get_seq() > pick_seq) {
                    mem_pick = nullptr;
                    sst_pick = &run;
                    sst_pick_index = i;
                    pick_seq = run.bodies[i].get_seq();
                    picked = true;
                }
            }
        }

        if (mem_pick != nullptr) {
            edges.push_back(*mem_pick);
        } else {
            const EdgeBody_t& body = sst_pick->bodies[sst_pick_index];
            const EdgePropertyOffset_t off = body.get_prop_pointer();
            const EdgePropertyOffset_t nxt =
                sst_pick->bodies[sst_pick_index + 1].get_prop_pointer();
            std::string prop;
            if (nxt > off && off >= sst_pick->prop_start &&
                nxt <= sst_pick->prop_end) {
                prop.assign(sst_pick->prop_mem + (off - sst_pick->prop_start),
                            nxt - off);
            }
            edges.emplace_back(body.get_dst(), body.get_seq(),
                               body.get_marker(), std::move(prop));
        }
    }
}

// ===== Single-edge lookup with binary search =====
bool Bucket::GetEdge(VertexId_t src, VertexId_t dst, std::string* property,
                     SSTDataManager& sstdata_manager) {
    // 1. Check in-memory buffer
    {
        std::shared_lock<std::shared_mutex> lock(buffer_mu_);
        uintptr_t ptr = NULLPOINTER;
        if (vertex_adjs_.find(src, ptr) && ptr != NULLPOINTER) {
            NeighBors* nb = reinterpret_cast<NeighBors*>(ptr);
            // The newest version decides; a delete marker means not found.
            bool matched = false, deleted = false;
            SequenceNumber_t newest = 0;
            vertex_futexes_[src].lock();
            NeighBors::MemEdgeIterator it(nb);
            for (; it.valid(); it.next()) {
                if (it.dst_id() == dst && (!matched || it.sequence() > newest)) {
                    matched = true;
                    newest = it.sequence();
                    deleted = it.marker();
                    if (!deleted) *property = it.edge_data();
                }
            }
            vertex_futexes_[src].unlock();
            if (matched) return !deleted;
        }
    }


    // 2. Search immutable buffers currently being flushed (all newer than
    // any SST of this bucket).
    {
        std::shared_lock<std::shared_mutex> lock(flushing_snapshots_mu_);
        const Edge* newest = nullptr;
        for (const auto& snapshot : flushing_snapshots_) {
            auto found = snapshot->find(src);
            if (found == snapshot->end()) continue;
            for (const Edge& edge : found->second) {
                if (edge.destination() == dst &&
                    (newest == nullptr || edge.sequence() > newest->sequence()))
                    newest = &edge;
            }
        }
        if (newest != nullptr) {
            if (newest->marker()) return false;
            *property = newest->property();
            return true;
        }
    }

    // 3. Search persistent SSTs (deltas newest-first, base last)
    thread_local std::vector<SSTableCache*> tl_sst_list;
    GetSSTsForSrc(src, tl_sst_list, true, true);
    UnpinOnExit unpin{tl_sst_list};

    for (SSTableCache* sst : tl_sst_list) {
        int pos = sst->get(src);  // binary search SST index for src
        if (src == 49999) fprintf(stderr, "[DBG-BUCKET-49999] dst=%lu sst->get(%lu)=%d\n", (unsigned long)dst, (unsigned long)src, pos);
        if (pos < 0) continue;

        uint32_t offset = sst->indexes[pos].offset;
        if (src == 49999) fprintf(stderr, "[DBG-BUCKET-49999] dst=%lu pos=%d offset=%u next_offset=%u edge_count=%zu\n",
                (unsigned long)dst, pos, (unsigned)offset, (unsigned)sst->indexes[pos + 1].offset,
                (size_t)((sst->indexes[pos + 1].offset - offset) / sizeof(EdgeBody_t)));
        uint32_t next_offset = sst->indexes[pos + 1].offset;
        if (src == 49999) fprintf(stderr, "[DBG-BKT-49999] dst=%lu off=%u nextoff=%u ec=%zu\n", (unsigned long)dst, (unsigned)offset, (unsigned)next_offset, (size_t)((next_offset - offset) / sizeof(EdgeBody_t)));
        size_t edge_count = (next_offset - offset) / sizeof(EdgeBody_t);
        if (edge_count == 0) continue;

        if (src == 49999) {
          fprintf(stderr, "[DBG-BUCKET-49999] binary search: offset=%u edge_count=%zu\n",
                  (unsigned)offset, edge_count);
        }

        // Binary search on dst within [0, edge_count)
        // Edges are sorted by dst (see WriteBufferToSST)
        SSTDataCache* data = nullptr;
        try { data = sstdata_manager.get_data(sst->header.timeStamp); }
        catch (...) {}
        if (data != nullptr &&
            (data->GetEdgeData() == reinterpret_cast<char*>(MAP_FAILED) ||
             data->GetPropertyData() == reinterpret_cast<char*>(MAP_FAILED))) {
            data = nullptr;  // mmap failed; fall back to file I/O
        }

        // Thread-local property file cache (shared by both branches below).
        thread_local std::unordered_map<std::string, std::unique_ptr<std::ifstream>> tl_pfc;
        auto read_property = [&](const EdgeBody_t& body,
                                 const EdgeBody_t& next_body) {
            EdgePropertyOffset_t off = body.get_prop_pointer();
            EdgePropertyOffset_t nxt = next_body.get_prop_pointer();
            if (nxt <= off || nxt - off > (1u << 20)) {
                property->clear();
                return;
            }
            std::ifstream* pfile = OpenFileCachedTL(tl_pfc, sst->path + "_p");
            if (!pfile->is_open()) {
                property->clear();
                return;
            }
            property->resize(nxt - off);
            pfile->clear();
            pfile->seekg(off, std::ios::beg);
            pfile->read(&(*property)[0], nxt - off);
        };

        const auto bounds = FLAGS_point_bucket_fences && FLAGS_point_use_bucket_fences ?
            bucket_point::Range(sst->bucket_point_samples, offset / sizeof(EdgeBody_t), edge_count, dst) :
            std::make_pair(size_t{0}, edge_count);
        if (data != nullptr) {
            // mmap cache: direct memory binary search
            const auto views = data->PointReadMappings(FLAGS_point_random_mmap);
            const char* body_start = views.bodies +
                sizeof(Header) + offset;
            const EdgeBody_t* bodies =
                reinterpret_cast<const EdgeBody_t*>(body_start);

            auto [lo, hi] = bounds;
            while (lo < hi) {
                size_t mid = lo + (hi - lo) / 2;
                VertexId_t mid_dst = bodies[mid].get_dst();
                if (mid_dst == std::numeric_limits<VertexId_t>::max()) {
                    hi = mid;
                } else if (mid_dst < dst) {
                    lo = mid + 1;
                } else {
                    hi = mid;
                }
            }
            if (lo < edge_count && bodies[lo].get_dst() == dst &&
                bodies[lo].get_dst() != std::numeric_limits<VertexId_t>::max()) {
                // Newest version of dst in the newest file holding it.
                if (bodies[lo].get_marker()) return false;
                // Read the property straight from the mmap'd property file.
                EdgePropertyOffset_t off = bodies[lo].get_prop_pointer();
                EdgePropertyOffset_t nxt = bodies[lo + 1].get_prop_pointer();
                if (nxt > off && nxt - off <= (1u << 20)) {
                    property->assign(views.properties + off, nxt - off);
                } else {
                    property->clear();
                }
                return true;
            }
        } else {
            // File I/O: binary search with thread-local cached file handle
            thread_local std::unordered_map<std::string, std::unique_ptr<std::ifstream>> tl_fc2;
            std::ifstream* file = OpenFileCachedTL(tl_fc2, sst->path);
            if (!file->is_open()) continue;
            file->clear();

            uint32_t body_base = HEADER_SIZE;

            if (src == 49999) {
              file->seekg(body_base + offset, std::ios::beg);
              EdgeBody_t first_body;
              file->read(reinterpret_cast<char*>(&first_body), sizeof(EdgeBody_t));
              fprintf(stderr, "[DBG-BUCKET-49999] dst=%lu first_edge_dst=%lu edge_count=%zu\n",
                      (unsigned long)dst, (unsigned long)first_body.get_dst(), edge_count);
            }

            auto [lo, hi] = bounds;
            while (lo < hi) {
                size_t mid = lo + (hi - lo) / 2;
                file->seekg(body_base + offset + mid * sizeof(EdgeBody_t), std::ios::beg);
                EdgeBody_t body;
                file->read(reinterpret_cast<char*>(&body), sizeof(EdgeBody_t));
                VertexId_t mid_dst = body.get_dst();
                if (mid_dst == std::numeric_limits<VertexId_t>::max()) {
                    hi = mid;
                } else if (mid_dst < dst) {
                    lo = mid + 1;
                } else {
                    hi = mid;
                }
            }
            if (lo < edge_count) {
                file->seekg(body_base + offset + lo * sizeof(EdgeBody_t), std::ios::beg);
                EdgeBody_t body;
                file->read(reinterpret_cast<char*>(&body), sizeof(EdgeBody_t));
                if (body.get_dst() == dst &&
                    body.get_dst() != std::numeric_limits<VertexId_t>::max()) {
                    if (body.get_marker()) return false;
                    EdgeBody_t next_body;
                    file->seekg(body_base + offset + (lo + 1) * sizeof(EdgeBody_t),
                                std::ios::beg);
                    file->read(reinterpret_cast<char*>(&next_body), sizeof(EdgeBody_t));
                    read_property(body, next_body);
                    return true;
                }
            }
        }
    }
    return false;
}

void Bucket::GetBufferedEdges(VertexId_t src, std::vector<Edge>& out,
                              bool include_properties, const BucketDstRange* range) const {
    {
        std::shared_lock<std::shared_mutex> lock(buffer_mu_);
        uintptr_t ptr = NULLPOINTER;
        if (vertex_adjs_.find(src, ptr) && ptr != NULLPOINTER) {
            NeighBors* nb = reinterpret_cast<NeighBors*>(ptr);
            vertex_futexes_[src].lock();
            NeighBors::MemEdgeIterator it(nb);
            if (range) {
                for (; it.valid(); it.next()) {
                    if (!range->contains(it.dst_id())) continue;
                    if (include_properties) out.emplace_back(it.key());
                    else out.emplace_back(it.dst_id(), it.sequence(), it.marker());
                }
            } else if (include_properties) {
                for (; it.valid(); it.next()) out.emplace_back(it.key());
            } else {
                for (; it.valid(); it.next())
                    out.emplace_back(it.dst_id(), it.sequence(), it.marker());
            }
            vertex_futexes_[src].unlock();
        }
    }
    std::shared_lock<std::shared_mutex> lock(flushing_snapshots_mu_);
    for (const auto& snapshot : flushing_snapshots_) {
        auto found = snapshot->find(src);
        if (found != snapshot->end()) {
            if (range) {
                for (const auto& edge : found->second) {
                    if (!range->contains(edge.destination())) continue;
                    if (include_properties) out.emplace_back(edge);
                    else out.emplace_back(edge.destination(), edge.sequence(), edge.marker());
                }
            } else if (include_properties) {
                out.insert(out.end(), found->second.begin(), found->second.end());
            } else {
                for (const auto& edge : found->second)
                    out.emplace_back(edge.destination(), edge.sequence(), edge.marker());
            }
        }
    }
}

void Bucket::RestoreSST(SSTableCache* sst) {
    std::unique_lock<std::shared_mutex> lock(storage_mu_);
    if (parts_mode_) {
        // Legacy manifest: the whole bucket is one part.
        Part& p = parts_.front();
        if (p.base == nullptr) {
            p.base = sst;
            p.base_bytes = SSTPairBytes(sst->path);
        } else {
            p.deltas.push_back(sst);
            p.delta_bytes.push_back(SSTPairBytes(sst->path));
            p.tiers.push_back(0);
            NotePartChain(p);
        }
        return;
    }
    if (base_ == nullptr) {
        base_ = sst;
    } else {
        deltas_.push_back(sst);
        const size_t delta_count = deltas_.size();
        size_t previous_max =
            max_delta_count_.load(std::memory_order_relaxed);
        while (previous_max < delta_count &&
               !max_delta_count_.compare_exchange_weak(
                   previous_max, delta_count, std::memory_order_relaxed,
                   std::memory_order_relaxed)) {
        }
    }
}

// ===================================================================
//  Source parts: merge decisions, splits and their publication
// ===================================================================

namespace {
constexpr double kPriorityResolve = 1e12;
constexpr double kPriorityLongChain = 1e11;
constexpr double kPriorityMajor = 1e9;

uint64_t KiB(uint64_t kib) { return kib << 10; }

uint64_t PartMaxBytes() {
    // Stay well inside the 32-bit body and 31-bit property offsets.
    return std::clamp<uint64_t>(KiB(FLAGS_bucket_part_max_kib), uint64_t{1} << 10,
                                uint64_t{1} << 31);
}

// Per-source body records of a file, from its in-memory index.
template<class Visit>
void VisitSourceRecords(const SSTableCache* sst, Visit visit) {
    const auto& idx = sst->indexes;
    for (size_t i = 0; i + 1 < idx.size(); ++i) {
        if (idx[i].key == std::numeric_limits<VertexId_t>::max()) break;
        if (idx[i + 1].offset > idx[i].offset)
            visit(idx[i].key, (idx[i + 1].offset - idx[i].offset) / sizeof(EdgeBody_t));
    }
}

const char* KindName(Bucket::PartJobKind kind) {
    switch (kind) {
        case Bucket::PartJobKind::kMinor: return "minor";
        case Bucket::PartJobKind::kMajor: return "major";
        case Bucket::PartJobKind::kResolve: return "split";
        default: return "none";
    }
}
}  // namespace

Bucket::PartJob Bucket::EvaluatePart(const Part& p, bool force) const {
    PartJob job;
    job.part_lo = p.lo;
    if (p.compacting) return job;
    const size_t n = p.deltas.size();
    const size_t fanout = std::max<uint32_t>(2, FLAGS_bucket_tier_fanout);
    const size_t max_chain = std::max<uint32_t>(2, FLAGS_bucket_part_max_deltas);
    const auto minor = [&](size_t first, size_t last, double priority) {
        job.kind = PartJobKind::kMinor;
        job.first = first;
        job.last = last;
        job.priority = priority;
        return job;
    };
    const auto major = [&](double priority) {
        job.kind = PartJobKind::kMajor;
        job.priority = priority;
        return job;
    };
    // The newest `fanout` deltas share one tier.
    const auto tier_run = [&] {
        if (n < fanout) return false;
        for (size_t i = n - fanout; i < n; ++i)
            if (p.tiers[i] != p.tiers[n - 1]) return false;
        return true;
    };
    if (p.frozen) {
        if (!p.frozen->resolving) {
            job.kind = PartJobKind::kResolve;
            job.priority = kPriorityResolve;
            return job;
        }
        // While the split merge runs, children only merge their own deltas.
        if (n >= max_chain) return minor(0, n, kPriorityLongChain + n);
        if (tier_run()) return minor(n - fanout, n, static_cast<double>(n));
        return job;
    }
    if (n == 0) return job;
    uint64_t delta_bytes = 0;
    for (uint64_t b : p.delta_bytes) delta_bytes += b;
    if (force) return major(kPriorityMajor);
    if (p.base == nullptr) {
        if (delta_bytes >= KiB(FLAGS_bucket_init_base_kib) || n >= max_chain)
            return major(kPriorityMajor + static_cast<double>(n));
    } else {
        const double ratio = static_cast<double>(delta_bytes) /
                             static_cast<double>(std::max<uint64_t>(p.base_bytes, 1));
        if (ratio >= FLAGS_bucket_major_ratio)
            return major(kPriorityMajor + std::min(ratio, 1e6));
        if (n >= max_chain) {
            if (ratio >= FLAGS_bucket_forced_major_ratio)
                return major(kPriorityLongChain + static_cast<double>(n));
            return minor(0, n, kPriorityLongChain + static_cast<double>(n));
        }
    }
    if (tier_run()) return minor(n - fanout, n, static_cast<double>(n));
    return job;
}

bool Bucket::BestPartJob(bool force, PartJob* best) const {
    std::shared_lock<std::shared_mutex> lock(storage_mu_);
    bool found = false;
    for (const Part& p : parts_) {
        PartJob job = EvaluatePart(p, force);
        if (job.kind == PartJobKind::kNone) continue;
        if (!found || job.priority > best->priority) {
            *best = std::move(job);
            found = true;
        }
    }
    return found;
}

// Split points for a part that is about to be fully merged: by size when it
// outgrew bucket_part_max_kib, otherwise at the base median when the pending
// inflow is concentrated on one side of it. Every point is an existing source,
// so no child is empty.
std::vector<VertexId_t> Bucket::ChooseSplit(const Part& p, VertexId_t hi) const {
    std::vector<VertexId_t> bounds;
    uint64_t delta_bytes = 0;
    for (uint64_t b : p.delta_bytes) delta_bytes += b;
    const uint64_t total_bytes = (p.base ? p.base_bytes : 0) + delta_bytes;
    const uint64_t max_bytes = PartMaxBytes();
    const auto keep = [&](VertexId_t src) {
        if (src <= p.lo || src >= hi) return;
        if (!bounds.empty() && src <= bounds.back()) return;
        bounds.push_back(src);
    };
    if (total_bytes > max_bytes) {
        std::vector<std::pair<VertexId_t, uint64_t>> records;
        if (p.base) VisitSourceRecords(p.base, [&](VertexId_t s, uint64_t n) { records.emplace_back(s, n); });
        for (const SSTableCache* d : p.deltas)
            VisitSourceRecords(d, [&](VertexId_t s, uint64_t n) { records.emplace_back(s, n); });
        std::sort(records.begin(), records.end());
        uint64_t sum = 0;
        for (const auto& r : records) sum += r.second;
        const uint64_t pieces = std::max<uint64_t>(2, (2 * total_bytes + max_bytes - 1) / max_bytes);
        if (sum == 0) return bounds;
        uint64_t prefix = 0;
        uint64_t next = 1;
        for (size_t i = 0; i < records.size() && next < pieces; ++i) {
            if (i > 0 && records[i].first != records[i - 1].first &&
                prefix * pieces >= next * sum) {
                keep(records[i].first);
                while (next < pieces && prefix * pieces >= next * sum) ++next;
            }
            prefix += records[i].second;
        }
        return bounds;
    }
    const double skew = FLAGS_bucket_heat_skew;
    if (skew <= 0.5 || p.base == nullptr || p.base_bytes < KiB(FLAGS_bucket_part_min_kib) ||
        p.deltas.empty())
        return bounds;
    uint64_t base_sum = 0;
    VisitSourceRecords(p.base, [&](VertexId_t, uint64_t n) { base_sum += n; });
    VertexId_t median = 0;
    bool have_median = false;
    uint64_t prefix = 0;
    VisitSourceRecords(p.base, [&](VertexId_t s, uint64_t n) {
        if (!have_median && prefix > 0 && 2 * prefix >= base_sum) {
            median = s;
            have_median = true;
        }
        prefix += n;
    });
    if (!have_median) return bounds;
    uint64_t left = 0, inflow = 0;
    for (const SSTableCache* d : p.deltas)
        VisitSourceRecords(d, [&](VertexId_t s, uint64_t n) {
            inflow += n;
            if (s < median) left += n;
        });
    if (inflow == 0) return bounds;
    const double fraction = static_cast<double>(left) / static_cast<double>(inflow);
    if (fraction >= skew || fraction <= 1.0 - skew) keep(median);
    return bounds;
}

bool Bucket::ClaimPartJob(PartJob& job) {
    std::unique_lock<std::shared_mutex> layout(layout_mu_, std::defer_lock);
    if (job.kind == PartJobKind::kMajor) layout.lock();
    std::unique_lock<std::shared_mutex> lock(storage_mu_);
    const size_t i = PartIndex(job.part_lo);
    if (parts_[i].lo != job.part_lo) return false;
    Part& p = parts_[i];
    if (p.compacting) return false;
    job.inputs.clear();
    job.child_los.clear();
    job.finished = false;
    switch (job.kind) {
    case PartJobKind::kMinor: {
        if (job.last > p.deltas.size() || job.last - job.first < 2) return false;
        if (p.frozen && !p.frozen->resolving) return false;
        p.compacting = true;
        job.inputs.assign(p.deltas.begin() + job.first, p.deltas.begin() + job.last);
        return true;
    }
    case PartJobKind::kResolve: {
        if (!p.frozen || p.frozen->resolving) return false;
        FrozenInputs* fz = p.frozen.get();
        fz->resolving = true;
        for (const Part& q : parts_)
            if (q.frozen.get() == fz) job.child_los.push_back(q.lo);
        job.inputs = fz->files;
        job.frozen = fz;
        return true;
    }
    case PartJobKind::kMajor: {
        if (p.frozen || p.deltas.empty()) return false;
        const size_t n = p.deltas.size();
        if (p.base == nullptr && n == 1) {
            // A single delta becomes the base without being rewritten.
            p.base = p.deltas.front();
            p.base_bytes = p.delta_bytes.front();
            p.deltas.clear();
            p.delta_bytes.clear();
            p.tiers.clear();
            job.finished = true;
            return true;
        }
        if (p.base) job.inputs.push_back(p.base);
        job.inputs.insert(job.inputs.end(), p.deltas.begin(), p.deltas.end());
        const std::vector<VertexId_t> bounds = ChooseSplit(p, PartEnd(i));
        if (bounds.empty()) {
            p.compacting = true;
            job.captured_deltas = n;
            job.had_base = p.base != nullptr;
            return true;
        }
        // Install the children now: later flushes cut at the new boundaries,
        // and the parent's files serve the children until the merge publishes.
        auto fz = std::make_shared<FrozenInputs>();
        fz->files = job.inputs;
        fz->resolving = true;
        std::vector<Part> children(bounds.size() + 1);
        children[0].lo = p.lo;
        for (size_t j = 0; j < bounds.size(); ++j) children[j + 1].lo = bounds[j];
        for (Part& c : children) {
            c.frozen = fz;
            job.child_los.push_back(c.lo);
        }
        parts_.erase(parts_.begin() + static_cast<std::ptrdiff_t>(i));
        parts_.insert(parts_.begin() + static_cast<std::ptrdiff_t>(i),
                      std::make_move_iterator(children.begin()),
                      std::make_move_iterator(children.end()));
        for (size_t j = i; j < i + bounds.size() + 1; ++j) NotePartChain(parts_[j]);
        job.kind = PartJobKind::kResolve;
        job.frozen = fz.get();
        return true;
    }
    default:
        return false;
    }
}

void Bucket::RunPartJob(PartJob& job, const std::string& dir, uint64_t& current_time,
                        SSTDataManager& sstdata_manager, size_t budget_bytes) {
    if (job.finished || job.kind == PartJobKind::kNone) return;
    const auto cut = min_retained_seq_ ? min_retained_seq_->load(std::memory_order_acquire)
                                      : kNoRetainedCheckpoint;
    if (budget_bytes == 0) budget_bytes = size_t(FLAGS_bucket_compaction_memory_mib) << 20;
    // Inputs stay alive: only this job may retire them (the part is marked
    // compacting, or the frozen group is resolving).
    auto input_path = [&](size_t i) { return job.inputs[i]->path; };
    const auto release_claim = [&] {
        std::unique_lock<std::shared_mutex> lock(storage_mu_);
        if (job.kind == PartJobKind::kResolve) {
            for (Part& p : parts_)
                if (p.frozen.get() == job.frozen) p.frozen->resolving = false;
        } else {
            const size_t i = PartIndex(job.part_lo);
            if (parts_[i].lo == job.part_lo) parts_[i].compacting = false;
        }
    };

    const size_t outputs = job.kind == PartJobKind::kResolve ? job.child_los.size() : 1;
    std::vector<std::string> destinations;
    std::vector<uint64_t> fids;
    for (size_t j = 0; j < outputs; ++j) {
        fids.push_back(__sync_fetch_and_add(&current_time, 1));
        destinations.push_back(dir + "/" + std::to_string(fids.back()) + ".sst");
    }
    const std::vector<VertexId_t> split(job.child_los.empty() ? job.child_los.begin()
                                                              : job.child_los.begin() + 1,
                                        job.child_los.end());
    bucket_merge::Result result;
    std::vector<SSTableCache*> made(outputs, nullptr);
    std::vector<uint64_t> made_bytes(outputs, 0);
    try {
        result = bucket_merge::MergeInto(job.inputs.size(), input_path, destinations, fids,
                                         split, cut, budget_bytes, FLAGS_point_bucket_fences);
        for (size_t j = 0; j < outputs; ++j) {
            if (result.output_counts[j] == 0) {
                utils::rmfile(destinations[j].c_str());
                utils::rmfile((destinations[j] + "_p").c_str());
                continue;
            }
            made[j] = LoadBucketSSTFile(destinations[j], sstdata_manager);
            if (!made[j]) throw std::runtime_error("opening merged bucket SST: " + destinations[j]);
            made_bytes[j] = SSTPairBytes(destinations[j]);
        }
    } catch (...) {
        for (size_t j = 0; j < outputs; ++j) {
            if (made[j]) ReleaseBucketSST(made[j]);
            else {
                utils::rmfile(destinations[j].c_str());
                utils::rmfile((destinations[j] + "_p").c_str());
            }
        }
        release_claim();
        throw;
    }

    uint64_t output_bytes = 0;
    for (uint64_t b : made_bytes) output_bytes += b;
    size_t chain_after = 0;
    {
        std::unique_lock<std::shared_mutex> lock(storage_mu_);
        if (job.kind == PartJobKind::kResolve) {
            std::shared_ptr<FrozenInputs> keep;
            for (size_t j = 0; j < outputs; ++j) {
                const size_t i = PartIndex(job.child_los[j]);
                Part& c = parts_[i];
                if (c.lo != job.child_los[j] || c.frozen.get() != job.frozen)
                    throw std::logic_error("bucket split children changed during their merge");
                keep = c.frozen;
                c.base = made[j];
                c.base_bytes = made_bytes[j];
                c.frozen.reset();
                chain_after = std::max(chain_after, c.deltas.size());
            }
            for (SSTableCache* sst : keep->files) RetireBucketSST(sst);
        } else {
            const size_t i = PartIndex(job.part_lo);
            Part& p = parts_[i];
            if (p.lo != job.part_lo) throw std::logic_error("bucket part moved during its merge");
            if (job.kind == PartJobKind::kMinor) {
                for (size_t k = 0; k < job.inputs.size(); ++k)
                    if (p.deltas[job.first + k] != job.inputs[k])
                        throw std::logic_error("bucket part chain changed during a delta merge");
                uint32_t tier = 0;
                for (size_t k = job.first; k < job.last; ++k) tier = std::max(tier, p.tiers[k]);
                const auto first = static_cast<std::ptrdiff_t>(job.first);
                const auto last = static_cast<std::ptrdiff_t>(job.last);
                p.deltas.erase(p.deltas.begin() + first + 1, p.deltas.begin() + last);
                p.delta_bytes.erase(p.delta_bytes.begin() + first + 1, p.delta_bytes.begin() + last);
                p.tiers.erase(p.tiers.begin() + first + 1, p.tiers.begin() + last);
                if (made[0]) {
                    p.deltas[job.first] = made[0];
                    p.delta_bytes[job.first] = made_bytes[0];
                    p.tiers[job.first] = tier + 1;
                } else {
                    p.deltas.erase(p.deltas.begin() + first);
                    p.delta_bytes.erase(p.delta_bytes.begin() + first);
                    p.tiers.erase(p.tiers.begin() + first);
                }
            } else {
                const auto n = static_cast<std::ptrdiff_t>(job.captured_deltas);
                p.deltas.erase(p.deltas.begin(), p.deltas.begin() + n);
                p.delta_bytes.erase(p.delta_bytes.begin(), p.delta_bytes.begin() + n);
                p.tiers.erase(p.tiers.begin(), p.tiers.begin() + n);
                p.base = made[0];
                p.base_bytes = made_bytes[0];
            }
            p.compacting = false;
            chain_after = p.deltas.size();
            for (SSTableCache* sst : job.inputs) RetireBucketSST(sst);
        }
    }
    if (maintenance_io_) maintenance_io_->bucket_compaction.Complete(result.input_bytes, output_bytes);
    std::fprintf(stderr, "[BUCKET_STREAM] dst_start=%llu inputs=%zu passes=%zu "
                 "edges=%llu scratch_reserved=%zu worker_budget=%zu kind=%s part_lo=%llu "
                 "outputs=%zu output_bytes=%llu chain_after=%zu\n",
                 static_cast<unsigned long long>(dst_start_), job.inputs.size(), result.passes,
                 static_cast<unsigned long long>(result.output_edges), result.peak_reserved,
                 budget_bytes, KindName(job.kind),
                 static_cast<unsigned long long>(job.child_los.empty() ? job.part_lo
                                                                       : job.child_los.front()),
                 outputs, static_cast<unsigned long long>(output_bytes), chain_after);
}

void Bucket::RestoreParts(std::vector<RestoredPart>& restored,
                          const std::vector<std::vector<SSTableCache*>>& frozen_groups) {
    std::unique_lock<std::shared_mutex> lock(storage_mu_);
    std::vector<std::shared_ptr<FrozenInputs>> groups;
    for (const auto& files : frozen_groups) {
        auto fz = std::make_shared<FrozenInputs>();
        fz->files = files;
        groups.push_back(std::move(fz));
    }
    std::sort(restored.begin(), restored.end(),
              [](const RestoredPart& a, const RestoredPart& b) { return a.lo < b.lo; });
    parts_.clear();
    for (auto& r : restored) {
        Part& p = parts_.emplace_back();
        p.lo = r.lo;
        p.base = r.base;
        if (p.base) p.base_bytes = SSTPairBytes(p.base->path);
        if (r.frozen_group >= 0 && static_cast<size_t>(r.frozen_group) < groups.size())
            p.frozen = groups[r.frozen_group];
        for (auto& [sst, tier] : r.deltas) {
            p.deltas.push_back(sst);
            p.delta_bytes.push_back(SSTPairBytes(sst->path));
            p.tiers.push_back(tier);
        }
        NotePartChain(p);
    }
    if (parts_.empty() || parts_.front().lo != 0) {
        Part first;
        parts_.insert(parts_.begin(), std::move(first));
    }
}

void Bucket::WriteParts(std::ostream& out, size_t bucket_index) const {
    std::shared_lock<std::shared_mutex> lock(storage_mu_);
    std::vector<const FrozenInputs*> groups;
    for (const Part& p : parts_) {
        if (p.frozen && std::find(groups.begin(), groups.end(), p.frozen.get()) == groups.end()) {
            groups.push_back(p.frozen.get());
            out << "F " << bucket_index << ' ' << groups.size() - 1 << ' ' << p.frozen->files.size();
            for (const SSTableCache* sst : p.frozen->files) out << ' ' << sst->header.timeStamp;
            out << '\n';
        }
    }
    for (const Part& p : parts_) {
        out << "P " << bucket_index << ' ' << p.lo << ' ';
        if (p.base) out << p.base->header.timeStamp;
        else out << '-';
        long group = -1;
        if (p.frozen)
            group = static_cast<long>(std::find(groups.begin(), groups.end(), p.frozen.get()) -
                                      groups.begin());
        out << ' ' << group << ' ' << p.deltas.size();
        for (size_t k = 0; k < p.deltas.size(); ++k)
            out << ' ' << p.deltas[k]->header.timeStamp << ':' << p.tiers[k];
        out << '\n';
    }
}

// ===== Compaction: merge base + deltas into new base =====
void Bucket::Compact(const std::string& dir, uint64_t& current_time,
                     SSTDataManager& sstdata_manager,
                     std::unordered_map<std::string, std::ifstream*>&,
                     size_t budget_bytes) {
    if (compacting_.exchange(true)) return;
    struct ResetFlag {
        std::atomic<bool>& flag;
        ~ResetFlag() { flag.store(false); }
    } reset{compacting_};

    // A flush only appends. While this bucket owns the compaction gate the
    // captured prefix stays alive, including while vector storage reallocates.
    size_t captured;
    {
        std::shared_lock<std::shared_mutex> lock(storage_mu_);
        if (!base_ || deltas_.empty()) return;
        captured = deltas_.size();
    }
    auto input_path = [&](size_t i) {
        std::shared_lock<std::shared_mutex> lock(storage_mu_);
        return (i == 0 ? base_ : deltas_[i - 1])->path;
    };
    const auto cut = min_retained_seq_ ? min_retained_seq_->load(std::memory_order_acquire)
                                      : kNoRetainedCheckpoint;
    const auto fid = __sync_fetch_and_add(&current_time, 1);
    const std::string output = dir + "/" + std::to_string(fid) + ".sst";
    if (budget_bytes == 0) budget_bytes = size_t(FLAGS_bucket_compaction_memory_mib) << 20;
    const auto result = bucket_merge::Merge(captured + 1, input_path, output, fid, cut, budget_bytes, FLAGS_point_bucket_fences);
    SSTableCache* replacement;
    try {
        // Allocate the published read index once, at its exact final size.
        replacement = LoadBucketSSTFile(output, sstdata_manager);
        if (!replacement) throw std::runtime_error("opening merged bucket SST: " + output);
    } catch (...) {
        utils::rmfile(output.c_str());
        utils::rmfile((output + "_p").c_str());
        throw;
    }
    const auto output_bytes = SSTPairBytes(output);
    {
        std::unique_lock<std::shared_mutex> lock(storage_mu_);
        auto* old_base = base_;
        base_ = replacement;
        RetireBucketSST(old_base);
        for (size_t i = 0; i < captured; ++i) RetireBucketSST(deltas_[i]);
        deltas_.erase(deltas_.begin(), deltas_.begin() + captured);
        read_merge_debt_.store(0, std::memory_order_relaxed);
    }
    if (maintenance_io_) maintenance_io_->bucket_compaction.Complete(result.input_bytes, output_bytes);
    std::fprintf(stderr, "[BUCKET_STREAM] dst_start=%llu inputs=%zu passes=%zu "
                 "edges=%llu scratch_reserved=%zu worker_budget=%zu\n",
                 static_cast<unsigned long long>(dst_start_), captured + 1, result.passes,
                 static_cast<unsigned long long>(result.output_edges), result.peak_reserved, budget_bytes);
}



// ===================================================================
//  BucketManager implementation
// ===================================================================

BucketManager::BucketManager(
    SSTDataManager& sstdata_manager,
    std::unordered_map<std::string, std::ifstream*>& file_cache,
    std::mutex& level_0_mux,
    std::vector<std::vector<SSTableCache*>*>& file_meta_cache)
    : sstdata_manager_(sstdata_manager),
      file_cache_(file_cache),
      level_0_mux_(level_0_mux),
      file_meta_cache_(file_meta_cache) {}

BucketManager::~BucketManager() {
    StopCompactionTimer();
    WaitForBackgroundWrites();
    // Do not delete the remaining SSTableCache objects here: the data directory
    // and other owners have already begun teardown.
}

void BucketManager::WaitForBackgroundWrites() const {
    // Drain background flush tasks: they capture this object and its buckets,
    // and worker_pool (owned by LSMStore) is destroyed after BucketManager, so
    // every enqueued task must finish here before the object goes away.
    while (pending_flushes_.load(std::memory_order_acquire) > 0) {
        std::this_thread::yield();
    }
    while (parts_passes_in_flight_.load(std::memory_order_acquire) > 0) {
        std::this_thread::yield();
    }
}

size_t BucketManager::BufferedEdgeCount() const {
    size_t total = 0;
    for (const auto& bucket : buckets_) total += bucket->GetBufferEdgeCount();
    return total;
}

void BucketManager::Initialize(VertexId_t max_dst_id,
                               livegraph::Futex* vertex_futexes) {
    size_t count = FLAGS_bucket_count;
    if (count == 0) count = kDefaultBucketCount;
    bucket_range_size_ = (max_dst_id + count - 1) / count;
    if (bucket_range_size_ == 0) bucket_range_size_ = 1;

    buckets_.reserve(count);
    for (size_t i = 0; i < count; ++i) {
        VertexId_t start = i * bucket_range_size_;
        VertexId_t end = (i + 1) * bucket_range_size_;
        if (i == count - 1) end = std::numeric_limits<VertexId_t>::max();
        buckets_.push_back(std::make_unique<Bucket>(start, end,
                                                    vertex_futexes));
    }

    std::cout << " [BucketManager] initialized " << count
              << " buckets, range_size=" << bucket_range_size_
              << ", max_dst=" << max_dst_id << std::endl;
}

void BucketManager::SetRuntime(const std::string& dir, uint64_t& current_time,
                               ThreadPool* worker_pool) {
    dir_ = dir;
    current_time_ptr_ = &current_time;
    worker_pool_ = worker_pool;
}

size_t BucketManager::GetBucketIndex(VertexId_t dst) const {
    if (bucket_range_size_ == 0) return 0;
    size_t idx = static_cast<size_t>(dst / bucket_range_size_);
    if (idx >= buckets_.size()) idx = buckets_.size() - 1;
    return idx;
}

void BucketManager::PutEdge(VertexId_t src, VertexId_t dst,
                            const EdgeProperty_t& prop,
                            SequenceNumber_t seq, Marker_t marker) {
    size_t idx = GetBucketIndex(dst);
    Bucket* b = buckets_[idx].get();
    if (b->PutEdge(src, dst, prop, seq, marker)) {
        MarkSrcInBucket(src, idx);
    }

    if (checkpoint_flush_paused_.load(std::memory_order_acquire)) return;

    // Auto-flush once a bucket's in-memory buffer is full. The flush is
    // enqueued on the shared worker pool so the write thread never does bucket
    // disk I/O (mirrors the LSM memtable -> background L0 flush). If the pool
    // is unavailable or saturated, fall back to a synchronous flush so memory
    // stays bounded.
    if (current_time_ptr_ == nullptr || dir_.empty()) return;
    if (!b->NeedFlush() || b->IsSwapping()) return;

    if (worker_pool_ == nullptr
        || pending_flushes_.load(std::memory_order_relaxed)
               >= kMaxPendingFlushes) {
        b->Flush(dir_, *current_time_ptr_, nullptr, sstdata_manager_);
        RequestPartsPass(b);
        return;
    }
    if (b->TryScheduleFlush()) {
        int now=pending_flushes_.fetch_add(1, std::memory_order_relaxed)+1;
        if (FLAGS_diag_memory_objects) {
            int peak=diagnostic_pending_peak_.load(std::memory_order_relaxed);
            while (peak<now && !diagnostic_pending_peak_.compare_exchange_weak(peak,now,std::memory_order_relaxed)) {}
        }
        worker_pool_->enqueue([this, b]() {
            const auto started = std::chrono::steady_clock::now();
            b->Flush(dir_, *current_time_ptr_, nullptr, sstdata_manager_);
            const auto finished = std::chrono::steady_clock::now();
            const auto elapsed_us = std::chrono::duration_cast<
                std::chrono::microseconds>(finished - started).count();
            background_flush_count_.fetch_add(1, std::memory_order_relaxed);
            background_flush_time_us_.fetch_add(
                static_cast<uint64_t>(elapsed_us), std::memory_order_relaxed);
            b->ClearFlushScheduled();
            // Before the flush counts as done, so the destructor's drain of
            // flushes then passes cannot miss a pass requested here.
            RequestPartsPass(b);
            pending_flushes_.fetch_sub(1, std::memory_order_release);
        });
        // NOTE: do NOT rewrite bucket.info on the write hot path; it is
        // written once per FlushAll/CompactIfNeeded (e.g. SaveLargeMemTable).
    }
}

void BucketManager::FlushIfNeeded(const std::string& dir,
                                   uint64_t& current_time) {
    std::unique_lock<std::shared_mutex> manager_lock(manager_mu_);
    std::vector<Bucket*> need_flush;
    for (auto& b : buckets_) {
        if (b->NeedFlush()) {
            need_flush.push_back(b.get());
        }
    }
    if (need_flush.empty()) return;
    for (auto* b : need_flush) {
        b->Flush(dir, current_time,
                 file_meta_cache_.empty() ? nullptr : file_meta_cache_[0],
                 sstdata_manager_);
    }
    WriteManifest(dir);
}

void BucketManager::FlushAll(const std::string& dir,
                             uint64_t& current_time) {
  std::unique_lock<std::shared_mutex> manager_lock(manager_mu_);
  std::cout << " [BucketManager] FlushAll: flushing " << buckets_.size() << " buckets..." << std::endl;
  // Wait for in-flight background flushes so every edge appended during the
  // write phase is on disk before the final synchronous flush + manifest.
  while (pending_flushes_.load(std::memory_order_acquire) > 0) {
    std::this_thread::yield();
  }
  size_t flushed = 0;
  for (auto& b : buckets_) {
    if (b->GetBufferEdgeCount() > 0) {
      b->Flush(dir, current_time,
              nullptr /* do not add to fileMetaCache */,
              sstdata_manager_);
      ++flushed;
    }
  }
  std::cout << " [BucketManager] FlushAll: " << flushed << " buckets flushed." << std::endl;
  WriteManifest(dir);
}

void Bucket::DiagnosticRanges(DiagnosticMemory& m) const {
    {
        std::shared_lock<std::shared_mutex> lock(buffer_mu_);
        auto* arena=edge_arena_.load(std::memory_order_acquire);
        if (arena) {
            auto s=arena->GetMemorySnapshot();
            m.Range("bucket_arena",s.address,s.capacity*sizeof(NeighBors));
            m.Count("bucket_arena_used_bytes",s.used*sizeof(NeighBors));
        }
        m.Count("bucket_buffer_edges",edge_count_.load());
        m.Count("bucket_buffer_sources",vertex_adjs_.size());
    }
    {
        std::shared_lock<std::shared_mutex> lock(flushing_snapshots_mu_);
        m.Count("snapshots",flushing_snapshots_.size());
        for (const auto& snapshot:flushing_snapshots_) {
            m.Estimate("flush_snapshot",snapshot->bucket_count()*sizeof(void*)+snapshot->size()*sizeof(void*));
            for (const auto& kv:*snapshot) {
                m.Range("flush_snapshot",&kv,sizeof(kv));
                m.Vector("flush_snapshot",kv.second);
            }
        }
    }
    {
        std::shared_lock<std::shared_mutex> lock(storage_mu_);
        if (base_) m.Vector("bucket_sst_index",base_->indexes);
        for (auto* file:deltas_) m.Vector("bucket_sst_index",file->indexes);
        const FrozenInputs* last_frozen = nullptr;
        for (const Part& p : parts_) {
            if (p.frozen && p.frozen.get() != last_frozen) {
                last_frozen = p.frozen.get();
                for (auto* file : p.frozen->files) m.Vector("bucket_sst_index", file->indexes);
            }
            if (p.base) m.Vector("bucket_sst_index", p.base->indexes);
            for (auto* file : p.deltas) m.Vector("bucket_sst_index", file->indexes);
        }
    }
    {
        std::shared_lock<std::shared_mutex> lock(page_index_mu_);
        m.Vector("bucket_page_index",page_index_);
    }
    {
        std::shared_lock<std::shared_mutex> lock(src_set_mu_);
        m.Estimate("bucket_src_sets",src_set_.bucket_count()*sizeof(void*)+
                   src_set_.size()*(sizeof(VertexId_t)+sizeof(void*)));
    }
}

void BucketManager::DiagnosticRanges(DiagnosticMemory& m) const {
    const int current=pending_flushes_.load();
    m.Count("pending_flushes",current);
    m.Count("pending_flush_peak",diagnostic_pending_peak_.load());
    for (const auto& b:buckets_) b->DiagnosticRanges(m);
    std::shared_lock<std::shared_mutex> lock(membership_mu_);
    m.Estimate("source_buckets",src_buckets_.bucket_count()*sizeof(void*)+
               src_buckets_.size()*sizeof(void*));
    for (const auto& kv:src_buckets_) {
        m.Range("source_buckets",&kv,sizeof(kv));
        m.Vector("source_buckets",kv.second);
    }
}

void BucketManager::ReleaseBufferArenas() {
  for (auto& b : buckets_) {
    if (b->GetBufferEdgeCount() == 0) {
      b->ReleaseArena();
    }
  }
}

void BucketManager::GetEdges(VertexId_t src, std::vector<Edge>& edges) {
  static std::atomic<uint64_t> dbg_get{0};
  uint64_t gn = dbg_get.fetch_add(1) + 1;
  size_t before = edges.size();
    std::vector<Bucket*> src_buckets;
    GetBucketsBySrc(src, src_buckets);
    if (FLAGS_bucket_read_prefetch && !src_buckets.empty())
        PrefetchVertexFragments(src, src_buckets);
    for (Bucket* b : src_buckets) {
        b->GetEdges(src, edges, sstdata_manager_, file_cache_);
  if (gn <= 5 || gn % 500000 == 0) {
    fprintf(stderr, "[BM-GETEDGES] #%lu src=%lu found=%zu\n",
            (unsigned long)gn, (unsigned long)src, edges.size() - before);
  }
    }
}


bool BucketManager::GetEdge(VertexId_t src, VertexId_t dst,
                            std::string* property) {
    size_t idx = GetBucketIndex(dst);
    return buckets_[idx]->GetEdge(src, dst, property, sstdata_manager_);
}

void BucketManager::MarkSrcInBucket(VertexId_t src, size_t bucket_index) {
    const size_t word = bucket_index / 64;
    const uint64_t bit = uint64_t{1} << (bucket_index % 64);
    {
        std::shared_lock<std::shared_mutex> lock(membership_mu_);
        auto it = src_buckets_.find(src);
        if (it != src_buckets_.end() && (it->second[word] & bit) != 0) return;
    }
    std::unique_lock<std::shared_mutex> lock(membership_mu_);
    auto& words = src_buckets_[src];
    if (words.empty()) words.assign((buckets_.size() + 63) / 64, 0);
    words[word] |= bit;
}

// Buckets are returned in buckets_ order, i.e. ascending dst range.
void BucketManager::GetBucketsBySrc(VertexId_t src,
                                     std::vector<Bucket*>& out) {
    out.clear();
    std::shared_lock<std::shared_mutex> lock(membership_mu_);
    auto it = src_buckets_.find(src);
    if (it == src_buckets_.end()) return;
    VisitMemberBuckets(it->second, buckets_.size(), [&](size_t i) {
        out.push_back(buckets_[i].get());
    });
}

void BucketManager::PrefetchEdgeBodies(const std::vector<VertexId_t>& sources,
                                       size_t gap_bytes, EdgePrefetchStats* stats) {
    static thread_local std::vector<std::vector<size_t>> members;
    members.resize(buckets_.size());
    for (auto& group : members) group.clear();
    {
        std::shared_lock<std::shared_mutex> lock(membership_mu_);
        for (size_t i = 0; i < sources.size(); ++i) {
            const auto it = src_buckets_.find(sources[i]);
            if (it == src_buckets_.end()) continue;
            VisitMemberBuckets(it->second, buckets_.size(), [&](size_t b) {
                members[b].push_back(i);
            });
        }
    }

    static thread_local std::vector<uint8_t> matched;
    static thread_local std::vector<SSTableCache*> files;
    static thread_local std::vector<Bucket::PartFiles> part_files;
    static thread_local std::vector<size_t> part_members;
    matched.assign(sources.size(), 0);
    EdgePrefetchStats requested;
    for (size_t b = 0; b < members.size(); ++b) {
        if (members[b].empty()) continue;
        if (buckets_[b]->PartsMode()) {
            // Each part only sees the sources of its range (members follow
            // the ascending source order).
            files.clear();
            buckets_[b]->GetPartFiles(part_files, files);
            UnpinOnExit pins{files};
            const auto& group = members[b];
            for (const auto& pf : part_files) {
                const auto first = std::partition_point(group.begin(), group.end(),
                    [&](size_t i) { return sources[i] < pf.lo; });
                const auto last = std::partition_point(first, group.end(),
                    [&](size_t i) { return sources[i] < pf.hi; });
                if (first == last) continue;
                part_members.assign(first, last);
                for (auto* sst : pf.files)
                    PrefetchBucketFile(*sst, sources, part_members, gap_bytes, matched, requested);
            }
            continue;
        }
        buckets_[b]->GetAllSSTsFast(files, true);
        UnpinOnExit pins{files};
        for (auto* sst : files) {
            PrefetchBucketFile(*sst, sources, members[b], gap_bytes, matched, requested);
        }
    }
    if (stats) {
        stats->vertices += std::count(matched.begin(), matched.end(), uint8_t{1});
        stats->ranges += requested.ranges;
        stats->bytes += requested.bytes;
    }
}

void BucketManager::PrefetchVertexFragments(VertexId_t src,
                                            const std::vector<Bucket*>& buckets) {
    struct Span { char* base; size_t begin, end; };
    thread_local std::vector<SSTableCache*> files;
    thread_local std::vector<SSTableCache*> pinned;
    thread_local std::vector<Span> spans;
    pinned.clear();
    spans.clear();
    static const size_t page = static_cast<size_t>(getpagesize());
    uint64_t body_bytes = 0;
    for (Bucket* b : buckets) {
        b->GetSSTsForSrc(src, files, true, false);
        pinned.insert(pinned.end(), files.begin(), files.end());
        for (SSTableCache* sst : files) {
            if (src < sst->header.minKey || src > sst->header.maxKey) continue;
            const int pos = sst->get(src);
            if (pos < 0 || static_cast<size_t>(pos) + 1 >= sst->indexes.size()) continue;
            const size_t offset = sst->indexes[pos].offset;
            const size_t next = sst->indexes[pos + 1].offset;
            if (next <= offset) continue;
            auto* data = sst->sstdata_manager_.find_data(sst->header.timeStamp);
            if (data == nullptr) continue;
            char* base = data->GetEdgeData();
            if (base == nullptr || base == MAP_FAILED) continue;
            // Readers also touch bodies[edge_count] for the trailing property offset.
            const size_t stop = sizeof(Header) + next + sizeof(EdgeBody_t);
            if (stop > data->GetEdgeMappingSize()) continue;
            spans.push_back({base, (sizeof(Header) + offset) / page * page,
                             (stop + page - 1) / page * page});
            body_bytes += next - offset;
        }
    }
    if (!spans.empty() && body_bytes >= (FLAGS_bucket_read_prefetch_min_kib << 10)) {
        uint64_t ranges = 0, bytes = 0;
        for (const Span& s : spans) {
            if (madvise(s.base + s.begin, s.end - s.begin, MADV_WILLNEED) == 0) {
                ++ranges;
                bytes += s.end - s.begin;
            }
        }
        read_prefetch_vertices_.fetch_add(1, std::memory_order_relaxed);
        read_prefetch_ranges_.fetch_add(ranges, std::memory_order_relaxed);
        read_prefetch_bytes_.fetch_add(bytes, std::memory_order_relaxed);
    }
    UnpinBucketSSTs(pinned);
}

void BucketManager::CompactIfNeeded(const std::string& dir,
                                     uint64_t& current_time,
                                     size_t threshold,
                                     bool background) {
    // Serialize orchestration (including manifest publication) if the timer
    // and the final write-phase consolidation ever overlap.
    std::unique_lock<std::shared_mutex> manager_lock(manager_mu_);
    if (background &&
        compaction_timer_paused_.load(std::memory_order_acquire)) {
        return;
    }
    if (threshold == 0) threshold = GetDeltaThreshold();
    if (!buckets_.empty() && buckets_.front()->PartsMode()) {
        // threshold 1 is the end-of-write request to merge everything.
        CompactParts(dir, current_time, threshold == 1, background);
        return;
    }
    const bool read_trigger = FLAGS_bucket_read_compaction;
    if (threshold == 0 && !read_trigger) return;

    std::vector<Bucket*> candidates;
    candidates.reserve(buckets_.size());
    size_t read_triggered = 0;
    for (auto& b : buckets_) {
        if (threshold != 0 && b->NeedsCompaction(threshold)) {
            candidates.push_back(b.get());
        } else if (read_trigger && b->NeedsReadDrivenCompaction(
                                       FLAGS_bucket_read_compaction_ratio)) {
            candidates.push_back(b.get());
            ++read_triggered;
        }
    }
    read_triggered_compaction_count_.fetch_add(read_triggered,
                                               std::memory_order_relaxed);
    if (candidates.empty()) {
        WriteManifest(dir);
        return;
    }

    const auto started = std::chrono::steady_clock::now();

    size_t requested_threads = FLAGS_bucket_compaction_threads;
    if (requested_threads == 0) requested_threads = 1;
    size_t pool_threads = FLAGS_thread_num;
    if (pool_threads == 0) pool_threads = 1;
    const size_t total_budget = size_t(FLAGS_bucket_compaction_memory_mib) << 20;
    if (total_budget < bucket_merge::kMinWorkerBytes)
        throw std::invalid_argument("bucket_compaction_memory_mib must be at least 1");
    const size_t compaction_threads = worker_pool_ == nullptr ? 1 :
        std::min({candidates.size(), requested_threads, pool_threads,
                  total_budget / bucket_merge::kMinWorkerBytes});
    const size_t worker_budget = total_budget / compaction_threads;

    std::cout << " [BucketManager] CompactIfNeeded: compacting "
              << candidates.size() << " bucket(s) ("
              << read_triggered << " read-triggered) with "
              << compaction_threads << " worker(s)..." << std::endl;

    if (worker_pool_ == nullptr || compaction_threads == 1) {
        for (Bucket* bucket : candidates) {
            bucket->Compact(dir, current_time, sstdata_manager_, file_cache_, worker_budget);
        }
    } else {
        // Submit only compaction_threads long-lived workers. Each worker pulls
        // the next independent bucket, which bounds both CPU and the large
        // per-bucket merge buffers even when bucket_count is much larger.
        std::atomic<size_t> next_bucket{0};
        std::vector<std::future<void>> futures;
        futures.reserve(compaction_threads);
        for (size_t i = 0; i < compaction_threads; ++i) {
            futures.emplace_back(worker_pool_->enqueue([&, this]() {
                while (true) {
                    size_t index = next_bucket.fetch_add(
                        1, std::memory_order_relaxed);
                    if (index >= candidates.size()) break;
                    candidates[index]->Compact(
                        dir, current_time, sstdata_manager_, file_cache_, worker_budget);
                }
            }));
        }
        std::exception_ptr first_error;
        for (auto& future : futures) {
            try {
                future.get();
            } catch (...) {
                // Drain every worker before local task state is destroyed.
                if (first_error == nullptr) {
                    first_error = std::current_exception();
                }
            }
        }
        if (first_error != nullptr) {
            std::rethrow_exception(first_error);
        }
    }
    if (background) {
        const auto finished = std::chrono::steady_clock::now();
        const auto elapsed_us = std::chrono::duration_cast<
            std::chrono::microseconds>(finished - started).count();
        background_compaction_count_.fetch_add(
            static_cast<uint64_t>(candidates.size()),
            std::memory_order_relaxed);
        background_compaction_time_us_.fetch_add(
            static_cast<uint64_t>(elapsed_us), std::memory_order_relaxed);
    }

    // Publish the new base/delta lists only after every bucket task completes.
    WriteManifest(dir);
}

// Workers repeatedly claim the highest-priority part job of any bucket, so a
// long merge of one hot part never holds back the other parts. Called with
// manager_mu_ held. A background pass ends when no job is eligible (or the
// timer is paused or stopped); a forced pass ends when every part is merged.
// A flush that leaves a part chain at bucket_part_max_deltas asks for one
// extra pass right away instead of waiting for the timer, which is also
// stopped during the end-of-write migration. At most one pass is queued.
void BucketManager::RequestPartsPass(Bucket* bucket) {
    if (!bucket->PartsMode() || worker_pool_ == nullptr || dir_.empty() ||
        current_time_ptr_ == nullptr)
        return;
    if (bucket->MaxPartChain() < std::max<uint32_t>(2, FLAGS_bucket_part_max_deltas)) return;
    if (parts_pass_queued_.exchange(true, std::memory_order_acq_rel)) return;
    parts_passes_in_flight_.fetch_add(1, std::memory_order_acq_rel);
    worker_pool_->enqueue([this] {
        parts_pass_queued_.store(false, std::memory_order_release);
        try {
            std::unique_lock<std::shared_mutex> manager_lock(manager_mu_);
            if (!compaction_timer_paused_.load(std::memory_order_acquire))
                CompactParts(dir_, *current_time_ptr_, false, false, true);
        } catch (const std::exception& error) {
            std::cerr << " [BucketManager] on-demand part merge failed: " << error.what()
                      << std::endl;
        }
        parts_passes_in_flight_.fetch_sub(1, std::memory_order_acq_rel);
    });
}

void BucketManager::CompactParts(const std::string& dir, uint64_t& current_time,
                                 bool force, bool background, bool on_demand) {
    const size_t requested_threads = std::max<uint32_t>(1, FLAGS_bucket_compaction_threads);
    const size_t pool_threads = FLAGS_thread_num == 0 ? 1 : size_t(FLAGS_thread_num);
    const size_t total_budget = size_t(FLAGS_bucket_compaction_memory_mib) << 20;
    if (total_budget < bucket_merge::kMinWorkerBytes)
        throw std::invalid_argument("bucket_compaction_memory_mib must be at least 1");
    // An on-demand pass already runs on a pool thread: it must not wait for
    // more pool workers, so it merges inline.
    const size_t threads = (worker_pool_ == nullptr || on_demand) ? 1 :
        std::min({requested_threads, pool_threads, total_budget / bucket_merge::kMinWorkerBytes});
    const size_t worker_budget = total_budget / threads;
    const auto started = std::chrono::steady_clock::now();

    std::mutex sched_mu;
    std::condition_variable sched_cv;
    size_t in_flight = 0;
    uint64_t jobs = 0;
    bool failed = false;
    std::exception_ptr first_error;
    const auto stopped = [&] {
        if ((background || on_demand) &&
            compaction_timer_paused_.load(std::memory_order_acquire))
            return true;
        return background && !compaction_timer_running_.load(std::memory_order_acquire);
    };
    const auto work = [&] {
        while (true) {
            Bucket* owner = nullptr;
            Bucket::PartJob job;
            {
                std::unique_lock<std::mutex> lk(sched_mu);
                size_t lost_claims = 0;
                while (true) {
                    if (failed || stopped()) return;
                    owner = nullptr;
                    Bucket::PartJob best;
                    for (auto& b : buckets_) {
                        Bucket::PartJob candidate;
                        if (b->BestPartJob(force, &candidate) &&
                            (owner == nullptr || candidate.priority > best.priority)) {
                            best = std::move(candidate);
                            owner = b.get();
                        }
                    }
                    if (owner != nullptr) {
                        if (owner->ClaimPartJob(best)) {
                            job = std::move(best);
                            ++in_flight;
                            ++jobs;
                            break;
                        }
                        // The part changed between the scan and the claim.
                        if (++lost_claims < 1000) continue;
                        return;
                    }
                    if (!force || in_flight == 0) return;
                    sched_cv.wait(lk);  // a running job may unblock more work
                }
            }
            try {
                owner->RunPartJob(job, dir, current_time, sstdata_manager_, worker_budget);
            } catch (...) {
                std::lock_guard<std::mutex> lk(sched_mu);
                if (!first_error) first_error = std::current_exception();
                failed = true;
            }
            {
                std::lock_guard<std::mutex> lk(sched_mu);
                --in_flight;
            }
            sched_cv.notify_all();
        }
    };

    if (worker_pool_ == nullptr || threads == 1) {
        work();
    } else {
        std::vector<std::future<void>> futures;
        futures.reserve(threads);
        for (size_t i = 0; i < threads; ++i) futures.emplace_back(worker_pool_->enqueue(work));
        for (auto& future : futures) {
            try {
                future.get();
            } catch (...) {
                if (!first_error) first_error = std::current_exception();
            }
        }
    }
    if (jobs > 0) {
        std::cout << " [BucketManager] CompactParts: " << jobs << " job(s), force=" << force
                  << ", workers=" << threads << std::endl;
    }
    if (background) {
        const auto elapsed_us = std::chrono::duration_cast<std::chrono::microseconds>(
            std::chrono::steady_clock::now() - started).count();
        background_compaction_count_.fetch_add(jobs, std::memory_order_relaxed);
        background_compaction_time_us_.fetch_add(static_cast<uint64_t>(elapsed_us),
                                                 std::memory_order_relaxed);
    }
    WriteManifest(dir);
    if (first_error) std::rethrow_exception(first_error);
}

size_t BucketManager::GetDeltaThreshold() {
    size_t t = FLAGS_bucket_delta_threshold;
    return t > 0 ? t : kDefaultDeltaThreshold;
}

void BucketManager::SetDeltaThreshold(size_t t) {
    FLAGS_bucket_delta_threshold = static_cast<uint32_t>(t);
}

size_t BucketManager::GetTotalDeltaCount() const {
    size_t total = 0;
    for (auto& b : buckets_) {
        total += b->GetDeltaCount();
    }
    return total;
}

void BucketManager::WriteManifest(const std::string& dir) const {
    if (dir.empty()) return;
    std::string mpath = dir + "/bucket.info";
    std::ofstream out(mpath, std::ios::out | std::ios::trunc);
    if (!out) {
        std::cout << " [BucketManager] WARNING: cannot write " << mpath
                  << std::endl;
        return;
    }
    for (size_t i = 0; i < buckets_.size(); ++i) {
        std::vector<SSTableCache*> ssts;
        buckets_[i]->GetAllSSTsFast(ssts, true);
        UnpinOnExit unpin{ssts};
        if (ssts.empty()) continue;
        out << i;
        for (SSTableCache* sst : ssts) {
            out << " " << sst->header.timeStamp;
        }
        out << "\n";
    }
    out.close();
    if (!buckets_.empty() && buckets_.front()->PartsMode()) {
        // bucket.info above lists every file (readable without parts); the
        // part layout itself goes to bucket.parts.
        const std::string ppath = dir + "/bucket.parts";
        const std::string tmp = ppath + ".tmp";
        {
            std::ofstream pout(tmp, std::ios::out | std::ios::trunc);
            if (!pout) {
                std::cout << " [BucketManager] WARNING: cannot write " << tmp << std::endl;
                return;
            }
            for (size_t i = 0; i < buckets_.size(); ++i) buckets_[i]->WriteParts(pout, i);
        }
        std::rename(tmp.c_str(), ppath.c_str());
    }
}

void BucketManager::LoadPartsManifest(const std::string& dir) {
    const std::string mpath = dir + "/bucket.parts";
    std::ifstream in(mpath);
    struct PendingPart {
        VertexId_t lo = 0;
        bool has_base = false;
        uint64_t base = 0;
        int group = -1;
        std::vector<std::pair<uint64_t, uint32_t>> deltas;
    };
    struct PendingBucket {
        std::vector<std::vector<uint64_t>> groups;
        std::vector<PendingPart> parts;
    };
    std::map<size_t, PendingBucket> pending;
    std::string line;
    while (std::getline(in, line)) {
        std::istringstream iss(line);
        std::string tag;
        size_t b = 0;
        if (!(iss >> tag >> b)) continue;
        if (tag == "F") {
            size_t g = 0, n = 0;
            iss >> g >> n;
            auto& groups = pending[b].groups;
            if (groups.size() <= g) groups.resize(g + 1);
            for (size_t k = 0; k < n; ++k) {
                uint64_t fid = 0;
                if (iss >> fid) groups[g].push_back(fid);
            }
        } else if (tag == "P") {
            PendingPart p;
            std::string base;
            size_t n = 0;
            iss >> p.lo >> base >> p.group >> n;
            if (base != "-") {
                p.has_base = true;
                p.base = std::stoull(base);
            }
            for (size_t k = 0; k < n; ++k) {
                std::string token;
                if (!(iss >> token)) break;
                const auto colon = token.find(':');
                p.deltas.emplace_back(std::stoull(token.substr(0, colon)),
                                      colon == std::string::npos
                                          ? 0u : static_cast<uint32_t>(std::stoul(token.substr(colon + 1))));
            }
            pending[b].parts.push_back(std::move(p));
        }
    }

    size_t restored_files = 0;
    for (auto& [b, state] : pending) {
        if (b >= buckets_.size()) continue;
        std::unordered_map<uint64_t, SSTableCache*> loaded;
        const auto load = [&](uint64_t fid) -> SSTableCache* {
            auto found = loaded.find(fid);
            if (found != loaded.end()) return found->second;
            const std::string path = dir + "/" + std::to_string(fid) + ".sst";
            SSTableCache* sst = LoadBucketSSTFile(path, sstdata_manager_);
            loaded[fid] = sst;
            if (sst == nullptr) {
                std::cout << " [BucketManager] WARNING: cannot reload " << path << std::endl;
                return nullptr;
            }
            for (const Index& idx_e : sst->indexes) {
                if (idx_e.key == std::numeric_limits<VertexId_t>::max()) continue;
                buckets_[b]->AddSrc(idx_e.key);
                MarkSrcInBucket(idx_e.key, b);
            }
            ++restored_files;
            if (current_time_ptr_ != nullptr && fid >= *current_time_ptr_) *current_time_ptr_ = fid + 1;
            return sst;
        };
        std::vector<std::vector<SSTableCache*>> groups;
        for (const auto& fids : state.groups) {
            auto& files = groups.emplace_back();
            for (uint64_t fid : fids)
                if (SSTableCache* sst = load(fid)) files.push_back(sst);
        }
        std::vector<Bucket::RestoredPart> parts;
        for (const auto& p : state.parts) {
            Bucket::RestoredPart& r = parts.emplace_back();
            r.lo = p.lo;
            r.base = p.has_base ? load(p.base) : nullptr;
            r.frozen_group = p.group;
            for (const auto& [fid, tier] : p.deltas)
                if (SSTableCache* sst = load(fid)) r.deltas.emplace_back(sst, tier);
        }
        buckets_[b]->RestoreParts(parts, groups);
    }
    std::cout << " [BucketManager] recovered " << restored_files << " SST file(s) in "
              << pending.size() << " bucket(s) from " << mpath << std::endl;
}

void BucketManager::LoadManifest(const std::string& dir) {
    if (dir.empty()) return;
    if (!buckets_.empty() && buckets_.front()->PartsMode() &&
        std::ifstream(dir + "/bucket.parts").good()) {
        LoadPartsManifest(dir);
        return;
    }
    std::string mpath = dir + "/bucket.info";
    std::ifstream in(mpath);
    if (!in) {
        std::cout << " [BucketManager] no " << mpath
                  << ", skip bucket recovery." << std::endl;
        return;
    }

    std::unordered_map<size_t, std::vector<uint64_t>> bucket_files;
    std::string line;
    while (std::getline(in, line)) {
        if (line.empty()) continue;
        std::istringstream iss(line);
        size_t idx = 0;
        iss >> idx;
        std::vector<uint64_t> fids;
        uint64_t fid = 0;
        while (iss >> fid) fids.push_back(fid);
        if (!fids.empty()) bucket_files[idx] = std::move(fids);
    }
    in.close();

    size_t restored_buckets = 0;
    size_t restored_files = 0;
    for (auto& kv : bucket_files) {
        if (kv.first >= buckets_.size()) continue;
        Bucket* b = buckets_[kv.first].get();
        std::vector<uint64_t> fids = std::move(kv.second);
        std::sort(fids.begin(), fids.end());  // base first, deltas ascending
        for (uint64_t fid : fids) {
            std::string path = dir + "/" + std::to_string(fid) + ".sst";
            SSTableCache* sst = LoadBucketSSTFile(path, sstdata_manager_);
            if (sst == nullptr) {
                std::cout << " [BucketManager] WARNING: cannot reload " << path
                          << std::endl;
                continue;
            }
            for (const Index& idx_e : sst->indexes) {
                if (idx_e.key == std::numeric_limits<VertexId_t>::max()) continue;
                b->AddSrc(idx_e.key);
                MarkSrcInBucket(idx_e.key, kv.first);
            }
            b->RestoreSST(sst);
            ++restored_files;
            if (current_time_ptr_ != nullptr
                && fid >= *current_time_ptr_) {
                // Keep currentTime monotonic: next file id must not collide
                // with any existing fid (regular SSTs or bucket SSTs).
                *current_time_ptr_ = fid + 1;
            }
        }
        ++restored_buckets;
    }
    std::cout << " [BucketManager] recovered " << restored_files
              << " SST file(s) across " << restored_buckets
              << " bucket(s) from " << mpath << std::endl;
}

void BucketManager::CollectLargeVertices(
    std::unordered_set<VertexId_t>& out) const {
    for (auto& b : buckets_) {
        const auto& srcs = b->GetSrcSet();
        out.insert(srcs.begin(), srcs.end());
    }
}

void BucketManager::StartCompactionTimer(const std::string& dir,
                                          uint64_t& current_time) {
    if (compaction_timer_running_.exchange(true)) return;
    compaction_timer_paused_.store(false, std::memory_order_release);

    uint32_t interval_ms = FLAGS_bucket_compaction_interval_ms;
    if (interval_ms == 0) interval_ms = kDefaultCompactionIntervalMs;

    std::string dir_copy = dir;
    compaction_thread_ = std::thread([this, dir_copy, &current_time, interval_ms]() {
        std::unique_lock<std::mutex> timer_lock(compaction_timer_mu_);
        while (compaction_timer_running_.load(std::memory_order_acquire)) {
            if (compaction_timer_cv_.wait_for(
                    timer_lock, std::chrono::milliseconds(interval_ms),
                    [this]() {
                      return !compaction_timer_running_.load(
                          std::memory_order_acquire);
                    })) {
                break;
            }
            timer_lock.unlock();
            try {
                CompactIfNeeded(dir_copy, current_time, 0, true);
            } catch (const std::exception& error) {
                std::cerr << " [BucketManager] background compaction failed: "
                          << error.what() << std::endl;
            } catch (...) {
                std::cerr << " [BucketManager] background compaction failed: "
                             "unknown exception" << std::endl;
            }
            timer_lock.lock();
        }
    });

    std::cout << " [BucketManager] compaction timer started, interval="
              << interval_ms << "ms, threshold=" << GetDeltaThreshold()
              << std::endl;
}

void BucketManager::StopCompactionTimer() {
    if (!compaction_timer_running_.exchange(false)) return;
    compaction_timer_cv_.notify_all();
    if (compaction_thread_.joinable()) {
        compaction_thread_.join();
    }
    std::cout << " [BucketManager] compaction timer stopped." << std::endl;
}

uint64_t BucketManager::GetMaxDeltaChain() const {
    uint64_t maximum = 0;
    for (const auto& bucket : buckets_) {
        maximum = std::max<uint64_t>(
            maximum, static_cast<uint64_t>(bucket->GetMaxDeltaCount()));
    }
    return maximum;
}

void BucketManager::PauseBackgroundCompactionsAndWait() {
    compaction_timer_paused_.store(true, std::memory_order_release);
    // CompactIfNeeded rechecks the pause flag after taking manager_mu_. Taking
    // and releasing it here therefore drains a compaction that already passed
    // the timer wake-up without allowing a queued one to start afterward.
    std::unique_lock<std::shared_mutex> manager_lock(manager_mu_);
}

void BucketManager::ResumeBackgroundCompactions() {
    compaction_timer_paused_.store(false, std::memory_order_release);
    compaction_timer_cv_.notify_all();
}

}  // namespace lsmgraph
