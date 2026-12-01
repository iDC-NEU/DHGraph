#pragma once

#include <cstdint>
#include <memory>
#include <variant>
#include <atomic>
#include <string>
#include <fstream>
#include <unordered_map>
#include "core/types.h"
#include "core/graph/edge.h"
#include "core/SSTable.h"
#include "core/MemTable.h"
#include "core/LargeMemTable.h"
#include "core/graph/edge.h"
#include "core/cache/BlockManager.h"
#include "core/cache/SSTDataCache.h"
#include "core/flags.h"
#include "core/utils.h"
#include "core/superversion.h"
#include "util/rocksdb/heap.h"
#include "util/livegraph/futex.hpp"
#include <map>
#include <queue>
#include <algorithm>
#include "core/cache/SSTDataManager.h"
#include "core/edge_iterator_base.h"
#include "core/del_record_manage.h"
#include "core/bucket.h"
#include "core/SSTEdgeIterator.h"

// #define USE_MADVISE  // 鏄惁寮€鍚痬map棰勮

namespace lsmgraph {

// Debug counters for profiling edge iteration
extern std::atomic<uint64_t> g_iter_created;
extern std::atomic<uint64_t> g_iter_next_calls;
extern std::atomic<uint64_t> g_iter_valid_calls;
extern std::atomic<uint64_t> g_iter_dst_id_calls;
extern std::atomic<uint64_t> g_sst_access;
extern std::atomic<uint64_t> g_lv_index_hit;
extern std::atomic<uint64_t> g_lv_index_miss;
extern std::atomic<uint64_t> g_lv_fastpath_edges;
extern std::atomic<uint64_t> g_lv_delta_count;
// Multi-run reads served by walking disjoint bucket runs vs by copying.
extern std::atomic<uint64_t> g_iter_disjoint_runs;
extern std::atomic<uint64_t> g_iter_materialized;
inline void reset_edge_counters() {
  g_iter_created.store(0);
  g_iter_next_calls.store(0);
  g_iter_valid_calls.store(0);
  g_iter_dst_id_calls.store(0);
  g_sst_access.store(0);
  g_lv_index_hit.store(0);
  g_lv_index_miss.store(0);
  g_lv_fastpath_edges.store(0);
  g_lv_delta_count.store(0);
  g_iter_disjoint_runs.store(0);
  g_iter_materialized.store(0);
}
inline void print_edge_counters(const std::string& label) {
  printf("  @%s_iter_created: %lu\n", label.c_str(), g_iter_created.load());
  printf("  @%s_iter_next: %lu\n", label.c_str(), g_iter_next_calls.load());
  printf("  @%s_iter_valid: %lu\n", label.c_str(), g_iter_valid_calls.load());
  printf("  @%s_iter_dst_id: %lu\n", label.c_str(), g_iter_dst_id_calls.load());
  printf("  @%s_sst_access: %lu\n", label.c_str(), g_sst_access.load());
  printf("  @%s_lv_index_hit: %lu\n", label.c_str(), g_lv_index_hit.load());
  printf("  @%s_lv_index_miss: %lu\n", label.c_str(), g_lv_index_miss.load());
  printf("  @%s_lv_fastpath_edges: %lu\n", label.c_str(), g_lv_fastpath_edges.load());
  printf("  @%s_lv_delta_count: %lu\n", label.c_str(), g_lv_delta_count.load());
  printf("  @%s_iter_disjoint_runs: %lu\n", label.c_str(), g_iter_disjoint_runs.load());
  printf("  @%s_iter_materialized: %lu\n", label.c_str(), g_iter_materialized.load());
}


    class EdgeIteratorNoDelete;

    class EdgeIteratorTraverse;

    class EdgeIteratorTraverseOpt; // 鍒╃敤鏁扮粍/bitmap/set鏉ラ伩鍏嶅璺綊锟?

    using EdgeIterator = EdgeIteratorNoDelete;
    // using EdgeIterator = EdgeIteratorTraverse;
    // using EdgeIterator = EdgeIteratorTraverseOpt;

    // 涓嶆帓搴忥紝浠呬粎鎸夌収椤哄簭涓茶繛鎵€鏈塻sttable椤哄簭璁块棶
#define NO_VIRTUAL  // use non-virtual EdgeIteratorWrapper for better performance
#ifndef NO_VIRTUAL

    class EdgeIteratorNoDelete {
    public:
      EdgeIteratorNoDelete(const VertexId_t src,
                           MemTable *newmemTable,
                           std::vector<std::vector<SSTableCache *> *> &fileMetaCache,
                           SSTDataManager &sstdata_manager,
                           LevelIndex *vid_to_levelIndex,
                           SuperVersion *sv,
                           DelRecordManage *del_record_manager,
                           BucketManager *bucket_manager,
                           int max_level,
                           SequenceNumber_t seq = MAX_SEQ_ID,
                           EdgeProjection projection = EdgeProjection::kFull,
                           SSTReadPattern pattern = SSTReadPattern::kDefault)
              : seq_(seq), sv_(sv), del_record_manager_(del_record_manager), bucket_manager_(bucket_manager),
                projection_(projection), read_pattern_(pattern) {
        if (max_level < 0) {
          return;
        }


#ifdef DEBUG_COST
        std::chrono::steady_clock::time_point iterate_level_0_t1 = std::chrono::steady_clock::now();
#endif
        // sstable
        // level-0
        if (max_level >= 1) {
          // 闇€瑕佹弧锟?fileID >= min_level_0_fid
          FileId_t min_level_0_fid = sv_->findex.get_min_level_0_fid();
          // ===== 大度点快速路径：通过专用索引定位 SST =====
          if (false /* BucketManager fast path TBD */) {
            std::vector<SSTableCache*> sst_list; /* BucketManager fast path TBD */
            for (SSTableCache* sst : sst_list) {
              if (seq_ <= sst->seq_) {
                continue;
              }
              if (sst->header.timeStamp >= min_level_0_fid
                  && src <= sst->header.maxKey
                  && src >= sst->header.minKey) {
                find_iterator_sst(sst, src, sstdata_manager);
              }
            }
          } else {
          // 常规路径：扫描 L0 所有 SST 文件
          for (auto sst_it: *(sv_->get_version()->GetLevel0Files())) {
            if (seq_ <= sst_it->seq_) {
              continue;
            }
            if (sst_it->header.timeStamp >= min_level_0_fid
                && src <= sst_it->header.maxKey
                && src >= sst_it->header.minKey) {
              find_iterator_sst(sst_it, src, sstdata_manager);
            }
          }
          }
        }
#ifdef DEBUG_COST
        std::chrono::steady_clock::time_point iterate_level_0_t2 = std::chrono::steady_clock::now();
        std::chrono::duration<double> iterate_level_0_span = std::chrono::duration_cast<std::chrono::duration<double>>(
            iterate_level_0_t2 - iterate_level_0_t1);
        write_add(&iterate_level_0, iterate_level_0_span.count());
#endif

#ifdef DEBUG_COST
        std::chrono::steady_clock::time_point iterate_level_1_t1 = std::chrono::steady_clock::now();
#endif
        // level>0, from levelindex
        if (max_level >= 2) {
          find_iterator_sst_by_levelindex(src, sstdata_manager,
                                          vid_to_levelIndex, max_level);
        }
#ifdef DEBUG_COST
        std::chrono::steady_clock::time_point iterate_level_1_t2 = std::chrono::steady_clock::now();
        std::chrono::duration<double> iterate_level_1_span = std::chrono::duration_cast<std::chrono::duration<double>>(
            iterate_level_1_t2 - iterate_level_1_t1);
        write_add(&iterate_level_1, iterate_level_1_span.count());
#endif

#ifdef DEBUG_COST
        std::chrono::steady_clock::time_point iterate_memtable_t1 = std::chrono::steady_clock::now();
#endif
        for (auto tb: sv_->get_memtable()) {
          if (seq_ <= tb->GetStartTime()) {
            continue;
          }
          it = std::shared_ptr<EdgeIteratorBase>(
                  new NeighBors::MemEdgeIterator(tb->get_vertex_adj(src),
                                                 tb->GetFid()));
          if (it->valid()) {
            // it_array.emplace_back(it);
            it_array.insert(it_array.begin(), it);
          }
        }

        // ===== 锟斤拷鹊锟組emTable锟斤拷锟斤拷锟斤拷锟斤拷锟斤拷锟斤拷锟叫伙拷跃锟侥达拷鹊锟斤拷 =====
        for (auto tb: sv_->get_large_memtable()) {
          if (seq_ <= tb->GetStartTime()) {
            continue;
          }
          auto large_it = std::shared_ptr<EdgeIteratorBase>(
                  new NeighBors::MemEdgeIterator(tb->get_vertex_adj(src),
                                                 tb->GetFid()));
          if (large_it->valid()) {
            it_array.insert(it_array.begin(), large_it);
          }
        }

#ifdef DEBUG_COST
        std::chrono::steady_clock::time_point iterate_memtable_t2 = std::chrono::steady_clock::now();
        std::chrono::duration<double> iterate_memtable_span = std::chrono::duration_cast<std::chrono::duration<double>>(
            iterate_memtable_t2 - iterate_memtable_t1);
        // query_time_find_level_0_index += query_time_find_index_time_span.count();
        write_add(&iterate_memtable, iterate_memtable_span.count());
#endif

#ifdef DEBUG_COST
        std::chrono::steady_clock::time_point iterate_find_first_t1 = std::chrono::steady_clock::now();
#endif
        if (!it_array.empty()) {
          findFirstValid();
        } else {
          it = nullptr;
        }
#ifdef DEBUG_COST
        std::chrono::steady_clock::time_point iterate_find_first_t2 = std::chrono::steady_clock::now();
        std::chrono::duration<double> iterate_find_first_span = std::chrono::duration_cast<std::chrono::duration<double>>(
            iterate_find_first_t2 - iterate_find_first_t1);
        write_add(&iterate_find_first, iterate_find_first_span.count());
#endif
      }

      void find_iterator_sst_by_levelindex(const VertexId_t src,
                                           SSTDataManager &sstdata_manager,
                                           LevelIndex *vid_to_levelIndex,
                                           int max_level) {
        uint32_t fileID = 0;
        uint32_t offset = 0;
        uint32_t next_offset = 0;

        MulLevelIndex &findex = sv_->findex;

        // for (int levelID = 0; levelID < LEVEL_INDEX_SIZE; levelID++) {
#ifndef MMAP_DIFF_SIZE_LEVEL_INDEX 
        for (int levelID = 0; levelID < max_level - 1; levelID++) {
#else   // 榛樿鐨勫拰hot/cold閮介渶瑕佹娴嬫瘡涓€涓猯evel
        for (int levelID = 0; levelID < findex.get_level_num(); levelID++) {
#endif
          if (FLAGS_support_mulversion == false) {
            int index_id = src * LEVEL_INDEX_SIZE + levelID;
            LevelIndex &findex = vid_to_levelIndex[index_id];
            fileID = findex.get_fileID();

            if (fileID == INVALID_File_ID) {
              continue;
            }

            offset = findex.get_offset();
            next_offset = findex.get_next_offset();
            assert(next_offset >= offset);
          } else {
            fileID = findex.get_fileID(levelID);

            if (fileID == INVALID_File_ID) {
              continue;
            }

            offset = findex.get_offset(levelID);
            next_offset = findex.get_next_offset(levelID);
            assert(next_offset >= offset);
          }

          uint32_t adj_size = (next_offset - offset) / sizeof(EdgeBody_t);
          g_sst_access.fetch_add(1, std::memory_order_relaxed);
          // std::string path = dataDir + "/"
          //                   + std::to_string(fileID) + ".sst";
          // std::cout << " path=" << path << std::endl;
          if (FLAGS_OPEN_SSTDATA_CACHE == true) {
            // SSTDataCache* sstcache = sstdata_cache[fileID];
            SSTDataCache *sstcache = sstdata_manager.get_data(fileID);
            assert(sstcache != nullptr);
            const auto view = sstcache->AdjacencyReadMappings(read_pattern_);
            std::shared_ptr<EdgeIteratorBase> it_temp = std::shared_ptr<EdgeIteratorBase>(
                    new SSTEdgeIterator(
                            (EdgeBody_t *) (view.bodies + offset),
                            view.properties,
                            adj_size,
                            fileID));
            if (it_temp->valid()) {
#ifdef USE_MADVISE
            utils::use_madvise(view.bodies, offset, adj_size);
#endif
              it_array.emplace_back(it_temp);
            }
          } else {
            // 鍙傝€僩et_edge()
            std::cout << " ToDo get_edges..." << std::endl;
          }
        }

      }

      Status find_iterator_sst(SSTableCache *sst_it, VertexId_t src,
                               SSTDataManager &sstdata_manager) {

        int pos = sst_it->get(src);

        // std::cout << " pos=" << pos << " path=" << (*sst_it)->path << std::endl;
        if (pos < 0) {
          return Status::kNotFound;
        }

        uint32_t offset = (sst_it->indexes)[pos].offset;
        uint32_t next_offset = (sst_it->indexes)[pos + 1].offset;

        if (FLAGS_OPEN_SSTDATA_CACHE == true) {
          // SSTDataCache* sstcache = sstdata_cache[sst_it->path];
          // SSTDataCache* sstcache = sstdata_cache[sst_it->header.timeStamp];
          SSTDataCache *sstcache = sstdata_manager.get_data(
                  sst_it->header.timeStamp);
          assert(sstcache != nullptr);
          uint32_t adj_size = (next_offset - offset) / sizeof(EdgeBody_t);
          assert(next_offset >= offset);
          g_sst_access.fetch_add(1, std::memory_order_relaxed);

          const auto view = sstcache->AdjacencyReadMappings(read_pattern_);
          std::shared_ptr<EdgeIteratorBase> it_temp = std::shared_ptr<EdgeIteratorBase>(
                  new SSTEdgeIterator(
                          (EdgeBody_t *) (view.bodies + offset),
                          view.properties,
                          adj_size,
                          sst_it->header.timeStamp));
          if (it_temp->valid()) {
#ifdef USE_MADVISE
            utils::use_madvise(view.bodies, offset, adj_size);
#endif
            it_array.emplace_back(it_temp);
          }
        } else {
          std::cout << " ToDo get_edges..." << std::endl;
        }
        return Status::kOk;
      }

      void init() {

      }

      bool valid() {
        return !(it == nullptr) && it->valid();
      }

      // 妫€鏌ntry鏄惁鍚堟硶
      bool check_entry_valid() {
        assert(it != nullptr && it->valid());
#ifdef DEBUG_COST
        std::chrono::steady_clock::time_point iterate_check_entry_valid_t1 = std::chrono::steady_clock::now();
#endif
      int64_t temp_seq = it->sequence();
// #ifdef DEBUG_COST
//         std::chrono::steady_clock::time_point iterate_find_first_t2 = std::chrono::steady_clock::now();
//         std::chrono::duration<double> iterate_find_first_span = std::chrono::duration_cast<std::chrono::duration<double>>(
//             iterate_find_first_t2 - iterate_find_first_t1);
//         write_add(&iterate_find_first, iterate_find_first_span.count());
// #endif
        if (temp_seq > seq_) {  // 璇讳笉鍒扮殑鐗堟湰锛屽お鏂颁簡
          return false;
        }
        // if (it->sequence() > seq_) {  // 璇讳笉鍒扮殑鐗堟湰锛屽お鏂颁簡
        //   return false;
        // }
#ifdef DEL_EDGE_SEPARATE
        if (!curr_have_map_) {
          // return !(it == nullptr) && it->valid();
          // std::cout << " debug...1" << std::endl;
          // std::cout << "   dst=" << it->dst_id()
          //           << " seq=" << it->sequence()
          //           << " mk=" << it->marker()
          //           << std::endl;
          if (it->marker() == true && it->sequence() < seq_) {
            // std::cout << "   debug...2" << std::endl;
            it->next();
            if (!it->IsMemTable()) { // 濡傛灉涓嶆槸memtable
              assert(it != nullptr); // 涓嬩竴鏉℃槸琚垹闄ょ殑璁板綍 娉ㄦ剰瀵逛簬memtable鐨勪笉锟?
              it->next();
            }
            return it->valid() && check_entry_valid();
          }
        } else {
          SequenceNumber_t eid = it->sequence();
          SequenceNumber_t del_time;
          if (del_record_manager_->get_time(
                  curr_deleted_edge_map_, eid, del_time)
              && del_time < seq_) {
            // std::cout << " find eid->time: " << eid << "->" << del_time << std::endl;
            // std::cout << "  this is: dst=" << it->dst_id()
            //           << " seq=" << it->sequence()
            //           << std::endl;
            it->next();
            if (!it->IsMemTable()) { // 濡傛灉涓嶆槸memtable
              assert(it != nullptr); // 涓嬩竴鏉℃槸琚垹闄ょ殑璁板綍 娉ㄦ剰瀵逛簬memtable鐨勪笉锟?
              it->next();
            }
            return it->valid() && check_entry_valid();
          } else {
            return true;
          }
        }
#endif
        return true;
      }

      // 鎵惧埌绗竴涓悎娉曟寚锟?
      void findFirstValid() {
        if (it_array.size() == 0) {
          it = nullptr;
          return;
        } else {
          it = nullptr;
          do {
            // std::cout << "switch it..." << std::endl;
            it = it_array.back();
            it_array.pop_back();
#ifdef DEL_EDGE_SEPARATE
            curr_have_map_ = del_record_manager_->find_eidmap(it->get_fid(),
                                                              curr_deleted_edge_map_);
            // if (curr_have_map_ == true) {
            //   std::cout << "+fid have a map. curr_have_map_" << std::endl;
            // } else {
            //   std::cout << " no find a map. curr_have_map_" << std::endl;
            // }
#endif
            // 鎵惧埌绗竴涓悎娉曠殑鎸囬拡锛屽苟涓斿€煎悎锟?
            while (valid() && !check_entry_valid()) {
              if (!valid()) {
                break;
              }
              it->next();
            }
          } while ((!valid() && !it_array.empty()));
          return;
        }
      }

      void next() {
        g_iter_next_calls.fetch_add(1, std::memory_order_relaxed);
        while (true) {
          if (!valid()) {
            return;
          }
          it->next();

          if (!valid()) {
            findFirstValid();
          }

          if (!valid() || check_entry_valid()) {
            break;
          }
        }
      }

      VertexId_t dst_id() {
        g_iter_dst_id_calls.fetch_add(1, std::memory_order_relaxed);
        return it->dst_id();
      }

      SequenceNumber_t sequence() {
        return it->sequence();
      }

      Marker_t marker() {
        return it->marker();
      }

      EdgeProperty_t edge_data() {
        if (projection_ == EdgeProjection::kTopologyOnly) return {};
        return it->edge_data();
      }

      void property_view(const char** data, size_t* size) const {
        if (projection_ == EdgeProjection::kTopologyOnly || !it || !it->valid()) {
          *data = nullptr; *size = 0; return;
        }
        property_view_buffer_ = it->edge_data();
        *data = property_view_buffer_.data(); *size = property_view_buffer_.size();
      }

      uint64_t materialized_property_bytes() const { return 0; }

      bool empty() {
        return it->empty();
      }

      size_t size() {
        return it->size();
      }

      bool compare(const std::shared_ptr<EdgeIteratorBase> r1,
                   const std::shared_ptr<EdgeIteratorBase> r2) {
        if (r1->dst_id() == r2->dst_id()) {
          return r1->sequence() > r2->sequence();
          // return r1->sequence() < r2->sequence();
        }
        return r1->dst_id() < r2->dst_id();
        // return r1->dst_id() > r2->dst_id();
      }

      // clear all points
      ~EdgeIteratorNoDelete() {
        it_array.clear();
        // delete sv_;
      }

    private:
      std::shared_ptr<EdgeIteratorBase> it = nullptr;
      std::vector<std::shared_ptr<EdgeIteratorBase>> it_array;
      SuperVersion *sv_;
      SequenceNumber_t seq_;
      EidToTimeMap *curr_deleted_edge_map_;
      DelRecordManage *del_record_manager_;
  BucketManager *bucket_manager_;
      bool curr_have_map_;
      EdgeProjection projection_;
      SSTReadPattern read_pattern_;
      mutable EdgeProperty_t property_view_buffer_;
    };

#else

    // ===== Iterator over one src's edges held in a Bucket SST or bucket
    // in-memory buffer. It owns its body/property buffers, so it is safe to
    // keep in it_array after the constructing frame returns. =====
    class BucketSSTEdgeIterator : public EdgeIteratorBase {
    public:
      BucketSSTEdgeIterator() = default;

      // View into an SSTDataCache mmap. Does not own the buffers; the cache
      // lives until SSTDataManager destruction (after all iterators).
      BucketSSTEdgeIterator(const EdgeBody_t* bodies, const char* props,
                            EdgePropertyOffset_t prop_base, size_t props_size,
                            size_t body_num, FileId_t fid = INVALID_File_ID)
          : bodies_owned_(nullptr), props_owned_(nullptr),
            bodies_(bodies), props_(props), prop_base_(prop_base),
            props_size_(props_size), body_num_(body_num), fid_(fid) {}

      // Owned buffers (file-I/O fallback path).
      BucketSSTEdgeIterator(std::shared_ptr<std::vector<EdgeBody_t>> bodies,
                            std::shared_ptr<std::string> props,
                            EdgePropertyOffset_t prop_base,
                            size_t body_num,
                            FileId_t fid = INVALID_File_ID)
          : bodies_owned_(std::move(bodies)), props_owned_(std::move(props)),
            bodies_(bodies_owned_->data()), props_(props_owned_->data()),
            prop_base_(prop_base), props_size_(props_owned_->size()),
            body_num_(body_num), fid_(fid) {}

      bool valid() const override { return cursor_ < body_num_; }
      void next() override { ++cursor_; }
      VertexId_t dst_id() const override { return bodies_[cursor_].get_dst(); }
      SequenceNumber_t sequence() const override { return bodies_[cursor_].get_seq(); }
      Marker_t marker() const override { return bodies_[cursor_].get_marker(); }

      EdgeProperty_t edge_data() const override {
        if (!valid()) return EdgeProperty_t();
        const EdgeBody_t& body = bodies_[cursor_];
        EdgePropertyOffset_t off = body.get_prop_pointer();
        EdgePropertyOffset_t nxt = bodies_[cursor_ + 1].get_prop_pointer();
        if (nxt <= off || off < prop_base_ || nxt > prop_base_ + props_size_)
          return EdgeProperty_t();
        return EdgeProperty_t(props_ + (off - prop_base_), nxt - off);

      }
      void property_view(const char** pp, size_t* pl) const {
        if (!valid()) { *pp = nullptr; *pl = 0; return; }
        const EdgeBody_t& body = bodies_[cursor_];
        EdgePropertyOffset_t off = body.get_prop_pointer();
        EdgePropertyOffset_t nxt = bodies_[cursor_ + 1].get_prop_pointer();
        if (nxt <= off || off < prop_base_ || nxt > prop_base_ + props_size_) {
          *pp = nullptr; *pl = 0;
        } else {
          *pp = props_ + (off - prop_base_);
          *pl = static_cast<size_t>(nxt - off);
        }
      }

      bool empty() const override { return body_num_ == 0; }
      size_t size() const override { return body_num_; }
      FileId_t get_fid() const override { return fid_; }
      bool IsMemTable() const override { return false; }
      // First and last dst of a non-empty run (runs are dst-sorted).
      void dst_bounds(VertexId_t* first, VertexId_t* last) const {
        *first = bodies_[0].get_dst();
        *last = bodies_[body_num_ - 1].get_dst();
      }

    private:
      std::shared_ptr<std::vector<EdgeBody_t>> bodies_owned_;
      std::shared_ptr<std::string> props_owned_;
      const EdgeBody_t* bodies_ = nullptr;
      const char* props_ = nullptr;
      EdgePropertyOffset_t prop_base_ = 0;
      size_t props_size_ = 0;
      size_t body_num_ = 0;
      size_t cursor_ = 0;
      FileId_t fid_ = INVALID_File_ID;
    };

    class EdgeIteratorWrapper {
    public:
      enum IteratorType {
        MEM_ITR,
        SST_ITR,
        BUCKET_SST_ITR,
      };

      explicit EdgeIteratorWrapper() : type_(SST_ITR), sst_it_(nullptr) {}

      explicit EdgeIteratorWrapper(const NeighBors *edges, FileId_t fid = INVALID_File_ID) : type_(MEM_ITR), mem_it_
              (std::make_shared<NeighBors::MemEdgeIterator>(edges, fid)) {}

      explicit EdgeIteratorWrapper(std::shared_ptr<BucketSSTEdgeIterator> it)
          : type_(BUCKET_SST_ITR), bucket_sst_it_(std::move(it)) {}

      EdgeIteratorWrapper(EdgeBody_t *body_data,
                          char *property_data,
                          size_t body_num,
                          FileId_t fid = INVALID_File_ID) :
              type_(SST_ITR), sst_it_(std::make_shared<SSTEdgeIterator>(body_data, property_data,
                                                                        body_num,
                                                                        fid)) {}

      EdgeIteratorWrapper(EdgeIteratorWrapper &&rhs) noexcept : type_(rhs.type_) {
        switch (type_) {
          case MEM_ITR:
            new (&mem_it_) std::shared_ptr<NeighBors::MemEdgeIterator>(
                std::move(rhs.mem_it_));
            break;
          case SST_ITR:
            new (&sst_it_) std::shared_ptr<SSTEdgeIterator>(
                std::move(rhs.sst_it_));
            break;
          case BUCKET_SST_ITR:
            new (&bucket_sst_it_) std::shared_ptr<BucketSSTEdgeIterator>(
                std::move(rhs.bucket_sst_it_));
            break;
        }
      }

      ~EdgeIteratorWrapper() {
        // Destroy the active union member: with an empty destructor the
        // shared_ptrs are never released, so every get_edges call leaked its
        // iterator objects (+ per-src dedup buffers). On it-2004 BFS that is
        // tens of millions of allocations -> gigabytes of anonymous memory
        // and 34G-cap page-cache thrashing.
        switch (type_) {
          case MEM_ITR:
            mem_it_.~shared_ptr<NeighBors::MemEdgeIterator>();
            break;
          case SST_ITR:
            sst_it_.~shared_ptr<SSTEdgeIterator>();
            break;
          case BUCKET_SST_ITR:
            bucket_sst_it_.~shared_ptr<BucketSSTEdgeIterator>();
            break;
        }
      }


      inline bool valid() const {
        switch (type_) {
          case MEM_ITR:
            return mem_it_->valid();
          case SST_ITR:
            return sst_it_->valid();
          case BUCKET_SST_ITR:
            return bucket_sst_it_->valid();
        }
      }

      inline void next() {
        switch (type_) {
          case MEM_ITR:
            mem_it_->next();
            break;
          case SST_ITR:
            sst_it_->next();
            break;
          case BUCKET_SST_ITR:
            bucket_sst_it_->next();
            break;
        }
      }

      inline VertexId_t dst_id() const {
        switch (type_) {
          case MEM_ITR:
            return mem_it_->dst_id();
          case SST_ITR:
            return sst_it_->dst_id();
          case BUCKET_SST_ITR:
            return bucket_sst_it_->dst_id();
        }
      }

      inline SequenceNumber_t sequence() const {
        switch (type_) {
          case MEM_ITR:
            return mem_it_->sequence();
          case SST_ITR:
            return sst_it_->sequence();
          case BUCKET_SST_ITR:
            return bucket_sst_it_->sequence();
        }
      }

      inline Marker_t marker() const {
        switch (type_) {
          case MEM_ITR:
            return mem_it_->marker();
          case SST_ITR:
            return sst_it_->marker();
          case BUCKET_SST_ITR:
            return bucket_sst_it_->marker();
        }
      }

      inline bool empty() const {
        switch (type_) {
          case MEM_ITR:
            return mem_it_->empty();
          case SST_ITR:
            return sst_it_->empty();
          case BUCKET_SST_ITR:
            return bucket_sst_it_->empty();
        }
      }

      inline size_t size() const {
        switch (type_) {
          case MEM_ITR:
            return mem_it_->size();
          case SST_ITR:
            return sst_it_->size();
          case BUCKET_SST_ITR:
            return bucket_sst_it_->size();
        }
      }

      inline EdgeProperty_t edge_data() {
        switch (type_) {
          case MEM_ITR:
            return mem_it_->edge_data();
          case SST_ITR:
            return sst_it_->edge_data();
          case BUCKET_SST_ITR:
            return bucket_sst_it_->edge_data();
        }

      }
      inline void property_view(const char** pp, size_t* pl) const {
        switch (type_) {
          case MEM_ITR:
            mem_it_->property_view(pp, pl);
            break;
          case SST_ITR:
            sst_it_->property_view(pp, pl);
            break;
          case BUCKET_SST_ITR:
            bucket_sst_it_->property_view(pp, pl);
            break;
        }
      }

      inline FileId_t get_fid() {
        switch (type_) {
          case MEM_ITR:
            return mem_it_->get_fid();
          case SST_ITR:
            return sst_it_->get_fid();
          case BUCKET_SST_ITR:
            return bucket_sst_it_->get_fid();
        }
      }

      inline bool IsMemTable() {
        switch (type_) {
          case MEM_ITR:
            return true;
          case SST_ITR:
            return false;
          case BUCKET_SST_ITR:
            return false;
        }
      }

      // [first, last] dst of an unconsumed bucket run; false for other kinds.
      inline bool bucket_dst_bounds(VertexId_t* first, VertexId_t* last) const {
        if (type_ != BUCKET_SST_ITR || bucket_sst_it_->empty()) return false;
        bucket_sst_it_->dst_bounds(first, last);
        return true;
      }

    private:
      IteratorType type_;
      union {
        std::shared_ptr<SSTEdgeIterator> sst_it_;
        std::shared_ptr<NeighBors::MemEdgeIterator> mem_it_;
        std::shared_ptr<BucketSSTEdgeIterator> bucket_sst_it_;
      };
    };

    class EdgeIteratorNoDelete {
    public:
      EdgeIteratorNoDelete(const VertexId_t src,
                           MemTable *newmemTable,
                           std::vector<std::vector<SSTableCache *> *> &fileMetaCache,
                           SSTDataManager &sstdata_manager,
                           LevelIndex *vid_to_levelIndex,
                           SuperVersion *sv,
                           DelRecordManage *del_record_manager,
                            BucketManager *bucket_manager,
                            int max_level,
                            bool is_large_vertex = false,
                            bool skip_lsm = false,
                            SequenceNumber_t seq = MAX_SEQ_ID,
                            EdgeProjection projection = EdgeProjection::kFull,
                            SSTReadPattern pattern = SSTReadPattern::kDefault)
                : it(nullptr), flag(false), is_large_vertex_(is_large_vertex),
                  skip_lsm_(skip_lsm && is_large_vertex), seq_(seq), sv_(sv),
                  del_record_manager_(del_record_manager),
                  bucket_manager_(bucket_manager), projection_(projection), read_pattern_(pattern) {
        g_iter_created.fetch_add(1, std::memory_order_relaxed);
        if (max_level < 0 && !is_large_vertex_) {
          return;
        }

#ifdef DEBUG_COST
        std::chrono::steady_clock::time_point iterate_memtable_t1 = std::chrono::steady_clock::now();
#endif
        if (!skip_lsm_) {
          for (auto tb: sv_->get_memtable()) {
            // The start time is the table's first sequence, and the cut is
            // inclusive: a table starting at seq_ may hold a visible write.
            if (seq_ < tb->GetStartTime()) {
              continue;
            }
            EdgeIteratorWrapper temp_itr(tb->get_vertex_adj(src),
                                         tb->GetFid());
            if (temp_itr.valid()) {
              it_array.emplace_back(std::move(temp_itr));
            }
          }
        }
        // Large vertex without regular-LSM history (max_level < 1): all edges
        // live in buckets, load them regardless of the level index.
        if (is_large_vertex_ && max_level < 1) {
          g_lv_index_hit.fetch_add(1, std::memory_order_relaxed);
          load_bucket_iterators(src, sstdata_manager);
        }
#ifdef DEBUG_COST
        std::chrono::steady_clock::time_point iterate_memtable_t2 = std::chrono::steady_clock::now();
    std::chrono::duration<double> iterate_memtable_span = std::chrono::duration_cast<std::chrono::duration<double>>(
        iterate_memtable_t2 - iterate_memtable_t1);
    // query_time_find_level_0_index += query_time_find_index_time_span.count();
    write_add(&iterate_memtable, iterate_memtable_span.count());
#endif

#ifdef DEBUG_COST
        std::chrono::steady_clock::time_point iterate_level_0_t1 = std::chrono::steady_clock::now();
#endif
        // sstable
        // level-0
        if (max_level >= 1) {
          // 闇€瑕佹弧锟?fileID >= min_level_0_fid
          FileId_t min_level_0_fid = sv_->findex.get_min_level_0_fid();
          // ===== 大度点快速路径：通过专用索引定位 SST =====
          if (is_large_vertex_) {
            g_lv_index_hit.fetch_add(1, std::memory_order_relaxed);
            load_bucket_iterators(src, sstdata_manager);
          } else {
            g_lv_index_miss.fetch_add(1, std::memory_order_relaxed);
          }
          // Time-domain L0 scan; skipped for consolidated large vertices.
          if (!skip_lsm_) {
            for (auto sst_it: *(sv_->get_version()->GetLevel0Files())) {
              // seq_ of an L0 file is its MemTable's start time (see above).
              if (seq_ < sst_it->seq_) {
                continue;
              }
              if (sst_it->header.timeStamp >= min_level_0_fid
                  && src <= sst_it->header.maxKey
                  && src >= sst_it->header.minKey) {
                find_iterator_sst(sst_it, src, sstdata_manager);
              }
            }
          }
        }
#ifdef DEBUG_COST
        std::chrono::steady_clock::time_point iterate_level_0_t2 = std::chrono::steady_clock::now();
    std::chrono::duration<double> iterate_level_0_span = std::chrono::duration_cast<std::chrono::duration<double>>(
        iterate_level_0_t2 - iterate_level_0_t1);
    write_add(&iterate_level_0, iterate_level_0_span.count());
#endif

#ifdef DEBUG_COST
        std::chrono::steady_clock::time_point iterate_level_1_t1 = std::chrono::steady_clock::now();
#endif
        // level>0, from levelindex
        if (max_level >= 2 && !skip_lsm_) {
          find_iterator_sst_by_levelindex(src, sstdata_manager,
                                          vid_to_levelIndex, max_level);
        }
#ifdef DEBUG_COST
        std::chrono::steady_clock::time_point iterate_level_1_t2 = std::chrono::steady_clock::now();
    std::chrono::duration<double> iterate_level_1_span = std::chrono::duration_cast<std::chrono::duration<double>>(
        iterate_level_1_t2 - iterate_level_1_t1);
    write_add(&iterate_level_1, iterate_level_1_span.count());
#endif

#ifdef DEBUG_COST
        std::chrono::steady_clock::time_point iterate_find_first_t1 = std::chrono::steady_clock::now();
#endif
        // Dispatch once per iterator; the hot collection/copy loops have no
        // runtime projection branch and share the same visibility/winner rule.
        if (projection_ == EdgeProjection::kTopologyOnly) dedup_and_finalize<false>();
        else dedup_and_finalize<true>();
        if (!it_array.empty()) {
          flag = true;
          findFirstValid();
        } else {
          it = nullptr;
        }
#ifdef DEBUG_COST
        std::chrono::steady_clock::time_point iterate_find_first_t2 = std::chrono::steady_clock::now();
    std::chrono::duration<double> iterate_find_first_span = std::chrono::duration_cast<std::chrono::duration<double>>(
        iterate_find_first_t2 - iterate_find_first_t1);
    write_add(&iterate_find_first, iterate_find_first_span.count());
#endif
      }

      void find_iterator_sst_by_levelindex(const VertexId_t src,
                                           SSTDataManager &sstdata_manager,
                                           LevelIndex *vid_to_levelIndex,
                                           int max_level) {
        uint32_t fileID = 0;
        uint32_t offset = 0;
        uint32_t next_offset = 0;

        MulLevelIndex &findex = sv_->findex;

        // for (int levelID = 0; levelID < LEVEL_INDEX_SIZE; levelID++) {
        for (int levelID = 0; levelID < max_level - 1; levelID++) {
          if (FLAGS_support_mulversion == false) {
            int index_id = src * LEVEL_INDEX_SIZE + levelID;
            LevelIndex &findex = vid_to_levelIndex[index_id];
            fileID = findex.get_fileID();

            if (fileID == INVALID_File_ID) {
              continue;
            }

            offset = findex.get_offset();
            next_offset = findex.get_next_offset();
            assert(next_offset >= offset);
          } else {
            fileID = findex.get_fileID(levelID);

            if (fileID == INVALID_File_ID) {
              continue;
            }

            offset = findex.get_offset(levelID);
            next_offset = findex.get_next_offset(levelID);
            assert(next_offset >= offset);
          }

          uint32_t adj_size = (next_offset - offset) / sizeof(EdgeBody_t);
          // std::string path = dataDir + "/"
          //                   + std::to_string(fileID) + ".sst";
          // std::cout << " path=" << path << std::endl;
          if (FLAGS_OPEN_SSTDATA_CACHE == true) {
            // SSTDataCache* sstcache = sstdata_cache[fileID];
            SSTDataCache *sstcache = sstdata_manager.get_data(fileID);
            assert(sstcache != nullptr);
            const auto view = sstcache->AdjacencyReadMappings(read_pattern_);
            EdgeIteratorWrapper temp_itr((EdgeBody_t *) (view.bodies + offset),
                                         view.properties,
                                         adj_size,
                                         fileID);
            if (temp_itr.valid()) {
              it_array.emplace_back(std::move(temp_itr));
            }
          } else {
            // 鍙傝€僩et_edge()
            std::cout << " ToDo get_edges..." << std::endl;
          }
        }

      }

      Status find_iterator_sst(SSTableCache *sst_it, VertexId_t src,
                               SSTDataManager &sstdata_manager) {

        int pos = sst_it->get(src);

        // std::cout << " pos=" << pos << " path=" << (*sst_it)->path << std::endl;
        if (pos < 0) {
          return Status::kNotFound;
        }

        uint32_t offset = (sst_it->indexes)[pos].offset;
        uint32_t next_offset = (sst_it->indexes)[pos + 1].offset;

        if (FLAGS_OPEN_SSTDATA_CACHE == true) {
          // SSTDataCache* sstcache = sstdata_cache[sst_it->path];
          // SSTDataCache* sstcache = sstdata_cache[sst_it->header.timeStamp];
          SSTDataCache *sstcache = sstdata_manager.get_data(
                  sst_it->header.timeStamp);
          assert(sstcache != nullptr);
          uint32_t adj_size = (next_offset - offset) / sizeof(EdgeBody_t);
          assert(next_offset >= offset);

          const auto view = sstcache->AdjacencyReadMappings(read_pattern_);
          EdgeIteratorWrapper temp_itr((EdgeBody_t *) (view.bodies + offset),
                                       view.properties,
                                       adj_size,
                                       sst_it->header.timeStamp);
          if (temp_itr.valid()) {
            it_array.emplace_back(std::move(temp_itr));
          }
        } else {
          auto itr = ReadFileRange(*sst_it, offset, (next_offset - offset) / sizeof(EdgeBody_t),
                                   projection_ == EdgeProjection::kFull);
          if (itr && itr->valid()) it_array.emplace_back(EdgeIteratorWrapper(std::move(itr)));
        }
        return Status::kOk;
      }

      void init() {

      }

      bool valid() {
        return it != nullptr && it->valid();
      }

      // 妫€鏌ntry鏄惁鍚堟硶
      bool check_entry_valid() {
        assert(it != nullptr && it->valid());
        while (it->valid()) {
          if (it->sequence() > seq_) {
            // Only this version is too new. A later record of the same dst
            // may be visible at the cut, including in a single raw SST.
            it->next();
            continue;
          }
          // The cut is inclusive (see the visibility check above), so a
          // delete at exactly seq_ applies.
          bool deleted = it->marker() && it->sequence() <= seq_;
#ifdef DEL_EDGE_SEPARATE
          SequenceNumber_t del_time;
          deleted = deleted || (curr_have_map_ &&
              del_record_manager_->get_time(curr_deleted_edge_map_, it->sequence(), del_time) && del_time <= seq_);
#endif
          if (!deleted) return true;
          // Materialized iterators have one winner per dst; raw SSTs may
          // retain multiple versions. Skip this key, never an assumed pair.
          const auto deleted_dst = it->dst_id();
          do { it->next(); } while (it->valid() && it->dst_id() == deleted_dst);
        }
        return false;
      }

      void findFirstValid() {
        it = nullptr;
        while (!it_array.empty()) {
          // Select the newest (top) iterator WITHOUT popping it: it stays in
          // the stack while it is the active iterator and is popped only once
          // exhausted. Popping first would destroy the wrapper this pointer
          // points at -- a use-after-free now that ~EdgeIteratorWrapper
          // actually releases its shared_ptr.
          it = &it_array.back();
#ifdef DEL_EDGE_SEPARATE
          curr_have_map_ = del_record_manager_->find_eidmap(it->get_fid(),
                                                            curr_deleted_edge_map_);
#endif
          while (it->valid() && !check_entry_valid()) {
            if (it->valid()) it->next();
          }
          if (it->valid()) {
            return;
          }
          it = nullptr;
          it_array.pop_back();
        }
      }

      void next() {
        if (!valid()) return;
        const auto previous_dst = it->dst_id();
        do { it->next(); } while (it->valid() && it->dst_id() == previous_dst);

        // Skip the returned key once, then seek by version. The validity
        // helper returns false only after exhausting this input; retrying a
        // whole-key skip would discard an older visible version of a NEW dst.
        if (it->valid() && check_entry_valid()) return;
        it = nullptr;
        it_array.pop_back();
        findFirstValid();
      }

      VertexId_t dst_id() {
        return it->dst_id();
      }

      SequenceNumber_t sequence() {
        return it->sequence();
      }

      Marker_t marker() {
        return it->marker();
      }

      EdgeProperty_t edge_data() {
        if (projection_ == EdgeProjection::kTopologyOnly) return {};
        return it->edge_data();
      }

      // Bytes appended/read into this iterator's owned property buffers only.
      // Instance-local and updated once per buffer, never a per-edge atomic.
      uint64_t materialized_property_bytes() const { return materialized_property_bytes_; }

      // Valid until this iterator advances or is destroyed: the bytes live in
      // a pinned bucket file or mapped SST, the MemTable, or a buffer owned
      // by the current run.
      void property_view(const char** data, size_t* size) const {
        if (projection_ == EdgeProjection::kTopologyOnly || !it || !it->valid()) {
          *data = nullptr; *size = 0; return;
        }
        it->property_view(data, size);
      }

      bool empty() {
        return it->empty();
      }

      size_t size() {
        return it->size();
      }

      bool compare(const std::shared_ptr<EdgeIteratorBase> r1,
                   const std::shared_ptr<EdgeIteratorBase> r2) {
        if (r1->dst_id() == r2->dst_id()) {
          return r1->sequence() > r2->sequence();
          // return r1->sequence() < r2->sequence();
        }
        return r1->dst_id() < r2->dst_id();
        // return r1->dst_id() > r2->dst_id();
      }

      // clear all points
      ~EdgeIteratorNoDelete() {
        it_array.clear();
        release_bucket_pins();
        // delete sv_;
      }

      // Bucket files stay mapped while runs in it_array may still read them.
      void release_bucket_pins() {
        UnpinBucketSSTs(pinned_bucket_ssts_);
        pinned_bucket_ssts_.clear();
      }

      // Load iterators over a large vertex's bucket data: persistent SST chain
      // (base + deltas) first, then the in-memory buffer (newest, so it is
      // popped first by findFirstValid's back-to-front order).
    private:
      struct BucketReadScratch {
        std::unordered_map<std::string, std::unique_ptr<std::ifstream>> files;
        std::unordered_map<std::string, std::unique_ptr<std::ifstream>> property_files;
        std::vector<SSTableCache*> ssts;
      };
      static BucketReadScratch& bucket_read_scratch() {
        // Preserve the existing thread-local file cache across projections.
        static thread_local BucketReadScratch scratch;
        return scratch;
      }

      std::shared_ptr<BucketSSTEdgeIterator> ReadFileRange(const SSTableCache& sst,
                uint64_t body_offset, size_t edge_count, bool with_properties,
                const BucketDstRange* range = nullptr) {
        auto& scratch = bucket_read_scratch();
        auto* file = OpenFileCachedTL(scratch.files, sst.path);
        if (!file->is_open() || edge_count == 0) return {};
        if (range) {
          auto lower = [&](size_t lo, VertexId_t dst) {
            size_t hi = edge_count;
            while (lo < hi) {
              const size_t mid = lo + (hi - lo) / 2;
              EdgeBody_t body{};
              file->clear();
              file->seekg(body_offset + mid * sizeof(body));
              if (!file->read(reinterpret_cast<char*>(&body), sizeof(body)))
                throw std::runtime_error("short SST range seek: " + sst.path);
              if (body.get_dst() < dst) lo = mid + 1;
              else hi = mid;
            }
            return lo;
          };
          const size_t first = lower(0, range->begin);
          const size_t end = lower(first, range->end);
          if (first == end) return {};
          body_offset += first * sizeof(EdgeBody_t);
          edge_count = end - first;
        }
        auto bodies = std::make_shared<std::vector<EdgeBody_t>>(edge_count + 1);
        file->clear();
        file->seekg(body_offset);
        if (!file->read(reinterpret_cast<char*>(bodies->data()), bodies->size() * sizeof(EdgeBody_t)))
          throw std::runtime_error("short SST edge range: " + sst.path);
        const auto first = bodies->front().get_prop_pointer();
        const auto last = bodies->back().get_prop_pointer();
        auto props = std::make_shared<std::string>();
        if (with_properties && last > first) {
          auto* pfile = OpenFileCachedTL(scratch.property_files, sst.path + "_p");
          if (pfile->is_open()) {
            props->resize(last - first);
            pfile->clear();
            pfile->seekg(first);
            if (!pfile->read(props->data(), props->size()))
              throw std::runtime_error("short SST property range: " + sst.path);
          }
          materialized_property_bytes_ += props->size();
        }
        return std::make_shared<BucketSSTEdgeIterator>(bodies, props, first, edge_count,
                                                        sst.header.timeStamp);
      }

    public:
      EdgeIteratorNoDelete(VertexId_t src, SequenceNumber_t seq, BucketDstRange range,
                           DelRecordManage* deletes, BucketManager* buckets, SSTDataManager& data)
          : flag(false), it(nullptr), sv_(nullptr), seq_(seq), del_record_manager_(deletes),
            bucket_manager_(buckets), is_large_vertex_(true), skip_lsm_(true),
            projection_(EdgeProjection::kFull), read_pattern_(SSTReadPattern::kScan) {
        g_iter_created.fetch_add(1, std::memory_order_relaxed);
        if (range.begin == range.end) return;
        load_bucket_iterators_projected<true>(src, data, &range);
        dedup_and_finalize<true>();
        flag = !it_array.empty();
        if (flag) findFirstValid();
      }

    private:
      void load_bucket_iterators(const VertexId_t src,
                                 SSTDataManager &sstdata_manager) {
        if (projection_ == EdgeProjection::kTopologyOnly)
          load_bucket_iterators_projected<false>(src, sstdata_manager);
        else load_bucket_iterators_projected<true>(src, sstdata_manager);
      }

      template<bool WithProperties>
      void load_bucket_iterators_projected(const VertexId_t src,
                                          SSTDataManager &sstdata_manager,
                                          const BucketDstRange* range = nullptr) {
        if (bucket_manager_ == nullptr) return;
        std::vector<Bucket*> buckets;
        bucket_manager_->GetBucketsBySrc(src, buckets);
        if (range) {
          buckets.erase(std::remove_if(buckets.begin(), buckets.end(), [&](const Bucket* b) {
            return b->GetDstEnd() <= range->begin || b->GetDstStart() >= range->end;
          }), buckets.end());
        }
        if (buckets.empty()) return;
        // Ask for all fragments of src before the per-file iterators fault
        // them in one by one.
        if (FLAGS_bucket_read_prefetch)
          bucket_manager_->PrefetchVertexFragments(src, buckets);
        pinned_bucket_ssts_.reserve(buckets.size());

        auto& scratch = bucket_read_scratch();
        auto& tl_ssts = scratch.ssts;

        // 1. Persistent SSTs (base first, deltas old -> new)
        const bool record_read_debt = FLAGS_bucket_read_compaction;
        for (Bucket* b : buckets) {
          b->GetSSTsForSrc(src, tl_ssts, true, false);
          pinned_bucket_ssts_.insert(pinned_bucket_ssts_.end(),
                                     tl_ssts.begin(), tl_ssts.end());
          size_t src_fragments = 0;
          uint64_t src_edges = 0;
          for (SSTableCache* sst : tl_ssts) {
            int pos = sst->get(src);
            if (pos < 0) continue;
            uint32_t offset = sst->indexes[pos].offset;
            uint32_t next_offset = sst->indexes[pos + 1].offset;
            size_t edge_count = (next_offset - offset) / sizeof(EdgeBody_t);
            if (edge_count == 0) continue;
            ++src_fragments;
            src_edges += edge_count;

            std::shared_ptr<BucketSSTEdgeIterator> itr;
            SSTDataCache* data = nullptr;
            try {
              data = sstdata_manager.get_data(sst->header.timeStamp);
            } catch (...) {}
            if (data != nullptr &&
                (data->GetEdgeData() ==
                     reinterpret_cast<char*>(MAP_FAILED) ||
                 (WithProperties && data->GetPropertyData() ==
                     reinterpret_cast<char*>(MAP_FAILED)))) {
              data = nullptr;  // mmap failed; fall back to file I/O
            }
            if (data != nullptr) {
              // mmap-backed view: no per-query file I/O.
              const EdgeBody_t* bodies =
                  reinterpret_cast<const EdgeBody_t*>(
                      data->GetEdgeData() + sizeof(Header)
                      + offset);
              if (range) {
                auto less = [](const EdgeBody_t& body, VertexId_t dst) { return body.get_dst() < dst; };
                const auto* last = bodies + edge_count;
                const auto* first = std::lower_bound(bodies, last, range->begin, less);
                const auto* end = std::lower_bound(first, last, range->end, less);
                if (first == end) continue;
                bodies = first;
                edge_count = end - first;
              }
              EdgePropertyOffset_t prop_start = bodies[0].get_prop_pointer();
              EdgePropertyOffset_t prop_end =
                  bodies[edge_count].get_prop_pointer();
              size_t props_size =
                  (prop_end > prop_start) ? (prop_end - prop_start) : 0;
              itr = std::make_shared<BucketSSTEdgeIterator>(
                  bodies, WithProperties ? data->GetPropertyData() + prop_start : nullptr,
                  prop_start, WithProperties ? props_size : 0,
                  edge_count, sst->header.timeStamp);
            } else {
              itr = ReadFileRange(*sst, offset + HEADER_SIZE, edge_count, WithProperties, range);
            }
            if (itr && itr->valid()) {
              it_array.emplace_back(EdgeIteratorWrapper(std::move(itr)));
            }
          }
          if (record_read_debt && src_fragments >= 2) {
            b->RecordFragmentedRead(src_edges);
          }
        }

        // 2. In-memory buffer (newest data, popped first)
        for (Bucket* b : buckets) {
          std::vector<Edge> buf_edges;
          b->GetBufferedEdges(src, buf_edges, WithProperties, range);
          if (buf_edges.empty()) continue;
          std::sort(buf_edges.begin(), buf_edges.end(),
                    [](const Edge& a, const Edge& b) {
                      if (a.destination() != b.destination())
                        return a.destination() < b.destination();
                      return a.sequence() > b.sequence();
                    });
          auto bodies = std::make_shared<std::vector<EdgeBody_t>>();
          auto props = std::make_shared<std::string>();
          bodies->reserve(buf_edges.size() + 1);
          EdgePropertyOffset_t prop_off = 0;
          for (const Edge& e : buf_edges) {
            bodies->emplace_back(e.destination(), e.sequence(), prop_off,
                                 e.marker());
            if constexpr (WithProperties) {
              props->append(e.property().data(), e.property().size());
              prop_off += static_cast<EdgePropertyOffset_t>(e.property().size());
            }
          }
          bodies->emplace_back(INVALID_VERTEX_ID, 0, prop_off, 0);  // boundary
          if constexpr (WithProperties) materialized_property_bytes_ += props->size();
          EdgeIteratorWrapper tmp(std::make_shared<BucketSSTEdgeIterator>(
              bodies, props, 0, buf_edges.size(), 0));
          if (tmp.valid()) {
            it_array.emplace_back(std::move(tmp));
          }
        }
      }

      // Collect every edge from all sources, dedup per dst (newest seq wins),
      // and replace it_array with a single sorted buffer iterator. Without
      // this, the same edge is returned once per source (multi-level files,
      // retained memtables, buckets) -- BFS on it-2004 measured ~4.15x
      // amplification, which graph algorithms re-read on every activation.
      // Buckets own disjoint dst ranges. When every run is a dst-sorted bucket
      // run and the runs' [first, last] dst ranges do not touch, no dst
      // appears in two runs, so walking the stack run by run gives the same
      // result as materializing: check_entry_valid() applies the snapshot,
      // version and deletion checks per run. Only reorders it_array (smallest
      // range on top); copies no edges. The runs' files stay pinned until the
      // iterator is destroyed.
      bool order_disjoint_bucket_runs() {
        struct Span {
          VertexId_t first;
          VertexId_t last;
          size_t index;
        };
        static thread_local std::vector<Span> spans;
        spans.clear();
        for (size_t i = 0; i < it_array.size(); ++i) {
          VertexId_t first, last;
          if (!it_array[i].bucket_dst_bounds(&first, &last)) return false;
          spans.push_back({first, last, i});
        }
        // The active run is it_array.back(), so order ranges descending.
        std::sort(spans.begin(), spans.end(),
                  [](const Span& a, const Span& b) { return a.first > b.first; });
        for (size_t i = 1; i < spans.size(); ++i) {
          if (spans[i - 1].first <= spans[i].last) return false;
        }
        std::vector<EdgeIteratorWrapper> ordered;
        ordered.reserve(it_array.size());
        for (const Span& s : spans) ordered.emplace_back(std::move(it_array[s.index]));
        it_array.swap(ordered);
        return true;
      }

    private:
      struct DedupEntry {
        VertexId_t dst;
        SequenceNumber_t seq;
        Marker_t marker;
        const char* prop;
        uint32_t prop_len;
      };
      struct SourceRange {
        size_t begin;
        size_t end;
      };
      struct DedupScratch {
        std::vector<DedupEntry> entries;
        std::vector<DedupEntry> winners;
        std::vector<SourceRange> ranges;
      };
      static DedupScratch& dedup_scratch() {
        // Both projections reuse one high-water allocation per thread. A
        // topology BFS followed by full SSSP must not retain two workspaces.
        static thread_local DedupScratch scratch;
        return scratch;
      }

      template<bool WithProperties>
      void dedup_and_finalize() {
        if (it_array.size() <= 1) {
          return;  // nothing to dedup
        }
        if (order_disjoint_bucket_runs()) {
          g_iter_disjoint_runs.fetch_add(1, std::memory_order_relaxed);
          return;
        }
        g_iter_materialized.fetch_add(1, std::memory_order_relaxed);

        // Lightweight dedup: collect (dst, seq, marker, property view) into
        // a reusable vector, sort by dst asc / seq desc, keep the newest per
        // dst, then rebuild one owned buffer iterator. Property bytes are
        // copied exactly once per surviving edge in the full projection;
        // the topology specialization leaves every property view empty and
        // emits the identical bodies with zero property offsets. Views point into mmap,
        // memtable memory, or buffers owned by the iterators in it_array (the
        // bucket in-memory buffer copy, the file-I/O fallback), so it_array
        // must stay alive until the copy below is done.
        auto& scratch = dedup_scratch();
        struct ScratchObservation {
          DedupScratch* scratch;
          ~ScratchObservation() {
            if (!scratch) return;
            static thread_local DiagnosticThreadScratch observer;
            observer.Publish({scratch->entries.capacity()*sizeof(DedupEntry),
                              scratch->winners.capacity()*sizeof(DedupEntry),
                              scratch->ranges.capacity()*sizeof(SourceRange)});
          }
        } observation{FLAGS_diag_memory_objects ? &scratch : nullptr};
        auto& entries = scratch.entries;
        auto& winners = scratch.winners;
        // [begin, end) of each source's entries inside `entries`.
        auto& ranges = scratch.ranges;
        entries.clear();
        winners.clear();
        ranges.clear();
        // Every source sorted by dst and the sources' dst ranges pairwise
        // disjoint (e.g. a consolidated large vertex: one file per dst bucket)
        // => no dst occurs in two sources, so a per-source linear pass replaces
        // the global O(d log d) sort.
        bool sources_sorted = true;

        for (auto& w : it_array) {
#ifdef DEL_EDGE_SEPARATE
          EidToTimeMap* source_deletions = nullptr;
          const bool has_source_deletions = del_record_manager_->find_eidmap(w.get_fid(), source_deletions);
#endif
          const size_t source_begin = entries.size();
          for (; w.valid(); w.next()) {
            if (w.sequence() > seq_) {
              continue;  // snapshot filter (same as check_entry_valid)
            }
            if (entries.size() > source_begin &&
                w.dst_id() < entries.back().dst) {
              sources_sorted = false;
            }
            const char* pp = nullptr;
            size_t pl = 0;
            if constexpr (WithProperties) w.property_view(&pp, &pl);
            bool marker = w.marker();
#ifdef DEL_EDGE_SEPARATE
            SequenceNumber_t delete_time;
            marker = marker || (has_source_deletions &&
                del_record_manager_->get_time(source_deletions, w.sequence(), delete_time) && delete_time <= seq_);
#endif
            entries.push_back({w.dst_id(), w.sequence(), marker, pp,
                               static_cast<uint32_t>(pl)});
          }
          if (entries.size() > source_begin) {
            ranges.push_back({source_begin, entries.size()});
          }
        }

        if (entries.empty()) {
          it_array.clear();
          release_bucket_pins();
          return;
        }

        bool disjoint = sources_sorted;
        if (disjoint) {
          std::sort(ranges.begin(), ranges.end(),
                    [&entries](const SourceRange& a, const SourceRange& b) {
                        return entries[a.begin].dst < entries[b.begin].dst;
                    });
          for (size_t i = 1; i < ranges.size(); ++i) {
            if (entries[ranges[i - 1].end - 1].dst >=
                entries[ranges[i].begin].dst) {
              disjoint = false;
              break;
            }
          }
        }

        winners.clear();
        if (disjoint) {
          // Same winner rule as the sort path: newest seq per dst. Versions of
          // one dst are adjacent within a source, in no guaranteed seq order.
          for (const auto& range : ranges) {
            for (size_t i = range.begin; i < range.end; ++i) {
              const DedupEntry& e = entries[i];
              if (winners.empty() || winners.back().dst != e.dst) {
                winners.push_back(e);
              } else if (e.seq > winners.back().seq) {
                winners.back() = e;
              }
            }
          }
        } else {
          std::sort(entries.begin(), entries.end(),
                    [](const DedupEntry& a, const DedupEntry& b) {
                        if (a.dst != b.dst) return a.dst < b.dst;
                        return a.seq > b.seq;  // newest first
                    });
          for (auto& e : entries) {
            if (winners.empty() || winners.back().dst != e.dst) {
              winners.push_back(e);
            }
          }
        }

        auto bodies = std::make_shared<std::vector<EdgeBody_t>>();
        auto props = std::make_shared<std::string>();
        bodies->reserve(winners.size() + 1);
        size_t prop_bytes = 0;
        if constexpr (WithProperties) {
          for (auto& e : winners) prop_bytes += e.prop_len;
          props->reserve(prop_bytes);
        }
        EdgePropertyOffset_t prop_off = 0;
        for (auto& e : winners) {
          bodies->emplace_back(e.dst, e.seq, prop_off, e.marker);
          if constexpr (WithProperties) {
            if (e.prop_len > 0 && e.prop != nullptr) {
              props->append(e.prop, e.prop_len);
            }
            prop_off += static_cast<EdgePropertyOffset_t>(e.prop_len);
          }
        }
        bodies->emplace_back(INVALID_VERTEX_ID, 0, prop_off, 0);  // boundary
        if constexpr (WithProperties) materialized_property_bytes_ += props->size();

        // Release the sources only now: the property views above may point
        // into buffers they own. The copy no longer needs the bucket files.
        it_array.clear();
        release_bucket_pins();
        it_array.emplace_back(EdgeIteratorWrapper(
            std::make_shared<BucketSSTEdgeIterator>(
                bodies, props, 0, winners.size(), 0)));
      }

    private:
      std::vector<SSTableCache*> pinned_bucket_ssts_;
      bool flag;
      EdgeIteratorWrapper *it;
      std::vector<EdgeIteratorWrapper> it_array;
      SuperVersion *sv_;
      SequenceNumber_t seq_;
      EidToTimeMap *curr_deleted_edge_map_;
      DelRecordManage *del_record_manager_;
  BucketManager *bucket_manager_;
  bool is_large_vertex_;
  bool skip_lsm_ = false;
      bool curr_have_map_;
      EdgeProjection projection_;
      SSTReadPattern read_pattern_;
      uint64_t materialized_property_bytes_ = 0;
    };

#endif

// /*
    // 鍒╃敤鏆村姏鎵炬渶灏忓€煎悎骞舵墍鏈夎凯浠ｅ櫒
    class EdgeIteratorTraverse {
    public:
      EdgeIteratorTraverse(const VertexId_t src,
                           MemTable *newmemTable,
                           std::vector<std::vector<SSTableCache *> *> &fileMetaCache,
                           SSTDataManager &sstdata_manager,
                           LevelIndex *vid_to_levelIndex,
                           SuperVersion *sv,
                           DelRecordManage *del_record_manager,
                           int max_level,
                           SequenceNumber_t seq = MAX_SEQ_ID)
              : seq_(seq), sv_(sv) {
        if (FLAGS_support_mulversion == true) {
#ifdef DEBUG_COST
          std::chrono::steady_clock::time_point iterate_memtable_t1 = std::chrono::steady_clock::now();
#endif
          if (max_level < 0) {
            return;
          }

          // std::thread(()[] {});

          for (auto tb: sv_->get_memtable()) {
            NeighBors *neighbors = tb->get_vertex_adj(src);
            if (neighbors != nullptr) {
              // neighbors->prefetch();
              it = std::shared_ptr<EdgeIteratorBase>(
                      new NeighBors::MemEdgeIterator(neighbors, tb->GetFid()));
              // if (it->valid()) {  // nbt==nullptr 杩欑杩樺彲鑳戒笉valid?
              // __builtin_prefetch(it.get());
              it_array.emplace_back(it);
              // }
            }
          }
#ifdef DEBUG_COST
          std::chrono::steady_clock::time_point iterate_memtable_t2 = std::chrono::steady_clock::now();
          std::chrono::duration<double> iterate_memtable_span = std::chrono::duration_cast<std::chrono::duration<double>>(
              iterate_memtable_t2 - iterate_memtable_t1);
          // query_time_find_level_0_index += query_time_find_index_time_span.count();
          write_add(&iterate_memtable, iterate_memtable_span.count());
#endif

#ifdef DEBUG_COST
          std::chrono::steady_clock::time_point iterate_level_0_t1 = std::chrono::steady_clock::now();
#endif
          if (max_level >= 1) {
            // 闇€瑕佹弧锟?fileID >= min_level_0_fid
            FileId_t min_level_0_fid = sv_->findex.get_min_level_0_fid();
            for (auto sst_it: *(sv_->get_version()->GetLevel0Files())) {
              if (sst_it->header.timeStamp >= min_level_0_fid
                  && src <= sst_it->header.maxKey
                  && src >= sst_it->header.minKey) {
                find_iterator_sst(sst_it, src, sstdata_manager, max_level);
              }
            }
          }
#ifdef DEBUG_COST
          std::chrono::steady_clock::time_point iterate_level_0_t2 = std::chrono::steady_clock::now();
          std::chrono::duration<double> iterate_level_0_span = std::chrono::duration_cast<std::chrono::duration<double>>(
              iterate_level_0_t2 - iterate_level_0_t1);
          write_add(&iterate_level_0, iterate_level_0_span.count());
#endif
        } else {
          // memtable
          NeighBors *neighbors = newmemTable->get_vertex_adj(src);
          if (neighbors != nullptr) {
            it = std::shared_ptr<EdgeIteratorBase>(
                    new NeighBors::MemEdgeIterator(neighbors, newmemTable->GetFid()));
            if (it->valid()) {
              // iterator_queue.emplace(it);
              it_array.emplace_back(it);
            }
          }
          // sstable
          for (auto sst_it: *fileMetaCache[0]) {
            if (src <= sst_it->header.maxKey
                && src >= sst_it->header.minKey) {
              find_iterator_sst(sst_it, src, sstdata_manager, max_level);
            }
          }
        }

#ifdef DEBUG_COST
        std::chrono::steady_clock::time_point iterate_level_1_t1 = std::chrono::steady_clock::now();
#endif
        // level>0, from levelindex
        if (max_level >= 2) {
          find_iterator_sst_by_levelindex(src, sstdata_manager, vid_to_levelIndex, max_level
          );
        }
#ifdef DEBUG_COST
        std::chrono::steady_clock::time_point iterate_level_1_t2 = std::chrono::steady_clock::now();
        std::chrono::duration<double> iterate_level_1_span = std::chrono::duration_cast<std::chrono::duration<double>>(
            iterate_level_1_t2 - iterate_level_1_t1);
        write_add(&iterate_level_1, iterate_level_1_span.count());
#endif

#ifdef DEBUG_COST
        std::chrono::steady_clock::time_point iterate_find_first_t1 = std::chrono::steady_clock::now();
#endif
        ptr_num_ = it_array.size();
        if (ptr_num_ > 0) {
          // it = it_array.back();
          // it_array.pop_back();

          find_smallest();
          if (it != nullptr) {
            findFirstValid();
          }
        } else {
          it = nullptr;
        }
#ifdef DEBUG_COST
        std::chrono::steady_clock::time_point iterate_find_first_t2 = std::chrono::steady_clock::now();
        std::chrono::duration<double> iterate_find_first_span = std::chrono::duration_cast<std::chrono::duration<double>>(
            iterate_find_first_t2 - iterate_find_first_t1);
        write_add(&iterate_find_first, iterate_find_first_span.count());
#endif
      }

      void find_iterator_sst_by_levelindex(const VertexId_t src,
                                           SSTDataManager &sstdata_manager,
                                           LevelIndex *vid_to_levelIndex,
                                           int max_level
      ) {
        uint32_t fileID = 0;
        uint32_t offset = 0;
        uint32_t next_offset = 0;

        MulLevelIndex &findex = sv_->findex;

        // for (int levelID = 0; levelID < LEVEL_INDEX_SIZE; levelID++) {
        for (int levelID = 0; levelID < max_level - 1; levelID++) {
          if (FLAGS_support_mulversion == false) {
            int index_id = src * LEVEL_INDEX_SIZE + levelID;
            LevelIndex &findex = vid_to_levelIndex[index_id];
            fileID = findex.get_fileID();

            if (fileID == INVALID_File_ID) {
              continue;
            }

            offset = findex.get_offset();
            next_offset = findex.get_next_offset();
            assert(next_offset >= offset);
          } else {
            fileID = findex.get_fileID(levelID);

            if (fileID == INVALID_File_ID) {
              continue;
            }

            offset = findex.get_offset(levelID);
            next_offset = findex.get_next_offset(levelID);
            assert(next_offset >= offset);
          }

          uint32_t adj_size = (next_offset - offset) / sizeof(EdgeBody_t);
          assert(next_offset > offset);
          assert(adj_size > 0);
          // std::string path = dataDir + "/"
          //                   + std::to_string(fileID) + ".sst";
          // std::cout << " path=" << path << std::endl;
          if (FLAGS_OPEN_SSTDATA_CACHE == true) {
            // SSTDataCache* sstcache = sstdata_cache[fileID];
            SSTDataCache *sstcache = sstdata_manager.get_data(fileID);
            assert(sstcache != nullptr);
            std::shared_ptr<EdgeIteratorBase> it_temp = std::shared_ptr<EdgeIteratorBase>(
                    new SSTEdgeIterator(
                            (EdgeBody_t *) (sstcache->GetEdgeData() + offset),
                            sstcache->GetPropertyData(),
                            adj_size,
                            fileID));
            // if (it_temp->valid()) {
            it_array.emplace_back(it_temp);
            // }
          } else {
            // 鍙傝€僩et_edge()
            std::cout << " ToDo get_edges..." << std::endl;
          }
        }

      }

      Status find_iterator_sst(SSTableCache *sst_it, VertexId_t src,
                               SSTDataManager &sstdata_manager, int max_level) {


        int pos = sst_it->get(src);  // TODO: 搴旇琚紭鍖栵紝閲岄潰姣忔闇€瑕佷簩鍒嗘煡锟?


        // std::cout << " pos=" << pos << " path=" << (*sst_it)->path << std::endl;
        if (pos < 0) {
          return Status::kNotFound;
        }

        uint32_t offset = (sst_it->indexes)[pos].offset;
        uint32_t next_offset = (sst_it->indexes)[pos + 1].offset;

        if (FLAGS_OPEN_SSTDATA_CACHE == true) {
          // SSTDataCache* sstcache = sstdata_cache[sst_it->path];
          // SSTDataCache* sstcache = sstdata_cache[sst_it->header.timeStamp];
          SSTDataCache *sstcache = sstdata_manager.get_data(
                  sst_it->header.timeStamp);
          assert(sstcache != nullptr);
          uint32_t adj_size = (next_offset - offset) / sizeof(EdgeBody_t);
          assert(next_offset > offset);
          assert(adj_size > 0);

          std::shared_ptr<EdgeIteratorBase> it_temp = std::shared_ptr<EdgeIteratorBase>(
                  new SSTEdgeIterator(
                          (EdgeBody_t *) (sstcache->GetEdgeData() + offset),
                          sstcache->GetPropertyData(),
                          adj_size,
                          sst_it->header.timeStamp));
          // if (it_temp->valid()) {
          it_array.emplace_back(it_temp);
          // }
        } else {
          std::cout << " ToDo get_edges..." << std::endl;
        }
        return Status::kOk;
      }

      void init() {

      }

      bool valid() {
        return !(it == nullptr) && it->valid();
      }

      void findFirstValid() {
        if (it->sequence() < seq_) {
          // if (__builtin_expect((it->sequence() < seq_), 1)) {
          if (it->marker() == true) { // deleted
            saved_key_ = it->dst_id();
            skipping_ = true;
          } else {
            skipping_ = false;
            return;
          }
        }
        next();
      }

      void find_smallest() {
        if (ptr_num_ == 0) {   // 鏄惁姣忔鍒ゆ柇娌℃湁蹇呰
          it = nullptr;
          return;
        } else if (ptr_num_ == 1) {
          it = nullptr;
          if (it_array[0]->valid()) {
            it = it_array[0];
          }
          return;
        }
        // std::shared_ptr<EdgeIteratorBase> smallest = nullptr;
        it = nullptr;
        for (int i = 0; i < ptr_num_; i++) {
          std::shared_ptr<EdgeIteratorBase> child = it_array[i];
          if (child->valid()) {
            if (it == nullptr) {
              it = child;
            } else if (compare(child, it)) {
              it = child;
            }
          }
        }
        // it = smallest;
        // if (smallest != nullptr) {
        //   std::cout << " ------.dst_id()=" << dst_id()
        //             << " sequence()=" << sequence()
        //             << " edge_data()=" << edge_data()
        //             << " marker()=" << marker()
        //             << std::endl;
        // }
      }

      void next() {
        if (!valid()) {
          return;
        }

        while (true) {
          it->next();
          find_smallest();

          if (it == nullptr) {
            return;
          }

          // check valid
          if (it->sequence() < seq_) {
            if (skipping_ == true && it->dst_id() == saved_key_) {
              // it->next();
            } else {
              if (it->marker() == true) { // deleted
                saved_key_ = it->dst_id();
                skipping_ = true;
              } else {
                skipping_ = false;
                break;
              }
            }
          } else {
            if (it->dst_id() == saved_key_) {
              // it->next();
            } else {
              saved_key_ = it->dst_id();
            }
          }
        }
      }

      VertexId_t dst_id() {
        return it->dst_id();
      }

      SequenceNumber_t sequence() {
        return it->sequence();
      }

      Marker_t marker() {
        return it->marker();
      }

      EdgeProperty_t edge_data() {
        return it->edge_data();
      }

      bool empty() {
        return it->empty();
      }

      size_t size() {
        return it->size();
      }

      bool compare(const std::shared_ptr<EdgeIteratorBase> r1,
                   const std::shared_ptr<EdgeIteratorBase> r2) {
        if (r1->dst_id() == r2->dst_id()) {
          return r1->sequence() > r2->sequence();
          // return r1->sequence() < r2->sequence();
        }
        return r1->dst_id() < r2->dst_id();
        // return r1->dst_id() > r2->dst_id();
      }

      // clear all points
      ~EdgeIteratorTraverse() {
        it_array.clear();
        // delete sv_;
      }

    private:
      std::shared_ptr<EdgeIteratorBase> it = nullptr;
      std::vector<std::shared_ptr<EdgeIteratorBase>> it_array;
      VertexId_t saved_key_ = INVALID_VERTEX_ID;
      bool skipping_ = false;
      SequenceNumber_t seq_;
      SuperVersion *sv_;
      // short ptr_it_ = 0;
      short ptr_num_ = 0;
    };

    // 鍒╃敤璁板綍绗竴娆″嚭鐜扮殑椤剁偣鏉ュ鐞嗗垹锟?
    class EdgeIteratorTraverseOpt {
    public:
      EdgeIteratorTraverseOpt(const VertexId_t src,
                           MemTable *newmemTable,
                           std::vector<std::vector<SSTableCache *> *> &fileMetaCache,
                           SSTDataManager &sstdata_manager,
                           LevelIndex *vid_to_levelIndex,
                           SuperVersion *sv,
                           DelRecordManage *del_record_manager,
                           int max_level,
                           SequenceNumber_t seq = MAX_SEQ_ID)
              : seq_(seq), sv_(sv) {
        if (max_level < 0) {
          return;
        }


#ifdef DEBUG_COST
        std::chrono::steady_clock::time_point iterate_level_0_t1 = std::chrono::steady_clock::now();
#endif
        // sstable
        // level-0
        if (max_level >= 1) {
          // 闇€瑕佹弧锟?fileID >= min_level_0_fid
          FileId_t min_level_0_fid = sv_->findex.get_min_level_0_fid();
          for (auto sst_it: *(sv_->get_version()->GetLevel0Files())) {
            if (seq_ <= sst_it->seq_) {
              continue;
            }
            if (sst_it->header.timeStamp >= min_level_0_fid
                && src <= sst_it->header.maxKey
                && src >= sst_it->header.minKey) {
              find_iterator_sst(sst_it, src, sstdata_manager);
            }
          }
        }
#ifdef DEBUG_COST
        std::chrono::steady_clock::time_point iterate_level_0_t2 = std::chrono::steady_clock::now();
        std::chrono::duration<double> iterate_level_0_span = std::chrono::duration_cast<std::chrono::duration<double>>(
            iterate_level_0_t2 - iterate_level_0_t1);
        write_add(&iterate_level_0, iterate_level_0_span.count());
#endif

#ifdef DEBUG_COST
        std::chrono::steady_clock::time_point iterate_level_1_t1 = std::chrono::steady_clock::now();
#endif
        // level>0, from levelindex
        if (max_level >= 2) {
          find_iterator_sst_by_levelindex(src, sstdata_manager,
                                          vid_to_levelIndex, max_level);
        }
#ifdef DEBUG_COST
        std::chrono::steady_clock::time_point iterate_level_1_t2 = std::chrono::steady_clock::now();
        std::chrono::duration<double> iterate_level_1_span = std::chrono::duration_cast<std::chrono::duration<double>>(
            iterate_level_1_t2 - iterate_level_1_t1);
        write_add(&iterate_level_1, iterate_level_1_span.count());
#endif

#ifdef DEBUG_COST
        std::chrono::steady_clock::time_point iterate_memtable_t1 = std::chrono::steady_clock::now();
#endif
        for (auto tb: sv_->get_memtable()) {
          if (seq_ <= tb->GetStartTime()) {
            continue;
          }
          it = std::shared_ptr<EdgeIteratorBase>(
                  new NeighBors::MemEdgeIterator(tb->get_vertex_adj(src),
                                                 tb->GetFid()));
          if (it->valid()) {
            // it_array.emplace_back(it);
            it_array.insert(it_array.begin(), it);
          }
        }
#ifdef DEBUG_COST
        std::chrono::steady_clock::time_point iterate_memtable_t2 = std::chrono::steady_clock::now();
        std::chrono::duration<double> iterate_memtable_span = std::chrono::duration_cast<std::chrono::duration<double>>(
            iterate_memtable_t2 - iterate_memtable_t1);
        // query_time_find_level_0_index += query_time_find_index_time_span.count();
        write_add(&iterate_memtable, iterate_memtable_span.count());
#endif

#ifdef DEBUG_COST
        std::chrono::steady_clock::time_point iterate_find_first_t1 = std::chrono::steady_clock::now();
#endif

        if (!it_array.empty()) {
          findFirstValid();
        } else {
          it = nullptr;
        }
#ifdef DEBUG_COST
        std::chrono::steady_clock::time_point iterate_find_first_t2 = std::chrono::steady_clock::now();
        std::chrono::duration<double> iterate_find_first_span = std::chrono::duration_cast<std::chrono::duration<double>>(
            iterate_find_first_t2 - iterate_find_first_t1);
        write_add(&iterate_find_first, iterate_find_first_span.count());
#endif
      }

      void find_iterator_sst_by_levelindex(const VertexId_t src,
                                           SSTDataManager &sstdata_manager,
                                           LevelIndex *vid_to_levelIndex,
                                           int max_level) {
        uint32_t fileID = 0;
        uint32_t offset = 0;
        uint32_t next_offset = 0;

        MulLevelIndex &findex = sv_->findex;

        // for (int levelID = 0; levelID < LEVEL_INDEX_SIZE; levelID++) {
#ifndef MMAP_DIFF_SIZE_LEVEL_INDEX 
        for (int levelID = 0; levelID < max_level - 1; levelID++) {
#else   // 榛樿鐨勫拰hot/cold閮介渶瑕佹娴嬫瘡涓€涓猯evel
        for (int levelID = 0; levelID < findex.get_level_num(); levelID++) {
#endif
          if (FLAGS_support_mulversion == false) {
            int index_id = src * LEVEL_INDEX_SIZE + levelID;
            LevelIndex &findex = vid_to_levelIndex[index_id];
            fileID = findex.get_fileID();

            if (fileID == INVALID_File_ID) {
              continue;
            }

            offset = findex.get_offset();
            next_offset = findex.get_next_offset();
            assert(next_offset >= offset);
          } else {
            fileID = findex.get_fileID(levelID);

            if (fileID == INVALID_File_ID) {
              continue;
            }

            offset = findex.get_offset(levelID);
            next_offset = findex.get_next_offset(levelID);
            assert(next_offset >= offset);
          }

          uint32_t adj_size = (next_offset - offset) / sizeof(EdgeBody_t);
          // std::string path = dataDir + "/"
          //                   + std::to_string(fileID) + ".sst";
          // std::cout << " path=" << path << std::endl;
          if (FLAGS_OPEN_SSTDATA_CACHE == true) {
            // SSTDataCache* sstcache = sstdata_cache[fileID];
            SSTDataCache *sstcache = sstdata_manager.get_data(fileID);
            assert(sstcache != nullptr);
            std::shared_ptr<EdgeIteratorBase> it_temp = std::shared_ptr<EdgeIteratorBase>(
                    new SSTEdgeIterator(
                            (EdgeBody_t *) (sstcache->GetEdgeData() + offset),
                            sstcache->GetPropertyData(),
                            adj_size,
                            fileID));
            if (it_temp->valid()) {
#ifdef USE_MADVISE
            utils::use_madvise(sstcache->GetEdgeData(), offset, adj_size);
#endif
              it_array.emplace_back(it_temp);
            }
          } else {
            // 鍙傝€僩et_edge()
            std::cout << " ToDo get_edges..." << std::endl;
          }
        }

      }

      Status find_iterator_sst(SSTableCache *sst_it, VertexId_t src,
                               SSTDataManager &sstdata_manager) {

        int pos = sst_it->get(src);

        // std::cout << " pos=" << pos << " path=" << (*sst_it)->path << std::endl;
        if (pos < 0) {
          return Status::kNotFound;
        }

        uint32_t offset = (sst_it->indexes)[pos].offset;
        uint32_t next_offset = (sst_it->indexes)[pos + 1].offset;

        if (FLAGS_OPEN_SSTDATA_CACHE == true) {
          // SSTDataCache* sstcache = sstdata_cache[sst_it->path];
          // SSTDataCache* sstcache = sstdata_cache[sst_it->header.timeStamp];
          SSTDataCache *sstcache = sstdata_manager.get_data(
                  sst_it->header.timeStamp);
          assert(sstcache != nullptr);
          uint32_t adj_size = (next_offset - offset) / sizeof(EdgeBody_t);
          assert(next_offset >= offset);

          std::shared_ptr<EdgeIteratorBase> it_temp = std::shared_ptr<EdgeIteratorBase>(
                  new SSTEdgeIterator(
                          (EdgeBody_t *) (sstcache->GetEdgeData() + offset),
                          sstcache->GetPropertyData(),
                          adj_size,
                          sst_it->header.timeStamp));
          if (it_temp->valid()) {
#ifdef USE_MADVISE
            utils::use_madvise(sstcache->GetEdgeData(), offset, adj_size);
#endif
            it_array.emplace_back(it_temp);
          }
        } else {
          std::cout << " ToDo get_edges..." << std::endl;
        }
        return Status::kOk;
      }

      void init() {

      }

      bool valid() {
        return !(it == nullptr) && it->valid();
      }

      // 妫€鏌ntry鏄惁鍚堟硶
      // 1.鏃堕棿鎴冲簲璇ュ悎锟?
      // 2.搴旇涓嶆槸鍒犻櫎杈癸紝鍗砿ark=0
      // 3.搴旇鏄涓€娆″嚭鐜帮紝鍗充笉瀛樺湪涓巗et锟?
      bool check_entry_valid() {
        assert(it != nullptr && it->valid());

        int64_t temp_seq = it->sequence();
        if (temp_seq > seq_) {  // 璇讳笉鍒扮殑鐗堟湰锛屽お鏂颁簡
          return false;
        }

        if (it->marker() != 0) {  // 鍒犻櫎锟?
          return false;
        }

        VertexId_t dst = it->dst_id();
        if (threadLocalSet.find(dst) != threadLocalSet.end()) {  // 宸茬粡璁块棶锟?
          return false;
        }
        threadLocalSet.insert(dst);
 
        return true;
      }

      // 鎵惧埌绗竴涓悎娉曟寚锟?
      // 濡傛灉鎵句笉鍒帮紝杩欒鏄庤繖涓凯浠ｅ櫒娌℃湁鍙敤鏁版嵁
      void findFirstValid() {
        it = nullptr;
        if (it_cnt >= it_array.size()) {
          return ;
        }

        do {
          // 蹇呴』浠庢柊鏂囦欢寰€鏃ф枃浠惰锛屾墠鑳戒繚璇佸垹闄ょ殑姝ｇ‘锟?
          it = it_array[it_cnt++];
          // 鎵惧埌绗竴涓悎娉曠殑鎸囬拡锛屽苟涓斿€煎悎锟?
          while (valid()) {
            if (check_entry_valid()) {
              return ;
            }
            it->next();
          }
        } while (it_cnt < it_array.size());

        if (it_cnt >= it_array.size()) {
          it = nullptr;
        }
      }

      void next() {
        while (true) {
          if (!valid()) {
            return;
          }
          it->next();

          if (!valid()) {
            findFirstValid();
            return ;
          } else if (check_entry_valid()) {
            return ;
          }
        }
      }

      VertexId_t dst_id() {
        return it->dst_id();
      }

      SequenceNumber_t sequence() {
        return it->sequence();
      }

      Marker_t marker() {
        return it->marker();
      }

      EdgeProperty_t edge_data() {
        return it->edge_data();
      }

      bool empty() {
        return it->empty();
      }

      size_t size() {
        return it->size();
      }

      bool compare(const std::shared_ptr<EdgeIteratorBase> r1,
                   const std::shared_ptr<EdgeIteratorBase> r2) {
        if (r1->dst_id() == r2->dst_id()) {
          return r1->sequence() > r2->sequence();
          // return r1->sequence() < r2->sequence();
        }
        return r1->dst_id() < r2->dst_id();
        // return r1->dst_id() > r2->dst_id();
      }

      // clear all points
      ~EdgeIteratorTraverseOpt() {
        it_array.clear();
        threadLocalSet.clear();
        // delete it;
        // delete it_array;
        // delete sv_;
      }

    private:
      std::shared_ptr<EdgeIteratorBase> it = nullptr;
      std::vector<std::shared_ptr<EdgeIteratorBase>> it_array;
      int it_cnt = 0;
      SuperVersion *sv_;
      SequenceNumber_t seq_;
      static thread_local std::unordered_set<VertexId_t> threadLocalSet;
      bool curr_have_map_;
    };
/*
  // 鍒╃敤鍫嗘帓搴忓爢鎵€鏈夎凯浠ｅ櫒杩涜褰掑苟鎺掑簭
  class EdgeIterator{
    public:
      EdgeIterator(const VertexId_t src,
                  MemTable *newmemTable,
                  std::vector<std::vector<SSTableCache*>*>& fileMetaCache,
                  // std::unordered_map<std::string, SSTDataCache*>& sstdata_cache,
                  // std::unordered_map<uint64_t, SSTDataCache*>& sstdata_cache,
                  SSTDataManager& sstdata_manager,
                  std::string& dataDir,
                  Futex *vertex_futexes, 
                  LevelIndex *vid_to_levelIndex,
                  SequenceNumber_t seq = MAX_SEQ_ID)
                  : seq_(seq) {

        it = std::shared_ptr<EdgeIteratorBase>(new MemEdgeIterator(src, newmemTable));
        if (it->valid()) {
          // iterator_queue.emplace(it);
          iterator_queue.push(it);
        }

#ifdef DEBUG_COST
  // std::chrono::steady_clock::time_point find_all_iterator_t1 = std::chrono::steady_clock::now();
#endif

        {
          // find in sstable
          int levelNum = fileMetaCache->size();
          // level-0
          for (auto sst_it = fileMetaCache[0]->begin(); 
               sst_it != fileMetaCache[0]->end(); ++sst_it) {
            if(src <= ((*sst_it)->header).maxKey && src >= ((*sst_it)->header).minKey) {
              find_iterator_sst(*sst_it, src, sstdata_manager);
            }
          }
          // level>0, from levelindex
          find_iterator_sst_by_levelindex(src, sstdata_manager,
                                    dataDir, vertex_futexes, vid_to_levelIndex);
        }

#ifdef DEBUG_COST
  // std::chrono::steady_clock::time_point find_all_iterator_t2 = std::chrono::steady_clock::now();
  // std::chrono::duration<double> find_all_iterator_time_span = std::chrono::duration_cast<std::chrono::duration<double>>(find_all_iterator_t2 - find_all_iterator_t1);
  // find_all_iterator += find_all_iterator_time_span.count();
#endif

        if (!iterator_queue.empty()) {
          it = iterator_queue.top();
          iterator_queue.pop();

          findFirstValid();
        } else {
          it = nullptr;
        }
      }

      Status find_iterator_sst(SSTableCache* sst_it, VertexId_t src, 
              SSTDataManager& sstdata_manager) {
        #ifdef DEBUG_COST
          std::chrono::steady_clock::time_point query_time_find_t1 = std::chrono::steady_clock::now();
        #endif

        int pos = sst_it->get(src);

        #ifdef DEBUG_COST
          std::chrono::steady_clock::time_point query_time_find_index_t2 = std::chrono::steady_clock::now();
          std::chrono::duration<double> query_time_find_index_time_span = std::chrono::duration_cast<std::chrono::duration<double>>(query_time_find_index_t2 - query_time_find_t1);
          query_time_find_index += query_time_find_index_time_span.count();
        #endif

        if (pos < 0) {
          return Status::kNotFound;
        }

        uint32_t offset = (sst_it->indexes)[pos].offset;
        uint32_t next_offset = (sst_it->indexes)[pos+1].offset;

        if (FLAGS_OPEN_SSTDATA_CACHE == true) {
          // SSTDataCache* sstcache = sstdata_cache[sst_it->path];
          // SSTDataCache* sstcache = sstdata_cache[sst_it->header.timeStamp];
          SSTDataCache* sstcache = sstdata_manager.get_data(
                                                      sst_it->header.timeStamp);
          assert(sstcache != nullptr);
          uint32_t adj_size = (next_offset - offset) / sizeof(EdgeBody_t);
          assert(next_offset >= offset);

          std::shared_ptr<EdgeIteratorBase> it_temp = std::shared_ptr<EdgeIteratorBase>(
                  new SSTEdgeIterator(
                        (EdgeBody_t *)(sstcache->GetEdgeData() + offset), 
                        sstcache->GetPropertyData(),
                        adj_size,
                        fileID));
          if (it_temp->valid()) {
            // iterator_queue.emplace(it_temp);
            iterator_queue.push(it_temp);
          }
        } else {
          std::cout << " ToDo get_edges..." << std::endl;
        }
        return Status::kOk;
      }

      void init() {
        
      }

      bool valid() {
        return !(it == nullptr) && it->valid();
      }

      void findFirstValid() {
        if (it->sequence() < seq_) {
        // if (__builtin_expect((it->sequence() < seq_), 1)) {
          if (it->marker() == true) { // deleted
            saved_key_ = it->dst_id();
            skipping_ = true;
          } else {
            skipping_ = false;
            return;
          }
        }
        next();
      }

      void next() {
        if (!valid()) {
          return ;
        }
        while (true) {
          it->next();
          if (!iterator_queue.empty()) { // 濡傛灉鍙湁涓€璺紝涓嶉渶瑕佸姞鍏ueue
            if (valid()) {
              // iterator_queue.emplace(it);
              iterator_queue.push(it);
            }
            if (!iterator_queue.empty()) {
              it = iterator_queue.top();
              iterator_queue.pop();
            }
          } else if (!valid()) {
            break;
          }
          // Need to filter deleted data
          // std::cout << "       +saved_key_=" << saved_key_
          //           << " skipping_=" << skipping_
          //           << " seq_=" << seq_
          //           << std::endl;
          if (it->sequence() < seq_) {
            if (skipping_ == true && it->dst_id() == saved_key_) {
              // it->next();
            } else {
              if (it->marker() == true) { // deleted
                saved_key_ = it->dst_id();
                skipping_ = true;
              } else {
                skipping_ = false;
                break;
              }
            }
          } else {
            if (it->dst_id() == saved_key_) {
              // it->next();
            } else {
              saved_key_ = it->dst_id();
            }
          }
        }
      }

      VertexId_t dst_id() {
        return it->dst_id();
      }

      SequenceNumber_t sequence() {
        return it->sequence();
      }

      Marker_t marker() {
        return it->marker();
      }

      EdgeProperty_t edge_data() {
        return it->edge_data();
      }

      bool empty() {
          return it->empty();
      }

      size_t size() {
        return it->size();
      }

      void clear() {
        // std::priority_queue<std::shared_ptr<EdgeIteratorBase>, 
        //                   std::vector<std::shared_ptr<EdgeIteratorBase>>, 
        //                   iterator_cmp> empty;
        // std::swap(empty, iterator_queue);
        iterator_queue.clear();
      }
      
      // clear all points
      ~EdgeIterator(){
        if (!iterator_queue.empty()) {
          clear();
        }
      }

    private:
      std::shared_ptr<EdgeIteratorBase> it;
      struct iterator_cmp {
        bool operator()(const std::shared_ptr<EdgeIteratorBase> r1,
                        const std::shared_ptr<EdgeIteratorBase> r2) {
          if (r1->dst_id() == r2->dst_id()) {
            return r1->sequence() < r2->sequence();  // 锛燂紵
          }
          return r1->dst_id() > r2->dst_id();   // 鍗囧簭?
        }
      };
      // std::priority_queue<std::shared_ptr<EdgeIteratorBase>, 
      //                     std::vector<std::shared_ptr<EdgeIteratorBase>>, 
      //                     iterator_cmp> iterator_queue;
      lsmgraph::ROCKSDB_NAMESPACE::BinaryHeap<std::shared_ptr<EdgeIteratorBase>,  
                          iterator_cmp> iterator_queue;
      VertexId_t saved_key_ = INVALID_VERTEX_ID;
      bool skipping_ = false;
      SequenceNumber_t seq_;
      // std::mutex mutex_; // Only supports concurrent push
  };
*/

} // lsmgraph namespace
