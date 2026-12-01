//
// Created by lwh on 2023/5/12.
//

#include <chrono>
#include <algorithm>
#include <iostream>
#include <fstream>
#include <thread>
#include <random>
#include <memory>
#include <tbb/tbb.h>
#include <string.h>
#include <tuple>
#include <mutex>
#include <cassert>
#include <vector>
#include <set>

#include "LargeMemTable.h"
#include "core/edge_iterator.h"
#include "io/file_io.h"
#include "edge_iterator.h"
#include "util/atomic.hpp"

namespace lsmgraph {

#ifdef DEBUG_COST
    double LargeMemTable::save2eSSTable_time = 0;
    double LargeMemTable::put_flush_waite_time = 0;
    double LargeMemTable::put_memtable_time = 0;
#endif

    void LargeMemTable::put_edge(VertexId_t src,
                                 VertexId_t dst,
                                 const EdgeProperty_t &s,
                                 Marker_t marker,
                                 SequenceNumber_t seq,
                                 size_t id) {
              vertex_futexes_[src].lock();   // 5.7%
      if (adj_ptr(src) == NULLPOINTER) {
        // NeighBors *tempEdge_ = edge_arena.GetANode();
        NeighBors *tempEdge_ = edge_arena.GetAnElementById(id); // 1.9%, 3.1%
        tempEdge_->put_edge(dst, seq, marker, s);  // 娉ㄦ�? 鑰冭檻浣跨敤move  // 1.7%, 2.7%
        // vertex_adjs[src] = tempEdge_;
        set_adj_ptr(src, reinterpret_cast<uintptr_t>(tempEdge_));

        vertex_futexes_[src].unlock(); // < 1%
        __sync_fetch_and_add(&src_vertex_num, 1);  // TODO: 濡傛灉鐢╩ap涔嬪悗灏变笉闇€瑕佷�?
        write_max(&vertex_max_level_[src], Level_t(0));
        // AutomicAdd<size_t>(src_vertex_num, 1);
      } else {
        (reinterpret_cast<NeighBors *>(adj_ptr(src)))->put_edge(
                dst, seq, marker, s); // TODO: 閲岄潰閲岄潰鑰冭�?std::move
        vertex_futexes_[src].unlock(); // < 1%
      }

      __sync_fetch_and_add(&listLength, 1);
      // AutomicAdd<uint64_t>(listLength, 1);
      assert(listLength <= max_edge_num); // An error will occur if MemTable's number of edges exceeds this number!
    }

    Status LargeMemTable::get(VertexId_t src, VertexId_t dst, std::string *property) {
        auto prt = adj_ptr(src);
        if (prt == NULLPOINTER) {
            return Status::kNotFound;
        }
        return reinterpret_cast<NeighBors *>(prt)->get(dst, property);
    }

    Status LargeMemTable::get(VertexId_t src, VertexId_t dst,
                              FileId_t& fid, SequenceNumber_t& seq) {
        auto prt = adj_ptr(src);
        if (prt == NULLPOINTER) {
            return Status::kNotFound;
        }
        fid = this->fid_;
        return reinterpret_cast<NeighBors *>(prt)->get(dst, seq);
    }

    void LargeMemTable::get_edges(VertexId_t src, std::vector<Edge>& edges) {
        if (vertex_adjs[src] != NULLPOINTER) {
            reinterpret_cast<NeighBors *>(adj_ptr(src))->get_edges(src, edges);
        }
    }

    
    // ===== 澶у害鐐筂emTable鏁版嵁鎸佷箙鍖栧埌SST鏂囦�?=====
    // 褰撳ぇ搴︾偣MemTable琚崲鍑哄唴瀛樻椂锛屽皢鎵€鏈夎竟鏁版嵁鍐欏叆SST鏂囦欢锛?
    // 纭繚鍚庣画璇昏姹傝兘浠庣鐩樹腑鎵惧埌杩欎簺杈广�?
    // 瀹炵幇鍙傜収 MemTable::save2eSSTable_split_property�?
    void LargeMemTable::save2eSSTable(const std::string &dir,
                                     uint64_t &currentTime,
                                     std::vector<SSTableCache*>* level_0_cache) {
      // std::cout << " start save large sst to disk..." << std::endl;
      save2eSSTable_split_property(dir, currentTime, level_0_cache);
      // std::cout << " finish save large sst to disk." << std::endl;
    }

    /// 灏嗗ぇ搴︾偣MemTable涓殑杈规暟鎹垎绂诲睘鎬у拰杈逛綋鍐欏叆涓や釜鏂囦�?
    /// 閬嶅巻鎵€鏈夋簮椤剁偣锛屽姣忎釜婧愰《鐐圭殑杈归泦鎺掑簭鍚庡啓鍏dgeBody鍜屽睘鎬ф暟鎹紝
    /// 鏋勫缓BloomFilter銆佺储寮曞拰Header锛屾渶缁堢敓鎴愬畬鏁寸殑SST鏂囦欢�?.sst + .sst_p)
    void LargeMemTable::save2eSSTable_split_property(const std::string &dir,
                                                     uint64_t &currentTime,
                                                     std::vector<SSTableCache*>* level_0_cache) {
      // 鏍囪姝ｅ湪鍒风洏锛岄槻姝㈠苟鍙憆eset娓呴櫎鏁版嵁
      SetFlash(true);
      printf("[DEBUG] save2eSSTable_split_property entry: idx=%p n=%zu\n", (void*)large_vertex_sst_index_, src_vertex_num);

      uint64_t temp_currentTime = this->GetFid();
      if (temp_currentTime % 10 == 0) {
        std::cout << " temp_currentTime=" << temp_currentTime << std::endl;
      }

      // 璁＄畻瀹為檯鍐欏叆鐨勮竟鏁帮紙鑰冭檻Table鍙兘鏈畬鍏ㄥ啓婊★級
      uint64_t listLength;
      if (remain_capacity > 0) {
        listLength = GetMaxEdgeNum() - remain_capacity;
      } else {
        checkIsFinishWrite();
        listLength = GetListLength();
      }

      if (temp_currentTime % 10 == 0) {
        std::cout << "listLength=" << listLength << std::endl;
        std::cout << "src_vertex_num1=" << src_vertex_num << std::endl;
      }

      size_t write_all_edge_num = listLength;

      // 鏋勫缓SSTableCache 鈥斺�?璇诲啓璺緞閫氳繃姝ゅ璞″畾浣峉ST鏂囦�?
      SSTableCache *cache = new SSTableCache(sstdata_manager_);
      cache->indexes.resize(src_vertex_num);

      uint32_t EdgeBody_size = sizeof(EdgeBody_t);
      uint32_t index_pair_size = (sizeof(VertexId_t) + 4);
      uint32_t sizeof_vid = sizeof(VertexId_t);

      // ---- 闃舵�?锛氭敹闆嗘墍鏈夋簮椤剁偣 ----
      VertexId_t i = 0;
      size_t property_size_sum = 0;
      VertexId_t *vertex_set = new VertexId_t[src_vertex_num];

      VertexId_t temp_max_v_num = vertex_id_.load(std::memory_order_relaxed);

#if LARGE_VERTEX_ADJ_TYPE == 0
      for (VertexId_t id = 0; id < temp_max_v_num; ++id) {
        auto item = vertex_adjs[id];
        if (item != NULLPOINTER) {
          auto adjs = reinterpret_cast<NeighBors *>(item);
          property_size_sum += adjs->getPropertySize();
          vertex_set[i++] = id;
          if (i >= src_vertex_num) {
            break;
          }
        }
      }

#elif LARGE_VERTEX_ADJ_TYPE == 1
      for (auto it = vertex_adjs.begin(); it != vertex_adjs.end(); ++it) {
        VertexId_t id = it->first;
        auto item = it->second;
        if (item != NULLPOINTER) {
          auto adjs = reinterpret_cast<NeighBors *>(item);
          property_size_sum += adjs->getPropertySize();
          vertex_set[i++] = id;
          if (i >= src_vertex_num) {
            break;
          }
        }
      }
#endif


      // Sort vertex_set by vertex ID for binary search in SST index
      std::sort(vertex_set, vertex_set + src_vertex_num);
      if (!(i == src_vertex_num && i > 0)) {
        printf("error: i=%ld src_vertex_num=%ld\n", i, src_vertex_num);
        exit(0);
      }

      if (temp_currentTime % 10 == 0) {
        printf("    source/max_edge_num=%.2f\n", i * 1.0 / max_edge_num);
        printf("    source/temp_max_v_num=%.2f\n", i * 1.0 / temp_max_v_num);
        printf("    ave_edge_per_vertex=%.1f\n", listLength * 1.0 / i);
        printf("    src_vertex_num=%ld\n", src_vertex_num);
        printf("    listLength=%ld\n", listLength);
      }

      // ---- 闃舵�?锛氬垎閰嶅啓鍏ョ紦鍐插尯 ----
      uint64_t property_size = property_size_sum;
      uint64_t real_efile_size = HEADER_SIZE
                                 + EdgeBody_size * (write_all_edge_num + 1)
                                 + (src_vertex_num + 1) * index_pair_size;
      char *efile_buffer = new char[real_efile_size];
      char *pfile_buffer = new char[property_size];

      // 濉厖SST Header淇℃�?
      (cache->header).timeStamp = temp_currentTime;
      (cache->header).size = write_all_edge_num + 1;      // +1涓烘湯灏炬爣蹇椾�?
      (cache->header).index_size = src_vertex_num + 1;     // +1涓烘湯灏炬爣蹇椾�?
      (cache->header).minKey = vertex_set[0];
      (cache->header).maxKey = vertex_set[i - 1];
      cache->seq_ = GetStartTime();

      char *index = efile_buffer + sizeof(EdgeBody_t) * (write_all_edge_num + 1);
      EdgeOffset_t body_offset = 0;
      char *body = efile_buffer + body_offset;
      EdgeOffset_t property_offset = 0;

      // ---- 闃舵�?锛氶€愭簮椤剁偣鍐欏叆杈逛綋鍜屽睘鎬?----
      for (VertexId_t v_index = 0; v_index < src_vertex_num; v_index++) {
        VertexId_t cur_vid = vertex_set[v_index];
        auto mem_ptr = reinterpret_cast<NeighBors *>(adj_ptr(cur_vid));
        // 鎷疯礉杈规暟鎹埌涓存椂vector鎺掑簭鍚庡啓鍏ST锛岄伩鍏嶅師鍦皊ort涓庡苟鍙戣绔炴�?
        std::vector<std::tuple<VertexId_t, SequenceNumber_t, Marker_t, std::string>> sorted_edges;
        {
          NeighBors::MemEdgeIterator it = NeighBors::MemEdgeIterator(mem_ptr);
          for (; it.valid(); it.next()) {
            sorted_edges.emplace_back(it.dst_id(), it.sequence(), it.marker(),
                                      std::string(it.edge_data().data(), it.edge_data().size()));
          }
        }
        std::sort(sorted_edges.begin(), sorted_edges.end(),
            [](const auto& a, const auto& b) {
              if (std::get<0>(a) != std::get<0>(b)) return std::get<0>(a) < std::get<0>(b);
              return std::get<1>(a) > std::get<1>(b);
            });
        write_max(&vertex_max_level_[cur_vid], Level_t(1));

        // 鍐欏叆绱㈠紩�? (src椤剁偣ID, 杈逛綋璧峰鍋忕�?
        *(VertexId_t *) index = cur_vid;
        index += sizeof(VertexId_t);
        *(EdgeOffset_t *) index = body_offset;
        index += sizeof(EdgeOffset_t);
        cache->indexes[v_index].key = cur_vid;
        cache->indexes[v_index].offset = body_offset;

        // 閬嶅巻鎺掑簭鍚庣殑杈癸紝鍐欏叆EdgeBody鍜屽睘鎬?
        for (const auto& edge_tuple : sorted_edges) {
          VertexId_t edge_dst = std::get<0>(edge_tuple);
          SequenceNumber_t edge_seq = std::get<1>(edge_tuple);
          Marker_t edge_marker = std::get<2>(edge_tuple);
          const std::string& edge_prop = std::get<3>(edge_tuple);

          // 鍐欏叆EdgeBody (16瀛楄�?
          EdgeOffset_t newOffset = body_offset + EdgeBody_size;
          if (newOffset > sizeof(EdgeBody_t) * write_all_edge_num) {
            printf("error: eBuffer Overflow in large memtable to sstable!!!\n");
            exit(-1);
          }
          body_offset = newOffset;
          EdgeBody_t edgebody(edge_dst, edge_seq, property_offset, edge_marker);
          *(EdgeBody_t *) body = edgebody;
          body += EdgeBody_size;

          // 鍐欏叆灞炴€ф暟鎹?
          EdgeOffset_t strLen = edge_prop.size();
          EdgeOffset_t new_property_offset = property_offset + strLen;
          if (new_property_offset > property_size) {
            printf("error: pBuffer Overflow in large memtable to sstable!!!\n");
            exit(-1);
          }
          memcpy(pfile_buffer + property_offset, edge_prop.data(), strLen);
          property_offset = new_property_offset;
        }
      }

      // ---- 闃舵�?锛氭坊鍔犳湯灏炬爣蹇椾綅 ----
      // 绱㈠紩鏈熬鏍囧�?
      char *index_cur = efile_buffer + EdgeBody_size * (write_all_edge_num + 1)
                        + index_pair_size * src_vertex_num;
      *(VertexId_t *) (index_cur) = INVALID_VERTEX_ID;
      index_cur += sizeof_vid;
      *(EdgeOffset_t *) index_cur = EdgeBody_size * write_all_edge_num;
      cache->indexes.push_back(
              Index(INVALID_VERTEX_ID, EdgeBody_size * write_all_edge_num));

      // 杈逛綋鏈熬鏍囧織
      body_offset = EdgeBody_size * write_all_edge_num;
      EdgeBody_t end_edgebody(INVALID_VERTEX_ID, INVALID_VERTEX_ID, property_size, 0);
      char *body_cur = efile_buffer + body_offset;
      *(EdgeBody_t *) body_cur = end_edgebody;

      // 鍐欏叆Header鍒版枃浠舵湯�?
      *(Header *) (efile_buffer + real_efile_size - HEADER_SIZE) = cache->header;

      // ---- 闃舵�?锛氬啓鍏ョ鐩樻枃浠?----
      // 鍐檈-file (杈逛綋+绱㈠�?Header)
      std::string e_filename = eFileName(temp_currentTime);
      cache->path = e_filename;

      FileIO e_file(e_filename);
      if (e_file.Open(O_WRONLY | O_CREAT | O_TRUNC) == false) {
        std::cerr << "Failed to open e-file for large sst: " << e_filename << std::endl;
        exit(1);
      }
      e_file.Write(efile_buffer, real_efile_size);

      // 鍐檖-file (灞炴€ф暟�?
      std::string p_filename = pFileName(temp_currentTime);
      FileIO p_outFile(p_filename);
      if (p_outFile.Open(O_WRONLY | O_CREAT | O_TRUNC) == false) {
        std::cerr << "Failed to open p-file for large sst: " << p_filename << std::endl;
        exit(1);
      }
      p_outFile.Write(pfile_buffer, property_size);

      // 閲婃斁涓存椂缂撳啿鍖?
      delete[] efile_buffer;
      delete[] pfile_buffer;
      delete[] vertex_set;

      // ---- 闃舵�?锛氭敞鍐孲ST鍒拌璺緞鍙鐨勪綅�?----
      // 娉ㄥ唽鍒癝STDataManager锛屽悗缁璺緞鍙€氳繃SSTDataCache鍛戒�?
      sstdata_manager_.put_data(temp_currentTime, cache->header.size,
                                reinterpret_cast<uintptr_t>(cache));
      // 注册到大型顶�?SST Delta 链：绕过 L0 扫描，实现增量快速定�?
      printf("[DEBUG] AddDelta check: large_vertex_sst_index_=%p src_vertex_num=%zu\n", (void*)large_vertex_sst_index_, src_vertex_num);
      printf("[DEBUG-FLUSH] cache=%p indexes_size=%zu src_vertex_num=%zu\n", (void*)cache, cache->indexes.size(), src_vertex_num);
      if (cache->indexes.size() >= 3) {
        printf("[DEBUG-FLUSH]   idx[0].key=%lu idx[1].key=%lu idx[last].key=%lu\n",
               (unsigned long)cache->indexes[0].key,
               (unsigned long)cache->indexes[1].key,
               (unsigned long)cache->indexes[cache->indexes.size()-1].key);
      }
      if (large_vertex_sst_index_ != nullptr) {
        for (size_t j = 0; j < src_vertex_num; j++) {
          large_vertex_sst_index_->AddDelta(cache->indexes[j].key, cache);
          g_lv_delta_count.fetch_add(1, std::memory_order_relaxed);
        }

      }
      SetFlash(false);
    }

    void LargeMemTable::save2eSSTable_split(const std::string &dir,
                                           uint64_t &currentTime,
                                           std::vector<SSTableCache*>* level_0_cache) {
        // 濮旀墭缁?split_property 瀹炵�?
        save2eSSTable_split_property(dir, currentTime, level_0_cache);
    }

    
    uint64_t LargeMemTable::GetListLength() { return listLength; }
    
    uint64_t LargeMemTable::GetMaxEdgeNum() {
        return max_edge_num;
    }
    
    void LargeMemTable::SetStartTime(SequenceNumber_t start_time) {
        start_time_ = start_time;
    }
    
    SequenceNumber_t LargeMemTable::GetStartTime() {
        return start_time_;
    }
    
    void LargeMemTable::SetFid(FileId_t fid) {
        fid_ = fid;
    }
    
    FileId_t LargeMemTable::GetFid() const {
        return fid_;
    }
    
    void LargeMemTable::reset() {
    clear_vertex_adj();
      listLength = 0;
      refs.store(0);
      remain_capacity = max_edge_num;
      edge_arena.Reset();
      // property_buffer.Reset();
      SetLive(false);
      SetFlash(false);
      // 
    }
    
    void LargeMemTable::clear_vertex_adj() {
        src_vertex_num = 0;
        clear_adj();


    }

    
    NeighBors* LargeMemTable::get_vertex_adj(VertexId_t src) {
        assert(vertex_id_.load(std::memory_order_relaxed) >= src);
      // return adj_ptr(src);
      return reinterpret_cast<NeighBors *>(adj_ptr(src));
    }

    bool LargeMemTable::checkIsFinishWrite() {
        while (GetListLength() < GetMaxEdgeNum()) {
            std::this_thread::sleep_for(std::chrono::microseconds(5));
        }
        return true;
    }

    void LargeMemTable::Ref() {
        refs.fetch_add(1, std::memory_order_release);
    }
    
    void LargeMemTable::Unref() {
        assert(refs.load(std::memory_order_acquire) >= 0);
        refs.fetch_sub(1, std::memory_order_release);
    }
    
    int32_t LargeMemTable::Getref() {
        return refs.load(std::memory_order_acquire);
    }
    
    void LargeMemTable::SetLive(bool _islive) {
        islive = _islive;
    }
    
    void LargeMemTable::SetFlash(bool _isflash) {
        isflash = _isflash;
    }
    
    bool LargeMemTable::IsLive() {
        return islive;
    }
    
    bool LargeMemTable::IsFlash() {
        return isflash;
    }

} // namespace lsmgraph
