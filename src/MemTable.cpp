//



// Created by lwh on 2023/5/12.



//







#pragma once







#include <chrono>



#include <algorithm>



#include <iostream>



#include <fstream>



#include <thread>



#include <random>



#include <memory>



#include <tbb/tbb.h>



#include <string.h>



#include <mutex>



#include <cassert>



#include <vector>



#include <set>







#include "MemTable.h"



#include "io/file_io.h"



#include "edge_iterator.h"



#include "util/atomic.hpp"










namespace lsmgraph {







#ifdef DEBUG_COST



    double MemTable::save2eSSTable_time = 0;



    double MemTable::put_flush_waite_time = 0;



    double MemTable::put_memtable_time = 0;



#endif







    void MemTable::put_edge(VertexId_t src,



                            VertexId_t dst,



                            const EdgeProperty_t &s,



                            Marker_t marker,



                            SequenceNumber_t seq,



                            size_t id) {







      #ifdef DEBUG_COST



      std::chrono::steady_clock::time_point t1 = std::chrono::steady_clock::now();



      #endif



      // Edge edge(dst, seq, marker, s); // 1.1%



      // Edge edge(dst, seq, marker, nullproperty); // 1.1%



      // if (!edge.marker()) {



      //     // char* p = property_buffer.Alloc(s.size()); // 7%, 10%



      //     // std::memcpy(p, s.data(), s.size());



      //     // edge.set_property(std::string_view(p, s.size()));



      //     edge.set_property(s);



      // }







      vertex_futexes_[src].lock();   // 5.7%



      if (vertex_adjs[src] == NULLPOINTER) {



        // NeighBors *tempEdge_ = edge_arena.GetANode();



        NeighBors *tempEdge_ = edge_arena.GetAnElementById(id); // 1.9%, 3.1%



        tempEdge_->put_edge(dst, seq, marker, s);  // 娉ㄦ�? 鑰冭檻浣跨敤move  // 1.7%, 2.7%



        // vertex_adjs[src] = tempEdge_;



#if VERTEX_ADJ_TYPE == 0



        vertex_adjs[src] = reinterpret_cast<uintptr_t>(tempEdge_);



#elif VERTEX_ADJ_TYPE == 1 || VERTEX_ADJ_TYPE == 2



        bool inserted



          = vertex_adjs.insert(src, reinterpret_cast<uintptr_t>(tempEdge_));



        if (inserted == false) {



          printf("error: insert fail..\n");



          exit(0);



        }



#endif



        vertex_futexes_[src].unlock(); // < 1%



        __sync_fetch_and_add(&src_vertex_num, 1);  // TODO: 濡傛灉鐢╩ap涔嬪悗灏变笉闇€瑕佷�?



        write_max(&vertex_max_level_[src], Level_t(0));



        // AutomicAdd<size_t>(src_vertex_num, 1);



      } else {



        (reinterpret_cast<NeighBors *>(vertex_adjs[src]))->put_edge(



                dst, seq, marker, s); // TODO: 閲岄潰閲岄潰鑰冭�?std::move



        vertex_futexes_[src].unlock(); // < 1%



      }







      __sync_fetch_and_add(&listLength, 1);



      // AutomicAdd<uint64_t>(listLength, 1);



      assert(listLength <= max_edge_num); // An error will occur if MemTable's number of edges exceeds this number!



      #ifdef DEBUG_COST



      std::chrono::steady_clock::time_point t2 = std::chrono::steady_clock::now();



      std::chrono::duration<double> time_span = std::chrono::duration_cast<std::chrono::duration<double>>(t2 - t1);



      // put_memtable_time += time_span.count();



      write_add(&put_memtable_time, time_span.count());



      #endif



    }







    // Status MemTable::get(Edge& edge, std::string* property){



    Status MemTable::get(VertexId_t src, VertexId_t dst, std::string *property) {



      auto prt = vertex_adjs[src];



      if (prt == NULLPOINTER) {



        return Status::kNotFound;



      } else {



        Status temp = (reinterpret_cast<NeighBors *>(



                prt))->get(dst, property);



        return temp;



      }



    }







    // Status MemTable::get(Edge& edge, std::string* property){



    Status MemTable::get(VertexId_t src, VertexId_t dst,



                         FileId_t &fid, SequenceNumber_t &seq) {



      auto prt = vertex_adjs[src];



      if (prt == NULLPOINTER) {



        return Status::kNotFound;



      } else {



        fid = this->fid_;



        Status temp = (reinterpret_cast<NeighBors *>(



                prt))->get(dst, seq);



        return temp;



      }



    }







    void MemTable::get_edges(VertexId_t src, std::vector<Edge> &edges) {



      if (vertex_adjs[src] != NULLPOINTER) {



        (reinterpret_cast<NeighBors *>(vertex_adjs[src]))->get_edges(src, edges);







      }



    }







    void MemTable::save2eSSTable(const std::string &dir,



                                 uint64_t &currentTime,



                                 std::vector<SSTableCache *> *level_0_cache, MaintenanceIOCounter* io) {
      maintenance_io_ = io;



      std::cout << " start save sst to disk..." << std::endl;



      // select method of save2esst



      // select_1:



      // save2eSSTable_split_property(dir, currentTime, level_0_cache);







      // select_2:



      save2eSSTable_split(dir, currentTime, level_0_cache);
      if (maintenance_io_) maintenance_io_->Complete();







      std::cout << " finish save sst to disk." << std::endl;



    }











    /// save skiplist to a efile and generate SSTableCache, efile include five parts:



    ///  | body(24B*edge_num) | index(12B*(src_num+1)) | filter(10240B) | Head(8B*5=40B)|



    ///  | property(?) |



    void MemTable::save2eSSTable_split_property(const std::string &dir,



                                                uint64_t &currentTime,



                                                std::vector<SSTableCache *> *level_0_cache) {



      // std::cout << "in save2eSSTable_split_property" << std::endl;







      // uint64_t temp_currentTime = __sync_fetch_and_add(&currentTime, 1);



      uint64_t temp_currentTime = this->GetFid();



      // print("in save2eSSTable_split");







      #ifdef DEBUG_COST



      std::chrono::steady_clock::time_point t1 = std::chrono::steady_clock::now();



      #endif







      uint64_t listLength = 0;



      if (remain_capacity > 0) {



        listLength = GetMaxEdgeNum() - remain_capacity;



      } else {



        checkIsFinishWrite();



        listLength = GetListLength();



      }









      if (temp_currentTime % 10 == 0) {



        // std::cout << " temp_currentTime=" << temp_currentTime << std::endl;



        // std::cout << "listLength=" << listLength << std::endl;



        // std::cout << "src_vertex_num1=" << src_vertex_num << std::endl;



#if VERTEX_ADJ_TYPE == 1 || VERTEX_ADJ_TYPE == 2



        src_vertex_num = vertex_adjs.size();



        // std::cout << "src_vertex_num2=" << src_vertex_num << std::endl;



#endif



      }







      size_t write_all_edge_num = listLength;







      // 鍚堝�?memtable �?deleted edge 闆嗗悎鍙互寤惰繜鍒發evel-0鍚堝苟鏃跺幓鍋氾紝鎻愬墠鏃舵垜浠繚璇乵emtable鐨刦id



      // 鍜屽叾杞寲鎴愮殑sst鐨刦id涓€鑷村氨琛屼簡.







#ifdef DEL_EDGE_SEPARATE



      // EidToTimeMap* deleted_edge_map;



      // bool have_del_edge = del_record_manager_.find_eidmap(fid_, deleted_edge_map);



      // if (have_del_edge == true) {



      //   std::cout << "+fid have a map." << std::endl;



      //   write_all_edge_num += deleted_edge_map->size();



      // } else {



      //   std::cout << "no find a map." << std::endl;



      // }



      // std::cout << " write_all_edge_num=" << write_all_edge_num << std::endl;



#endif







      // build cache and buffers



      SSTableCache *cache = new SSTableCache(sstdata_manager_);






      cache->indexes.resize(src_vertex_num);

















      uint32_t EdgeBody_size = sizeof(EdgeBody_t);



      uint32_t index_pair_size = (sizeof(VertexId_t) + 4);



      uint32_t sizeof_vid = sizeof(VertexId_t);







      // setting of parallel build sstable



      int chunk_num = FLAGS_max_subcompactions;



      int chunk_size = write_all_edge_num / chunk_num;



      // std::cout << "chunk_num=" << chunk_num << ", chunk_size=" << chunk_size << std::endl;



      std::vector<int> chunk_src_ids;



      std::vector<EdgeOffset_t> chunk_edge_offset;



      std::vector<EdgeOffset_t> chunk_index_offset;



      std::vector<EdgeOffset_t> chunk_property_offset;







      chunk_src_ids.reserve(chunk_num + 1);



      chunk_edge_offset.reserve(chunk_num);



      chunk_index_offset.reserve(chunk_num);



      chunk_property_offset.reserve(chunk_num);



      chunk_src_ids.push_back(0);



      chunk_edge_offset.push_back(0);



      chunk_index_offset.push_back(0);



      chunk_property_offset.push_back(0);







      // get all source nodes



      VertexId_t i = 0;



      size_t edge_num = 0;



      size_t edge_num_sum = 0;



      size_t property_size_sum = 0;



      VertexId_t *vertex_set = new VertexId_t[src_vertex_num]; // 鍚庨潰鍙互鑰冭檻澶嶇敤







      // debug



      // #define COUNT_MEMTABLE_USED_INFO



#ifdef COUNT_MEMTABLE_USED_INFO



      size_t min_adj_size = 0xfffffff;



      size_t max_adj_size = 0;



#endif







      VertexId_t temp_max_v_num = vertex_id_.load(std::memory_order_relaxed);













      // std::chrono::steady_clock::time_point t1 = std::chrono::steady_clock::now();



#if VERTEX_ADJ_TYPE == 0 || VERTEX_ADJ_TYPE == 1



      for (VertexId_t id = 0; id < temp_max_v_num; ++id) {



        auto item = vertex_adjs[id];



        if (item != NULLPOINTER) {



          auto adjs = reinterpret_cast<NeighBors *>(item);



          size_t adj_num = adjs->getEdgeNum();



          if (edge_num + adj_num > chunk_size) {



            edge_num_sum += edge_num;



            chunk_src_ids.push_back(i);



            chunk_edge_offset.push_back(edge_num_sum * EdgeBody_size);



            chunk_index_offset.push_back(i * index_pair_size);



            chunk_property_offset.push_back(property_size_sum);



            edge_num = 0;



          }



          edge_num += adj_num;



          property_size_sum += adjs->getPropertySize();



          vertex_set[i++] = id;



          if (i >= src_vertex_num) {



            break;



          }



#ifdef COUNT_MEMTABLE_USED_INFO



          // debug



          {



            min_adj_size = std::min(min_adj_size, adj_num);



            max_adj_size = std::max(max_adj_size, adj_num);



          }



#endif



        }



      }



#elif VERTEX_ADJ_TYPE == 2



      { // used to unorderedmap



        // uk-2002: time=0.43779sec



        std::vector<std::pair<VertexId_t, uintptr_t>> kv;



        kv.reserve(src_vertex_num);



        for(auto iterator1 = vertex_adjs.begin(); 



            iterator1 != vertex_adjs.end(); ++iterator1 ){



          if (iterator1->second == NULLPOINTER) {



            std::cout << " error.... line220" << std::endl;



          }



          kv.emplace_back(std::pair(iterator1->first, 



                          iterator1->second));



        }



        // std::cout << "src_vertex_num3=" << kv.size() << std::endl;







        tbb::parallel_sort(kv.begin(), kv.end(), 



            [](const std::pair<VertexId_t, uintptr_t>& x, 



               const std::pair<VertexId_t, uintptr_t>& y){



          return x.first < y.first;



        });







        for (auto& x : kv) {



          VertexId_t id = x.first;



          // auto adjs = x.second;



          auto adjs = reinterpret_cast<NeighBors*>(x.second);



          size_t adj_num = adjs->getEdgeNum();



          if (edge_num + adj_num > chunk_size) {



            edge_num_sum += edge_num;



            chunk_src_ids.push_back(i);



            chunk_edge_offset.push_back(edge_num_sum * EdgeBody_size);



            chunk_index_offset.push_back(i * index_pair_size);



            chunk_property_offset.push_back(property_size_sum);



            edge_num = 0;



          }



          edge_num += adj_num;



          property_size_sum += adjs->getPropertySize();



          vertex_set[i++] = id;



#ifdef COUNT_MEMTABLE_USED_INFO



          // debug



          {



            min_adj_size = std::min(min_adj_size, adj_num);



            max_adj_size = std::max(max_adj_size, adj_num);



          }



#endif



        }



      }



#endif







      chunk_src_ids.push_back(i);



      edge_num_sum += edge_num;







      // std::chrono::steady_clock::time_point t2 = std::chrono::steady_clock::now();



      // std::chrono::duration<double> time_span = std::chrono::duration_cast<std::chrono::duration<double>>(t2 - t1);



      // std::cout << " time=" << time_span.count() << std::endl;







      if (!(i == src_vertex_num && i > 0)) {



        printf("error: i=%ld src_vertex_num=%ld\n", i, src_vertex_num);



        exit(0);



      }



      if (edge_num_sum != listLength) {



        printf("error: edge_num_sum=%ld listLength=%ld\n",



               edge_num_sum, listLength);



        exit(0);



      }



      if (temp_currentTime % 10 == 0) {



        // printf("    source/max_edge_num=%.2f\n", i * 1.0 / max_edge_num);



        // printf("    source/temp_max_v_num=%.2f\n", i * 1.0 / temp_max_v_num);



        // printf("    ave_edge_per_vertex=%.1f\n", listLength * 1.0 / i);



        // printf("    src_vertex_num=%ld\n", src_vertex_num);



        // printf("    listLength=%ld\n", listLength);



        // printf("    write_all_edge_num=%ld\n", write_all_edge_num);



        // printf("    new_bf_size (MB)=%lf\n", 







#ifdef COUNT_MEMTABLE_USED_INFO



        printf("    min_adj_size=%ld\n", min_adj_size);



        printf("    max_adj_size=%ld\n", max_adj_size);



#endif



      }







      //------------------------------------------------------------------------



      // count degree info



      if (temp_currentTime < 0) {



#if VERTEX_ADJ_TYPE == 0 || VERTEX_ADJ_TYPE == 1







        // write degrees of each vertex to file



        std::string filename = "./degree/degree_" + FLAGS_dataset_name + "_" 



                             + std::to_string(temp_currentTime) + ".degree";



        std::cout << "\nwrite to info of degree to: " << filename << std::endl;



        std::ofstream outFile(filename, std::ios::binary | std::ios::out);







        std::cout << "temp_max_v_num=" << temp_max_v_num << std::endl;



        for (VertexId_t id = 0; id < temp_max_v_num; ++id) {



          auto item = vertex_adjs[id];



          if (item != NULLPOINTER) {



            auto adjs = reinterpret_cast<NeighBors *>(item);



            size_t adj_num = adjs->getEdgeNum();



            outFile << adj_num << " ";



          }



        }







        outFile.close();



#endif



      } else {



        // exit(0);



      }



      //------------------------------------------------------------------------







      //----------------------------------娴嬭瘯scan鎬ц兘---------------------------



      // 娴嬭瘯scan鎬ц兘



      if (0) {



        std::cout << 



          "----------------------------------娴嬭瘯scan鎬ц兘----------------------" 



          << std::endl;



        std::chrono::steady_clock::time_point t1 = std::chrono::steady_clock::now();



        double dst_sum = 0;



        for (int v_index = 0; v_index < src_vertex_num; v_index++) {



          VertexId_t cur_vid = vertex_set[v_index];







          NeighBors::MemEdgeIterator it = NeighBors::MemEdgeIterator(



                  this->get_vertex_adj(cur_vid));



          for (; it.valid(); it.next()) {



            dst_sum += it.dst_id();



          }



        }



        std::chrono::steady_clock::time_point t2 = std::chrono::steady_clock::now();



        std::chrono::duration<double> time_span = std::chrono::duration_cast<std::chrono::duration<double>>(t2 - t1);



        std::cout << " scan_time=" << time_span.count() << std::endl;



        std::cout << " dst_sum=" << dst_sum << std::endl;



      }



      //------------------------------------------------------------------------







      // uint64_t property_size = property_buffer.GetUsedSize();



      uint64_t property_size = property_size_sum;



      uint64_t real_efile_size = HEADER_SIZE



                                 + EdgeBody_size * (write_all_edge_num + 1)



                                 + (src_vertex_num + 1) * index_pair_size;



      char *efile_buffer = new char[real_efile_size];



      char *pfile_buffer = new char[property_size];







      // write head



      (cache->header).timeStamp = temp_currentTime;



      (cache->header).size = write_all_edge_num + 1; // Add an end flag



      (cache->header).index_size = src_vertex_num + 1;  // Add an end flag



      (cache->header).minKey = vertex_set[0];



      (cache->header).maxKey = vertex_set[i - 1];







      cache->seq_ = GetStartTime();







      char *index = efile_buffer + sizeof(EdgeBody_t) * (write_all_edge_num + 1);



      EdgeOffset_t body_offset = 0;



      char *body = efile_buffer + body_offset;



      EdgeOffset_t property_offset = 0;



      VertexId_t last_srcId = std::numeric_limits<VertexId_t>::max();







      auto build_sstable = [&](int chunk_id) {



        char *temp_index = index + chunk_index_offset[chunk_id];



        char *temp_body = body + chunk_edge_offset[chunk_id];



        EdgeOffset_t temp_body_offset = body_offset + chunk_edge_offset[chunk_id];



        EdgeOffset_t temp_property_offset = chunk_property_offset[chunk_id];



        assert(chunk_src_ids.size() > chunk_id + 1);



        for (int v_index = chunk_src_ids[chunk_id];



             v_index < chunk_src_ids[chunk_id + 1]; v_index++) {



          VertexId_t cur_vid = vertex_set[v_index];



          auto mem_ptr = this->get_vertex_adj(cur_vid);



          mem_ptr->sort();



          NeighBors::MemEdgeIterator it = NeighBors::MemEdgeIterator(



                  mem_ptr);



          write_max(&vertex_max_level_[cur_vid], Level_t(1));







          // write edge index



          *(VertexId_t *) temp_index = cur_vid;



          temp_index += sizeof(VertexId_t);



          *(EdgeOffset_t *) temp_index = temp_body_offset;



          temp_index += sizeof(EdgeOffset_t);



          // (cache->indexes).emplace_back(cur_vid, temp_body_offset);



          cache->indexes[v_index].key = cur_vid;



          cache->indexes[v_index].offset = temp_body_offset;



          // write edge body



          for (; it.valid(); it.next()) {



            // std::cout << "--- eid=" << std::endl;







#ifdef DEL_EDGE_SEPARATE



            // {



            //   // if this edge was deleted, add a deleted marker edge.



            //   if (have_del_edge == true) {



            //     SequenceNumber_t eid = it.sequence();



            //     std::cout << "--- eid=" << eid << std::endl;



            //     SequenceNumber_t del_time;



            //     if (del_record_manager_.get_time(deleted_edge_map, eid, del_time)) {



            //       std::cout << " find eid->time: " << eid << "->" << del_time << std::endl;







            //       uint32_t newOffset = temp_body_offset + EdgeBody_size;



            //       if(newOffset > sizeof(EdgeBody_t) * write_all_edge_num) {



            //           printf("error: eBuffer Overflow in memtable to sstable!!!\n");



            //           exit(-1);



            //       }



            //       EdgeBody_t edgebody(it.dst_id(), del_time, 



            //                           temp_property_offset, 



            //                           1 /* deleted edge */);



            //       temp_body_offset = newOffset;



            //       *(EdgeBody_t*)temp_body = edgebody;



            //       temp_body += EdgeBody_size;



            //     } else {



            //       std::cout << " no find a eid." << std::endl;



            //     }



            //   }



            // }



#endif



            EdgeOffset_t newOffset = temp_body_offset + EdgeBody_size;



            if (newOffset > sizeof(EdgeBody_t) * write_all_edge_num) {



              printf("error: eBuffer Overflow in memtable to sstable!!!\n");



              exit(-1);



            }



            temp_body_offset = newOffset;



            EdgeBody_t edgebody(it.dst_id(), it.sequence(), temp_property_offset,



                                it.marker());



            *(EdgeBody_t *) temp_body = edgebody;



            temp_body += EdgeBody_size;







            // write property



            EdgeOffset_t strLen = it.edge_data().size();



            EdgeOffset_t new_property_offset = temp_property_offset + strLen;



            if (new_property_offset > property_size) {



              printf("error: pBuffer Overflow in memtable to sstable!!!\n");



              exit(-1);



            }



            // it.key().print();



            memcpy(pfile_buffer + temp_property_offset, it.edge_data().data(), strLen);



            temp_property_offset = new_property_offset;



          }



        }



      };







      if (FLAGS_max_subcompactions > 1) {



        std::vector<std::thread> threads;



        int threads_num = chunk_src_ids.size() - 1;

















        threads.reserve(threads_num - 1);



        for (int i = 0; i < threads_num - 1; i++) {



          threads.emplace_back(build_sstable, i);



          // std::this_thread::sleep_for(std::chrono::milliseconds(200));



        }



        build_sstable(threads_num - 1);



        for (int i = 0; i < threads_num - 1; i++) {



          threads[i].join();



        }







      } else {



        // edge/index wirte to buffer



        for (int v_index = 0; v_index < src_vertex_num; v_index++) {



          VertexId_t cur_vid = vertex_set[v_index];



          write_max(&vertex_max_level_[cur_vid], Level_t(1));







          // write edge index



          *(VertexId_t *) index = cur_vid;



          index += sizeof(VertexId_t);



          *(EdgeOffset_t *) index = body_offset;



          index += sizeof(EdgeOffset_t);



          // (cache->indexes).emplace_back(last_srcId, body_offset);



          cache->indexes[v_index].key = cur_vid;



          cache->indexes[v_index].offset = body_offset;







          NeighBors::MemEdgeIterator it = NeighBors::MemEdgeIterator(



                  this->get_vertex_adj(cur_vid));



          for (; it.valid(); it.next()) {



#ifdef DEL_EDGE_SEPARATE



            // {



            //   // if this edge was deleted, add a deleted marker edge.



            //   if (have_del_edge == true) {



            //     SequenceNumber_t eid = it.sequence();



            //     std::cout << "--- eid=" << eid << std::endl;



            //     SequenceNumber_t del_time;



            //     if (del_record_manager_.get_time(deleted_edge_map, eid, del_time)) {



            //       std::cout << " find eid->time: " << eid << "->" << del_time 



            //                 << " property_offset=" << property_offset



            //                 << std::endl;







            //       uint32_t newOffset = body_offset + EdgeBody_size;



            //       if(newOffset > sizeof(EdgeBody_t) * write_all_edge_num) {



            //           printf("error: eBuffer Overflow in memtable to sstable!!!\n");



            //           exit(-1);



            //       }



            //       EdgeBody_t edgebody(it.dst_id(), del_time, 



            //                           property_offset, 



            //                           1 /* deleted edge */);



            //       body_offset = newOffset;



            //       *(EdgeBody_t*)body = edgebody;



            //       body += EdgeBody_size;



            //       edgebody.print();



            //     } else {



            //       std::cout << " no find a eid." << std::endl;



            //     }



            //   }



            // }



#endif







            // write edge body



            EdgeOffset_t newOffset = body_offset + EdgeBody_size;



            if (newOffset > sizeof(EdgeBody_t) * write_all_edge_num) {



              printf("error: eBuffer Overflow in memtable to sstable!!!\n");



              exit(-1);



            }



            body_offset = newOffset;



            EdgeBody_t edgebody(it.dst_id(), it.sequence(), property_offset,



                                it.marker());



            *(EdgeBody_t *) body = edgebody;



            body += EdgeBody_size;







            // write property



            EdgeOffset_t strLen = it.edge_data().size();



            EdgeOffset_t new_property_offset = property_offset + strLen;



            if (new_property_offset > property_size) {



              printf("error: pBuffer Overflow in memtable to sstable!!!\n");



              exit(-1);



            }



            // it.key().print();



            memcpy(pfile_buffer + property_offset, it.edge_data().data(), strLen);



            property_offset = new_property_offset;



          }



        }



      }







      // Add an end flag



      char *index_cur = efile_buffer + EdgeBody_size * (write_all_edge_num + 1)



                        + index_pair_size * src_vertex_num;



      *(VertexId_t *) (index_cur) = INVALID_VERTEX_ID;



      index_cur += sizeof_vid;



      *(EdgeOffset_t *) index_cur = EdgeBody_size * write_all_edge_num;



      index_cur += sizeof(EdgeOffset_t);



      (cache->indexes).push_back(



              Index(INVALID_VERTEX_ID, EdgeBody_size * write_all_edge_num));







      // Add an end flag



      body_offset = EdgeBody_size * write_all_edge_num;



      EdgeBody_t edgebody(INVALID_VERTEX_ID, INVALID_VERTEX_ID, property_size, 0);  // just property_offset is valid



      char *body_cur = efile_buffer + body_offset;



      *(EdgeBody_t *) body_cur = edgebody;



      body_cur += EdgeBody_size;







      // wirte head



      *(Header *) (efile_buffer + real_efile_size - HEADER_SIZE) = cache->header;







      // 鍙互寮傛IO,涓嶉渶瑕佸湪杩欏効绛夎惤鐩樺畬鎴?







      // std::string e_filename = dir + "/" + std::to_string(temp_currentTime) 



      //                        + ".sst";



      std::string e_filename = eFileName(temp_currentTime);



      // std::cout << " write to file, fid=" << temp_currentTime << std::endl;



      cache->path = e_filename;







      FileIO file(e_filename);



      if (file.Open(O_WRONLY | O_CREAT | O_TRUNC) == false) {



        std::cerr << "Failed to open file for writing." << std::endl;



        exit(1);



      }



      file.Write(efile_buffer, real_efile_size);







      // std::string p_filename = e_filename + "_p";



      std::string p_filename = pFileName(temp_currentTime);



      FileIO p_outFile(p_filename);



      if (p_outFile.Open(O_WRONLY | O_CREAT | O_TRUNC) == false) {



        std::cerr << "Failed to open file for writing." << std::endl;



        exit(1);



      }



      p_outFile.Write(pfile_buffer, property_size);
      if (maintenance_io_) maintenance_io_->AddWrite(SSTPairBytes(e_filename));







      delete[] efile_buffer;



      delete[] pfile_buffer;



      delete[] vertex_set; // Frees array memory allocated on the heap







      sstdata_manager_.put_data(temp_currentTime, cache->header.size, reinterpret_cast<uintptr_t>(cache));







      // {



      //   std::unique_lock<std::mutex> lk(level_0_mux_);



      //   level_0_cache->push_back(cache);



      //   std::sort(level_0_cache->begin(), level_0_cache->end(), cacheTimeCompare);



      // }







      #ifdef DEBUG_COST



      std::chrono::steady_clock::time_point put_flush_waite_timet1 = std::chrono::steady_clock::now();



      #endif







      int level_0_max_sst_num_ = 2; // TODO: 闄愬埗level_0鐨剆st鐨勬暟閲? 搴旇鏄釜鍏ㄥ眬闃堝€?



      VersionEdit edit;



      edit.AddFile(cache);



      // std::cout << "\n\n save to file ..." << std::endl;



      int try_compaction = 3;



      while (true) {



        if (FLAGS_support_mulversion == true) {



          // debug



          // std::this_thread::sleep_for(std::chrono::seconds(1));







          // 搴旇鐢熸垚涓€涓柊鐨勭増�?



          int curr_level_0file_num =



                  l0_versionset_->GetCurrent()->GetLevel0Files()->size();



          // std::cout << " curr_level_0file_num=" << curr_level_0file_num



          //           << std::endl;



          if (curr_level_0file_num >= level_0_max_sst_num_) {



            // lk.unlock();



            try_compaction--;



            if (try_compaction == 0) {



              // ToDo 搴旇瑙﹀彂涓€娆ompaction璇锋�?



              compactor_.MaybeScheduleCompaction();



              try_compaction = 3;



            }



            std::this_thread::sleep_for(std::chrono::milliseconds(10));



            continue;



          }







          Version *v = new Version(l0_versionset_);







          l0_versionset_->VersionLock();



          l0_versionset_->LogAndApply(edit, v);



          level_0_cache = l0_versionset_->GetCurrent()->GetLevel0Files(); // TODO: 鏂板姞锛屾病check



          this->SetFlash(true);



          // l0_versionset_->VersionUnLock();







          // l0_versionset_->VersionLock();



          #ifndef VM_RW_LOCK



          std::shared_ptr<VersionAndMemTable>



                  old_vm = std::atomic_load(&sv_.version_memtable);



          #else



          std::shared_ptr<VersionAndMemTable> old_vm;



          {



            std::shared_lock r_lock(sv_.vm_rw_mtx);



            old_vm = sv_.version_memtable;



          }



          #endif



          std::shared_ptr<VersionAndMemTable> new_vm



                  = std::make_shared<VersionAndMemTable>();



          new_vm->batch_insert_tb(old_vm->menTables);



          new_vm->batch_insert_large_tb(old_vm->largeMemTables); // 保留大度点MemTable到新版本链中，防止flush后丢�?



          new_vm->remove_tb(this);



          new_vm->set_vs(l0_versionset_->GetCurrent());



          #ifndef VM_RW_LOCK



          std::atomic_store(&sv_.version_memtable, new_vm);



          #else



          {



            std::unique_lock w_lock(sv_.vm_rw_mtx);



            sv_.version_memtable = new_vm;



          }



          #endif



          global_version_id_.fetch_add(1, std::memory_order_acquire);







          l0_versionset_->VersionUnLock();







          // debug



          // std::cout << " curr_level_0file_num=" 



          //           << l0_versionset_->GetCurrent()->GetLevel0Files()->size()



          //           << std::endl;



          break;



        } else {



          std::unique_lock<std::mutex> lk(level_0_mux_);



          std::cout << " level_0_cache->size()=" << level_0_cache->size()



                    << std::endl;



          if (level_0_cache->size() >= level_0_max_sst_num_) {



            lk.unlock();



            try_compaction--;



            if (try_compaction == 0) {



              // ToDo 搴旇瑙﹀彂涓€娆ompaction璇锋�?



              compactor_.MaybeScheduleCompaction();



              try_compaction = 3;



            }



            std::this_thread::sleep_for(std::chrono::milliseconds(10));



            continue;



          }



          level_0_cache->push_back(cache); // 鎻掑叆鍓嶅簲璇ユ娴嬫槸鍚﹁揪鍒發evel-0闃堝�?



          // append 鏄笉鏄細淇濊瘉涓€瀹氭槸鎸夋椂闂存帓搴忕殑锛熷苟琛屽涓猰emtable鍚屾椂钀界洏鏃朵笉涓€瀹氾�?



          std::sort(level_0_cache->begin(), level_0_cache->end(), cacheTimeCompare);



          break;



        }



      }



      // print_ssTable(e_filename);







      #ifdef DEBUG_COST



      // std::cout << "finish: write e_filename: " << e_filename << std::endl;



      // std::cout << "finish: write p_filename: " << p_filename << std::endl;



      std::chrono::steady_clock::time_point put_flush_waite_timet2 = std::chrono::steady_clock::now();



      std::chrono::duration<double> put_flush_waite_time_time_span = std::chrono::duration_cast<std::chrono::duration<double>>(



          put_flush_waite_timet2 - put_flush_waite_timet1);



      write_add(&put_flush_waite_time, put_flush_waite_time_time_span.count());







      std::chrono::steady_clock::time_point t2 = std::chrono::steady_clock::now();



      std::chrono::duration<double> time_span = std::chrono::duration_cast<std::chrono::duration<double>>(t2 - t1);



      write_add(&save2eSSTable_time, time_span.count());



      #endif



    }







    bool MemTable::checkIsFinishWrite() {



      // 鎵ц钀界洏鍓嶉渶瑕佷繚璇佹墍鏈夊啓绾跨▼宸茬粡鍐欏叆瀹屾�?



      while (GetListLength() < GetMaxEdgeNum()) {



        std::this_thread::sleep_for(std::chrono::microseconds(5)); // TODO:杩欓噷涓嶅悎�?



      }



      return true;



    }







    void MemTable::Ref() {



      // refs++;



      refs.fetch_add(1);



    }







    void MemTable::Unref() {



      assert(refs.load(memory_order_acquire) >= 0);



      // refs--;



      refs.fetch_sub(1);



    }







    int32_t MemTable::Getref() {



      return refs.load(memory_order_acquire);



    }







    void MemTable::SetLive(bool _islive) {



      islive = _islive;



    }







    void MemTable::SetFid(FileId_t fid) {



      fid_ = fid;



    }







    FileId_t MemTable::GetFid() const {



      return fid_;



    }







    void MemTable::SetFlash(bool _isflash) {



      isflash = _isflash;



    }







    bool MemTable::IsLive() {



      return islive;



    }







    bool MemTable::IsFlash() {



      return isflash;



    }







    /// 



    /// 涓昏鍔熻兘鏄皢memtable杞寲涓簂evel-0鐨剆sttable, 姝ゅ鍊煎緱娉ㄦ剰鐨勬槸锛屽鏋渕emtable鐨剆ize



    /// 姣攕st澶т簬2鍊嶏紝鍒欏皢memtable鍒囧垎涓哄涓猻sttable.



    ///



    /// save skiplist to a efile and generate SSTableCache, efile include five parts:



    ///  | body(24B*edge_num) | index(12B*(src_num+1)) | filter(10240B) | Head(8B*5=40B)|



    ///  | property(?) |



    void MemTable::save2eSSTable_split(const std::string &dir,



                                       uint64_t &currentTime,



                                       std::vector<SSTableCache *> *level_0_cache) {



      int cut_num = MAX_TABLE_SIZE / MAX_EFILE_SiZE;



      if (cut_num < 2) {



        save2eSSTable_split_property(dir, currentTime, level_0_cache);



        return;



      }



      assert(cut_num >= 2);







      // std::cout << "in save2eSSTable_split" << std::endl;



      std::cout << " ToDo: save2eSSTable_split" << std::endl;







      // print("in save2eSSTable_split\n");



      #ifdef DEBUG_COST



      std::chrono::steady_clock::time_point t1 = std::chrono::steady_clock::now();



      #endif



/*



      uint64_t listLength = 0;



      if (remain_capacity > 0) {



        listLength = GetMaxEdgeNum() - remain_capacity;



      } else {



        checkIsFinishWrite();



        listLength = GetListLength();



      }



      // std::cout << "listLength=" << listLength << std::endl;







      //灏唌ap杩涜鎺掑簭



      VertexId_t* vertex_set = new VertexId_t[src_vertex_num]; // 鍚庨潰鍙互鑰冭檻澶嶇敤



      VertexId_t* edge_prefix_num = new VertexId_t[src_vertex_num+1]; // 鍚庨潰鍙互鑰冭檻澶嶇敤



      VertexId_t* property_prefix_num = new VertexId_t[src_vertex_num+1]; // 鍚庨潰鍙互鑰冭檻澶嶇敤



      int real_vertex_num = 0;



      size_t all_edge_num = 0; 



      size_t all_property_size = 0; 



      edge_prefix_num[0] = 0;



      property_prefix_num[0] = 0;



      for (size_t id = 0; id < vertex_id_.load(std::memory_order_relaxed); id++) {



        if (vertex_adjs[id] != NULLPOINTER) {



          all_edge_num += 



              (reinterpret_cast<NeighBors*>(vertex_adjs[id]))->getEdgeNum();



          all_property_size += 



              (reinterpret_cast<NeighBors*>(vertex_adjs[id]))->getPropertySize();



          edge_prefix_num[real_vertex_num+1] = all_edge_num;



          property_prefix_num[real_vertex_num+1] = all_property_size;



          vertex_set[real_vertex_num++] = id;



        }



      }



      // std::cout << "  real_vertex_num=" << real_vertex_num << std::endl;



      // std::cout << "  all_edge_num=" << all_edge_num << std::endl;



      // std::cout << "  all_property_size=" << all_property_size << std::endl;



      assert(real_vertex_num == src_vertex_num);



      assert(all_edge_num == listLength);







      // count some cut info



      int ave_edge = (all_edge_num + cut_num) / cut_num;



      std::vector<int> range;



      std::vector<int> result_key_pos = {0};



      for (int i = 1; i <= cut_num; i++) {



        range.emplace_back(ave_edge * i);



      }



      int k_i = 0;



      for (size_t i = 0; i < real_vertex_num; i++) {



        int edge_num = edge_prefix_num[i];



        if (edge_num > range[k_i]) {



          result_key_pos.emplace_back(i);



          k_i++;



        }



      }



      result_key_pos.emplace_back(real_vertex_num);



      // for (int i = 0; i < cut_num; i++) {



      //   std::cout << "    k_i=" << i



      //             << " key_max=" << vertex_set[result_key_pos[i]]



      //             << " edge_num=" << edge_prefix_num[result_key_pos[i]]



      //             << " property_size=" << property_prefix_num[result_key_pos[i]]



      //             << std::endl;



      // }



      // std::cout << "    ---------------" << std::endl;







      uint32_t EdgeBody_size = sizeof(EdgeBody_t);



      uint32_t index_pair_size = (sizeof(VertexId_t) + 4);



      uint32_t sizeof_vid = sizeof(VertexId_t);



      uint64_t origin_efile_size = HEADER_SIZE + EdgeBody_size * listLength



                            + src_vertex_num * index_pair_size;



      uint64_t property_size = property_buffer.GetUsedSize(); // TODO: 璇ュ嚱鏁颁笉鑳戒娇鐢ㄤ簡�?







      auto save_to_file = [&](VertexId_t position,



                              VertexId_t next_position,



                              SequenceNumber_t currentTime, 



                              uint64_t property_size,



                              uint64_t edge_num) {



        VertexId_t tempEdgeSeq = 0;



        VertexId_t src_vertex_num = next_position - position;



        std::set<Edge>::iterator edges2 ;//璁板綍set鎸囬�?







        SSTableCache *cache = new SSTableCache(sstdata_manager_);







        VertexId_t cur_vid = vertex_set[position++];



        NeighBors *edges = reinterpret_cast<NeighBors*>(vertex_adjs[cur_vid]);











        uint64_t real_efile_size = HEADER_SIZE



                                 + sizeof(EdgeBody_t) * (edge_num + 1)



                                 + (src_vertex_num + 1) * index_pair_size;







        char *efile_buffer = new char[real_efile_size];



        char *pfile_buffer = new char[property_size];














        // write head



        (cache->header).timeStamp = currentTime;







        (cache->header).size = edge_num + 1; // Add an end flag







        (cache->header).index_size = src_vertex_num + 1;  // Add an end flag







        // get first edge



        Edge edge; // ToDo: 杩欓噷闇€瑕佺敤寮曠敤锛?!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!



        if(!edges->isfull()) { //娌℃湁婊′粠鏁扮粍涓緱鍒扮粨鏋?



          edge = edges->getvector(0); // ToDo: 鐩墠杩斿洖鐨勬槸瀵硅薄锛侊紒�?



          tempEdgeSeq++;



        } else {



          edges2 = edges->getListHead();



          edge = *edges2; //婊′簡浠巗et涓緱鍒扮粨�?



        }







        (cache->header).minKey = cur_vid;







        char *index = efile_buffer + sizeof(EdgeBody_t) * (edge_num + 1);



        uint32_t body_offset = 0;



        char *body = efile_buffer + body_offset;







        uint32_t property_offset = 0;



        // char *property = pfile_buffer;







        VertexId_t last_srcId = std::numeric_limits<VertexId_t>::max();







        // size_t debug_count_src_num = 0;







        while(true) {










          // write edge index



          if (last_srcId != cur_vid) {







            last_srcId = cur_vid;



            *(VertexId_t*)index = last_srcId;



            index += sizeof(VertexId_t);



            *(uint32_t*)index = body_offset;



            index += sizeof(uint32_t);



            (cache->indexes).push_back(Index(last_srcId, body_offset));



          }







          // write edge body



          uint32_t newOffset = body_offset + EdgeBody_size;



          if(newOffset > sizeof(EdgeBody_t) * edge_num) {



              printf("-Buffer Overflow!!!\n");



              exit(-1);



          }



          body_offset = newOffset;



          EdgeBody_t edgebody(edge.destination(), edge.sequence(), 



                              property_offset, edge.marker());



          *(EdgeBody_t*)body = edgebody;



          body += EdgeBody_size;







          // write property



          uint32_t strLen = edge.property().size();



          uint32_t new_property_offset = property_offset + strLen;



          if(new_property_offset > property_size) {



              printf("-Buffer Overflow!!!\n");



              exit(-1);



          }



          memcpy(pfile_buffer + property_offset, edge.property().data(), strLen);



          property_offset = new_property_offset;







            //寰幆鎿嶄綔



          if(!edges->isfull()){//娌℃湁婊℃搷�?



              if(tempEdgeSeq < edges->getVectorNum()) { //浠嶅湪vector涓鎵?



                  edge = edges->getvector(tempEdgeSeq++);



              } else {



              if(position == next_position) {



                  break;



              }



              cur_vid = vertex_set[position++];



              // edges = vertex_adjs[cur_vid];



              edges = reinterpret_cast<NeighBors*>(vertex_adjs[cur_vid]);



              if(edges->isfull()) {



                  edges2 = edges->getListHead();



                  edge = *edges2;



              } else {



                  edge = edges->getvector(0);



              }



              tempEdgeSeq = 1;



              }



          } else{ //婊′簡鍦╯et涓煡鎵?



              edges2++;



              if(edges2 != edges->getListEnd()) {



                  edge = *edges2;



              } else{ //set宸茬粡鏌ユ壘瀹屾�?



                  if(position == next_position) {



                      break;



                  }



                  cur_vid = vertex_set[position++];



                  // edges = vertex_adjs[cur_vid];



                  edges = reinterpret_cast<NeighBors*>(vertex_adjs[cur_vid]);



                  if(edges->isfull()) {



                      edges2 = edges->getListHead();



                      edge = *edges2;



                  } else {



                      edge = edges->getvector(0);



                  }



                  tempEdgeSeq = 1;



              }



          }



        }



        // Add an end flag



        *(VertexId_t*)index = INVALID_VERTEX_ID;



        index += sizeof_vid;



        *(uint32_t*)index = body_offset;



        index += sizeof(uint32_t);



        (cache->indexes).push_back(Index(last_srcId, body_offset));







        // Add an end flag



        body_offset += EdgeBody_size;



        EdgeBody_t edgebody(INVALID_VERTEX_ID, INVALID_VERTEX_ID, 



                            property_offset, 0);  // just property_offset is valid



        *(EdgeBody_t*)body = edgebody;



        body += EdgeBody_size;







        // assert(debug_count_src_num == srcVertices.size()); // debug



        assert(property_offset == property_size);



        assert(body_offset == (body - efile_buffer));







        (cache->header).maxKey = last_srcId;



        *(Header*)(efile_buffer + real_efile_size - HEADER_SIZE) = cache->header;







std::string e_filename = dir + "/" + std::to_string(currentTime) + ".sst";



        cache->path = e_filename;



        std::ofstream e_outFile(e_filename, std::ios::binary | std::ios::out);



        e_outFile.write(efile_buffer, real_efile_size);







        std::string p_filename = e_filename + "_p";



        std::ofstream p_outFile(p_filename, std::ios::binary | std::ios::out);



        p_outFile.write(pfile_buffer, property_size);







        delete[] efile_buffer;



        delete[] pfile_buffer;







        e_outFile.close();



        p_outFile.close();
        if (maintenance_io_) maintenance_io_->AddWrite(SSTPairBytes(e_filename));







        return cache;



      };







      std::vector<SSTableCache*> temp_cache(cut_num);



      uint64_t temp_currentTime = __sync_fetch_and_add(&currentTime, cut_num);



      // std::cout << " +temp_currentTime=" << temp_currentTime



      //           << " currentTime=" << currentTime



      //           << std::endl;



      for (int i = 0; i < cut_num; i++) {



        VertexId_t pos = result_key_pos[i];



        VertexId_t next_pos = result_key_pos[i+1];



        VertexId_t key_min = vertex_set[result_key_pos[i]];



        VertexId_t key_max = vertex_set[result_key_pos[i+1]-1];



        size_t edge_num = edge_prefix_num[result_key_pos[i+1]] 



                        - edge_prefix_num[result_key_pos[i]];



        size_t property_size = property_prefix_num[result_key_pos[i+1]] 



                             - property_prefix_num[result_key_pos[i]];



        // std::cout << "    k_i=" << i



        //           << " pos=" << pos



        //           << " next_pos=" << next_pos



        //           << " key_min=" << key_min



        //           << " key_max=" << key_max



        //           << " property_size=" << property_size



        //           << " edge_num=" << edge_num



        //           << " fid=" << (temp_currentTime + i)



        //           << std::endl;



        temp_cache[i] = save_to_file(pos, next_pos,



                                     temp_currentTime + i, // + 1,



                                     property_size,



                                     edge_num);



      }



      // std::cout << "    ---------------" << std::endl;



      // currentTime += cut_num;







      // 闇€瑕佽€冭檻骞跺彂



      // std::cout << " level_0_cache->size=" << level_0_cache->size()



      //           << std::endl;



      {



        std::unique_lock<std::mutex> lk(level_0_mux_);



        for (int i = 0; i < cut_num; i++) {



          level_0_cache->push_back(temp_cache[i]);



        }



        std::sort(level_0_cache->begin(), level_0_cache->end(), cacheTimeCompare);



      }



      // std::cout << " level_0_cache->size=" << level_0_cache->size()



      //           << std::endl;







      delete[] edge_prefix_num;



      delete[] property_prefix_num;



      delete[] vertex_set; // Frees array memory allocated on the heap



*/







      #ifdef DEBUG_COST



      // std::cout << "finish: write e_filename: " << e_filename << std::endl;



      // std::cout << "finish: write p_filename: " << p_filename << std::endl;



      std::chrono::steady_clock::time_point t2 = std::chrono::steady_clock::now();



      std::chrono::duration<double> time_span = std::chrono::duration_cast<std::chrono::duration<double>>(t2 - t1);



      // save2eSSTable_time += time_span.count();



      write_add(&save2eSSTable_time, time_span.count());



      #endif



    }











    void MemTable::print(std::string label = "") {



      std::cout << "===========SkipList::print("



                << label << ")======" << std::endl;



      //灏唌ap杩涜鎺掑簭



#if VERTEX_ADJ_TYPE == 0







#elif VERTEX_ADJ_TYPE == 1 || VERTEX_ADJ_TYPE == 2



      src_vertex_num = vertex_adjs.size();



#endif



      VertexId_t vertex_set[src_vertex_num];



      int i = 0;



      for (size_t id = 0; id < vertex_id_.load(std::memory_order_relaxed); id++) {



        if (vertex_adjs[id] != NULLPOINTER) {



          vertex_set[i++] = id;



        }



      }



      // std::cout << " src_vertex_num=" << src_vertex_num << std::endl;



      // std::cout << " edge_num=" << listLength << std::endl;



      assert(i == src_vertex_num && i > 0);



      std::sort(vertex_set, vertex_set + src_vertex_num);







      for (int v_index = 0; v_index < src_vertex_num; v_index++) {



        VertexId_t cur_vid = vertex_set[v_index];



        std::cout << "src=" << cur_vid << std::endl;







        NeighBors::MemEdgeIterator it = NeighBors::MemEdgeIterator(



                this->get_vertex_adj(cur_vid));



        for (; it.valid(); it.next()) {



          it.key().print();



        }



      }







      std::cout << "=========================================\n" << std::endl;



    }







    uint64_t MemTable::GetListLength() { return listLength; }







    template<typename T>



    void MemTable::AutomicAdd(T &a, T b) {



      __sync_fetch_and_add(&a, b);



    }







    uint64_t MemTable::GetMaxEdgeNum() { return max_edge_num; }







    void MemTable::SetStartTime(SequenceNumber_t start_time) {



      start_time_ = start_time;



    }







    SequenceNumber_t MemTable::GetStartTime() {



      return start_time_;;



    }







    void MemTable::reset() {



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







    void MemTable::clear_vertex_adj() {



      src_vertex_num = 0;



#if VERTEX_ADJ_TYPE == 0



#pragma omp parallel for num_threads(FLAGS_thread_num)



      for (size_t i = 0; i < vertex_id_.load(std::memory_order_relaxed); i++) {



        vertex_adjs[i] = NULLPOINTER;



      }



#elif VERTEX_ADJ_TYPE == 1 || VERTEX_ADJ_TYPE == 2



      vertex_adjs.clear();



#endif



    }







    NeighBors *MemTable::get_vertex_adj(VertexId_t src) {



      assert(vertex_id_.load(std::memory_order_relaxed) >= src);



      // return vertex_adjs[src];



      return reinterpret_cast<NeighBors *>(vertex_adjs[src]);



    }



}
