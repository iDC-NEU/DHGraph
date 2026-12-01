//
// Created by lwh on 2023/5/12.
//

#pragma once
#include "core/maintenance_io.h"

#ifndef LSMGRAPH_NEWSKIPLIST_H
#define LSMGRAPH_NEWSKIPLIST_H
#include "core/DataStructs.h"
#include "core/SSTable.h"
#include "util/arena.h"
#include "util/char_arena.h"
#include "core/graph/edge.h"
#include "core/types.h"
#include "core/config.h"
#include "core/version_set.h"
#include "core/compaction.h"
#include <unordered_map>
#include <string_view>
#include <set>
#include <iostream>
#include <fstream>
#include <vector>
#include "util/livegraph/futex.hpp"
#include "util/livegraph/allocator.hpp"
#include "util/ConcurrentHashMap.h"
#include "util/ConcurrentUnorderedMap.h"
#include "core/cache/SSTDataManager.h"
#include "core/commonfunc.h"
#include "core/neighbors.h"
#include "core/del_record_manage.h"

#define VERTEX_ADJ_TYPE 0  // 0: array, 1: hashmap, 2: unordermap

class SuperVersion;

namespace  lsmgraph{

/// listSize大小不包括属性的大小，即仅仅代表efile文件大小。
class MemTable{
    MaintenanceIOCounter* maintenance_io_ = nullptr;
private:
#if VERTEX_ADJ_TYPE == 0
    uintptr_t *vertex_adjs;
#elif VERTEX_ADJ_TYPE == 1
    ConcurrentHashMap<VertexId_t, uintptr_t> vertex_adjs;
#elif VERTEX_ADJ_TYPE == 2
    ConcurrentUnorderedMap<VertexId_t, uintptr_t> vertex_adjs;
#else
    // error type
#endif
    uint64_t listLength; // the number of edges
    Arena<NeighBors> edge_arena;
    // CharArena<char> property_buffer; // store all edge properties
    const size_t max_edge_num = 
        (MAX_TABLE_SIZE - HEADER_SIZE - SST_CAPACITY_RESERVE) / sizeof(EdgeBody_t); // For allocating space, an error will occur if MemTable's number of edges exceeds this number!
    // const std::string nullproperty = "";
    size_t max_vertex_num;
    std::atomic<VertexId_t>& vertex_id_;  // max vertex_id actually used
    size_t src_vertex_num = 0;
    std::mutex& level_0_mux_;
    VersionSet *l0_versionset_;
    Futex *vertex_futexes_;
    Level_t *vertex_max_level_;
    Compaction& compactor_;
    SuperVersion& sv_;
    std::atomic<SequenceNumber_t>& global_version_id_;
    SSTDataManager& sstdata_manager_;
    DelRecordManage& del_record_manager_;
    std::atomic<int32_t> refs;
    bool islive = false;  // can read if free=true
    bool isflash = false; // can read if free=false
    livegraph::SparseArrayAllocator<void> array_allocator;
    FileId_t fid_;
    SequenceNumber_t start_time_;

public:
    int64_t remain_capacity;
    #ifdef DEBUG_COST
    static double save2eSSTable_time;
    static double put_flush_waite_time;
    static double put_memtable_time;
    #endif
    MemTable(std::mutex& level_0_mux, 
             const size_t _max_vertex_num,
             std::atomic<VertexId_t>& vertex_id,
             Futex *vertex_futexes,
             Level_t *vertex_max_level,
             VersionSet *l0_versionset,
             Compaction& compactor,
             SuperVersion& sv,
             SSTDataManager& sstdata_manager,
             DelRecordManage& del_record_manager,
             std::atomic<SequenceNumber_t>& global_version_id,
             size_t _max_edge_num=(MAX_TABLE_SIZE - HEADER_SIZE
                                        - SST_CAPACITY_RESERVE)
                                        / sizeof(EdgeBody_t))
                                    :listLength(0),
                                     max_edge_num(_max_edge_num),
                                     edge_arena(_max_edge_num + 1),
                                     level_0_mux_(level_0_mux),
                                     max_vertex_num(_max_vertex_num),
                                     vertex_id_(vertex_id),
                                     vertex_futexes_(vertex_futexes),
                                     vertex_max_level_(vertex_max_level),
                                     l0_versionset_(l0_versionset),
                                     compactor_(compactor),
                                     sv_(sv),
                                     sstdata_manager_(sstdata_manager),
                                     del_record_manager_(del_record_manager),
                                     global_version_id_(global_version_id),
                                     fid_(0),
                                     array_allocator(),
#if VERTEX_ADJ_TYPE == 1 || VERTEX_ADJ_TYPE == 2
                                     vertex_adjs(NULLPOINTER),
#endif
                                     refs(0) {
        // property_buffer.Init(max_edge_num * 50); // TODO: 设定了边的属性上限<50, arena这个用了吗？

        // vertex_adjs = new NeighBors*[max_vertex_num];
#if VERTEX_ADJ_TYPE == 0
        auto pointer_allocater =
            std::allocator_traits<decltype(array_allocator)>::
            rebind_alloc<uintptr_t>(array_allocator);
        vertex_adjs = pointer_allocater.allocate(max_vertex_num);
#endif

        std::cout << " fid=" << fid_ << std::endl;
        remain_capacity = max_edge_num;
        std::cout << " max_vertex_num=" << max_vertex_num << std::endl;
        std::cout << " max_edge_num=" << max_edge_num << std::endl;
        std::cout << " vertex_id_=" 
                  << vertex_id_.load(std::memory_order_relaxed)
                  << std::endl;
        std::cout << " max_skiplist: " << (max_edge_num * sizeof(Edge))
                  << std::endl;
        std::cout << " sizeof(NeighBors): " << sizeof(NeighBors) 
                //   << " w prenode: " << FirstEdgeNum * 64
                  << " w prenode: " << FLAGS_reserve_node * 64
                  << std::endl;
        clear_vertex_adj();
    }

    ~MemTable() {
        // delete[] vertex_adjs;
#if VERTEX_ADJ_TYPE == 0
        auto pointer_allocater =
            std::allocator_traits<decltype(array_allocator)>::
            rebind_alloc<uintptr_t>(array_allocator);
        pointer_allocater.deallocate(vertex_adjs, max_vertex_num);
#endif
    };

    void put_edge(VertexId_t src, VertexId_t dis, const EdgeProperty_t& s, 
                  Marker_t marker, SequenceNumber_t seq, size_t id);

    Status get(VertexId_t src_, VertexId_t dst_, std::string* property);

    Status get(VertexId_t src, VertexId_t dst, 
                         FileId_t& fid, SequenceNumber_t& seq);

    void get_edges(VertexId_t src, std::vector<Edge>& edges);

    void save2eSSTable(const std::string &dir, uint64_t &currentTime,
                       std::vector<SSTableCache*>* level_0_cache, MaintenanceIOCounter* io = nullptr);

    void save2eSSTable_split_property(const std::string &dir, 
              uint64_t &currentTime, std::vector<SSTableCache*>* level_0_cache);
    
    void save2eSSTable_split(const std::string &dir, uint64_t &currentTime,
                             std::vector<SSTableCache*>* level_0_cache);


    void print(std::string label);
    uint64_t GetListLength();
    template <typename T>
    void AutomicAdd(T& a, T b);
    uint64_t GetMaxEdgeNum();
    void SetStartTime(SequenceNumber_t start_time);
    SequenceNumber_t GetStartTime();
    void SetFid(FileId_t fid);
    FileId_t GetFid() const;
    void reset();
    void clear_vertex_adj();
    NeighBors* get_vertex_adj(VertexId_t src);

    bool checkIsFinishWrite();

    void Ref();
    void Unref();
    int32_t Getref();
    void SetLive(bool _islive);
    void SetFlash(bool _isflash);
    bool IsLive();
    bool IsFlash();

    void init_vertex_adjs(VertexId_t vid){
#if VERTEX_ADJ_TYPE == 0
        vertex_adjs[vid] = NULLPOINTER;
#endif
    }

    void DiagnosticRanges(DiagnosticMemory& m) const {
      const auto arena = edge_arena.GetMemorySnapshot();
      m.Range("memtable_arena",arena.address,arena.capacity*sizeof(NeighBors));
#if VERTEX_ADJ_TYPE == 0
      m.Range("memtable_adjacency",vertex_adjs,max_vertex_num*sizeof(uintptr_t));
#endif
    }

    // Quiescent diagnostic only. Include every owned table, even one still
    // referenced by an old VersionAndMemTable or already in the free queue.
    void DumpMemoryObjects(std::ostream& out, size_t ordinal,
                           bool current_live, bool in_free_pool) const {
        const auto arena = edge_arena.GetMemorySnapshot();
        out << "{\"object\":\"memtable\",\"ordinal\":" << ordinal
            << ",\"address\":" << reinterpret_cast<uintptr_t>(this)
            << ",\"bytes\":" << sizeof(*this)
            << ",\"fid\":" << fid_
            << ",\"is_current_live\":" << (current_live ? "true" : "false")
            << ",\"in_free_pool\":" << (in_free_pool ? "true" : "false")
            << ",\"live\":" << (islive ? "true" : "false")
            << ",\"flushed\":" << (isflash ? "true" : "false")
            << ",\"refs\":" << refs.load(std::memory_order_acquire)
            << ",\"list_length\":" << listLength
            << ",\"remain_capacity\":" << remain_capacity << "}\n";
        out << "{\"object\":\"memtable_arena\",\"ordinal\":" << ordinal
            << ",\"address\":" << reinterpret_cast<uintptr_t>(arena.address)
            << ",\"bytes\":" << arena.capacity * sizeof(NeighBors)
            << ",\"size\":" << arena.size << ",\"capacity\":" << arena.capacity
            << ",\"allocation_cursor\":" << arena.used
            << ",\"element_bytes\":" << sizeof(NeighBors) << "}\n";
#if VERTEX_ADJ_TYPE == 0
        out << "{\"object\":\"memtable_adjacency\",\"ordinal\":" << ordinal
            << ",\"address\":" << reinterpret_cast<uintptr_t>(vertex_adjs)
            << ",\"bytes\":" << max_vertex_num * sizeof(uintptr_t) << "}\n";
#endif
    }

    // Write-phase teardown: hand the preallocated edge arena and the
    // vertex-adjacency array pages back to the OS. MUST be called only after
    // the memtable has been flushed (i.e. it is empty). Reads stay correct:
    // get()/get_edges() short-circuit on vertex_adjs[src] == NULLPOINTER, and
    // after MADV_DONTNEED the anonymous array pages re-fault as zero
    // (NULLPOINTER). Writing to this memtable again after this call is not
    // supported (the arena can no longer allocate).
    void ReleaseWriteMemory() {
        edge_arena.ReleaseMemory();
#if VERTEX_ADJ_TYPE == 0
        if (vertex_adjs != nullptr && max_vertex_num > 0) {
            madvise(vertex_adjs, max_vertex_num * sizeof(uintptr_t),
                    MADV_DONTNEED);
        }
#endif
    }
};
}

#endif // LSMGRAPH_NEWSKIPLIST_H
