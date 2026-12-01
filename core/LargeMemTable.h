//
// Created by lwh on 2023/5/12.
//

#pragma once

#ifndef LSMGRAPH_LARGEMEMTABLE_H
#define LSMGRAPH_LARGEMEMTABLE_H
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
#include "core/large_vertex_sst_index.h"

// 针对大规模数据的优化配置
#define LARGE_VERTEX_ADJ_TYPE 1  // 0: array, 1: hashmap, 2: unordermap，大规模数据推荐使用hashmap或unordermap

class SuperVersion;

namespace  lsmgraph{

/// 针对大规模数据优化的MemTable�?
class LargeMemTable{
private:
#if LARGE_VERTEX_ADJ_TYPE == 0
    uintptr_t *vertex_adjs;
#elif LARGE_VERTEX_ADJ_TYPE == 1
    ConcurrentHashMap<VertexId_t, uintptr_t> vertex_adjs;
#elif LARGE_VERTEX_ADJ_TYPE == 2
    ConcurrentUnorderedMap<VertexId_t, uintptr_t> vertex_adjs;
#else
    // error type
#endif
    uint64_t listLength; // the number of edges
    Arena<NeighBors> edge_arena; // 边的内存分配�?
    const size_t max_edge_num; // 大规模MemTable的最大边数，是普通MemTable的倍数
    size_t max_vertex_num; // 最大顶点数
    std::atomic<VertexId_t>& vertex_id_;  // max vertex_id actually used
    size_t src_vertex_num = 0; // 源顶点数�?
    std::mutex& level_0_mux_; // 用于保护level-0文件
    VersionSet *l0_versionset_; // level-0版本�?
    Futex *vertex_futexes_; // 顶点�?
    Level_t *vertex_max_level_; // 顶点的最大级�?
    Compaction& compactor_; // 压缩器引�?
    SuperVersion& sv_; // 超级版本引用
    std::atomic<SequenceNumber_t>& global_version_id_; // 全局版本ID
    SSTDataManager& sstdata_manager_; // SST数据管理器引�?
    DelRecordManage& del_record_manager_; // 删除记录管理器引�?
    LargeVertexSSTIndex* large_vertex_sst_index_; // ��ȵ� SST ��������
    std::atomic<int32_t> refs; // 引用计数
    bool islive = false;  // 表示MemTable是否可用
    bool isflash = false; // 表示MemTable是否正在被刷�?
    bool replace_existing_ = false; // 刷盘时是否替换旧delta链（SaveLargeMemTable用）
    livegraph::SparseArrayAllocator<void> array_allocator; // 数组分配�?
    FileId_t fid_; // 文件ID
    SequenceNumber_t start_time_; // 起始时间�?

public:
    int64_t remain_capacity; // 剩余容量
    
    #ifdef DEBUG_COST
    static double save2eSSTable_time; // 保存到SSTable的时间统�?
    static double put_flush_waite_time; // 等待刷新的时间统�?
    static double put_memtable_time; // 插入MemTable的时间统�?
    #endif
    
    // 构造函�?
    LargeMemTable(std::mutex& level_0_mux,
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
                 LargeVertexSSTIndex* large_vertex_sst_index,
                 size_t _max_edge_num=(MAX_TABLE_SIZE - HEADER_SIZE - SST_CAPACITY_RESERVE) / sizeof(EdgeBody_t))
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
                                     large_vertex_sst_index_(large_vertex_sst_index),
                                     global_version_id_(global_version_id),
                                     fid_(0),
                                     array_allocator(),
#if LARGE_VERTEX_ADJ_TYPE == 1 || LARGE_VERTEX_ADJ_TYPE == 2
                                     vertex_adjs(NULLPOINTER),
#endif
                                     refs(0) {
        // 初始化顶点邻接表
#if LARGE_VERTEX_ADJ_TYPE == 0
        auto pointer_allocater = std::allocator_traits<decltype(array_allocator)>::rebind_alloc<uintptr_t>(array_allocator);
        vertex_adjs = pointer_allocater.allocate(max_vertex_num);
#endif

        std::cout << " LargeMemTable fid=" << fid_ << std::endl;
        remain_capacity = max_edge_num;
        std::cout << " LargeMemTable max_vertex_num=" << max_vertex_num << std::endl;
        std::cout << " LargeMemTable max_edge_num=" << max_edge_num << std::endl;
        std::cout << " LargeMemTable vertex_id_=" 
                  << vertex_id_.load(std::memory_order_relaxed)
                  << std::endl;
        std::cout << " LargeMemTable max size: " << (max_edge_num * sizeof(Edge))
                  << std::endl;
        std::cout << " LargeMemTable sizeof(NeighBors): " << sizeof(NeighBors) 
                  << " w prenode: " << FLAGS_reserve_node * 64
                  << std::endl;
        clear_vertex_adj();
    }

    // 析构函数
    ~LargeMemTable() {
#if LARGE_VERTEX_ADJ_TYPE == 0
        auto pointer_allocater = std::allocator_traits<decltype(array_allocator)>::rebind_alloc<uintptr_t>(array_allocator);
        pointer_allocater.deallocate(vertex_adjs, max_vertex_num);
#endif
    };

    // 添加�?

    // ===== 统一访问接口：屏蔽数组/哈希表差异 =====
    inline uintptr_t adj_ptr(VertexId_t src) {
#if LARGE_VERTEX_ADJ_TYPE == 0
        return vertex_adjs[src];
#elif LARGE_VERTEX_ADJ_TYPE == 1
        uintptr_t ptr;
        vertex_adjs.find(src, ptr);
        return ptr;
#endif
    }

    inline void set_adj_ptr(VertexId_t src, uintptr_t ptr) {
#if LARGE_VERTEX_ADJ_TYPE == 0
        vertex_adjs[src] = ptr;
#elif LARGE_VERTEX_ADJ_TYPE == 1
        vertex_adjs.insert(src, ptr);
#endif
    }

    inline void clear_adj() {
#if LARGE_VERTEX_ADJ_TYPE == 0
        for (size_t i = 0; i < vertex_id_.load(std::memory_order_relaxed); i++) {
            vertex_adjs[i] = NULLPOINTER;
        }
#elif LARGE_VERTEX_ADJ_TYPE == 1
        vertex_adjs.clear();
#endif
    }

    void put_edge(VertexId_t src, VertexId_t dis, const EdgeProperty_t& s, 
                  Marker_t marker, SequenceNumber_t seq, size_t id);

    // 获取�?
    Status get(VertexId_t src_, VertexId_t dst_, std::string* property);

    // 获取边的文件ID和序列号
    Status get(VertexId_t src, VertexId_t dst, 
                         FileId_t& fid, SequenceNumber_t& seq);

    // 获取顶点的所有边
    void get_edges(VertexId_t src, std::vector<Edge>& edges);

    // 保存到SSTable
    void save2eSSTable(const std::string &dir, uint64_t &currentTime,
                       std::vector<SSTableCache*>* level_0_cache);

    // 保存到SSTable（分离属性）
    void save2eSSTable_split_property(const std::string &dir, 
              uint64_t &currentTime, std::vector<SSTableCache*>* level_0_cache);
    
    // 保存到SSTable（分离存储）
    void save2eSSTable_split(const std::string &dir, uint64_t &currentTime,
                             std::vector<SSTableCache*>* level_0_cache);
    
    // 获取边数�?
    uint64_t GetListLength();
    
    // 获取最大边�?
    uint64_t GetMaxEdgeNum();
    
    // 设置起始时间
    void SetStartTime(SequenceNumber_t start_time);
    
    // 获取起始时间
    SequenceNumber_t GetStartTime();
    
    // 设置文件ID
    void SetFid(FileId_t fid);
    
    // 获取文件ID
    FileId_t GetFid() const;
    
    // 重置MemTable
    void reset();
    
    // 清除顶点邻接�?
    void clear_vertex_adj();
    
    // 获取顶点邻接�?
    NeighBors* get_vertex_adj(VertexId_t src);

    // 检查是否完成写�?
    bool checkIsFinishWrite();

    // 增加引用计数
    void Ref();
    
    // 减少引用计数
    void Unref();
    
    // 获取引用计数
    int32_t Getref();
    
    // 设置是否可用
    void SetLive(bool _islive);
    
    // 设置是否正在刷新
    void SetFlash(bool _isflash);
    
    // 检查是否可�?
    bool IsLive();
    
    // 检查是否正在刷�?
    bool IsFlash();
    
    // 设置是否替换旧delta链（SaveLargeMemTable调用save2eSSTable前设置）
    void SetReplaceExisting(bool _replace) { replace_existing_ = _replace; }

    // 初始化顶点邻接表
    void init_vertex_adjs(VertexId_t vid){
#if LARGE_VERTEX_ADJ_TYPE == 0
        vertex_adjs[vid] = NULLPOINTER;
#endif
    }
};
}

#endif // LSMGRAPH_LARGEMEMTABLE_H
