#pragma once

#include <mutex>
#include <vector>
#include <unordered_map>
#include <shared_mutex>
#include <algorithm>
#include "core/types.h"
#include "core/SSTable.h"

namespace lsmgraph {

// ===== Delta 链存储条目 =====
// 每个大度点维护一个 base（合并后的基础文件）和 deltas 链（增量追加）
struct LargeVertexEntry {
    SSTableCache* base = nullptr;              // 合并后的基础 SST 文件
    std::vector<SSTableCache*> deltas;         // Delta 链，按 flush 时间从旧到新排序

    // 获取所有 SST 文件（base 在前，deltas 在后）
    std::vector<SSTableCache*> GetAllSSTs() const {
        std::vector<SSTableCache*> result;
        if (base != nullptr) {
            result.push_back(base);
        }
        result.insert(result.end(), deltas.begin(), deltas.end());
        return result;
    }

    // 获取反向排序的 SST（deltas 在前，base 在后），用于读路径去重
    // 先读最新 delta，遇到相同 dst 时跳过旧版本
    std::vector<SSTableCache*> GetAllSSTsReverse() const {
        std::vector<SSTableCache*> result;
        // 先添加 deltas（从新到旧）
        for (auto it = deltas.rbegin(); it != deltas.rend(); ++it) {
            result.push_back(*it);
        }
        // 最后添加 base
        if (base != nullptr) {
            result.push_back(base);
        }
        return result;
    }

    size_t DeltaCount() const { return deltas.size(); }
    bool HasBase() const { return base != nullptr; }
    bool IsEmpty() const { return base == nullptr && deltas.empty(); }
};

// ===== 大度点 SST 文件快速索引（Delta 链版本） =====
// 按 (src_vid → LargeVertexEntry) 组织
// 每个顶点维护 base + delta 链，支持增量追加和定期合并
// 线程安全，读写使用 shared_mutex
class LargeVertexSSTIndex {
public:
    LargeVertexSSTIndex() = default;
    ~LargeVertexSSTIndex() = default;

    LargeVertexSSTIndex(const LargeVertexSSTIndex&) = delete;
    LargeVertexSSTIndex& operator=(const LargeVertexSSTIndex&) = delete;

    // ===== 写操作 =====

    // 为指定顶点添加一个 Delta SST（flush 后调用）
    // 如果该顶点尚无 base，则将第一个 delta 提升为 base
    void AddDelta(VertexId_t src, SSTableCache* sst) {
        std::unique_lock<std::shared_mutex> lock(mu_);
        auto& entry = index_[src];
        if (entry.base == nullptr) {
            // 首个 SST 作为 base
            entry.base = sst;
        } else {
            // 后续 SST 加入 delta 链
            entry.deltas.push_back(sst);
        }
    }

    // 批量添加：遍历多个顶点，关联同一个 SST 文件
    void BatchAddDelta(const std::vector<VertexId_t>& srcs, SSTableCache* sst) {
        std::unique_lock<std::shared_mutex> lock(mu_);
        for (VertexId_t src : srcs) {
            auto& entry = index_[src];
            if (entry.base == nullptr) {
                entry.base = sst;
            } else {
                entry.deltas.push_back(sst);
            }
        }
    }

    // 设置顶点的 base（compaction 合并后调用）
    // 同时清除旧的 base 和所有 deltas，替换为新的 base
    void ReplaceWithBase(VertexId_t src, SSTableCache* new_base) {
        std::unique_lock<std::shared_mutex> lock(mu_);
        auto& entry = index_[src];
        entry.base = new_base;
        entry.deltas.clear();
    }

    // ===== 读操作 =====

    // 获取指定顶点的所有 SST（base 在前，deltas 在后）
    std::vector<SSTableCache*> GetAll(VertexId_t src) const {
        std::shared_lock<std::shared_mutex> lock(mu_);
        auto it = index_.find(src);
        if (it != index_.end()) {
            return it->second.GetAllSSTs();
        }
        return {};
    }

    // 获取反向排序的 SST（用于读路径去重：deltas 从新到旧，最后 base）
    std::vector<SSTableCache*> GetAllReverse(VertexId_t src) const {
        std::shared_lock<std::shared_mutex> lock(mu_);
        auto it = index_.find(src);
        if (it != index_.end()) {
            return it->second.GetAllSSTsReverse();
        }
        return {};
    }
    // 高性能版本：一次加锁完成查找并返回 SST 列表引用，避免重复加锁和 vector 拷贝
    bool GetAllReverseFast(VertexId_t src, std::vector<SSTableCache*>& out) const {
        std::shared_lock<std::shared_mutex> lock(mu_);
        auto it = index_.find(src);
        if (it != index_.end() && !it->second.IsEmpty()) {
            const auto& entry = it->second;
            // deltas 从新到旧
            for (auto dit = entry.deltas.rbegin(); dit != entry.deltas.rend(); ++dit) {
                out.push_back(*dit);
            }
            if (entry.base != nullptr) {
                out.push_back(entry.base);
            }
            return true;
        }
        return false;
    }

    // 获取顶点的 base 文件
    SSTableCache* GetBase(VertexId_t src) const {
        std::shared_lock<std::shared_mutex> lock(mu_);
        auto it = index_.find(src);
        if (it != index_.end()) {
            return it->second.base;
        }
        return nullptr;
    }

    // 获取顶点的 delta 数量
    size_t GetDeltaCount(VertexId_t src) const {
        std::shared_lock<std::shared_mutex> lock(mu_);
        auto it = index_.find(src);
        if (it != index_.end()) {
            return it->second.DeltaCount();
        }
        return 0;
    }

    // 检查顶点是否存在于索引中
    bool Contains(VertexId_t src) const {
        std::shared_lock<std::shared_mutex> lock(mu_);
        auto it = index_.find(src);
        return it != index_.end() && !it->second.IsEmpty();
    }

    // 检查顶点是否需要 compaction（delta 数量超过阈值）
    bool NeedsCompaction(VertexId_t src, size_t threshold) const {
        std::shared_lock<std::shared_mutex> lock(mu_);
        auto it = index_.find(src);
        if (it != index_.end()) {
            return it->second.DeltaCount() >= threshold;
        }
        return false;
    }

    // 获取需要进行 compaction 的顶点列表
    std::vector<VertexId_t> GetVerticesNeedingCompaction(size_t threshold) const {
        std::shared_lock<std::shared_mutex> lock(mu_);
        std::vector<VertexId_t> result;
        for (const auto& pair : index_) {
            if (pair.second.DeltaCount() >= threshold) {
                result.push_back(pair.first);
            }
        }
        return result;
    }

    // 获取指定顶点的完整 entry（用于 compaction）
    LargeVertexEntry GetEntry(VertexId_t src) const {
        std::shared_lock<std::shared_mutex> lock(mu_);
        auto it = index_.find(src);
        if (it != index_.end()) {
            return it->second;
        }
        return LargeVertexEntry{};
    }

    // ===== 维护操作 =====

    // 移除指定顶点的所有关联
    void Remove(VertexId_t src) {
        std::unique_lock<std::shared_mutex> lock(mu_);
        index_.erase(src);
    }

    // 清空索引
    void Clear() {
        std::unique_lock<std::shared_mutex> lock(mu_);
        index_.clear();
    }

    // 获取索引大小（顶点数）
    size_t Size() const {
        std::shared_lock<std::shared_mutex> lock(mu_);
        return index_.size();
    }

    // 获取所有顶点 ID 列表
    std::vector<VertexId_t> GetAllVertexIds() const {
        std::shared_lock<std::shared_mutex> lock(mu_);
        std::vector<VertexId_t> ids;
        ids.reserve(index_.size());
        for (const auto& pair : index_) {
            ids.push_back(pair.first);
        }
        return ids;
    }

    // 获取总 delta 数
    size_t TotalDeltaCount() const {
        std::shared_lock<std::shared_mutex> lock(mu_);
        size_t total = 0;
        for (const auto& pair : index_) {
            total += pair.second.DeltaCount();
        }
        return total;
    }

private:
    mutable std::shared_mutex mu_;
    std::unordered_map<VertexId_t, LargeVertexEntry> index_;
};

}  // namespace lsmgraph
