#ifndef SSTABLE_H
#define SSTABLE_H


#include "core/DataStructs.h"
#include <string>
#include <vector>
#include <list>
#include <unordered_set>
#include <limits>
#include <cassert>
#include <shared_mutex>
#include <unordered_map>
#include "core/config.h"
#include "core/cache/SSTDataManager.h"

namespace lsmgraph {

class SSTableCache
{
public:
    Header header;
    SequenceNumber_t seq_; // earliest edge sequence number
    SSTDataManager& sstdata_manager_;

    std::vector<Index> indexes;
    std::vector<VertexId_t> bucket_point_samples;
    std::string path; // ToDo: 可以删除，因为可以从header的fid推导出来

    std::atomic<int32_t> refs = {1};
    // Bucket SSTs only: reader pins plus a retired bit (see bucket.cpp).
    std::atomic<uint64_t> bucket_pins = {0};

    ~SSTableCache() = default;
    SSTableCache(SSTDataManager& sstdata_manager): 
                                        sstdata_manager_(sstdata_manager) {
        // in_compaction_ = false;
    }
    SSTableCache(const std::string dir, SSTDataManager& sstdata_manager); // 不能用引用，否则局部变量释放导致错误
    Header readHeadFromFile(const std::string dir);

    int get(const uint64_t &src);
    int get(const uint64_t &src, const uint64_t &dst);
    int find(const uint64_t &key, int start, int end);
    int low_bound(const uint64_t &key, int start, int last);
    int low_bound(const uint64_t &key, int start, int last, char *indexBuf);
    char* GetIndex();

    void Ref();
    void Unref();
    int32_t Getref();
};


}  // namespace lsmgraph

#endif // SSTABLE_H
