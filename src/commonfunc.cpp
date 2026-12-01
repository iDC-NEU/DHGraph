#include "core/SSTable.h"
#include "core/types.h"
#include "core/utils.h"
#include "core/commonfunc.h"
#include "core/commonfunc2.h"
#include "core/flags.h"
#include "core/DataStructs.h"

namespace lsmgraph
{

std::string eFileName(uint64_t currentTime) {
    return FLAGS_db_path+"/"+std::to_string(currentTime)+".sst";
}

std::string pFileName(uint64_t currentTime) {
    return FLAGS_db_path+"/"+std::to_string(currentTime)+".sst_p";
}

int getLevelMaxSize(int level) {
    // Writable L0 cap (--l0_compact_threshold): batching more L0 files per
    // compaction lets max_subcompactions>1 parallelize a bigger job, reducing
    // total compaction rounds during the write phase. Only L0's cap is
    // enlarged; the higher levels keep the original ladder (20/200/2000).
    // Scaling the whole ladder inflated the peak on-disk data during the
    // write (huge L1/L2 file counts) and made deeper compactions enormous
    // single-threaded jobs, which can stall flush/compaction.
    if (level == 0 && FLAGS_l0_compact_threshold > 0) {
        return (int)FLAGS_l0_compact_threshold;
    }
    int s = 2;
    for(int i=1; i<=level; i++) {
        s *= LEVEL_FILE_RATIO;
    }
    return s;
}

bool cacheTimeCompare(SSTableCache *a, SSTableCache *b)
{
    return (a->header).timeStamp > (b->header).timeStamp; // Sort from largest to smallest
}

bool cacheKeyCompare(SSTableCache *a, SSTableCache *b)
{
    return (a->header).minKey < (b->header).minKey; // Sort minkey from small to large 
}

bool haveIntersection(const SSTableCache *cache, 
                      const std::vector<Range> &ranges)
{
    uint64_t min = (cache->header).minKey, max = (cache->header).maxKey;
    for(auto it = ranges.begin(); it != ranges.end(); ++it) {
        if(!(((*it).max < min) || ((*it).min > max))) {
            return true;
        }
    }
    return false;
}


} // namespace lsmgraph
