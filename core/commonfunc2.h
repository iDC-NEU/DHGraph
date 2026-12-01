// #pragma once

#ifndef COMMON_FUNC2_H_
#define COMMON_FUNC2_H_

#include "core/SSTable.h"
#include "core/types.h"
#include "core/utils.h"
#include "core/flags.h"
#include "core/DataStructs.h"

namespace lsmgraph
{

bool cacheTimeCompare(SSTableCache *a, SSTableCache *b);

bool cacheKeyCompare(SSTableCache *a, SSTableCache *b);

bool haveIntersection(const SSTableCache *cache, 
                      const std::vector<Range> &ranges);


} // namespace lsmgraph

#endif  // COMMON_FUNC2_H_