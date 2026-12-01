#pragma once

#include <algorithm>
#include <cstdint>
#include <istream>
#include <utility>
#include <vector>
#include "core/types.h"

namespace lsmgraph::bucket_point {
constexpr uint64_t stride = 256;
// Version 1 of the optional suffix, following the ordinary vertex index.
constexpr uint64_t signature = UINT64_C(0x3146584954504b42);
struct Header { uint64_t signature, count; };
inline uint64_t samples(uint64_t edges) { return edges / stride + (edges % stride != 0); }

inline std::vector<VertexId_t> Read(std::istream& input, uint64_t edges) {
    Header h{};
    if (!input.read(reinterpret_cast<char*>(&h),sizeof(h)) || h.signature != signature ||
        h.count != samples(edges)) return {};
    std::vector<VertexId_t> dest(h.count);
    if (!input.read(reinterpret_cast<char*>(dest.data()),dest.size()*sizeof(VertexId_t))) return {};
    return dest;
}

// The global samples inside one source range are nondecreasing. The exact
// search includes the first equal sample, so versions spanning a boundary
// still resolve to the first (newest) record in the ordinary search.
inline std::pair<size_t,size_t> Range(const std::vector<VertexId_t>& dest, size_t first,
                                     size_t count, VertexId_t target) {
    const size_t start = samples(first), end = samples(first + count);
    if (count <= stride || end > dest.size() || start == end) return {0,count};
    auto begin = dest.begin() + start, last = dest.begin() + end;
    auto bound = std::lower_bound(begin,last,target);
    const auto ordinal = static_cast<size_t>(bound - dest.begin());
    const size_t low = bound == begin ? 0 : (ordinal-1)*stride - first + 1;
    const size_t high = bound == last ? count : ordinal*stride - first + 1;
    return {low,high};
}
} // namespace lsmgraph::bucket_point
