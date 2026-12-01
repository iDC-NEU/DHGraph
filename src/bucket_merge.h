#pragma once

#include <cstddef>
#include <cstdint>
#include <functional>
#include <string>
#include <vector>

#include "core/types.h"

namespace lsmgraph::bucket_merge {

constexpr size_t kMinWorkerBytes = 1u << 20;

struct Result {
    uint64_t input_bytes = 0;
    uint64_t output_edges = 0;
    size_t passes = 0;
    size_t peak_reserved = 0;
    // Records written to each destination of MergeInto, in destination order.
    std::vector<uint64_t> output_counts;
};

// Inputs are immutable and ordered base first, then captured deltas in
// publication order. The returned pair uses the ordinary bucket SST format.
Result Merge(size_t count, const std::function<std::string(size_t)>& input_path,
             const std::string& destination, uint64_t fid,
             SequenceNumber_t retained_cut, size_t budget_bytes, bool point_fences = false);

// Same merge and version rules as Merge, for count >= 1 inputs, but the final
// (source, destination)-ordered output is cut into destinations.size() files:
// destination j receives the sources in [split_sources[j-1], split_sources[j]).
// split_sources must be strictly ascending and have destinations.size() - 1
// entries; fids gives each destination's header file id.
Result MergeInto(size_t count, const std::function<std::string(size_t)>& input_path,
                 const std::vector<std::string>& destinations,
                 const std::vector<uint64_t>& fids,
                 const std::vector<VertexId_t>& split_sources,
                 SequenceNumber_t retained_cut, size_t budget_bytes, bool point_fences = false);

}  // namespace lsmgraph::bucket_merge
