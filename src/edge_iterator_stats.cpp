#include <atomic>
#include <cstdint>

namespace lsmgraph {

// These counters belong to the storage library because core iterator and
// lookup code updates them. Keeping their definitions in a test executable
// made every other LSMGraph consumer fail to link.
std::atomic<uint64_t> g_iter_created{0};
std::atomic<uint64_t> g_iter_next_calls{0};
std::atomic<uint64_t> g_iter_valid_calls{0};
std::atomic<uint64_t> g_iter_dst_id_calls{0};
std::atomic<uint64_t> g_sst_access{0};
std::atomic<uint64_t> g_lv_index_hit{0};
std::atomic<uint64_t> g_lv_index_miss{0};
std::atomic<uint64_t> g_lv_fastpath_edges{0};
std::atomic<uint64_t> g_lv_delta_count{0};
std::atomic<uint64_t> g_iter_disjoint_runs{0};
std::atomic<uint64_t> g_iter_materialized{0};

}  // namespace lsmgraph
