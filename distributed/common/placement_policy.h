#pragma once

#include <algorithm>
#include <cstdint>
#include <limits>
#include <vector>

namespace lsmg::distributed {

struct NodeLoadSnapshot {
  uint64_t written_edges = 0;
  uint64_t migrating_edges = 0;
  uint64_t pending_edges = 0;
  uint64_t write_rpc_count = 0;
  uint64_t write_rpc_time_us = 0;
  uint64_t virtual_shards = 0;

  uint64_t PredictedEdges() const {
    return written_edges + migrating_edges + pending_edges;
  }
};

// Deterministic logical-load greedy policy. Runtime-only latency counters are
// retained in the snapshot for future weighted policies but deliberately do
// not affect placement reproducibility.
class PlacementPolicy {
 public:
  uint32_t SelectMemberCount(uint64_t degree, uint32_t node_count,
                             uint32_t virtual_shard_count,
                             uint64_t target_edges_per_member,
                             uint32_t min_members,
                             uint32_t max_members) const {
    const uint32_t upper = std::min(
        node_count, std::min(virtual_shard_count,
                             max_members == 0 ? node_count : max_members));
    if (upper == 0) return 0;
    const uint32_t lower = std::min(
        upper, std::max<uint32_t>(1, min_members));
    if (target_edges_per_member == 0) return upper;
    const uint64_t wanted64 = degree / target_edges_per_member +
                              (degree % target_edges_per_member != 0);
    const uint32_t wanted = static_cast<uint32_t>(
        std::min<uint64_t>(wanted64, std::numeric_limits<uint32_t>::max()));
    return std::max(lower, std::min(upper, wanted));
  }

  std::vector<uint32_t> Assign(uint64_t vertex, uint32_t node_count,
                               uint32_t virtual_shard_count,
                               uint32_t member_count,
                               uint64_t edges_to_distribute,
                               uint64_t home_edges_to_remove,
                               std::vector<NodeLoadSnapshot>* loads) const {
    std::vector<uint32_t> result;
    if (node_count == 0 || virtual_shard_count == 0 || loads == nullptr ||
        loads->size() != node_count || member_count == 0 ||
        member_count > node_count || member_count > virtual_shard_count) {
      return result;
    }
    result.resize(virtual_shard_count);
    const uint32_t home = static_cast<uint32_t>(vertex % node_count);
    // Dynamic promotion removes its pre-promotion logical home charge before
    // redistributing it. Static planning passes zero because split edges were
    // never charged to home. Physical RPC accounting remains separate.
    auto& home_load = (*loads)[home];
    home_load.written_edges = home_load.written_edges >= home_edges_to_remove
                                  ? home_load.written_edges - home_edges_to_remove
                                  : 0;

    std::vector<uint64_t> shard_edges(virtual_shard_count,
                                      edges_to_distribute /
                                          virtual_shard_count);
    for (uint32_t shard = 0;
         shard < edges_to_distribute % virtual_shard_count; ++shard) {
      ++shard_edges[shard];
    }
    std::vector<bool> selected(node_count, false);

    auto less_loaded = [&](uint32_t candidate, uint32_t current) {
      const auto& candidate_load = (*loads)[candidate];
      const auto& current_load = (*loads)[current];
      return candidate_load.PredictedEdges() < current_load.PredictedEdges() ||
             (candidate_load.PredictedEdges() ==
                  current_load.PredictedEdges() &&
              (candidate_load.virtual_shards < current_load.virtual_shards ||
               (candidate_load.virtual_shards ==
                    current_load.virtual_shards &&
                candidate < current)));
    };
    auto assign = [&](uint32_t shard, uint32_t node) {
      result[shard] = node;
      (*loads)[node].migrating_edges += shard_edges[shard];
      ++(*loads)[node].virtual_shards;
    };

    // Build the per-vertex virtual subring. Keep home for locality and select
    // the remaining members by predicted logical load.
    std::vector<uint32_t> members;
    members.reserve(member_count);
    members.push_back(home);
    selected[home] = true;
    while (members.size() < member_count) {
      uint32_t best = node_count;
      for (uint32_t node = 0; node < node_count; ++node) {
        if (selected[node]) continue;
        if (best == node_count || less_loaded(node, best)) best = node;
      }
      members.push_back(best);
      selected[best] = true;
    }

    // A hard per-vertex quota prevents a globally balanced cluster from
    // producing a 1/1/13/1 mapping for one hot vertex. Extra shards are given
    // to the least-loaded selected members.
    std::sort(members.begin(), members.end(), less_loaded);
    std::vector<uint32_t> quota(node_count, 0);
    const uint32_t base = virtual_shard_count / member_count;
    const uint32_t extra = virtual_shard_count % member_count;
    for (uint32_t i = 0; i < member_count; ++i) {
      quota[members[i]] = base + (i < extra ? 1 : 0);
    }

    // Preserve shard zero on home, then greedily fill within the hard quota.
    assign(0, home);
    --quota[home];
    for (uint32_t shard = 1; shard < virtual_shard_count; ++shard) {
      uint32_t best = node_count;
      for (uint32_t node : members) {
        if (quota[node] == 0) continue;
        if (best == node_count || less_loaded(node, best)) best = node;
      }
      assign(shard, best);
      --quota[best];
    }
    return result;
  }
};

}  // namespace lsmg::distributed
