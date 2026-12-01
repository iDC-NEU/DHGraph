#pragma once

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <string>
#include <unordered_map>
#include <vector>

namespace lsmg::distributed {

enum class PlacementState : uint32_t {
  kNormal = 0,
  kPromoting = 1,
  kMigrating = 2,
  kSplit = 3,
  kAborted = 4,
};

struct PlacementInfo {
  uint64_t vertex_id = 0;
  uint64_t degree = 0;
  uint32_t home_node = 0;
  uint64_t placement_epoch = 1;
  uint32_t hash_version = 1;
  PlacementState state = PlacementState::kSplit;
  std::vector<uint32_t> members;
  uint32_t virtual_shard_count = 0;
  std::vector<uint32_t> virtual_shard_nodes;
  uint64_t promotion_degree = 0;
  uint64_t migrated_edges = 0;
  uint64_t migration_batches = 0;
  uint32_t migration_progress = 0;
  std::string failure_reason;
};

// A fixed, versioned 64-bit mixer. Unlike std::hash this is stable across
// processes and builds, which is required for persisted placement metadata.
inline uint64_t StableHash64(uint64_t value) {
  value += 0x9e3779b97f4a7c15ULL;
  value = (value ^ (value >> 30)) * 0xbf58476d1ce4e5b9ULL;
  value = (value ^ (value >> 27)) * 0x94d049bb133111ebULL;
  return value ^ (value >> 31);
}

inline uint64_t EdgePlacementHash(uint64_t src, uint64_t dst,
                                  uint32_t hash_version) {
  // placement_epoch deliberately does not participate in the shard hash.
  // A placement-only rebalance can therefore move selected virtual shards
  // without rehashing every edge of a large vertex.
  return StableHash64(src ^ StableHash64(dst) ^
                      StableHash64(static_cast<uint64_t>(hash_version)));
}

class PlacementRouter {
 public:
  explicit PlacementRouter(size_t node_count = 0)
      : node_count_(node_count) {}

  void Reset(size_t node_count) {
    node_count_ = node_count;
    placements_.clear();
  }

  void Add(PlacementInfo placement) {
    std::sort(placement.members.begin(), placement.members.end());
    placement.members.erase(
        std::unique(placement.members.begin(), placement.members.end()),
        placement.members.end());
    placements_[placement.vertex_id] = std::move(placement);
  }

  const PlacementInfo* Find(uint64_t vertex) const {
    auto it = placements_.find(vertex);
    return it == placements_.end() ? nullptr : &it->second;
  }

  size_t Home(uint64_t vertex) const {
    return node_count_ == 0 ? 0 : static_cast<size_t>(vertex % node_count_);
  }

  size_t VirtualShard(const PlacementInfo& placement, uint64_t src,
                      uint64_t dst) const {
    const size_t count = !placement.virtual_shard_nodes.empty()
                             ? placement.virtual_shard_nodes.size()
                             : static_cast<size_t>(placement.virtual_shard_count);
    if (count == 0) return 0;
    return static_cast<size_t>(
        EdgePlacementHash(src, dst, placement.hash_version) % count);
  }

  size_t RouteWithPlacement(const PlacementInfo& placement, uint64_t src,
                            uint64_t dst) const {
    if (!placement.virtual_shard_nodes.empty()) {
      return placement.virtual_shard_nodes[VirtualShard(placement, src, dst)];
    }
    if (!placement.members.empty()) {
      const uint64_t token = EdgePlacementHash(src, dst,
                                                placement.hash_version);
      return placement.members[static_cast<size_t>(token %
                                                    placement.members.size())];
    }
    return Home(src);
  }

  size_t Route(uint64_t src, uint64_t dst) const {
    const PlacementInfo* placement = Find(src);
    if (placement == nullptr || placement->state != PlacementState::kSplit) {
      return Home(src);
    }
    return RouteWithPlacement(*placement, src, dst);
  }

  std::vector<uint32_t> ReadNodes(uint64_t vertex) const {
    const PlacementInfo* placement = Find(vertex);
    if (placement != nullptr && placement->state == PlacementState::kSplit) {
      std::vector<uint32_t> nodes = placement->virtual_shard_nodes.empty()
                                        ? placement->members
                                        : placement->virtual_shard_nodes;
      std::sort(nodes.begin(), nodes.end());
      nodes.erase(std::unique(nodes.begin(), nodes.end()), nodes.end());
      if (!nodes.empty()) return nodes;
    }
    return {static_cast<uint32_t>(Home(vertex))};
  }

  bool PhysicalNodeOwns(const PlacementInfo& placement, uint32_t node,
                        uint64_t src, uint64_t dst) const {
    return RouteWithPlacement(placement, src, dst) == node;
  }

  const std::unordered_map<uint64_t, PlacementInfo>& placements() const {
    return placements_;
  }

 private:
  size_t node_count_ = 0;
  std::unordered_map<uint64_t, PlacementInfo> placements_;
};

}  // namespace lsmg::distributed
