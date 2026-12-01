#include <cassert>
#include <cstdint>
#include <limits>
#include <set>

#include "distributed/common/placement_router.h"
#include "distributed/common/placement_policy.h"

int main() {
  lsmg::distributed::PlacementRouter router(3);
  assert(router.Route(4, 99) == 1);
  assert(router.ReadNodes(4) == std::vector<uint32_t>({1}));

  lsmg::distributed::PlacementInfo placement;
  placement.vertex_id = 4;
  placement.degree = 1000;
  placement.home_node = 1;
  placement.placement_epoch = 7;
  placement.members = {2, 0};
  router.Add(placement);

  assert(router.ReadNodes(4) == std::vector<uint32_t>({0, 2}));
  std::set<size_t> owners;
  for (uint64_t dst = 0; dst < 1000; ++dst) {
    const size_t first = router.Route(4, dst);
    const size_t second = router.Route(4, dst);
    assert(first == second);
    assert(first == 0 || first == 2);
    owners.insert(first);
  }
  assert(owners.size() == 2);

  lsmg::distributed::PlacementInfo dynamic;
  dynamic.vertex_id = 7;
  dynamic.home_node = 1;
  dynamic.placement_epoch = 11;
  dynamic.state = lsmg::distributed::PlacementState::kMigrating;
  dynamic.virtual_shard_count = 8;
  dynamic.virtual_shard_nodes = {1, 0, 2, 0, 1, 2, 0, 2};
  router.Add(dynamic);
  assert(router.Route(7, 123) == 1);  // uncommitted epochs are not routable.
  dynamic.state = lsmg::distributed::PlacementState::kSplit;
  router.Add(dynamic);
  assert(router.ReadNodes(7) == std::vector<uint32_t>({0, 1, 2}));
  for (uint64_t dst = 0; dst < 1000; ++dst) {
    const auto* installed = router.Find(7);
    assert(installed != nullptr);
    const size_t shard1 = router.VirtualShard(*installed, 7, dst);
    const size_t shard2 = router.VirtualShard(*installed, 7, dst);
    assert(shard1 == shard2 && shard1 < 8);
    assert(router.Route(7, dst) == dynamic.virtual_shard_nodes[shard1]);
  }

  // A placement epoch bump alone must not reshuffle logical shard ids.
  auto rebalanced = dynamic;
  ++rebalanced.placement_epoch;
  for (uint64_t dst = 0; dst < 1000; ++dst) {
    assert(router.VirtualShard(dynamic, 7, dst) ==
           router.VirtualShard(rebalanced, 7, dst));
  }

  std::vector<lsmg::distributed::NodeLoadSnapshot> loads1(3), loads2(3);
  loads1[0].written_edges = loads2[0].written_edges = 100;
  loads1[1].written_edges = loads2[1].written_edges = 3;
  lsmg::distributed::PlacementPolicy policy;
  const auto assignment1 = policy.Assign(10, 3, 8, 3, 3, 3, &loads1);
  const auto assignment2 = policy.Assign(10, 3, 8, 3, 3, 3, &loads2);
  assert(assignment1 == assignment2);
  assert(assignment1.size() == 8);
  assert(std::set<uint32_t>(assignment1.begin(), assignment1.end()) ==
         std::set<uint32_t>({0, 1, 2}));
  std::vector<uint32_t> shard_counts(3, 0);
  for (uint32_t node : assignment1) ++shard_counts[node];
  const auto [min_shards, max_shards] = std::minmax_element(
      shard_counts.begin(), shard_counts.end());
  assert(*max_shards - *min_shards <= 1);

  assert(policy.SelectMemberCount(100, 8, 128, 1000, 2, 0) == 2);
  assert(policy.SelectMemberCount(2500, 8, 128, 1000, 2, 0) == 3);
  assert(policy.SelectMemberCount(9000, 8, 128, 1000, 2, 4) == 4);
  assert(policy.SelectMemberCount(std::numeric_limits<uint64_t>::max(),
                                  8, 128, 1000, 2, 0) == 8);

  // Promotion planning replaces the degree - 1 home charge with logical
  // per-shard charges without changing the cluster-wide predicted total.
  uint64_t predicted = 0;
  for (const auto& load : loads1) predicted += load.PredictedEdges();
  assert(predicted == 103);
  return 0;
}
