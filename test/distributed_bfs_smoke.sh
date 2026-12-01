#!/usr/bin/env bash
set -euo pipefail

repo_root=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
build_dir="${1:-$repo_root/build-cluster}"
data_root="${2:-$repo_root/cluster_data_bfs_smoke}"
client="$build_dir/distributed/lsmg_cluster_client"
bfs="$build_dir/distributed/lsmg_grape_bfs"
apps="$build_dir/distributed/lsmg_grape_apps"
nodes="127.0.0.1:50051,127.0.0.1:50052,127.0.0.1:50053"
active_data_root="$data_root"
cluster_sealed=false

if [[ ! -x "$bfs" || ! -x "$apps" ]]; then
  echo "Missing $bfs; configure with both distributed and grape enabled." >&2
  exit 1
fi

cleanup() {
  if [[ "$cluster_sealed" == true ]]; then
    "$repo_root/scripts/cluster/stop_local_cluster.sh" --skip-seal \
      "$active_data_root" || true
  else
    "$repo_root/scripts/cluster/stop_local_cluster.sh" \
      "$active_data_root" || true
  fi
}
trap cleanup EXIT

start_cluster() {
  active_data_root="$1"
  cluster_sealed=false
  "$repo_root/scripts/cluster/start_local_cluster.sh" \
    --nodes 3 \
    --build-dir "$build_dir" \
    --data-root "$active_data_root" \
    --max-vertex-num 100 \
    --clean
}

stop_cluster() {
  if [[ "$cluster_sealed" == true ]]; then
    "$repo_root/scripts/cluster/stop_local_cluster.sh" --skip-seal \
      "$active_data_root"
  else
    "$repo_root/scripts/cluster/stop_local_cluster.sh" "$active_data_root"
  fi
  cluster_sealed=false
}

sssp_field() {
  local key="$1"
  local output="$2"
  awk -v key="$key" '
    /^\[SSSP\]/ {
      for (i = 1; i <= NF; ++i) {
        if (index($i, key "=") == 1) {
          value = $i
          sub("^[^=]*=", "", value)
          print value
        }
      }
    }
  ' <<< "$output" | tail -n 1
}

assert_sssp_results_equal() {
  local left="$1"
  local right="$2"
  for field in reached_vertices max_distance distance_sum supersteps \
      expanded_edges successful_updates; do
    local left_value
    local right_value
    left_value=$(sssp_field "$field" "$left")
    right_value=$(sssp_field "$field" "$right")
    if [[ -z "$left_value" || "$left_value" != "$right_value" ]]; then
      echo "SSSP field mismatch: $field=$left_value/$right_value" >&2
      exit 1
    fi
  done
}

assert_sssp_distances_equal() {
  local left="$1"
  local right="$2"
  for field in reached_vertices max_distance distance_sum; do
    local left_value
    local right_value
    left_value=$(sssp_field "$field" "$left")
    right_value=$(sssp_field "$field" "$right")
    if [[ -z "$left_value" || "$left_value" != "$right_value" ]]; then
      echo "SSSP distance mismatch: $field=$left_value/$right_value" >&2
      exit 1
    fi
  done
}

start_cluster "$data_root"

"$client" --operation=load --nodes="$nodes" \
  --input="$repo_root/dataset/test.e" --input_format=text --batch_size=4 \
  --placement=dynamic --promotion_threshold=3 --virtual_shard_count=8 \
  --migration_batch_size=1 --max_migration_workers=2
"$client" --operation=seal --nodes="$nodes" --rpc_timeout_ms=600000
cluster_sealed=true

mpi_args=(--oversubscribe -n 3)
if [[ $(id -u) -eq 0 ]]; then
  mpi_args=(--allow-run-as-root "${mpi_args[@]}")
fi

run_basic_sssp_scheduler() {
  local scheduler="$1"
  local delta="$2"
  local pushdown="$3"
  mpirun "${mpi_args[@]}" "$apps" \
    --algorithm=sssp --nodes="$nodes" --bfs_source=1 \
    --sssp_scheduler="$scheduler" --sssp_delta="$delta" \
    --sssp_pushdown="$pushdown" \
    --expected_visited=10 --expected_max_depth=42 \
    --expected_distance_sum=133 --neighbor_batch_size=2 \
    --max_inflight_neighbor_batches=2 --rpc_timeout_ms=60000
}

set +e
bfs_output=$(
  mpirun "${mpi_args[@]}" "$bfs" \
    --nodes="$nodes" \
    --bfs_source=1 \
    --expected_visited=10 \
    --expected_max_depth=4 \
    --expected_distance_sum=18 \
    --neighbor_batch_size=2 \
    --max_inflight_neighbor_batches=2 \
    --rpc_timeout_ms=60000
)
bfs_status=$?
set -e
echo "$bfs_output"
if (( bfs_status != 0 )); then
  echo "distributed BFS exited with status $bfs_status" >&2
  exit "$bfs_status"
fi
grep -q "\[BFS\] status=PASS source=1 visited_vertices=10 max_depth=4 distance_sum=18" \
  <<< "$bfs_output"
grep -q "rpc_batch_size=2" <<< "$bfs_output"
grep -q "rpc_inflight=2" <<< "$bfs_output"

sssp_legacy_output=$(
  mpirun "${mpi_args[@]}" "$apps" \
    --algorithm=sssp --nodes="$nodes" --bfs_source=1 \
    --sssp_scheduler=frontier --sssp_delta=16 \
    --sssp_pushdown=false \
    --expected_visited=10 --expected_max_depth=42 --expected_distance_sum=133 \
    --neighbor_batch_size=2 \
    --max_inflight_neighbor_batches=2 \
    --rpc_timeout_ms=60000
)
echo "$sssp_legacy_output"
grep -q "\[SSSP\] status=PASS source=1 reached_vertices=10 max_distance=42 distance_sum=133" \
  <<< "$sssp_legacy_output"
grep -q "pushdown=false rpc_candidates=0" <<< "$sssp_legacy_output"

sssp_pushdown_output=$(
  mpirun "${mpi_args[@]}" "$apps" \
    --algorithm=sssp --nodes="$nodes" --bfs_source=1 \
    --sssp_scheduler=frontier --sssp_delta=16 \
    --sssp_pushdown=true \
    --expected_visited=10 --expected_max_depth=42 --expected_distance_sum=133 \
    --neighbor_batch_size=2 \
    --max_inflight_neighbor_batches=2 \
    --rpc_timeout_ms=60000
)
echo "$sssp_pushdown_output"
grep -q "\[SSSP\] status=PASS source=1 reached_vertices=10 max_distance=42 distance_sum=133" \
  <<< "$sssp_pushdown_output"
grep -q "pushdown=true" <<< "$sssp_pushdown_output"
assert_sssp_results_equal "$sssp_legacy_output" "$sssp_pushdown_output"

bucket_delta1_output=$(run_basic_sssp_scheduler bucket 1 false)
bucket_delta4_output=$(run_basic_sssp_scheduler bucket 4 false)
bucket_delta16_output=$(run_basic_sssp_scheduler bucket 16 false)
bucket_delta4_pushdown_output=$(run_basic_sssp_scheduler bucket 4 true)
bucket_delta16_pushdown_output=$(run_basic_sssp_scheduler bucket 16 true)
for bucket_output in \
  "$bucket_delta1_output" "$bucket_delta4_output" \
  "$bucket_delta16_output" "$bucket_delta4_pushdown_output" \
  "$bucket_delta16_pushdown_output"; do
  echo "$bucket_output"
  grep -q "\[SSSP\] status=PASS source=1 reached_vertices=10 max_distance=42 distance_sum=133" \
    <<< "$bucket_output"
  assert_sssp_distances_equal "$sssp_legacy_output" "$bucket_output"
done
grep -q "scheduler=bucket" <<< "$bucket_delta16_output"
grep -q "delta=16" <<< "$bucket_delta16_output"

khop_output=$(
  mpirun "${mpi_args[@]}" "$apps" \
    --algorithm=khop --nodes="$nodes" --khop_depth=2 --khop_num=10 \
    --khop_seed=0 --neighbor_batch_size=2 \
    --max_inflight_neighbor_batches=2 \
    --rpc_timeout_ms=60000
)
echo "$khop_output"
grep -q "\[KHOP\] status=PASS k=2 khop_num=10 seed=0 source_count=1 expanded_vertex_queries=2 expanded_edges=3 source_checksum=4 neighbor_checksum=21" \
  <<< "$khop_output"

stop_cluster

weighted_data_root="${data_root}_sssp_weighted"
start_cluster "$weighted_data_root"
weighted_load_output=$(
  "$client" --operation=load --nodes="$nodes" \
    --input="$repo_root/test/distributed_sssp_pushdown_cases.e" \
    --input_format=text --max_vertex_id=5 --batch_size=4 \
    --placement=dynamic --promotion_threshold=3 --virtual_shard_count=8 \
    --migration_batch_size=1 --max_migration_workers=2
)
echo "$weighted_load_output"
grep -q "promoted_vertices=1 min_members_per_vertex=2" \
  <<< "$weighted_load_output"
"$client" --operation=seal --nodes="$nodes" --rpc_timeout_ms=600000
cluster_sealed=true

weighted_legacy_output=$(
  mpirun "${mpi_args[@]}" "$apps" \
    --algorithm=sssp --nodes="$nodes" --bfs_source=0 \
    --sssp_scheduler=frontier --sssp_delta=16 \
    --sssp_pushdown=false --expected_visited=5 --expected_max_depth=5 \
    --expected_distance_sum=10 --neighbor_batch_size=16 \
    --max_inflight_neighbor_batches=2 --rpc_timeout_ms=60000
)
echo "$weighted_legacy_output"
grep -q "\[SSSP\] status=PASS source=0 reached_vertices=5 max_distance=5 distance_sum=10" \
  <<< "$weighted_legacy_output"

weighted_pushdown_output=$(
  mpirun "${mpi_args[@]}" "$apps" \
    --algorithm=sssp --nodes="$nodes" --bfs_source=0 \
    --sssp_scheduler=frontier --sssp_delta=16 \
    --sssp_pushdown=true --expected_visited=5 --expected_max_depth=5 \
    --expected_distance_sum=10 --neighbor_batch_size=16 \
    --max_inflight_neighbor_batches=2 --rpc_timeout_ms=60000
)
echo "$weighted_pushdown_output"
grep -q "\[SSSP\] status=PASS source=0 reached_vertices=5 max_distance=5 distance_sum=10" \
  <<< "$weighted_pushdown_output"
grep -q "pushdown=true" <<< "$weighted_pushdown_output"
assert_sssp_results_equal "$weighted_legacy_output" "$weighted_pushdown_output"
weighted_expanded_edges=$(sssp_field expanded_edges "$weighted_pushdown_output")
weighted_rpc_candidates=$(sssp_field rpc_candidates "$weighted_pushdown_output")
if (( weighted_rpc_candidates >= weighted_expanded_edges )); then
  echo "expected server-side min aggregation to reduce returned candidates" >&2
  exit 1
fi

weighted_bucket_output=$(
  mpirun "${mpi_args[@]}" "$apps" \
    --algorithm=sssp --nodes="$nodes" --bfs_source=0 \
    --sssp_scheduler=bucket --sssp_delta=4 --sssp_pushdown=false \
    --expected_visited=5 --expected_max_depth=5 --expected_distance_sum=10 \
    --neighbor_batch_size=16 --max_inflight_neighbor_batches=2 \
    --rpc_timeout_ms=60000
)
echo "$weighted_bucket_output"
grep -q "\[SSSP\] status=PASS source=0 reached_vertices=5 max_distance=5 distance_sum=10" \
  <<< "$weighted_bucket_output"
assert_sssp_distances_equal "$weighted_legacy_output" "$weighted_bucket_output"

weighted_bucket_pushdown_output=$(
  mpirun "${mpi_args[@]}" "$apps" \
    --algorithm=sssp --nodes="$nodes" --bfs_source=0 \
    --sssp_scheduler=bucket --sssp_delta=16 --sssp_pushdown=true \
    --expected_visited=5 --expected_max_depth=5 --expected_distance_sum=10 \
    --neighbor_batch_size=16 --max_inflight_neighbor_batches=2 \
    --rpc_timeout_ms=60000
)
echo "$weighted_bucket_pushdown_output"
grep -q "\[SSSP\] status=PASS source=0 reached_vertices=5 max_distance=5 distance_sum=10" \
  <<< "$weighted_bucket_pushdown_output"
assert_sssp_distances_equal "$weighted_legacy_output" "$weighted_bucket_pushdown_output"

empty_output=$(
  mpirun "${mpi_args[@]}" "$apps" \
    --algorithm=sssp --nodes="$nodes" --bfs_source=5 \
    --sssp_scheduler=bucket --sssp_delta=16 \
    --sssp_pushdown=true --expected_visited=1 --expected_max_depth=0 \
    --expected_distance_sum=0 --neighbor_batch_size=16 \
    --max_inflight_neighbor_batches=2 --rpc_timeout_ms=60000
)
echo "$empty_output"
grep -q "\[SSSP\] status=PASS source=5 reached_vertices=1 max_distance=0 distance_sum=0" \
  <<< "$empty_output"
grep -q "pushdown=true rpc_candidates=0" <<< "$empty_output"
stop_cluster

run_expected_failure() {
  local case_name="$1"
  local input_file="$2"
  local expected_pattern="$3"
  local failure_data_root="${data_root}_sssp_${case_name}"
  start_cluster "$failure_data_root"
  "$client" --operation=load --nodes="$nodes" \
    --input="$input_file" --input_format=text --batch_size=4 \
    --placement=static --distributed_split_threshold=100000 \
    --rpc_timeout_ms=600000
  "$client" --operation=seal --nodes="$nodes" --rpc_timeout_ms=600000
  cluster_sealed=true
  for scheduler in frontier bucket; do
    for pushdown in false true; do
      set +e
      failure_output=$(
        mpirun "${mpi_args[@]}" "$apps" \
          --algorithm=sssp --nodes="$nodes" --bfs_source=0 \
          --sssp_scheduler="$scheduler" --sssp_delta=16 \
          --sssp_pushdown="$pushdown" --neighbor_batch_size=16 \
          --max_inflight_neighbor_batches=2 --rpc_timeout_ms=60000 2>&1
      )
      failure_status=$?
      set -e
      echo "$failure_output"
      if (( failure_status == 0 )); then
        echo "$case_name unexpectedly succeeded with scheduler=$scheduler pushdown=$pushdown" >&2
        exit 1
      fi
      grep -Eq "$expected_pattern" <<< "$failure_output"
    done
  done
  stop_cluster
}

run_expected_failure negative_weight \
  "$repo_root/test/distributed_sssp_negative_weight.e" \
  "negative edge weight|invalid edge weight"
run_expected_failure overflow \
  "$repo_root/test/distributed_sssp_overflow.e" \
  "distance overflow|int64 range"

echo "[RESULT] distributed BFS/SSSP/K-hop/pushdown smoke status=PASS"
