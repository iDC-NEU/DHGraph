#!/usr/bin/env bash
set -euo pipefail

repo_root=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
build_dir="${1:-$repo_root/build}"
data_root="${2:-$repo_root/cluster_data_smoke}"
client="$build_dir/distributed/lsmg_cluster_client"
nodes="127.0.0.1:50051,127.0.0.1:50052,127.0.0.1:50053"
binary_input="$data_root/test.e.b"
cluster_sealed=false

assert_zero_properties() {
  local query_output="$1"
  local expected_count="$2"
  local actual_count
  actual_count=$(
    awk -F '\t' '$1 ~ /^[0-9]+$/ && NF >= 3 && $3 == "0" {count++}
                   END {print count + 0}' <<< "$query_output"
  )
  [[ "$actual_count" -eq "$expected_count" ]]
}

cleanup() {
  if [[ "$cluster_sealed" == true ]]; then
    "$repo_root/scripts/cluster/stop_local_cluster.sh" --skip-seal "$data_root" || true
  else
    "$repo_root/scripts/cluster/stop_local_cluster.sh" "$data_root" || true
  fi
}
trap cleanup EXIT

"$repo_root/scripts/cluster/start_local_cluster.sh" \
  --nodes 3 \
  --build-dir "$build_dir" \
  --data-root "$data_root" \
  --max-vertex-num 100 \
  --clean

python3 - "$repo_root/dataset/test.e" "$binary_input" <<'PY'
import struct
import sys

source, destination = sys.argv[1], sys.argv[2]
with open(source, "r", encoding="utf-8") as text, \
     open(destination, "wb") as binary:
    for line in text:
        stripped = line.strip()
        if not stripped or stripped[0] in "#%":
            continue
        src, dst = map(int, stripped.split()[:2])
        binary.write(struct.pack("=QQ", src, dst))
PY

inspect_output=$(
  "$client" --operation=inspect --input="$binary_input" --input_format=auto
)
grep -q "\[INPUT\] status=PASS format=binary edges=15 max_vertex_id=9 vertex_capacity=10" \
  <<< "$inspect_output"

load_output=$(
  "$client" --operation=load --nodes="$nodes" \
    --input="$binary_input" --input_format=auto --batch_size=4 \
    --distributed_split_threshold=3 --target_edges_per_shard=2
)
echo "$load_output"
grep -q "\[LOAD\] placement split_vertices=2" <<< "$load_output"
grep -q "\[LOAD\] status=PASS inserted_edges=15 expected_edges=15 max_vertex_id=9" \
  <<< "$load_output"

query_one=$(
  "$client" --operation=query --nodes="$nodes" --query_vertex=1
)
echo "$query_one"
grep -q "neighbor_count=4" <<< "$query_one"
neighbors_one=$(
  awk -F '\t' '$1 == "1" && NF >= 2 {print $2}' <<< "$query_one" |
    paste -sd,
)
[[ "$neighbors_one" == "0,2,4,5" ]]
assert_zero_properties "$query_one" 4

query_eight=$(
  "$client" --operation=query --nodes="$nodes" --query_vertex=8
)
echo "$query_eight"
grep -q "neighbor_count=3" <<< "$query_eight"
neighbors_eight=$(
  awk -F '\t' '$1 == "8" && NF >= 2 {print $2}' <<< "$query_eight" |
    paste -sd,
)
[[ "$neighbors_eight" == "1,3,6" ]]
assert_zero_properties "$query_eight" 3

stats=$(
  "$client" --operation=stats --nodes="$nodes"
)
echo "$stats"
grep -q "\[STATS\] status=PASS nodes=3 vertices_per_node=10 edges=15" <<< "$stats"
grep -Eq "split_edges=[1-9]" <<< "$stats"

"$client" --operation=seal --nodes="$nodes" --rpc_timeout_ms=600000
cluster_sealed=true

# Seal force-flushes the live memtable and releases its write-phase memory.
# Query again to verify that the read path has switched to the published SST
# version instead of accidentally reading an empty/stale L0 metadata vector.
sealed_query_one=$(
  "$client" --operation=query --nodes="$nodes" --query_vertex=1
)
echo "$sealed_query_one"
grep -q "neighbor_count=4" <<< "$sealed_query_one"
sealed_neighbors_one=$(
  awk -F '\t' '$1 == "1" && NF >= 2 {print $2}' <<< "$sealed_query_one" |
    paste -sd,
)
[[ "$sealed_neighbors_one" == "0,2,4,5" ]]
assert_zero_properties "$sealed_query_one" 4

sealed_query_eight=$(
  "$client" --operation=query --nodes="$nodes" --query_vertex=8
)
echo "$sealed_query_eight"
grep -q "neighbor_count=3" <<< "$sealed_query_eight"
sealed_neighbors_eight=$(
  awk -F '\t' '$1 == "8" && NF >= 2 {print $2}' <<< "$sealed_query_eight" |
    paste -sd,
)
[[ "$sealed_neighbors_eight" == "1,3,6" ]]
assert_zero_properties "$sealed_query_eight" 3

"$client" --operation=benchmark_read --nodes="$nodes" \
  --input="$binary_input" --input_format=auto \
  --read_warmup_queries=2 --read_queries=10

filtered_read=$(
  "$client" --operation=benchmark_read --nodes="$nodes" \
    --read_src_filter=true --read_src_begin=1 --read_src_end=1 \
    --read_warmup_queries=1 --read_queries=3
)
echo "$filtered_read"
grep -q "\[READ\] status=PASS queries=3 returned_edges=12.*source_mode=range source_begin=1 source_end=1" \
  <<< "$filtered_read"

echo "[RESULT] distributed storage smoke status=PASS"
