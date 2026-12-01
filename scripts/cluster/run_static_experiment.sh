#!/usr/bin/env bash
set -euo pipefail

repo_root=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
build_dir="$repo_root/build-cluster"
data_root="/mnt/c/lsmg_static_experiment"
dataset=""
max_vertex_num=""
split_threshold=100000
target_edges_per_shard=1000000
source_vertex=0
khop_depth=2
read_queries=10000
nodes="127.0.0.1:50051,127.0.0.1:50052,127.0.0.1:50053"
verbose=false

usage() {
  echo "Usage: $0 --dataset FILE [options]"
  echo "  --max-vertex-num N (optional override; default: infer from input)"
  echo "  --build-dir DIR --data-root DIR --split-threshold N"
  echo "  --target-edges-per-shard N --source N --khop N --read-queries N [--verbose]"
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --dataset) dataset="$2"; shift 2 ;;
    --max-vertex-num) max_vertex_num="$2"; shift 2 ;;
    --build-dir) build_dir="$2"; shift 2 ;;
    --data-root) data_root="$2"; shift 2 ;;
    --split-threshold) split_threshold="$2"; shift 2 ;;
    --target-edges-per-shard) target_edges_per_shard="$2"; shift 2 ;;
    --source) source_vertex="$2"; shift 2 ;;
    --khop) khop_depth="$2"; shift 2 ;;
    --read-queries) read_queries="$2"; shift 2 ;;
    --verbose) verbose=true; shift ;;
    -h|--help) usage; exit 0 ;;
    *) usage >&2; exit 2 ;;
  esac
done

if [[ -z "$dataset" ]]; then
  usage >&2
  exit 2
fi

client="$build_dir/distributed/lsmg_cluster_client"
apps="$build_dir/distributed/lsmg_grape_apps"
if [[ ! -x "$client" || ! -x "$apps" ]]; then
  echo "Missing cluster binaries under $build_dir/distributed" >&2
  exit 1
fi

capacity_source="argument"
if [[ -z "$max_vertex_num" ]]; then
  inspect_output=$(
    "$client" --operation=inspect --input="$dataset" --input_format=auto
  )
  max_vertex_num=$(sed -n 's/.* vertex_capacity=\([0-9][0-9]*\).*/\1/p' \
    <<< "$inspect_output")
  if [[ -z "$max_vertex_num" || "$max_vertex_num" == 0 ]]; then
    echo "Could not infer vertex capacity from dataset: $dataset" >&2
    exit 1
  fi
  capacity_source="input"
fi

result_dir="$data_root/results"
mkdir -p "$result_dir"

cluster_sealed=false
cleanup() {
  if [[ "$cluster_sealed" == true ]]; then
    "$repo_root/scripts/cluster/stop_local_cluster.sh" --skip-seal "$data_root" || true
  else
    "$repo_root/scripts/cluster/stop_local_cluster.sh" "$data_root" || true
  fi
}
trap cleanup EXIT

phase() {
  printf '\n[%s/8] %s\n' "$1" "$2"
}

detail_args=()
start_detail_args=()
if [[ "$verbose" == true ]]; then
  detail_args=(--verbose)
  start_detail_args=(--verbose)
fi

echo "============================================================"
echo " LSMGraph distributed static experiment"
echo " dataset=$dataset"
echo " nodes=3 data_root=$data_root"
echo " vertex_capacity=$max_vertex_num capacity_source=$capacity_source"
echo " split_threshold=$split_threshold target_edges_per_shard=$target_edges_per_shard"
echo " source=$source_vertex khop=$khop_depth read_queries=$read_queries"
echo "============================================================"

"$repo_root/scripts/cluster/start_local_cluster.sh" \
  --nodes 3 --build-dir "$build_dir" --data-root "$data_root" \
  --max-vertex-num "$max_vertex_num" --clean "${start_detail_args[@]}"

phase 1 "Load graph"
"$client" --operation=load --nodes="$nodes" \
  --input="$dataset" --input_format=auto --batch_size=10000 \
  --distributed_split_threshold="$split_threshold" \
  --target_edges_per_shard="$target_edges_per_shard" \
  --rpc_timeout_ms=600000 "${detail_args[@]}" | tee "$result_dir/load.log"

phase 2 "Storage statistics before seal"
"$client" --operation=stats --nodes="$nodes" \
  --rpc_timeout_ms=600000 "${detail_args[@]}" | tee "$result_dir/stats_before_seal.log"

phase 3 "Seal storage"
"$client" --operation=seal --nodes="$nodes" \
  --rpc_timeout_ms=600000 "${detail_args[@]}" | tee "$result_dir/seal.log"
cluster_sealed=true

phase 4 "Random read benchmark"
"$client" --operation=benchmark_read --nodes="$nodes" \
  --input="$dataset" --input_format=auto \
  --read_queries="$read_queries" --read_warmup_queries=100 \
  --rpc_timeout_ms=600000 "${detail_args[@]}" | tee "$result_dir/read.log"

mpi_args=(--oversubscribe -n 3)
if [[ $(id -u) -eq 0 ]]; then
  mpi_args=(--allow-run-as-root "${mpi_args[@]}")
fi

phase 5 "BFS"
mpirun "${mpi_args[@]}" "$apps" --algorithm=bfs --nodes="$nodes" \
  --bfs_source="$source_vertex" --rpc_timeout_ms=600000 \
  "${detail_args[@]}" \
  | tee "$result_dir/bfs.log"

phase 6 "SSSP (unit edge weight)"
mpirun "${mpi_args[@]}" "$apps" --algorithm=sssp --nodes="$nodes" \
  --bfs_source="$source_vertex" --rpc_timeout_ms=600000 \
  "${detail_args[@]}" \
  | tee "$result_dir/sssp.log"

phase 7 "K-hop"
mpirun "${mpi_args[@]}" "$apps" --algorithm=khop --nodes="$nodes" \
  --bfs_source="$source_vertex" --khop_depth="$khop_depth" \
  --rpc_timeout_ms=600000 "${detail_args[@]}" | tee "$result_dir/khop.log"

phase 8 "Final storage statistics"
"$client" --operation=stats --nodes="$nodes" \
  --rpc_timeout_ms=600000 "${detail_args[@]}" | tee "$result_dir/stats_after_apps.log"

printf '\n[RESULT] status=PASS results=%s\n' "$result_dir"
