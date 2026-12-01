#!/usr/bin/env bash
set -euo pipefail

repo_root=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
printf -v original_command '%q ' "$0" "$@"

dataset_name=""
dataset_path=""
metadata_path=""
work_dir=""
build_dir="$repo_root/build-cluster"
node_count=3
base_port=50051
placement="static"
split_threshold=1000000
target_edges_per_shard=333334
promotion_threshold=100000
virtual_shard_count=128
target_edges_per_subring_node=100000
min_subring_nodes=2
max_subring_nodes=0
migration_batch_size=10000
max_migration_workers=4
batch_size=10000
max_inflight_batches_per_node=4
rpc_timeout_ms=600000
neighbor_batch_size=1024
max_inflight_neighbor_batches=4
sssp_scheduler=frontier
sssp_delta=16
sssp_pushdown=false
read_queries=1000
read_warmup_queries=10
read_src_filter="auto"
read_src_begin=""
read_src_end=""
source_vertex=""
alg_app="bfs,sssp,khop"
khop_depth=1
khop_num=1000
khop_seed=0
storage_thread_num=""
run_tag=$(date +%Y%m%d-%H%M%S)
verbose=false
keep_cluster=false

usage() {
  cat <<'EOF'
Usage: ./scripts/run_distributed_experiment.sh --dataset_name NAME \
         --dataset_path FILE [options]

Required:
  --dataset_name NAME             Name used in result directories
  --dataset_path FILE             Text or headerless uint64-pair .b graph

Storage and placement:
  --work_dir DIR                  Output root (default: DATASET_DIR/lsmg-runs)
  --build_dir DIR                 Build directory (default: build-cluster)
  --node_count N                  Local storage nodes / MPI ranks (default: 3)
  --base_port PORT                First gRPC port (default: 50051)
  --placement baseline|static|dynamic (default: static)
  --split_threshold N             Static large-vertex split threshold
  --target_edges_per_shard N      Target edges in each virtual shard
  --promotion_threshold N         Dynamic online promotion threshold
  --virtual_shard_count N         Fixed shards for each split vertex
  --target_edges_per_subring_node N
                                  Target hot-vertex edges per subring node
  --min_subring_nodes N           Minimum nodes in each virtual subring
  --max_subring_nodes N           Maximum nodes; 0 means all cluster nodes
  --migration_batch_size N        Edges in each migration RPC
  --max_migration_workers N       Concurrent vertex migrations
  --batch_size N                  Edges in each write RPC
  --max_inflight_batches_per_node N
                                  Concurrent write RPCs per storage node
  --storage_thread_num N          LSMGraph worker threads per storage node

Read and graph algorithms:
  --metadata_path FILE            Injection metadata; auto-detected beside .b
  --read_queries N                Measured neighbor queries (0 disables)
  --read_warmup_queries N         Warm-up neighbor queries
  --read_src_filter auto|true|false
  --read_src_begin N              Inclusive filtered-read source id
  --read_src_end N                Inclusive filtered-read source id
  --source N                      BFS/SSSP/K-hop source vertex
  --alg_app LIST                  Comma list: bfs,sssp,khop (empty disables)
  --khop N                        K-hop depth
  --khop_num N                    One source per N graph vertices (default: 1000)
  --khop_seed N                   Deterministic K-hop source seed (default: 0)
  --neighbor_batch_size N         Vertices per graph-algorithm read RPC
                                  (default: 1024)
  --max_inflight_neighbor_batches N
                                   Concurrent graph read RPCs per MPI rank
                                   (default: 4)
  --sssp_scheduler frontier|bucket
                                   SSSP queue scheduler (default: frontier)
  --sssp_delta N                   SSSP bucket width (default: 16)
  --sssp_pushdown true|false       Run SSSP relaxations in storage nodes
                                   (default: false)

Other:
  --rpc_timeout_ms N              Per-RPC timeout (default: 600000)
  --run_tag NAME                  Unique run label (default: timestamp)
  --verbose                       Print per-node details
  --keep_cluster                  Leave storage processes running after the run
  -h, --help                      Show this help

Injection metadata supplies synthetic_src_begin/end automatically. Those ids
become the filtered read range, and synthetic_src_begin becomes the algorithm
source unless explicitly overridden.
EOF
}

require_value() {
  if [[ $# -lt 2 || -z "$2" ]]; then
    echo "$1 requires a value" >&2
    exit 2
  fi
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --dataset_name=*|--dataset-name=*) dataset_name="${1#*=}"; shift ;;
    --dataset_name|--dataset-name) require_value "$@"; dataset_name="$2"; shift 2 ;;
    --dataset_path=*|--dataset-path=*) dataset_path="${1#*=}"; shift ;;
    --dataset_path|--dataset-path) require_value "$@"; dataset_path="$2"; shift 2 ;;
    --metadata_path=*|--metadata-path=*) metadata_path="${1#*=}"; shift ;;
    --metadata_path|--metadata-path) require_value "$@"; metadata_path="$2"; shift 2 ;;
    --work_dir=*|--work-dir=*) work_dir="${1#*=}"; shift ;;
    --work_dir|--work-dir) require_value "$@"; work_dir="$2"; shift 2 ;;
    --build_dir=*|--build-dir=*) build_dir="${1#*=}"; shift ;;
    --build_dir|--build-dir) require_value "$@"; build_dir="$2"; shift 2 ;;
    --node_count=*|--node-count=*) node_count="${1#*=}"; shift ;;
    --node_count|--node-count) require_value "$@"; node_count="$2"; shift 2 ;;
    --base_port=*|--base-port=*) base_port="${1#*=}"; shift ;;
    --base_port|--base-port) require_value "$@"; base_port="$2"; shift 2 ;;
    --placement=*) placement="${1#*=}"; shift ;;
    --placement) require_value "$@"; placement="$2"; shift 2 ;;
    --split_threshold=*|--split-threshold=*) split_threshold="${1#*=}"; shift ;;
    --split_threshold|--split-threshold) require_value "$@"; split_threshold="$2"; shift 2 ;;
    --target_edges_per_shard=*|--target-edges-per-shard=*) target_edges_per_shard="${1#*=}"; shift ;;
    --target_edges_per_shard|--target-edges-per-shard) require_value "$@"; target_edges_per_shard="$2"; shift 2 ;;
    --promotion_threshold=*|--promotion-threshold=*) promotion_threshold="${1#*=}"; shift ;;
    --promotion_threshold|--promotion-threshold) require_value "$@"; promotion_threshold="$2"; shift 2 ;;
    --virtual_shard_count=*|--virtual-shard-count=*) virtual_shard_count="${1#*=}"; shift ;;
    --virtual_shard_count|--virtual-shard-count) require_value "$@"; virtual_shard_count="$2"; shift 2 ;;
    --target_edges_per_subring_node=*|--target-edges-per-subring-node=*) target_edges_per_subring_node="${1#*=}"; shift ;;
    --target_edges_per_subring_node|--target-edges-per-subring-node) require_value "$@"; target_edges_per_subring_node="$2"; shift 2 ;;
    --min_subring_nodes=*|--min-subring-nodes=*) min_subring_nodes="${1#*=}"; shift ;;
    --min_subring_nodes|--min-subring-nodes) require_value "$@"; min_subring_nodes="$2"; shift 2 ;;
    --max_subring_nodes=*|--max-subring-nodes=*) max_subring_nodes="${1#*=}"; shift ;;
    --max_subring_nodes|--max-subring-nodes) require_value "$@"; max_subring_nodes="$2"; shift 2 ;;
    --migration_batch_size=*|--migration-batch-size=*) migration_batch_size="${1#*=}"; shift ;;
    --migration_batch_size|--migration-batch-size) require_value "$@"; migration_batch_size="$2"; shift 2 ;;
    --max_migration_workers=*|--max-migration-workers=*) max_migration_workers="${1#*=}"; shift ;;
    --max_migration_workers|--max-migration-workers) require_value "$@"; max_migration_workers="$2"; shift 2 ;;
    --batch_size=*|--batch-size=*) batch_size="${1#*=}"; shift ;;
    --batch_size|--batch-size) require_value "$@"; batch_size="$2"; shift 2 ;;
    --max_inflight_batches_per_node=*|--max-inflight-batches-per-node=*) max_inflight_batches_per_node="${1#*=}"; shift ;;
    --max_inflight_batches_per_node|--max-inflight-batches-per-node) require_value "$@"; max_inflight_batches_per_node="$2"; shift 2 ;;
    --rpc_timeout_ms=*|--rpc-timeout-ms=*) rpc_timeout_ms="${1#*=}"; shift ;;
    --rpc_timeout_ms|--rpc-timeout-ms) require_value "$@"; rpc_timeout_ms="$2"; shift 2 ;;
    --neighbor_batch_size=*|--neighbor-batch-size=*) neighbor_batch_size="${1#*=}"; shift ;;
    --neighbor_batch_size|--neighbor-batch-size) require_value "$@"; neighbor_batch_size="$2"; shift 2 ;;
    --max_inflight_neighbor_batches=*|--max-inflight-neighbor-batches=*) max_inflight_neighbor_batches="${1#*=}"; shift ;;
    --max_inflight_neighbor_batches|--max-inflight-neighbor-batches) require_value "$@"; max_inflight_neighbor_batches="$2"; shift 2 ;;
    --sssp_scheduler=*|--sssp-scheduler=*) sssp_scheduler="${1#*=}"; shift ;;
    --sssp_scheduler|--sssp-scheduler) require_value "$@"; sssp_scheduler="$2"; shift 2 ;;
    --sssp_delta=*|--sssp-delta=*) sssp_delta="${1#*=}"; shift ;;
    --sssp_delta|--sssp-delta) require_value "$@"; sssp_delta="$2"; shift 2 ;;
    --sssp_pushdown=*|--sssp-pushdown=*) sssp_pushdown="${1#*=}"; shift ;;
    --sssp_pushdown|--sssp-pushdown) require_value "$@"; sssp_pushdown="$2"; shift 2 ;;
    --read_queries=*|--read-queries=*) read_queries="${1#*=}"; shift ;;
    --read_queries|--read-queries) require_value "$@"; read_queries="$2"; shift 2 ;;
    --read_warmup_queries=*|--read-warmup-queries=*) read_warmup_queries="${1#*=}"; shift ;;
    --read_warmup_queries|--read-warmup-queries) require_value "$@"; read_warmup_queries="$2"; shift 2 ;;
    --read_src_filter=*|--read-src-filter=*) read_src_filter="${1#*=}"; shift ;;
    --read_src_filter|--read-src-filter) require_value "$@"; read_src_filter="$2"; shift 2 ;;
    --read_src_begin=*|--read-src-begin=*) read_src_begin="${1#*=}"; shift ;;
    --read_src_begin|--read-src-begin) require_value "$@"; read_src_begin="$2"; shift 2 ;;
    --read_src_end=*|--read-src-end=*) read_src_end="${1#*=}"; shift ;;
    --read_src_end|--read-src-end) require_value "$@"; read_src_end="$2"; shift 2 ;;
    --source=*) source_vertex="${1#*=}"; shift ;;
    --source) require_value "$@"; source_vertex="$2"; shift 2 ;;
    --alg_app=*|--alg-app=*) alg_app="${1#*=}"; shift ;;
    --alg_app|--alg-app) require_value "$@"; alg_app="$2"; shift 2 ;;
    --khop=*) khop_depth="${1#*=}"; shift ;;
    --khop) require_value "$@"; khop_depth="$2"; shift 2 ;;
    --khop_num=*|--khop-num=*) khop_num="${1#*=}"; shift ;;
    --khop_num|--khop-num) require_value "$@"; khop_num="$2"; shift 2 ;;
    --khop_seed=*|--khop-seed=*) khop_seed="${1#*=}"; shift ;;
    --khop_seed|--khop-seed) require_value "$@"; khop_seed="$2"; shift 2 ;;
    --storage_thread_num=*|--storage-thread-num=*) storage_thread_num="${1#*=}"; shift ;;
    --storage_thread_num|--storage-thread-num) require_value "$@"; storage_thread_num="$2"; shift 2 ;;
    --run_tag=*|--run-tag=*) run_tag="${1#*=}"; shift ;;
    --run_tag|--run-tag) require_value "$@"; run_tag="$2"; shift 2 ;;
    --verbose) verbose=true; shift ;;
    --keep_cluster|--keep-cluster) keep_cluster=true; shift ;;
    -h|--help) usage; exit 0 ;;
    *) echo "Unknown option: $1" >&2; usage >&2; exit 2 ;;
  esac
done

fail() {
  echo "[ERROR] $*" >&2
  return 1
}

is_uint() {
  [[ "$1" =~ ^[0-9]+$ ]]
}

[[ -n "$dataset_name" && -n "$dataset_path" ]] || {
  usage >&2
  exit 2
}
[[ "$dataset_name" =~ ^[A-Za-z0-9._-]+$ ]] || {
  echo "--dataset_name may contain only letters, digits, dot, underscore and dash" >&2
  exit 2
}
[[ "$run_tag" =~ ^[A-Za-z0-9._-]+$ ]] || {
  echo "--run_tag may contain only letters, digits, dot, underscore and dash" >&2
  exit 2
}
[[ -f "$dataset_path" ]] || { echo "Dataset not found: $dataset_path" >&2; exit 1; }

for value in "$node_count" "$base_port" "$split_threshold" \
  "$target_edges_per_shard" "$promotion_threshold" "$virtual_shard_count" \
  "$target_edges_per_subring_node" "$min_subring_nodes" "$max_subring_nodes" \
  "$migration_batch_size" "$max_migration_workers" "$batch_size" \
  "$max_inflight_batches_per_node" "$rpc_timeout_ms" \
  "$neighbor_batch_size" "$max_inflight_neighbor_batches" \
  "$sssp_delta" \
  "$read_queries" "$read_warmup_queries" "$khop_depth" "$khop_num" \
  "$khop_seed"; do
  is_uint "$value" || { echo "Numeric options must be non-negative integers" >&2; exit 2; }
done
(( node_count > 0 && base_port > 0 && base_port + node_count - 1 <= 65535 )) || {
  echo "Invalid node count or port range" >&2
  exit 2
}
(( target_edges_per_shard > 0 && batch_size > 0 &&
   max_inflight_batches_per_node > 0 && rpc_timeout_ms > 0 &&
   neighbor_batch_size > 0 && max_inflight_neighbor_batches > 0 &&
   max_inflight_neighbor_batches <= 1024 && sssp_delta > 0 )) || {
  echo "Shard, batch and RPC timeout values must be positive" >&2
  exit 2
}
case "$sssp_scheduler" in
  frontier|bucket) ;;
  *) echo "--sssp_scheduler must be frontier or bucket" >&2; exit 2 ;;
esac
case "$sssp_pushdown" in
  true|false) ;;
  *) echo "--sssp_pushdown must be true or false" >&2; exit 2 ;;
esac
(( khop_depth > 0 && khop_num > 0 )) || {
  echo "--khop and --khop_num must be positive" >&2
  exit 2
}
if [[ -n "$storage_thread_num" ]]; then
  is_uint "$storage_thread_num" && (( storage_thread_num > 0 )) || {
    echo "--storage_thread_num must be positive" >&2
    exit 2
  }
fi
if [[ "$placement" == "balanced" ]]; then
  echo "warning: --placement=balanced is deprecated; using static" >&2
  placement="static"
fi
if [[ "$placement" == "baseline" ]]; then
  split_threshold=0
elif [[ "$placement" != "static" && "$placement" != "dynamic" ]]; then
  echo "--placement must be baseline, static, or dynamic" >&2
  exit 2
fi
if [[ "$placement" != "baseline" ]] &&
   (( virtual_shard_count == 0 || min_subring_nodes == 0 ||
      min_subring_nodes > node_count ||
      (max_subring_nodes != 0 &&
       (max_subring_nodes < min_subring_nodes ||
        max_subring_nodes > node_count)) )); then
  echo "Invalid virtual-shard or subring bounds" >&2
  exit 2
fi
if [[ "$placement" == "dynamic" ]] &&
   (( promotion_threshold == 0 || target_edges_per_subring_node == 0 ||
      migration_batch_size == 0 || max_migration_workers == 0 )); then
  echo "Dynamic migration values must be positive" >&2
  exit 2
fi
case "$read_src_filter" in
  auto|true|false) ;;
  *) echo "--read_src_filter must be auto, true or false" >&2; exit 2 ;;
esac

if [[ -z "$work_dir" ]]; then
  work_dir="$(cd "$(dirname "$dataset_path")" && pwd)/lsmg-runs"
fi
if [[ "$work_dir" != /* || "$work_dir" == "/" ]]; then
  echo "--work_dir must be a specific absolute path" >&2
  exit 2
fi

client="$build_dir/distributed/lsmg_cluster_client"
apps="$build_dir/distributed/lsmg_grape_apps"
server="$build_dir/distributed/lsmg_storage_server"
for binary in "$client" "$apps" "$server"; do
  [[ -x "$binary" ]] || {
    echo "Missing executable: $binary" >&2
    echo "Run ./scripts/build_distributed.sh first." >&2
    exit 1
  }
done
command -v mpirun >/dev/null || { echo "mpirun not found" >&2; exit 1; }

if [[ -z "$metadata_path" && "$dataset_path" == *.b ]]; then
  metadata_path="${dataset_path%.b}.meta"
fi
if [[ -n "$metadata_path" && ! -f "$metadata_path" ]]; then
  echo "[PREFLIGHT] metadata not found; continuing without it: $metadata_path" >&2
  metadata_path=""
fi

meta_value() {
  awk -F= -v wanted="$1" '$1 == wanted {sub(/^[^=]*=/, ""); print; exit}' "$metadata_path"
}

if [[ -n "$metadata_path" ]]; then
  meta_begin=$(meta_value synthetic_src_begin)
  meta_end=$(meta_value synthetic_src_end)
  if [[ -z "$read_src_begin" && -n "$meta_begin" ]]; then read_src_begin="$meta_begin"; fi
  if [[ -z "$read_src_end" && -n "$meta_end" ]]; then read_src_end="$meta_end"; fi
fi
if [[ "$read_src_filter" == "auto" ]]; then
  if [[ -n "$read_src_begin" && -n "$read_src_end" ]]; then
    read_src_filter=true
  else
    read_src_filter=false
  fi
fi
if [[ "$read_src_filter" == true ]]; then
  [[ -n "$read_src_begin" && -n "$read_src_end" ]] || {
    echo "Filtered reads require --read_src_begin and --read_src_end" >&2
    exit 2
  }
  is_uint "$read_src_begin" && is_uint "$read_src_end" && \
    (( read_src_begin <= read_src_end )) || {
      echo "Invalid filtered-read source range" >&2
      exit 2
    }
fi
if [[ -z "$source_vertex" ]]; then
  source_vertex=${read_src_begin:-0}
fi
is_uint "$source_vertex" || { echo "--source must be a non-negative integer" >&2; exit 2; }

IFS=',' read -r -a algorithms <<< "$alg_app"
for algorithm in "${algorithms[@]}"; do
  [[ -z "$algorithm" || "$algorithm" == bfs || "$algorithm" == sssp || "$algorithm" == khop ]] || {
    echo "Unsupported algorithm in --alg_app: $algorithm" >&2
    exit 2
  }
done

run_root="$work_dir/$dataset_name/$run_tag"
storage_root="$run_root/storage"
result_dir="$run_root/results"
if [[ -e "$run_root" ]]; then
  echo "Run directory already exists: $run_root" >&2
  echo "Choose another --run_tag; existing data will not be overwritten." >&2
  exit 1
fi
mkdir -p "$result_dir"
experiment_log="$run_root/experiment.log"
exec > >(tee -a "$experiment_log") 2>&1

cluster_started=false
cluster_sealed=false
experiment_passed=false

write_summary() {
  local status="$1"
  local summary="$run_root/summary.txt"
  {
    echo "[RESULT] status=$status"
    echo "dataset_name=$dataset_name"
    echo "dataset_path=$dataset_path"
    echo "run_root=$run_root"
    echo "node_count=$node_count"
    echo "placement=$placement"
    echo "split_threshold=$split_threshold"
    echo "target_edges_per_shard=$target_edges_per_shard"
    echo "promotion_threshold=$promotion_threshold"
    echo "virtual_shard_count=$virtual_shard_count"
    echo "target_edges_per_subring_node=$target_edges_per_subring_node"
    echo "min_subring_nodes=$min_subring_nodes"
    echo "max_subring_nodes=$max_subring_nodes"
    echo "migration_batch_size=$migration_batch_size"
    echo "max_migration_workers=$max_migration_workers"
    echo "max_inflight_batches_per_node=$max_inflight_batches_per_node"
    echo "neighbor_batch_size=$neighbor_batch_size"
    echo "max_inflight_neighbor_batches=$max_inflight_neighbor_batches"
    echo "sssp_scheduler=$sssp_scheduler"
    echo "sssp_delta=$sssp_delta"
    echo "sssp_pushdown=$sssp_pushdown"
    echo "read_source_mode=$([[ "$read_src_filter" == true ]] && echo range || echo dataset)"
    if [[ "$read_src_filter" == true ]]; then
      echo "read_source_range=$read_src_begin..$read_src_end"
    fi
    echo "algorithm_source=$source_vertex"
    echo "khop_num=$khop_num"
    echo "khop_seed=$khop_seed"
    echo
    echo "--- concise metrics ---"
    grep -hE '^\[(INPUT|CLUSTER|LOAD|MIGRATION|CHECKPOINT|STATS|SEAL|READ|BFS|SSSP|KHOP)\]' \
      "$result_dir"/*.log 2>/dev/null || true
    echo
    echo "--- resource usage ---"
    for resource in "$result_dir"/*.resource.txt; do
      [[ -f "$resource" ]] || continue
      echo "[$(basename "$resource" .resource.txt)]"
      grep -E 'Elapsed \(wall clock\)|Maximum resident set size|Exit status' \
        "$resource" || true
    done
  } > "$summary"
}

finish() {
  local exit_status=$?
  trap - EXIT INT TERM
  set +e
  if [[ "$cluster_started" == true && "$keep_cluster" != true ]]; then
    stop_args=()
    if [[ "$cluster_sealed" == true ]]; then stop_args+=(--skip-seal); fi
    if [[ "$verbose" == true ]]; then stop_args+=(--verbose); fi
    "$repo_root/scripts/cluster/stop_local_cluster.sh" \
      "${stop_args[@]}" "$storage_root"
  fi
  if [[ "$experiment_passed" == true && $exit_status -eq 0 ]]; then
    write_summary PASS
    echo "[RESULT] status=PASS summary=$run_root/summary.txt log=$experiment_log"
  else
    write_summary FAIL
    echo "[RESULT] status=FAIL exit_code=$exit_status summary=$run_root/summary.txt log=$experiment_log" >&2
  fi
  exit "$exit_status"
}
trap finish EXIT
trap 'exit 130' INT TERM

run_logged() {
  local name="$1"
  shift
  echo "[PHASE] name=$name status=START"
  local statuses
  if /usr/bin/time -v -o "$result_dir/$name.resource.txt" \
       "$@" 2>&1 | tee "$result_dir/$name.log"; then
    echo "[PHASE] name=$name status=PASS"
    return 0
  else
    statuses=("${PIPESTATUS[@]}")
    echo "[PHASE] name=$name status=FAIL exit_code=${statuses[0]}" >&2
    return "${statuses[0]}"
  fi
}

{
  echo "created_at=$(date --iso-8601=seconds)"
  echo "host=$(hostname)"
  echo "git_commit=$(git -C "$repo_root" rev-parse HEAD 2>/dev/null || echo unknown)"
  echo "command=$original_command"
  echo "dataset_name=$dataset_name"
  echo "dataset_path=$dataset_path"
  echo "metadata_path=${metadata_path:-none}"
  echo "build_dir=$build_dir"
  echo "node_count=$node_count"
  echo "placement=$placement"
  echo "split_threshold=$split_threshold"
  echo "target_edges_per_shard=$target_edges_per_shard"
  echo "promotion_threshold=$promotion_threshold"
  echo "virtual_shard_count=$virtual_shard_count"
  echo "target_edges_per_subring_node=$target_edges_per_subring_node"
  echo "min_subring_nodes=$min_subring_nodes"
  echo "max_subring_nodes=$max_subring_nodes"
  echo "migration_batch_size=$migration_batch_size"
  echo "max_migration_workers=$max_migration_workers"
  echo "max_inflight_batches_per_node=$max_inflight_batches_per_node"
  echo "neighbor_batch_size=$neighbor_batch_size"
  echo "max_inflight_neighbor_batches=$max_inflight_neighbor_batches"
  echo "sssp_scheduler=$sssp_scheduler"
  echo "sssp_delta=$sssp_delta"
  echo "sssp_pushdown=$sssp_pushdown"
  echo "storage_thread_num=${storage_thread_num:-default}"
  echo "read_queries=$read_queries"
  echo "read_src_filter=$read_src_filter"
  echo "read_src_begin=${read_src_begin:-none}"
  echo "read_src_end=${read_src_end:-none}"
  echo "alg_app=$alg_app"
  echo "source=$source_vertex"
  echo "khop=$khop_depth"
  echo "khop_num=$khop_num"
  echo "khop_seed=$khop_seed"
} > "$run_root/manifest.txt"

echo "============================================================"
echo " LSMGraph distributed experiment"
echo " dataset=$dataset_name nodes=$node_count placement=$placement"
echo " input=$dataset_path"
echo " output=$run_root"
echo " read=$read_src_filter algorithms=${alg_app:-none}"
echo "============================================================"

echo "[PREFLIGHT] dataset_filesystem"
df -h "$dataset_path" || true
echo "[PREFLIGHT] work_filesystem"
df -h "$work_dir" || true

run_logged inspect "$client" \
  --operation=inspect --input="$dataset_path" --input_format=auto
vertex_capacity=$(sed -n 's/.* vertex_capacity=\([0-9][0-9]*\).*/\1/p' \
  "$result_dir/inspect.log" | tail -n 1)
[[ -n "$vertex_capacity" && "$vertex_capacity" != 0 ]] || fail "cannot infer vertex capacity"

for ((node=0; node<node_count; ++node)); do
  port=$((base_port + node))
  if command -v ss >/dev/null && ss -ltnH "sport = :$port" | grep -q .; then
    fail "port already in use: $port"
  fi
done

nodes_csv=""
for ((node=0; node<node_count; ++node)); do
  address="127.0.0.1:$((base_port + node))"
  if [[ -n "$nodes_csv" ]]; then nodes_csv+=","; fi
  nodes_csv+="$address"
done

start_args=(
  --nodes "$node_count"
  --base-port "$base_port"
  --build-dir "$build_dir"
  --data-root "$storage_root"
  --max-vertex-num "$vertex_capacity"
  --clean)
if [[ -n "$storage_thread_num" ]]; then
  start_args+=(--storage-thread-num "$storage_thread_num")
fi
if [[ "$verbose" == true ]]; then start_args+=(--verbose); fi
"$repo_root/scripts/cluster/start_local_cluster.sh" "${start_args[@]}" \
  | tee "$result_dir/cluster_start.log"
cluster_started=true

detail_args=()
if [[ "$verbose" == true ]]; then detail_args+=(--verbose); fi
run_logged health "$client" --operation=health --nodes="$nodes_csv" \
  --rpc_timeout_ms="$rpc_timeout_ms" "${detail_args[@]}"

run_logged load "$client" --operation=load --nodes="$nodes_csv" \
  --input="$dataset_path" --input_format=auto \
  --placement="$placement" \
  --batch_size="$batch_size" \
  --distributed_split_threshold="$split_threshold" \
  --target_edges_per_shard="$target_edges_per_shard" \
  --promotion_threshold="$promotion_threshold" \
  --virtual_shard_count="$virtual_shard_count" \
  --target_edges_per_subring_node="$target_edges_per_subring_node" \
  --min_subring_nodes="$min_subring_nodes" \
  --max_subring_nodes="$max_subring_nodes" \
  --migration_batch_size="$migration_batch_size" \
  --max_migration_workers="$max_migration_workers" \
  --max_inflight_batches_per_node="$max_inflight_batches_per_node" \
  --rpc_timeout_ms="$rpc_timeout_ms" "${detail_args[@]}"

run_logged stats_before_seal "$client" --operation=stats --nodes="$nodes_csv" \
  --rpc_timeout_ms="$rpc_timeout_ms" "${detail_args[@]}"
run_logged checkpoint_before_seal "$client" --operation=checkpoint \
  --nodes="$nodes_csv" --rpc_timeout_ms="$rpc_timeout_ms" \
  "${detail_args[@]}"
run_logged seal "$client" --operation=seal --nodes="$nodes_csv" \
  --rpc_timeout_ms="$rpc_timeout_ms" "${detail_args[@]}"
cluster_sealed=true

if (( read_queries > 0 )); then
  read_args=(
    --operation=benchmark_read
    --nodes="$nodes_csv"
    --read_queries="$read_queries"
    --read_warmup_queries="$read_warmup_queries"
    --rpc_timeout_ms="$rpc_timeout_ms")
  if [[ "$read_src_filter" == true ]]; then
    read_args+=(--read_src_filter=true
      --read_src_begin="$read_src_begin" --read_src_end="$read_src_end")
  else
    read_args+=(--input="$dataset_path" --input_format=auto)
  fi
  read_args+=("${detail_args[@]}")
  run_logged read "$client" "${read_args[@]}"
fi

mpi_args=(--oversubscribe -n "$node_count")
if [[ $(id -u) -eq 0 ]]; then
  mpi_args=(--allow-run-as-root "${mpi_args[@]}")
fi
for algorithm in "${algorithms[@]}"; do
  [[ -n "$algorithm" ]] || continue
  algorithm_args=(
    --algorithm="$algorithm"
    --nodes="$nodes_csv"
    --bfs_source="$source_vertex"
    --neighbor_batch_size="$neighbor_batch_size"
    --max_inflight_neighbor_batches="$max_inflight_neighbor_batches"
    --rpc_timeout_ms="$rpc_timeout_ms")
  if [[ "$algorithm" == khop ]]; then
    algorithm_args+=(--khop_depth="$khop_depth" --khop_num="$khop_num" \
      --khop_seed="$khop_seed")
  fi
  if [[ "$algorithm" == sssp ]]; then
    algorithm_args+=(
      --sssp_scheduler="$sssp_scheduler"
      --sssp_delta="$sssp_delta"
      --sssp_pushdown="$sssp_pushdown")
  fi
  algorithm_args+=("${detail_args[@]}")
  run_logged "$algorithm" mpirun "${mpi_args[@]}" \
    "$apps" "${algorithm_args[@]}"
done

run_logged stats_final "$client" --operation=stats --nodes="$nodes_csv" \
  --rpc_timeout_ms="$rpc_timeout_ms" "${detail_args[@]}"

experiment_passed=true
