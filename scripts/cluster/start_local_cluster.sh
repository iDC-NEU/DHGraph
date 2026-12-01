#!/usr/bin/env bash
set -euo pipefail

repo_root=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
build_dir="$repo_root/build"
data_root="$repo_root/cluster_data"
node_count=3
base_port=50051
max_vertex_num=1000000
storage_thread_num=""
clean_confirmed=false
verbose=false

usage() {
  echo "Usage: $0 [--nodes N] [--build-dir DIR] [--data-root DIR]" \
       "[--base-port PORT] [--max-vertex-num N] [--storage-thread-num N]" \
       "[--verbose] --clean"
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --nodes) node_count="$2"; shift 2 ;;
    --build-dir) build_dir="$2"; shift 2 ;;
    --data-root) data_root="$2"; shift 2 ;;
    --base-port) base_port="$2"; shift 2 ;;
    --max-vertex-num) max_vertex_num="$2"; shift 2 ;;
    --storage-thread-num) storage_thread_num="$2"; shift 2 ;;
    --verbose) verbose=true; shift ;;
    --clean) clean_confirmed=true; shift ;;
    -h|--help) usage; exit 0 ;;
    *) usage >&2; exit 2 ;;
  esac
done

if [[ "$clean_confirmed" != true ]]; then
  echo "Pass --clean to confirm creation of a fresh test cluster." >&2
  exit 2
fi
if (( node_count < 1 )); then
  echo "--nodes must be positive" >&2
  exit 2
fi
if [[ -n "$storage_thread_num" ]] && (( storage_thread_num < 1 )); then
  echo "--storage-thread-num must be positive" >&2
  exit 2
fi

server="$build_dir/distributed/lsmg_storage_server"
client="$build_dir/distributed/lsmg_cluster_client"
if [[ ! -x "$server" || ! -x "$client" ]]; then
  echo "Distributed binaries not found under $build_dir/distributed." >&2
  echo "Build with -DLSMG_ENABLE_DISTRIBUTED=ON first." >&2
  exit 1
fi

state_dir="$data_root/.cluster"
mkdir -p "$state_dir" "$data_root/logs"
pid_file="$state_dir/pids"
nodes_file="$state_dir/nodes"
client_file="$state_dir/client"
if [[ -s "$pid_file" ]]; then
  echo "A cluster pid file already exists: $pid_file" >&2
  echo "Stop the previous cluster before starting another one." >&2
  exit 1
fi
: > "$pid_file"
: > "$nodes_file"
printf '%s\n' "$client" > "$client_file"

pids=()
server_extra_args=()
if [[ -n "$storage_thread_num" ]]; then
  server_extra_args+=(--thread_num="$storage_thread_num")
fi
cleanup_failed_start() {
  for pid in "${pids[@]:-}"; do
    kill -TERM "$pid" 2>/dev/null || true
  done
  rm -f "$pid_file" "$nodes_file" "$client_file"
}
trap cleanup_failed_start ERR

for ((node=0; node<node_count; ++node)); do
  port=$((base_port + node))
  node_dir="$data_root/node_$node"
  if [[ -e "$node_dir" ]]; then
    resolved_root=$(realpath -m "$data_root")
    resolved_node=$(realpath -m "$node_dir")
    if [[ "$resolved_node" != "$resolved_root"/node_* ]]; then
      echo "Refusing to clean unexpected path: $resolved_node" >&2
      exit 1
    fi
  fi
  mkdir -p "$node_dir"
  echo "127.0.0.1:$port" >> "$nodes_file"
  "$server" \
    --cluster_node_id="$node" \
    --listen_address="0.0.0.0:$port" \
    --db_path="$node_dir" \
    --mmap_path="$node_dir/block.mmap" \
    --max_vertex_num="$max_vertex_num" \
    --LOAD_OLD_DATA=false \
    "${server_extra_args[@]}" \
    > "$data_root/logs/node_$node.log" 2>&1 &
  pid=$!
  pids+=("$pid")
  echo "$pid" >> "$pid_file"
  if [[ "$verbose" == true ]]; then
    echo "[DETAIL][CLUSTER] node=$node pid=$pid port=$port db=$node_dir"
  fi
done

nodes_csv=$(paste -sd, "$nodes_file")
for attempt in $(seq 1 30); do
  if "$client" --operation=health --nodes="$nodes_csv" \
       --rpc_timeout_ms=1000 >/dev/null 2>&1; then
    trap - ERR
    last_port=$((base_port + node_count - 1))
    echo "[CLUSTER] status=READY nodes=$node_count ports=$base_port-$last_port data_root=$data_root"
    if [[ "$verbose" == true ]]; then
      echo "[DETAIL][CLUSTER] addresses=$nodes_csv"
    fi
    exit 0
  fi
  sleep 1
done

echo "Cluster did not become healthy; inspect $data_root/logs." >&2
cleanup_failed_start
exit 1
