#!/usr/bin/env bash
set -euo pipefail

repo_root=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
build_dir="${1:-$repo_root/build-cluster}"
data_root="${2:-$repo_root/cluster_data_online_rw_smoke}"
client="$build_dir/distributed/lsmg_cluster_client"
nodes="127.0.0.1:50051,127.0.0.1:50052,127.0.0.1:50053"
binary_input="$data_root/online.e.b"
load_log="$data_root/load.log"
edge_count=200000
cluster_sealed=false
load_pid=""

cleanup() {
  if [[ -n "$load_pid" ]] && kill -0 "$load_pid" 2>/dev/null; then
    kill -TERM "$load_pid" 2>/dev/null || true
    wait "$load_pid" 2>/dev/null || true
  fi
  if [[ "$cluster_sealed" == true ]]; then
    "$repo_root/scripts/cluster/stop_local_cluster.sh" --skip-seal \
      "$data_root" || true
  else
    "$repo_root/scripts/cluster/stop_local_cluster.sh" "$data_root" || true
  fi
}
trap cleanup EXIT

"$repo_root/scripts/cluster/start_local_cluster.sh" \
  --nodes 3 --build-dir "$build_dir" --data-root "$data_root" \
  --max-vertex-num 220100 --clean

python3 - "$binary_input" "$edge_count" <<'PY'
import struct
import sys

path, count = sys.argv[1], int(sys.argv[2])
with open(path, "wb") as out:
    for dst in range(2, count + 2):
        out.write(struct.pack("=QQ", 1, dst))
PY

"$client" --operation=load --nodes="$nodes" \
  --input="$binary_input" --input_format=binary --placement=baseline \
  --batch_size=32 --max_inflight_batches_per_node=4 \
  --rpc_timeout_ms=60000 >"$load_log" 2>&1 &
load_pid=$!

# Wait until vertex initialization is visible and at least one write batch has
# committed. Reads are issued by a separate client while ingestion continues.
live_read=""
for _ in $(seq 1 200); do
  if live_read=$(
    "$client" --operation=benchmark_read --nodes="$nodes" \
      --read_src_filter --read_src_begin=1 --read_src_end=1 \
      --read_warmup_queries=0 --read_queries=1 --rpc_timeout_ms=60000 \
      2>/dev/null
  ); then
    live_edges=$(sed -n 's/.*returned_edges=\([0-9][0-9]*\).*/\1/p' \
      <<< "$live_read")
    if [[ -n "$live_edges" && "$live_edges" -gt 0 ]]; then
      break
    fi
  fi
  if ! kill -0 "$load_pid" 2>/dev/null; then
    break
  fi
  sleep 0.05
done
echo "$live_read"
[[ -n "${live_edges:-}" && "$live_edges" -gt 0 ]]
# Prove that the successful read actually overlapped ingestion, rather than
# merely observing the finished database on a fast machine.
kill -0 "$load_pid" 2>/dev/null

checkpoint_output=$(
  "$client" --operation=checkpoint --nodes="$nodes" --rpc_timeout_ms=60000
)
echo "$checkpoint_output"
snapshot_sequences=$(sed -n \
  's/^\[CHECKPOINT\] status=PASS snapshot_sequences=\([^ ]*\).*/\1/p' \
  <<< "$checkpoint_output")
snapshot_placement_epoch=$(sed -n \
  's/.* placement_epoch=\([0-9][0-9]*\)$/\1/p' \
  <<< "$checkpoint_output")
[[ -n "$snapshot_sequences" ]]

snapshot_read_before=$(
  "$client" --operation=benchmark_read --nodes="$nodes" \
    --read_src_filter --read_src_begin=1 --read_src_end=1 \
    --read_warmup_queries=0 --read_queries=1 \
    --snapshot_sequences="$snapshot_sequences" \
    --snapshot_placement_epoch="$snapshot_placement_epoch" \
    --rpc_timeout_ms=60000
)
snapshot_edges_before=$(sed -n \
  's/.*returned_edges=\([0-9][0-9]*\).*/\1/p' \
  <<< "$snapshot_read_before")
[[ -n "$snapshot_edges_before" && "$snapshot_edges_before" -gt 0 ]]

wait "$load_pid"
cat "$load_log"
grep -q "\[LOAD\] status=PASS inserted_edges=$edge_count" "$load_log"

# The saved vector checkpoint must remain repeatable after later writes.
snapshot_read_after=$(
  "$client" --operation=benchmark_read --nodes="$nodes" \
    --read_src_filter --read_src_begin=1 --read_src_end=1 \
    --read_warmup_queries=0 --read_queries=1 \
    --snapshot_sequences="$snapshot_sequences" \
    --snapshot_placement_epoch="$snapshot_placement_epoch" \
    --rpc_timeout_ms=60000
)
snapshot_edges_after=$(sed -n \
  's/.*returned_edges=\([0-9][0-9]*\).*/\1/p' \
  <<< "$snapshot_read_after")
[[ "$snapshot_edges_before" -eq "$snapshot_edges_after" ]]

latest_read=$(
  "$client" --operation=benchmark_read --nodes="$nodes" \
    --read_src_filter --read_src_begin=1 --read_src_end=1 \
    --read_warmup_queries=0 --read_queries=1 --rpc_timeout_ms=60000
)
latest_edges=$(sed -n 's/.*returned_edges=\([0-9][0-9]*\).*/\1/p' \
  <<< "$latest_read")
[[ "$latest_edges" -eq "$edge_count" ]]

"$client" --operation=seal --nodes="$nodes" --rpc_timeout_ms=60000
cluster_sealed=true

echo "[RESULT] distributed online read/write smoke status=PASS" \
  "live_edges=$live_edges snapshot_edges=$snapshot_edges_after" \
  "final_edges=$latest_edges"
