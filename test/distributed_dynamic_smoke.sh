#!/usr/bin/env bash
set -euo pipefail

repo_root=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
build_dir="${1:-$repo_root/build-cluster}"
data_root="${2:-$repo_root/cluster_data_dynamic_smoke}"
client="$build_dir/distributed/lsmg_cluster_client"
nodes="127.0.0.1:50051,127.0.0.1:50052,127.0.0.1:50053"
binary_input="$data_root/dynamic.e.b"
cluster_sealed=false

cleanup() {
  if [[ "$cluster_sealed" == true ]]; then
    "$repo_root/scripts/cluster/stop_local_cluster.sh" --skip-seal "$data_root" || true
  else
    "$repo_root/scripts/cluster/stop_local_cluster.sh" "$data_root" || true
  fi
}
trap cleanup EXIT

"$repo_root/scripts/cluster/start_local_cluster.sh" \
  --nodes 3 --build-dir "$build_dir" --data-root "$data_root" \
  --max-vertex-num 100 --clean

health_output=$(
  "$client" --operation=health --nodes="$nodes" --verbose
)
echo "$health_output"
grep -q "node=0 address=127.0.0.1:50051" <<< "$health_output"
grep -q "node=1 address=127.0.0.1:50052" <<< "$health_output"
grep -q "node=2 address=127.0.0.1:50053" <<< "$health_output"
if "$client" --operation=health \
    --nodes="127.0.0.1:50052,127.0.0.1:50051,127.0.0.1:50053" \
    >/dev/null 2>&1; then
  echo "health unexpectedly accepted endpoints in the wrong node-id order" >&2
  exit 1
fi

python3 - "$binary_input" <<'PY'
import struct
import sys

# Vertices 1, 20, and 30 each have three home edges, then promote on their
# fourth edge.  With one migration worker, this also exercises reaping the
# bounded running set and starting queued migrations.  Vertex 3 remains NORMAL.
edges = [
    (1, 2), (20, 21), (30, 31),
    (1, 3), (20, 22), (30, 32), (3, 10),
    (1, 4), (20, 23), (30, 33),
    (1, 5), (20, 24), (30, 34),
    (1, 6), (20, 25), (30, 35), (3, 11),
    (1, 7), (20, 26), (30, 36),
    (1, 8), (20, 27), (30, 37),
    (1, 9), (20, 28), (30, 38),
]
with open(sys.argv[1], "wb") as out:
    for edge in edges:
        out.write(struct.pack("=QQ", *edge))
PY

load_output=$(
  "$client" --operation=load --nodes="$nodes" \
    --input="$binary_input" --input_format=binary --batch_size=2 \
    --placement=dynamic --promotion_threshold=4 --virtual_shard_count=8 \
    --min_subring_nodes=3 --max_subring_nodes=3 \
    --migration_batch_size=1 --max_migration_workers=1 \
    --rpc_timeout_ms=60000
)
echo "$load_output"
grep -q "degree_prescan=no" <<< "$load_output"
grep -q "\[MIGRATION\] status=PASS promoted_vertices=3" <<< "$load_output"
grep -q "min_members_per_vertex=3 max_members_per_vertex=3" <<< "$load_output"
grep -Eq "buffered_delta_edges=[1-9][0-9]*" <<< "$load_output"
grep -q "logical_sum=26 input_edges=26" <<< "$load_output"

query_one=$(
  "$client" --operation=query --nodes="$nodes" --query_vertex=1
)
echo "$query_one"
grep -Eq "state=SPLIT placement_epoch=[1-9][0-9]* virtual_shards=8.*neighbor_count=8" \
  <<< "$query_one"
neighbors_one=$(awk -F '\t' '$1 == "1" {print $2}' <<< "$query_one" | paste -sd,)
[[ "$neighbors_one" == "2,3,4,5,6,7,8,9" ]]
[[ $(awk -F '\t' '$1 == "1" && $3 == "0" {n++} END {print n+0}' \
  <<< "$query_one") -eq 8 ]]

for vertex in 20 30; do
  query_split=$(
    "$client" --operation=query --nodes="$nodes" --query_vertex="$vertex"
  )
  echo "$query_split"
  grep -Eq "state=SPLIT placement_epoch=[1-9][0-9]* virtual_shards=8.*neighbor_count=8" \
    <<< "$query_split"
  [[ $(awk -F '\t' -v src="$vertex" \
    '$1 == src && $3 == "0" {n++} END {print n+0}' \
    <<< "$query_split") -eq 8 ]]
done

query_normal=$(
  "$client" --operation=query --nodes="$nodes" --query_vertex=3
)
echo "$query_normal"
grep -q "state=NORMAL.*neighbor_count=2" <<< "$query_normal"

stats=$(
  "$client" --operation=stats --nodes="$nodes"
)
echo "$stats"
grep -q "migration_delta_edges=" <<< "$stats"
grep -Eq "virtual_shards=[1-9][0-9]*" <<< "$stats"
grep -q "split_vertex_registrations=9" <<< "$stats"

checkpoint_output=$(
  "$client" --operation=checkpoint --nodes="$nodes" --rpc_timeout_ms=60000
)
echo "$checkpoint_output"
grep -q "\[CHECKPOINT\] status=PASS snapshot_sequences=" \
  <<< "$checkpoint_output"
snapshot_sequences=$(sed -n \
  's/^\[CHECKPOINT\] status=PASS snapshot_sequences=\([^ ]*\).*/\1/p' \
  <<< "$checkpoint_output")
snapshot_placement_epoch=$(sed -n \
  's/.* placement_epoch=\([0-9][0-9]*\)$/\1/p' \
  <<< "$checkpoint_output")
[[ -n "$snapshot_sequences" ]]

batch_query=$(
  "$client" --operation=batch_query --nodes="$nodes" \
    --query_vertices=1,3 --snapshot_sequences="$snapshot_sequences" \
    --snapshot_placement_epoch="$snapshot_placement_epoch" \
    --rpc_timeout_ms=60000
)
echo "$batch_query"
grep -q "\[BATCH_QUERY\] vertex=1 neighbor_count=8" <<< "$batch_query"
grep -q "\[BATCH_QUERY\] vertex=3 neighbor_count=2" <<< "$batch_query"

"$client" --operation=seal --nodes="$nodes" --rpc_timeout_ms=60000
cluster_sealed=true
sealed_query=$(
  "$client" --operation=query --nodes="$nodes" --query_vertex=1
)
echo "$sealed_query"
grep -q "neighbor_count=8" <<< "$sealed_query"
[[ $(awk -F '\t' '$1 == "1" && $3 == "0" {n++} END {print n+0}' \
  <<< "$sealed_query") -eq 8 ]]

echo "[RESULT] distributed dynamic migration smoke status=PASS"
