#!/usr/bin/env bash
set -euo pipefail

repo_root=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
data_root="$repo_root/cluster_data"
skip_seal=false
verbose=false
data_root_set=false

while [[ $# -gt 0 ]]; do
  case "$1" in
    --skip-seal) skip_seal=true; shift ;;
    --verbose) verbose=true; shift ;;
    -h|--help)
      echo "Usage: $0 [--skip-seal] [--verbose] [DATA_ROOT]"
      exit 0
      ;;
    *)
      if [[ "$data_root_set" == true ]]; then
        echo "Only one DATA_ROOT may be specified." >&2
        exit 2
      fi
      data_root="$1"
      data_root_set=true
      shift
      ;;
  esac
done
pid_file="$data_root/.cluster/pids"
nodes_file="$data_root/.cluster/nodes"
client_file="$data_root/.cluster/client"

if [[ ! -s "$pid_file" ]]; then
  echo "[CLUSTER] status=STOPPED nodes=0 data_root=$data_root"
  exit 0
fi

mapfile -t pids < "$pid_file"

if [[ "$skip_seal" != true && -s "$nodes_file" && -s "$client_file" ]]; then
  client=$(<"$client_file")
  nodes_csv=$(paste -sd, "$nodes_file")
  if [[ -x "$client" ]]; then
    if [[ "$verbose" == true ]]; then
      echo "[DETAIL][CLUSTER] sealing before shutdown"
    fi
    "$client" --operation=seal --nodes="$nodes_csv" \
      --rpc_timeout_ms=600000 || \
      echo "warning: cluster seal failed; inspect node logs" >&2
  fi
fi

for pid in "${pids[@]}"; do
  if kill -0 "$pid" 2>/dev/null; then
    kill -TERM "$pid"
  fi
done

for pid in "${pids[@]}"; do
  for _ in $(seq 1 60); do
    if ! kill -0 "$pid" 2>/dev/null; then
      break
    fi
    sleep 0.5
  done
done

rm -f "$pid_file"
echo "[CLUSTER] status=STOPPED nodes=${#pids[@]} data_root=$data_root"
