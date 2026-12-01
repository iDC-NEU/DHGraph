#!/usr/bin/env bash
set -euo pipefail

repo_root=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
build_dir="$repo_root/build-cluster"
grape_build_dir="$repo_root/build/libgrape-lite"
grape_prefix="$repo_root/build/deps/libgrape-lite"
jobs=$(nproc)
clean_first=false

usage() {
  cat <<'EOF'
Usage: ./scripts/build_distributed.sh [options]

Options:
  --jobs N              Parallel build jobs (default: nproc)
  --build-dir DIR       Cluster build directory (default: build-cluster)
  --grape-prefix DIR    libgrape-lite install prefix
  --clean-first         Clean configured targets before rebuilding
  -h, --help            Show this help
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
    --jobs=*) jobs="${1#*=}"; shift ;;
    --jobs) require_value "$@"; jobs="$2"; shift 2 ;;
    --build-dir=*) build_dir="${1#*=}"; shift ;;
    --build-dir) require_value "$@"; build_dir="$2"; shift 2 ;;
    --grape-prefix=*) grape_prefix="${1#*=}"; shift ;;
    --grape-prefix) require_value "$@"; grape_prefix="$2"; shift 2 ;;
    --clean-first) clean_first=true; shift ;;
    -h|--help) usage; exit 0 ;;
    *) echo "Unknown option: $1" >&2; usage >&2; exit 2 ;;
  esac
done

if ! [[ "$jobs" =~ ^[1-9][0-9]*$ ]]; then
  echo "--jobs must be a positive integer" >&2
  exit 2
fi

grape_config="$grape_prefix/lib/cmake/libgrapelite/libgrapelite-config.cmake"
if [[ ! -f "$grape_config" ]]; then
  echo "[BUILD] building libgrape-lite"
  "$repo_root/scripts/build_libgrape.sh" \
    "$grape_build_dir" "$grape_prefix" "$jobs"
fi

echo "[BUILD] configuring distributed storage and MPI applications"
cmake -S "$repo_root" -B "$build_dir" \
  -DCMAKE_BUILD_TYPE=Release \
  -DLSMG_ENABLE_DISTRIBUTED=ON \
  -DLSMG_ENABLE_GRAPE=ON \
  -DCMAKE_PREFIX_PATH="$grape_prefix"

build_args=(--build "$build_dir" -j"$jobs")
if [[ "$clean_first" == true ]]; then
  build_args+=(--clean-first)
fi
build_args+=(--target
  lsmg_storage_server
  lsmg_cluster_client
  lsmg_placement_test
  test_online_checkpoint
  test_snapshot_visibility
  lsmg_grape_smoke
  lsmg_grape_bfs
  lsmg_grape_apps)
cmake "${build_args[@]}"

for binary in \
  "$build_dir/distributed/lsmg_storage_server" \
  "$build_dir/distributed/lsmg_cluster_client" \
  "$build_dir/distributed/lsmg_placement_test" \
  "$build_dir/test_online_checkpoint" \
  "$build_dir/test_snapshot_visibility" \
  "$build_dir/lsmg_grape_smoke" \
  "$build_dir/distributed/lsmg_grape_bfs" \
  "$build_dir/distributed/lsmg_grape_apps"; do
  if [[ ! -x "$binary" ]]; then
    echo "[BUILD] status=FAIL missing=$binary" >&2
    exit 1
  fi
done

"$build_dir/distributed/lsmg_placement_test"
echo "[TEST] placement router status=PASS"

echo "[BUILD] status=PASS build_dir=$build_dir jobs=$jobs"
