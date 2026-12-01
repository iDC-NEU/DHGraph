#!/usr/bin/env bash
set -euo pipefail

# Work19 extreme-power-law experiment:
#   A: --large_vertex=1000  (large vertices use the bucket path)
#   B: --large_vertex=0     (pure LSM control; do not use a huge threshold)
#
# The default input is it-2004-large-only.b.  It exercises exactly the 1000
# injected million-degree vertices and keeps the GraphData vector within the
# memory budget of the 34G machine.  Set DATASET_MODE=full only on a machine
# with enough RAM for the original graph plus the extra 16 GB of edges.

ACTION="${1:-ab}"
ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"

DATA_DIR="${DATA_DIR:-/Neu/Datasets/It-2004}"
SRC="${SRC:-${DATA_DIR}/it-2004.txt.b}"
BUILD_DIR="${BUILD_DIR:-${ROOT_DIR}/build}"
DB_ROOT="${DB_ROOT:-/data/lsmgraph_data/it-2004-1000x1m}"
LOG_DIR="${LOG_DIR:-${ROOT_DIR}/logs/it-2004-1000x1m}"
DATASET_MODE="${DATASET_MODE:-large-only}"  # large-only | full
THREAD_NUM="${THREAD_NUM:-16}"
READ_P="${READ_P:-10000}"
ALG_APP="${ALG_APP:-bfs,sssp,khop}"
MAX_SUBCOMPACTIONS="${MAX_SUBCOMPACTIONS:-4}"
MEMTABLE_NUM="${MEMTABLE_NUM:-3}"
RUN_TAG="${RUN_TAG:-$(date +%Y%m%d-%H%M%S)}"

die() {
  echo "ERROR: $*" >&2
  exit 1
}

meta_value() {
  local key="$1"
  awk -F= -v key="$key" '$1 == key { print $2; exit }' "$META_FILE"
}

prepare() {
  [[ -f "$SRC" ]] || die "source dataset not found: $SRC"
  if [[ "${FORCE_INJECT:-0}" == "1" ]]; then
    python3 "$ROOT_DIR/dataset/inject_it2004_1000x1m.py" \
      --src "$SRC" \
      --out-dir "$DATA_DIR" \
      --force
  else
    python3 "$ROOT_DIR/dataset/inject_it2004_1000x1m.py" \
      --src "$SRC" \
      --out-dir "$DATA_DIR"
  fi
}

build() {
  cmake -S "$ROOT_DIR" -B "$BUILD_DIR" -DCMAKE_BUILD_TYPE=Release
  cmake --build "$BUILD_DIR" --target test_read_write -j"${BUILD_JOBS:-8}"
}

configure_dataset() {
  case "$DATASET_MODE" in
    large-only)
      DATASET_FILE="$DATA_DIR/it-2004-large-only.b"
      META_FILE="$DATA_DIR/it-2004-large-only.meta"
      ;;
    full)
      DATASET_FILE="$DATA_DIR/it-2004-inj.b"
      META_FILE="$DATA_DIR/it-2004-inj.meta"
      ;;
    *)
      die "DATASET_MODE must be large-only or full"
      ;;
  esac
  [[ -f "$DATASET_FILE" ]] || die "injected dataset not found: $DATASET_FILE (run: $0 prepare)"
  [[ -f "$META_FILE" ]] || die "metadata not found: $META_FILE (run: $0 prepare)"
  LARGE_SRC_BEGIN="$(meta_value synthetic_src_begin)"
  LARGE_SRC_END="$(meta_value synthetic_src_end)"
  [[ "$LARGE_SRC_BEGIN" =~ ^[0-9]+$ && "$LARGE_SRC_END" =~ ^[0-9]+$ ]] \
    || die "invalid synthetic source range in $META_FILE"
}

run_case() {
  local case_name="$1"
  local large_vertex="$2"
  local case_root="$DB_ROOT/$RUN_TAG/$case_name"
  local db_path="$case_root/db"
  local mmap_path="$case_root/block.mmap"
  local log_file="$LOG_DIR/${RUN_TAG}_${case_name}.log"
  local exe="$BUILD_DIR/test_read_write"

  [[ -x "$exe" ]] || die "executable not found: $exe (run: $0 build)"
  [[ ! -e "$case_root" ]] || die "case path already exists: $case_root; choose another RUN_TAG"
  mkdir -p "$case_root" "$LOG_DIR"

  local -a args=(
    "-dataset_name=it-2004"
    "-large_vertex=$large_vertex"
    "-alg_app=$ALG_APP"
    "-max_subcompactions=$MAX_SUBCOMPACTIONS"
    "-thread_num=$THREAD_NUM"
    "-shuffle_edge=true"
    "-dataset_path=$DATASET_FILE"
    "-memtable_num=$MEMTABLE_NUM"
    "-db_path=$db_path"
    "-mmap_path=$mmap_path"
    "-support_mulversion=1"
    "-test_times=1"
    "-read_p=$READ_P"
    "-del_rate=0"
    "-reserve_node=0"
    "-khop=1"
    "-khop_num=1000"
    "-ppr_threshold=0.001"
    "-ppr_maxstep=50"
    "-source=0"
    "-multi_level_merge_degree=5"
    "-LOAD_OLD_DATA=0"
    "-OPEN_SSTDATA_CACHE=true"
    "-open_rw_concurrent=0"
    "-migrate_large_vertex=true"
    "-bucket_only_read=true"
    "-release_write_memory=true"
    "-release_sst_pages_interval_ms=0"
    "-immediate_promotion=true"
    "-read_src_filter=true"
    "-read_src_begin=$LARGE_SRC_BEGIN"
    "-read_src_end=$LARGE_SRC_END"
  )

  {
    echo "# work19 it-2004 1000x1M case=$case_name"
    echo "# dataset=$DATASET_FILE"
    echo "# synthetic_src_range=$LARGE_SRC_BEGIN..$LARGE_SRC_END"
    printf 'exec %q' "$exe"
    printf ' %q' "${args[@]}"
    echo
    echo "# log=$log_file"
  } | tee "$log_file"

  /usr/bin/time -v -p "$exe" "${args[@]}" 2>&1 | tee -a "$log_file"
}

case "$ACTION" in
  prepare)
    prepare
    ;;
  build)
    build
    ;;
  a)
    configure_dataset
    run_case a 1000
    ;;
  b)
    configure_dataset
    run_case b 0
    ;;
  ab)
    configure_dataset
    build
    run_case a 1000
    run_case b 0
    ;;
  *)
    cat >&2 <<'USAGE'
Usage: run_it2004_1000x1m.sh {prepare|build|a|b|ab}

Environment overrides:
  DATA_DIR, SRC, BUILD_DIR, DB_ROOT, LOG_DIR, DATASET_MODE=large-only|full
  THREAD_NUM, READ_P, ALG_APP, RUN_TAG, BUILD_JOBS, FORCE_INJECT=1
USAGE
    exit 2
    ;;
esac
