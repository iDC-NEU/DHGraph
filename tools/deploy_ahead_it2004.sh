#!/usr/bin/env bash
# Deploys the ahead-trigger test on an initialized server.
# Requirements: docs/measurement/ahead_it2004_20261106.md
#
#   PACKAGE=<sssp-comparison-20261103> DATASET=<it-2004.txt.b> WORK=<run dir> \
#       sudo -E tools/deploy_ahead_it2004.sh all
#
# Run it as root inside tmux, from the checkout of zjh-SVdemo-8. Steps:
#   check     checks only; changes nothing
#   prepare   freezes the commit, builds the trees, runs CTest
#   run       runs Noa twice; resumable, a failed run stops the matrix
#   report    writes summary.md and ahead_report.md, then packs the results
#   all       check, prepare (if not prepared yet), run, report
#
# Optional settings:
#   AFTER_CASE      shell command given each finished run's directory
#   CONFIGS=Noa     configurations, e.g. D,Noa if the instance differs from the baseline
#   REPEATS=2       runs per configuration
#   TIMEOUT=7200    seconds per run
#   LOCK            benchmark lock, default /mnt/lsmg/.benchmark.lock
#   DATASET_SHA256  only to try the script on another input
#   MIN_RAM_GIB=34  only to try the script on a smaller machine
#   RETRY_FAILED=1  rerun a failed run; only when the user decided to
set -euo pipefail

CONFIGS=${CONFIGS:-Noa}
MEMORY_MAX=34G
TIMELINE_MS=30000
AHEAD_COMMIT=e6f9e35
REPEATS=${REPEATS:-2}
TIMEOUT=${TIMEOUT:-7200}
LOCK=${LOCK:-/mnt/lsmg/.benchmark.lock}
SORTED_IT2004=08db3316247a758fe90efb0870b5fbbc13008e9ebad8e6cfe8b1ca9162402d9d
DATASET_SHA256=${DATASET_SHA256:-$SORTED_IT2004}
MIN_RAM_GIB=${MIN_RAM_GIB:-34}

: "${PACKAGE:?set PACKAGE to the sssp-comparison-20261103 directory}"
: "${DATASET:?set DATASET to the sorted it-2004.txt.b}"
: "${WORK:?set WORK to the run directory}"

cd "$(dirname "$0")/.."

log() { printf '%s %s\n' "$(date +%T)" "$*"; }
die() { printf 'stop: %s\n' "$*" >&2; exit 1; }

check() {
  [ "$(id -u)" = 0 ] || die "run as root (systemd-run and drop_caches need it)"
  command -v systemd-run >/dev/null || die "systemd-run is missing"
  command -v python3 >/dev/null || die "python3 is missing"
  [ -d "$PACKAGE" ] || die "PACKAGE not found: $PACKAGE"
  [ -f "$DATASET" ] || die "DATASET not found: $DATASET"
  git merge-base --is-ancestor "$AHEAD_COMMIT" HEAD ||
    die "this checkout does not contain $AHEAD_COMMIT; check out zjh-SVdemo-8"
  [ -z "$(git status --porcelain --untracked-files=no)" ] ||
    die "tracked files changed; report them, do not commit or revert them"
  if pgrep -x test_read_write >/dev/null; then die "another test_read_write is running"; fi
  [ "$(nproc)" -ge 16 ] || die "need 16 CPUs, have $(nproc)"
  local mem_gb free_gb
  mem_gb=$(awk '/MemTotal/ {print int($2 / 1048576)}' /proc/meminfo)
  [ "$mem_gb" -ge "$MIN_RAM_GIB" ] || die "need at least $MIN_RAM_GIB GiB of RAM, have $mem_gb"
  mkdir -p "$WORK"
  free_gb=$(df -BG --output=avail "$WORK" | tail -1 | tr -dc 0-9)
  [ "$free_gb" -ge 80 ] || die "need 80 GB free under WORK, have $free_gb"
  log "check passed: $(git rev-parse --short HEAD), ${mem_gb} GiB RAM, ${free_gb} GB free in $WORK"
}

prepare() {
  python3 tools/ablation_run.py prepare --package "$PACKAGE" --dataset "$DATASET" \
      --dataset-sha256 "$DATASET_SHA256" --work "$WORK" --lock "$LOCK"
}

run() {
  local extra=()
  [ -n "${AFTER_CASE:-}" ] && extra+=(--after-case "$AFTER_CASE")
  [ -n "${RETRY_FAILED:-}" ] && extra+=(--retry-failed)
  python3 tools/ablation_run.py run --work "$WORK" --configs "$CONFIGS" --repeats "$REPEATS" \
      --memory-max "$MEMORY_MAX" --timeline-ms "$TIMELINE_MS" --timeout "$TIMEOUT" \
      --lock "$LOCK" "${extra[@]}"
}

report() {
  python3 tools/ablation_run.py summarize "$WORK" > /dev/null || log "summary has gate errors"
  python3 tools/ahead_report.py "$WORK" > /dev/null
  # Everything but the stores. Built next to WORK: an archive growing inside
  # the directory it reads makes tar fail with "file changed as we read it".
  local archive="$WORK.results.tar.gz"
  rm -f "$WORK/ahead-results.tar.gz"
  tar -C "$WORK" --exclude='./*/store' --exclude='./src' --exclude='./build' -czf "$archive" .
  mv "$archive" "$WORK/ahead-results.tar.gz"
  log "results: $WORK/ahead_report.md, $WORK/summary.md, $WORK/ahead-results.tar.gz"
}

case "${1:-}" in
  check) check ;;
  prepare) check; prepare ;;
  run) check; run ;;
  report) report ;;
  all)
    check
    [ -f "$WORK/env.json" ] || prepare
    run
    report
    ;;
  *) sed -n 2,23p "$0"; exit 2 ;;
esac
