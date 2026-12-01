#!/usr/bin/env bash
# ThreadSanitizer build + stress for the bucket write path.
#
# The project's CMakeLists.txt hard-sets CMAKE_CXX_FLAGS to include
# -ltcmalloc, which is incompatible with TSAN. This script builds in a
# temporary TSAN configuration (backup/restore of CMakeLists.txt) and runs
# the small bucket stress. It also builds test_read_write so the full
# it-2004 run can be attempted afterwards.
#
# Usage (on the Linux host, from the repo root, e.g. /Neu/Lsmg-for-Large-Vertex):
#   bash run_tsan_bucket.sh
#
# For the full workload under TSAN, keep in mind TSAN shadow memory roughly
# doubles RSS: run WITHOUT the 34G MemoryMax cgroup, or use a smaller dataset
# (the stress binary below already exercises the racy path in seconds).
set -euo pipefail
cd "$(dirname "$0")"

TSAN_CXX_FLAGS="${TSAN_CXX_FLAGS:--fsanitize=thread -g -O1 -pthread -lgflags -fopenmp -fno-omit-frame-pointer}"
BUILD_DIR="${BUILD_DIR:-build-tsan}"

# CMakeLists.txt hard-codes CMAKE_CXX_FLAGS (a plain set() shadows any -D
# cache value), so edit the file for this build and restore it on exit.
cp CMakeLists.txt CMakeLists.txt.tsan-backup
trap 'mv -f CMakeLists.txt.tsan-backup CMakeLists.txt' EXIT

sed -i 's|^set (CMAKE_CXX_FLAGS .*|set (CMAKE_CXX_FLAGS "'"${TSAN_CXX_FLAGS}"'")|' CMakeLists.txt
sed -i 's|^set (CMAKE_CXX_FLAGS_RELEASE .*|set (CMAKE_CXX_FLAGS_RELEASE "-O1 -g -fsanitize=thread")|' CMakeLists.txt
sed -i 's|^set (CMAKE_EXE_LINKER_FLAGS .*|set (CMAKE_EXE_LINKER_FLAGS "${CMAKE_EXE_LINKER_FLAGS} ${OpenMP_EXE_LINKER_FLAGS} -fsanitize=thread")|' CMakeLists.txt

cmake -S . -B "$BUILD_DIR"
cmake --build "$BUILD_DIR" -j"$(nproc)" --target test_bucket_tsan test_read_write

# Capture every report (halt_on_error=0 prints all races with both stacks).
export TSAN_OPTIONS="${TSAN_OPTIONS:-halt_on_error=0 second_deadlock_stack=1}"
echo "== running bucket TSAN stress =="
"$BUILD_DIR/test_bucket_tsan" --thread_num=8 --bucket_buffer_capacity=1024
echo "== bucket TSAN stress done (any 'WARNING: ThreadSanitizer: data race' above is a real race) =="

# Optional full-workload attempt (only if the host has headroom without the
# cgroup limit):
#   sudo ./build-tsan/test_read_write \
#     --dataset_name=it-2004 --thread_num=16 \
#     --dataset_path=/Neu/Datasets/It-2004/it-2004.txt.b \
#     --read_p=10000 --mmap_path=/mnt/c/block.mmap --db_path=/mnt/c/Db \
#     --alg_app=bfs,sssp,khop --khop=1 --large_vertex=1000 \
#     --max_subcompactions=4 --memtable_num=3 --reserve_node=0 \
#     --l0_compact_threshold=0 \
#     --release_write_memory=true --immediate_promotion=true \
#     --release_sst_pages_interval_ms=0 \
#     2>&1 | tee tsan_full.log
