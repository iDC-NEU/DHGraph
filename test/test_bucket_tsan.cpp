// TSAN stress for the bucket write path.
//
// Exercises exactly the code that intermittently SIGSEGV'd in the it-2004
// write phase (Bucket::PutEdge -> NewEdgeSL::put_edge -> SkipList::put_edge):
// several writer threads first-touch the same bucket simultaneously (the
// lazy-arena creation), while a background flusher swaps full buffers.
//
// Before the atomic arena fix (EnsureArena CAS), this reproduces the
// data race on Bucket::edge_arena_ (a later assignment deleted the first
// thread's arena while vertex_adjs_ still referenced its slots). After the
// fix it must run clean under ThreadSanitizer.
//
// Build (on the Linux host, no -ltcmalloc):
//   cmake -DCMAKE_CXX_FLAGS="-fsanitize=thread -g -O1 -pthread -lgflags \
//                            -fopenmp -fno-omit-frame-pointer" \
//         -DCMAKE_EXE_LINKER_FLAGS="-fsanitize=thread" ..
//   make -j$(nproc) test_bucket_tsan
// Run:
//   ./test_bucket_tsan --thread_num=8 --bucket_buffer_capacity=1024

#include <atomic>
#include <cstdint>
#include <cstdlib>
#include <iostream>
#include <string>
#include <thread>
#include <vector>
#include <sys/stat.h>

#include <gflags/gflags.h>

#include "core/bucket.h"
#include "core/cache/SSTDataManager.h"
#include "core/flags.h"

namespace lsmgraph {

namespace {

constexpr VertexId_t kVertexMax = 1u << 20;  // 1M vertices
constexpr int kBucketCount = 8;
constexpr int kEdgesPerWriter = 200000;
constexpr VertexId_t kFirstTouchEdges = 2048;  // all in bucket 0
constexpr int kSrcPool = 4096;  // per-writer src pool (reused after first touch)

}  // namespace

}  // namespace lsmgraph

int main(int argc, char** argv) {
  google::ParseCommandLineFlags(&argc, &argv, true);
  const int writer_num =
      FLAGS_thread_num > 0 ? static_cast<int>(FLAGS_thread_num) : 8;

  // One futex per vertex, shared by all buckets (mirrors LSMStore::open).
  const size_t max_src =
      static_cast<size_t>(writer_num) * lsmgraph::kEdgesPerWriter;
  auto* futexes = new livegraph::Futex[max_src + 1];
  const lsmgraph::VertexId_t span =
      lsmgraph::kVertexMax / lsmgraph::kBucketCount;

  const std::string dir = "/tmp/bucket_tsan_db";
  mkdir(dir.c_str(), 0755);
  // Bucket flushes register their SSTs through SSTDataManager, which re-opens
  // them via eFileName()/pFileName() = FLAGS_db_path + "/<fid>.sst". Point
  // db_path at the same directory so the mmap-backed registration succeeds.
  FLAGS_db_path = dir;

  std::vector<lsmgraph::Bucket*> buckets;
  buckets.reserve(lsmgraph::kBucketCount);
  for (int bi = 0; bi < lsmgraph::kBucketCount; ++bi) {
    buckets.push_back(new lsmgraph::Bucket(
        static_cast<lsmgraph::VertexId_t>(bi * span),
        static_cast<lsmgraph::VertexId_t>((bi + 1) * span), futexes));
  }

  lsmgraph::SSTDataManager sst_mgr;
  uint64_t current_time = 1000;

  auto route = [&](lsmgraph::VertexId_t dst) -> lsmgraph::Bucket* {
    int bi = static_cast<int>(dst / span);
    if (bi >= lsmgraph::kBucketCount) bi = lsmgraph::kBucketCount - 1;
    return buckets[bi];
  };

  // Start all writers at the same instant so several threads first-touch the
  // same bucket together (this is the lazy-arena creation race window).
  std::atomic<bool> go{false};
  std::atomic<bool> running{true};

  std::vector<std::thread> writers;
  for (int t = 0; t < writer_num; ++t) {
    writers.emplace_back([&, t]() {
      while (!go.load(std::memory_order_acquire)) {
        std::this_thread::yield();
      }
      for (int i = 0; i < lsmgraph::kEdgesPerWriter; ++i) {
        // Every writer's first kFirstTouchEdges edges land in bucket 0 with
        // fresh srcs -> concurrent slow-path arena allocation; afterwards the
        // traffic spreads across all buckets and flushes kick in.
        const lsmgraph::VertexId_t dst =
            i < static_cast<int>(lsmgraph::kFirstTouchEdges)
                ? static_cast<lsmgraph::VertexId_t>(i % span)
                : static_cast<lsmgraph::VertexId_t>(
                      (static_cast<uint32_t>(i) * 7919u +
                       static_cast<uint32_t>(t) * 104729u) %
                      lsmgraph::kVertexMax);
        // First kFirstTouchEdges use fresh srcs (concurrent first-touch of
        // bucket 0); afterwards each writer reuses a small src pool so most
        // puts take the fast path, like the real large-vertex workload.
        const lsmgraph::VertexId_t src =
            static_cast<lsmgraph::VertexId_t>(
                static_cast<size_t>(t) * 65536 +
                (i % lsmgraph::kSrcPool));
        lsmgraph::Bucket* b = route(dst);
        b->PutEdge(src, dst,
                   std::to_string((src + dst) % 64),
                   static_cast<lsmgraph::SequenceNumber_t>(i), false);
      }
    });
  }

  // Background flusher mirrors BucketManager's auto-flush (swap the full
  // buffer, recycle the arena, then write the SST outside the lock).
  std::thread flusher([&]() {
    while (running.load(std::memory_order_acquire)) {
      bool flushed = false;
      for (auto* b : buckets) {
        if (b->NeedFlush() && !b->IsSwapping()) {
          b->Flush(dir, current_time, nullptr, sst_mgr);
          flushed = true;
        }
      }
      if (!flushed) {
        std::this_thread::yield();
      }
    }
  });

  go.store(true, std::memory_order_release);
  for (auto& w : writers) w.join();
  running.store(false, std::memory_order_release);
  flusher.join();

  for (auto* b : buckets) {
    delete b;
  }
  delete[] futexes;
  std::cout << "test_bucket_tsan finished." << std::endl;
  return 0;
}
