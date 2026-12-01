#pragma once

#include <atomic>
#include <cstdint>
#include <cstdlib>
#include <new>
#include "core/types.h"

namespace lsmgraph
{

// Lock-free FileId_t -> T* lookup for the read path. File ids come from one
// monotonically increasing counter, so a two-level radix array indexed by fid
// stays dense. Readers do two acquire loads and never write shared memory, so
// unlike tbb::concurrent_hash_map::find they do not bounce a bucket lock's
// cache line between threads that read the same hot file.
//
// Writers (set/exchange) must be serialized by the owner. Pointer lifetime is
// the owner's business too: a reader may still use a pointer after another
// thread exchanged it out, exactly as with the accessor that was released
// before the caller used the pointer.
template <typename T>
class FidTable {
public:
  FidTable() {
    chunks_ = static_cast<std::atomic<Slot*>*>(
        std::calloc(kNumChunks, sizeof(std::atomic<Slot*>)));
    if (chunks_ == nullptr) throw std::bad_alloc();
  }

  FidTable(const FidTable&) = delete;
  FidTable& operator=(const FidTable&) = delete;

  ~FidTable() {
    for (uint32_t c = 0; c < chunk_end_.load(std::memory_order_relaxed); ++c) {
      delete[] chunks_[c].load(std::memory_order_relaxed);
    }
    std::free(chunks_);
  }

  T* get(FileId_t fid) const {
    const Slot* chunk = chunks_[fid >> kChunkBits].load(std::memory_order_acquire);
    if (chunk == nullptr) return nullptr;
    return chunk[fid & kChunkMask].load(std::memory_order_acquire);
  }

  // Writer only. Returns the previous pointer.
  T* exchange(FileId_t fid, T* value) {
    const uint32_t c = fid >> kChunkBits;
    Slot* chunk = chunks_[c].load(std::memory_order_relaxed);
    if (chunk == nullptr) {
      if (value == nullptr) return nullptr;
      chunk = new Slot[kChunkSize];
      for (uint32_t i = 0; i < kChunkSize; ++i) {
        chunk[i].store(nullptr, std::memory_order_relaxed);
      }
      chunks_[c].store(chunk, std::memory_order_release);
      if (c >= chunk_end_.load(std::memory_order_relaxed)) {
        chunk_end_.store(c + 1, std::memory_order_relaxed);
      }
    }
    T* old = chunk[fid & kChunkMask].exchange(value, std::memory_order_acq_rel);
    count_ += (old == nullptr) - (value == nullptr);
    return old;
  }

  // Writer only (or with writers excluded): visit every non-null entry.
  template <typename Fn>
  void for_each(Fn&& fn) const {
    const uint32_t end = chunk_end_.load(std::memory_order_relaxed);
    for (uint32_t c = 0; c < end; ++c) {
      const Slot* chunk = chunks_[c].load(std::memory_order_acquire);
      if (chunk == nullptr) continue;
      for (uint32_t i = 0; i < kChunkSize; ++i) {
        T* value = chunk[i].load(std::memory_order_acquire);
        if (value != nullptr) fn(static_cast<FileId_t>((c << kChunkBits) | i), value);
      }
    }
  }

  // Writer only.
  size_t size() const { return count_; }

private:
  using Slot = std::atomic<T*>;
  static constexpr uint32_t kChunkBits = 12;
  static constexpr uint32_t kChunkSize = 1u << kChunkBits;
  static constexpr uint32_t kChunkMask = kChunkSize - 1;
  // 2^20 top-level slots (8 MiB of virtual memory, touched only as fids grow).
  static constexpr uint32_t kNumChunks = 1u << (32 - kChunkBits);

  std::atomic<Slot*>* chunks_ = nullptr;
  std::atomic<uint32_t> chunk_end_{0};
  size_t count_ = 0;
};

} // namespace lsmgraph
