/*
Copyright (c) 2023 The LSMGraph Authors, Northeastern University

   Licensed under the Apache License, Version 2.0 (the "License");
   you may not use this file except in compliance with the License.
   You may obtain a copy of the License at

       http://www.apache.org/licenses/LICENSE-2.0

   Unless required by applicable law or agreed to in writing, software
   distributed under the License is distributed on an "AS IS" BASIS,
   WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
   See the License for the specific language governing permissions and
   limitations under the License.
*/
#ifndef ARENA_H
#define ARENA_H

#include <cstddef>
#include <memory>
#include <vector>
#include <cassert>
#include <atomic>
#include <iostream>
#include "core/flags.h"

using order_t = uint8_t;

namespace lsmgraph {

/**
 * Space management and allocation for objects of type T.
 * Note that the maximum demand needs to be estimated in advance, and the
 * capacity cannot be expanded.
 * Elements allocated via GetAnElement() are counted (free_prt_ advances);
 * elements handed out via GetAnElementById() are not counted, so FreeSize()
 * must not be used after GetAnElementById().
 */

template <typename T>
class Arena {
public:
    Arena() = delete;

    Arena(size_t node_num)
        : node_num_{node_num}, free_prt_(0), nodelist_(node_num) {
        std::cout << "node_num=" << node_num << std::endl;
    }

    // Lock-free allocation: CAS on free_prt_ so concurrent callers never
    // overshoot the capacity. Returns nullptr when the arena is full (the
    // caller retries after a flush swap) instead of aborting, so the external
    // slot_mu_ that used to guard this path is no longer needed.
    T* GetAnElement() {
        size_t old = free_prt_.load(std::memory_order_relaxed);
        while (old < node_num_) {
            if (free_prt_.compare_exchange_weak(
                    old, old + 1, std::memory_order_relaxed)) {
                return &nodelist_[old];
            }
        }
        return nullptr;
    }

    // O(1) slot access by pre-computed index (not counted; see class comment).
    T* GetAnElementById(size_t id) {
        if (id >= node_num_) {
            std::cout << " no a free node!\n";
            exit(0);
        }
        assert(id < node_num_);
        return &nodelist_[id];
    }

    void Reset() {
        free_prt_.store(0, std::memory_order_relaxed);
        // Can be executed in parallel. Under ThreadSanitizer the OpenMP
        // barrier is invisible to TSAN (libgomp is not instrumented), so the
        // region's worker threads appear to race with concurrent writers and
        // with the flush's own snapshot/lock frames (false positives). Run
        // serially in TSAN builds so only real races are reported.
#if defined(__SANITIZE_THREAD__)
        for (int i = 0; i < node_num_; i++) {
            nodelist_[i].reset();
        }
#else
        #pragma omp parallel for num_threads(FLAGS_thread_num)
        for (int i = 0; i < node_num_; i++) {
            nodelist_[i].reset();
        }
#endif
    }


    // Release the preallocated slot storage entirely (used to hand memory
    // back to the OS after the write phase). The arena becomes unusable for
    // new allocations until re-initialized.
    void ReleaseMemory() {
        std::vector<T>().swap(nodelist_);
        node_num_ = 0;
        free_prt_ = 0;
    }

    // Read-only boundary diagnostics; caller must exclude arena mutation.
    struct MemorySnapshot {
        const void* address;
        size_t size;
        size_t capacity;
        size_t used;
    };
    MemorySnapshot GetMemorySnapshot() const {
        return {nodelist_.data(), nodelist_.size(), nodelist_.capacity(),
                free_prt_.load(std::memory_order_relaxed)};
    }

    size_t FreeSize() {
        return node_num_ - free_prt_.load(std::memory_order_relaxed);
    }

private:
    std::vector<T> nodelist_;
    size_t node_num_;
    std::atomic<size_t> free_prt_;
};

}  // namespace lsmgraph

#endif // ARENA_H
