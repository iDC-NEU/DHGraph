#pragma once

#include <sys/stat.h>
#include <fcntl.h>
#include <sys/mman.h>
#include <unistd.h>
#include <vector>
#include <chrono>
#include <mutex>
#include <shared_mutex>
#include <memory>
#include <stdexcept>
#include "core/types.h"
#include "core/cache/SSTDataCache.h"
#include "core/cache/fid_table.h"
#include "core/commonfunc.h"


namespace lsmgraph
{

class SSTDataManagerVector;
class SSTDataManagerHash;

using SSTDataManager = SSTDataManagerHash;

class SSTDataManagerVector {
public:
  SSTDataManagerVector() {
    sst_data_cache.resize(1);
  }

  void put_data(FileId_t fid, SSTDataCache* data) {
    if (fid >= sst_data_cache.size()) {
      sst_data_cache.resize(fid * 2);
    }
    assert(fid < sst_data_cache.size());
    sst_data_cache[fid] = data;
  }

  SSTDataCache* get_data(FileId_t fid) {
    return sst_data_cache[fid];
  }

  void del_data(FileId_t fid) {
    delete sst_data_cache[fid];
    sst_data_cache[fid] = nullptr;
  }


  void release_mapped_pages() {
    for (auto data : sst_data_cache) {
      if (data != nullptr) {
        data->DropResidentPages();
      }
    }
  }

  ~SSTDataManagerVector(){
    for (auto data : sst_data_cache) {
      if (data != nullptr) {
        delete data;
      }
    }
  }

private:
  std::vector<SSTDataCache*> sst_data_cache;  // cache sstable data
};

// Despite the name (kept for its callers), lookups go through a lock-free
// fid-indexed table: get_data is on every get_edges path, and the TBB map's
// per-bucket reader lock was 13% of BFS CPU. Writers and the page walkers
// still serialize on cache_mutex_.
class SSTDataManagerHash {
public:
  SSTDataManagerHash() {}

  void put_data(const FileId_t fid, SSTDataCache* data) {
    std::lock_guard<std::shared_mutex> lock(cache_mutex_);
    std::unique_ptr<SSTDataCache> candidate(data);
    SSTDataCache* existing = table_.get(fid);
    if (existing == nullptr) {
      table_.exchange(fid, candidate.release());
    } else if (existing == data) {
      candidate.release();
    }
    // Take ownership even on a duplicate ID, while preserving the original
    // cache pointer used by existing readers. The unused candidate is freed.
  }

  // bucket_file marks large-vertex bucket SSTs: they are scanned in long
  // runs, so advise_lsm_files leaves their read-ahead alone.
  void put_data(const FileId_t fid, const size_t edge_num,
                uintptr_t it, bool bucket_file = false) {
    ensure_data(fid, edge_num, eFileName(fid), pFileName(fid), it, bucket_file);
  }

  // Return true only for a new mapping. Repeated preloads check before opening
  // either file, so they also succeed when no spare descriptors are available.
  bool ensure_data(const FileId_t fid, const size_t edge_num,
                   const std::string& edge_path, const std::string& property_path,
                   uintptr_t it, bool bucket_file = false) {
    std::lock_guard<std::shared_mutex> lock(cache_mutex_);
    if (table_.get(fid) != nullptr) return false;
    std::unique_ptr<SSTDataCache> data(
        new SSTDataCache(edge_path, edge_num, property_path, it));
    data->SetBucketFile(bucket_file);
    if (lsm_advice_ != MADV_NORMAL && !bucket_file) {
      data->Advise(lsm_advice_);
    }
    table_.exchange(fid, data.release());
    return true;
  }

  SSTDataCache* get_data(const FileId_t fid) {
    SSTDataCache* data = table_.get(fid);
    if (data == nullptr) {
      throw std::runtime_error("No found sstdatacache, fid="
          + std::to_string(fid));
    }
    return data;
  }

  // Hold the mapping alive while issuing hints. Independent readers can issue
  // requests concurrently. Compaction can retire this ID between index lookup
  // and this visit, in which case the hint is simply skipped.
  template<class Visit>
  bool with_scan_file(FileId_t fid, Visit&& visit) {
    std::shared_lock<std::shared_mutex> lock(cache_mutex_);
    SSTDataCache* file = table_.get(fid);
    if (!file) return false;
    visit(*file);
    return true;
  }

  // get_data without the throw, for advisory callers that skip unknown files.
  SSTDataCache* find_data(const FileId_t fid) { return table_.get(fid); }

  void del_data(const FileId_t fid) {
    // Serialize the delete against the background page reclaimer
    // (release_idle_pages / release_mapped_pages): without the lock, the
    // reclaimer can hold a pointer to this cache and call DropResidentPages
    // on it after it has been deleted (use-after-free, silent crash during
    // the write phase).
    std::lock_guard<std::shared_mutex> lk(cache_mutex_);
    SSTDataCache* data = table_.exchange(fid, nullptr);
    if (data == nullptr) {
      throw std::runtime_error("The deleted fid does not exist, fid="
          + std::to_string(fid));
    }
    delete data;
  }


  void release_mapped_pages() {
    std::lock_guard<std::shared_mutex> lk(cache_mutex_);
    table_.for_each([](FileId_t, SSTDataCache* data) {
      data->DropResidentPages();
    });
  }

  // Write-phase page reclaimer: drop resident pages of SSTs older than
  // max_age, keeping recently written/hot files (e.g. the current L0 pile)
  // resident. Old files are usually deep-level outputs that will not be
  // re-read until much later; dropping their pages caps the peak RSS under
  // the memory limit so memtables/buckets can buffer more. Mappings stay
  // valid; pages fault back in on demand.
  void release_idle_pages(std::chrono::milliseconds max_age) {
    // Hold the lock for the whole iteration: del_data can otherwise delete a
    // cache between the iterator dereference and DropResidentPages.
    std::lock_guard<std::shared_mutex> lk(cache_mutex_);
    const auto now = std::chrono::steady_clock::now();
    table_.for_each([&](FileId_t, SSTDataCache* data) {
      if ((now - data->GetCreatedAt()) > max_age) {
        data->DropResidentPages();
      }
    });
  }

  // Set the madvise hint on every non-bucket SST mapping, now and for files
  // mapped later. MADV_RANDOM turns off the kernel's fault read-around (up to
  // read_ahead_kb around each miss), which under a memory cap pulls in pages
  // of vertices the current round does not need and evicts ones it will.
  // Returns the number of mappings advised.
  size_t advise_lsm_files(int advice) {
    std::lock_guard<std::shared_mutex> lk(cache_mutex_);
    lsm_advice_ = advice;
    size_t advised = 0;
    table_.for_each([&](FileId_t, SSTDataCache* data) {
      if (!data->IsBucketFile()) {
        data->Advise(advice);
        ++advised;
      }
    });
    return advised;
  }

  ~SSTDataManagerHash(){
    printf("~sstdatacache.size=%ld\n", table_.size());
    table_.for_each([](FileId_t, SSTDataCache* data) { delete data; });
  }

private:
  FidTable<SSTDataCache> table_;  // cache sstable data
  std::shared_mutex cache_mutex_;
  int lsm_advice_ = MADV_NORMAL;
};




}
