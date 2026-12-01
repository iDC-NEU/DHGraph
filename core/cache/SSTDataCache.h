#pragma once

#include <sys/stat.h>
#include <fcntl.h>
#include <sys/mman.h>
#include <unistd.h>
#include <fstream>
#include <chrono>
#include <cerrno>
#include <system_error>
#include <atomic>
#include <mutex>
#include <ostream>
#include <cstring>
#include <string>
#include "core/cache/BlockManager.h"
#include "core/SSTable.h"

namespace lsmgraph
{
  /**
   * 缓存efile中的edgebody以及pfile中的property.
  */
  class SSTDataCache {
    public:
      SSTDataCache () {}

      // 加载文件到block_manager管理的mmap�?
      SSTDataCache (const std::string& e_path, const size_t edge_num, 
                    const std::string& p_path, BlockManager& block_manager) 
                    : it_(NULLPOINTER) {
        LoadEdgesByBlockManager(e_path, edge_num, block_manager);        
        LoadPropertyByBlockManager(p_path,  block_manager);        
      }

      // 加载文件到独立匿名的mmap�?
      SSTDataCache (const std::string& e_path, const size_t edge_num, 
                    const std::string& p_path, uintptr_t it) : it_(it){
        
        
        try {
          LoadFile(e_path, p_path, edge_num);
        } catch (...) {
          // A throwing constructor has no destructor. Release any edge
          // mapping/descriptor acquired before the property load failed.
          ReleaseResources();
          throw;
        }
      }

      void LoadEdgesByBlockManager (const std::string& path, 
                                    const size_t edge_num, 
                                    BlockManager& block_manager) {
        // size_t edgebody_size_ = sizeof(EdgeBody_t) * edge_num;
        edgebody_size_ = sizeof(EdgeBody_t) * edge_num;
        edgebody_ptr_ =  reinterpret_cast<char *>(block_manager.get_data()) 
                      + block_manager.alloc(edgebody_size_);
        std::ifstream file(path, std::ios::binary|std::ios::in);
        file.seekg(0);
        auto read_bytes = file.readsome((char*)edgebody_ptr_, edgebody_size_);
        assert(edgebody_size_ == read_bytes);
        file.close();
      }

      void LoadPropertyByBlockManager (const std::string& path, 
                                       BlockManager& block_manager) {
        // size_t property_size_ = GetFileSize(path.data());
        property_size_ = GetFileSize(path.data());
        property_ptr_ =  reinterpret_cast<char *>(block_manager.get_data()) 
                      + block_manager.alloc(property_size_);
        std::ifstream file(path, std::ios::binary|std::ios::in);
        auto read_bytes = file.readsome((char*)property_ptr_, property_size_);
        assert(property_size_ == read_bytes);
        file.close();
      }

      // 将边文件和属性文件映射到同一个mmap�?
      // 或者分别映射成两个mmap中呢�?
      // Each file is mapped whole and its descriptor is closed right away: a
      // MAP_SHARED mapping keeps the file referenced, so no descriptor stays
      // open for the cache's lifetime (two per SST used to exhaust a 1024
      // soft limit on large graphs). Later users that need a descriptor (the
      // random point mapping, page-cache eviction) reopen the path and check
      // that it is still the file that was mapped.
      void LoadFile (const std::string& e_path,
                     const std::string& p_path,
                     const size_t edge_num) {
        edgebody_size_ = sizeof(EdgeBody_t) * edge_num;
        e_path_ = e_path;
        p_path_ = p_path;
        edgebody_ptr_ = MapWholeFile(e_path, "edgebody", e_id_, edgebody_size_);
        owns_e_map_ = true;
        property_ptr_ = MapWholeFile(p_path, "property", p_id_, property_size_);
        owns_p_map_ = true;
      }

      // 将边文件和属性文件映射到同一个mmap�?
      // 匿名貌似不能保证映射到SSD上吧
      void LoadFileAndMerge (const std::string& e_path, 
                     const std::string& p_path, 
                     const size_t edge_num) {
        edgebody_size_ = sizeof(EdgeBody_t) * edge_num;
        property_size_ = GetFileSize(p_path.data());
        capacity = edgebody_size_ + property_size_;

        data = mmap(nullptr, capacity, PROT_READ | PROT_WRITE, MAP_PRIVATE 
                    | MAP_ANONYMOUS | MAP_NORESERVE, -1, 0);
        if (data == MAP_FAILED)
            throw std::runtime_error("mmap file error.");

        {
          edgebody_ptr_ =  reinterpret_cast<char *>(data);
          int e_fd = open(e_path.c_str(), O_RDONLY);
          if (e_fd == -1) 
            throw std::runtime_error("open error. e_path=" + e_path);
          lseek(e_fd, 0, SEEK_SET);
          auto read_bytes = read(e_fd, (char*)edgebody_ptr_, edgebody_size_);
          assert(edgebody_size_ == read_bytes);
          close(e_fd);
        }

        {
          property_ptr_ =  reinterpret_cast<char *>(data + edgebody_size_);
          int p_fd = open(p_path.c_str(), O_RDONLY);
          if (p_fd == -1) 
            throw std::runtime_error("open error. p_path=" + p_path);
          lseek(p_fd, 0, SEEK_SET);
          auto read_bytes = read(p_fd, (char*)property_ptr_, property_size_);
          assert(property_size_ == read_bytes);
          close(p_fd);
        }
      }

      char* GetEdgeData () {
        return edgebody_ptr_;
      }

      size_t GetEdgeMappingSize() const { return edgebody_size_; }

      char* GetPropertyData () {
        return property_ptr_;
      }

      struct ReadMappings { char* bodies; char* properties; };

      // Immutable point and traversal mappings share the same file pages.
      // The random mapping is created on first use by reopening the files.
      // If that fails (file retired and unlinked, replaced, no descriptor or
      // address space left), point reads keep using the ordinary mapping.
      ReadMappings PointReadMappings(bool random) {
        return random ? AliasMappings(point_, MADV_RANDOM, PointMappingFallbacks())
                      : ReadMappings{edgebody_ptr_, property_ptr_};
      }

      // Use a separate file description and VMA only when the ordinary traversal
      // mapping carries another policy. File contents and the snapshot stay shared.
      ReadMappings AdjacencyReadMappings(SSTReadPattern pattern) {
        if (pattern == SSTReadPattern::kScan && !bucket_file_ &&
            ordinary_advice_.load(std::memory_order_relaxed) != MADV_NORMAL) {
          return AliasMappings(scan_, MADV_NORMAL, scan_fallbacks_);
        }
        return {edgebody_ptr_, property_ptr_};
      }

      static void ReportScanMappings(std::ostream& out, const char* algorithm) {
        out << "[SCAN_READ_ADVICE] algorithm=" << algorithm << " advice=normal"
            << " created_pairs_total=" << scan_created_.load(std::memory_order_relaxed)
            << " fallback_pairs_total=" << scan_fallbacks_.load(std::memory_order_relaxed)
            << '\n';
      }

      // Caches whose random point mapping could not be created.
      static std::atomic<uint64_t>& PointMappingFallbacks() {
        static std::atomic<uint64_t> count{0};
        return count;
      }

      size_t GetPropertySize () {
        return property_size_;
      }

      size_t GetFileSize (const char *fileName) {
        if (fileName == NULL) {
          return 0;
        }
        struct stat statbuf{};
        if (stat(fileName, &statbuf) != 0) {
          const int error = errno;
          ThrowSystemError("stat error. path=", fileName, error);
        }
        return statbuf.st_size;
      }
      
      uintptr_t GetSSTableCache () {
        return it_;
      }

      // When this cache's files were created/mapped. The write-phase page
      // reclaimer uses it to drop only cold (old) files' resident pages while
      // keeping recently written/hot files resident.
      std::chrono::steady_clock::time_point GetCreatedAt() const {
        return created_at_;
      }


      // Drop the resident pages of the mapped files so the kernel can reclaim
      // them before the read phase. The mappings stay valid; pages are faulted
      // back in on demand (the read phase re-touches only its working set).
      void DropResidentPages() {
        for (const auto* alias : {&point_, &scan_}) {
          if (alias->ready.load(std::memory_order_acquire)) {
            madvise(alias->view.bodies, edgebody_size_, MADV_DONTNEED);
            madvise(alias->view.properties, property_size_, MADV_DONTNEED);
          }
        }
        if (data != nullptr) {
          // Anonymous merged mapping: bytes were copied in, not file-backed;
          // MADV_DONTNEED would discard the data. Skip (unused in practice).
          return;
        }
        if (owns_e_map_ && edgebody_size_ > 0) {
          madvise(edgebody_ptr_, edgebody_size_, MADV_DONTNEED);
          EvictPageCache(e_path_, e_id_, edgebody_size_);
        }
        if (owns_p_map_ && property_size_ > 0) {
          madvise(property_ptr_, property_size_, MADV_DONTNEED);
          EvictPageCache(p_path_, p_id_, property_size_);
        }
      }

      // Copies [offset, offset + size) of the edge file into out. Returns
      // false if the range is not inside the loaded edge bytes.
      bool CopyEdgeBytes(void* out, size_t offset, size_t size) const {
        if (edgebody_ptr_ == nullptr ||
            edgebody_ptr_ == reinterpret_cast<char*>(MAP_FAILED) ||
            offset > edgebody_size_ || size > edgebody_size_ - offset) {
          return false;
        }
        std::memcpy(out, edgebody_ptr_ + offset, size);
        return true;
      }

      // Read-ahead hint for both file mappings (MADV_NORMAL / MADV_RANDOM /
      // MADV_SEQUENTIAL). It only changes how faults read; mapped data stays.
      void Advise(int advice) {
        if (data != nullptr) return;  // anonymous merged copy, not file-backed
        if (edgebody_ptr_ != nullptr &&
            edgebody_ptr_ != reinterpret_cast<char*>(MAP_FAILED) &&
            edgebody_size_ > 0) {
          madvise(edgebody_ptr_, edgebody_size_, advice);
        }
        if (property_ptr_ != nullptr &&
            property_ptr_ != reinterpret_cast<char*>(MAP_FAILED) &&
            property_size_ > 0) {
          madvise(property_ptr_, property_size_, advice);
        }
        ordinary_advice_.store(advice, std::memory_order_relaxed);
      }

      void SetBucketFile(bool bucket_file) { bucket_file_ = bucket_file; }
      bool IsBucketFile() const { return bucket_file_; }

      ~SSTDataCache() { ReleaseResources(); }

    private:
      [[noreturn]] static void ThrowSystemError(const std::string& operation,
                                               const std::string& path,
                                               int error = errno) {
        throw std::system_error(error, std::generic_category(),
            operation + path + " errno=" + std::to_string(error));
      }

      struct FileIdentity { dev_t dev = 0; ino_t ino = 0; off_t size = -1; };

      // Maps a whole file read-only and closes its descriptor before
      // returning (also on failure).
      static char* MapWholeFile(const std::string& path, const char* what,
                                FileIdentity& id, size_t& size) {
        const int fd = open(path.c_str(), O_RDONLY | O_CLOEXEC);
        if (fd == -1) {
          const int error = errno;
          ThrowSystemError(std::string("open ") + what + " error. path=", path, error);
        }
        struct stat st{};
        if (fstat(fd, &st) != 0) {
          const int error = errno;
          close(fd);
          ThrowSystemError(std::string("fstat ") + what + " error. path=", path, error);
        }
        void* addr = mmap(nullptr, static_cast<size_t>(st.st_size), PROT_READ,
                          MAP_SHARED, fd, 0);
        const int error = errno;
        close(fd);
        if (addr == MAP_FAILED)
          ThrowSystemError(std::string("mmap ") + what + " error. path=", path, error);
        id = {st.st_dev, st.st_ino, st.st_size};
        size = static_cast<size_t>(st.st_size);
        return static_cast<char*>(addr);
      }

      // Opens path only if it is still the file that was mapped; -1 otherwise.
      static int ReopenMapped(const std::string& path, const FileIdentity& id) {
        if (path.empty()) return -1;
        const int fd = open(path.c_str(), O_RDONLY | O_CLOEXEC);
        if (fd == -1) return -1;
        struct stat st{};
        if (fstat(fd, &st) != 0 || st.st_dev != id.dev || st.st_ino != id.ino ||
            st.st_size != id.size) {
          close(fd);
          return -1;
        }
        return fd;
      }

      static char* MapAlias(const std::string& path, const FileIdentity& id,
                            size_t size, int advice) {
        if (!size) return nullptr;
        const int fd = ReopenMapped(path, id);
        if (fd == -1) return nullptr;
        void* addr = mmap(nullptr, size, PROT_READ, MAP_SHARED, fd, 0);
        close(fd);
        if (addr == MAP_FAILED) return nullptr;
        if (madvise(addr, size, advice) == 0) return static_cast<char*>(addr);
        munmap(addr, size);
        return nullptr;
      }

      // Best effort: the mapping's pages were already released with
      // MADV_DONTNEED; this also drops the clean page-cache copies.
      static void EvictPageCache(const std::string& path, const FileIdentity& id,
                                 size_t size) {
#if defined(__linux__)
        const int fd = ReopenMapped(path, id);
        if (fd == -1) return;
        posix_fadvise(fd, 0, static_cast<off_t>(size), POSIX_FADV_DONTNEED);
        close(fd);
#else
        (void)path; (void)id; (void)size;
#endif
      }

      // Ownership: LoadFile owns two file mappings; LoadFileAndMerge owns one
      // anonymous mapping (data) that both pointers point into; the
      // BlockManager constructor borrows memory and owns nothing.
      void ReleaseResources() noexcept {
        for (auto* alias : {&point_, &scan_}) {
          if (alias->ready.load(std::memory_order_acquire)) {
            munmap(alias->view.bodies, edgebody_size_);
            munmap(alias->view.properties, property_size_);
            alias->ready.store(false, std::memory_order_release);
          }
        }
        if (data != nullptr) {
          munmap(data, capacity);
          data = nullptr;
        }
        if (owns_e_map_) {
          munmap(edgebody_ptr_, edgebody_size_);
          owns_e_map_ = false;
        }
        if (owns_p_map_) {
          munmap(property_ptr_, property_size_);
          owns_p_map_ = false;
        }
        edgebody_ptr_ = nullptr;
        property_ptr_ = nullptr;
      }

      struct Alias {
        std::once_flag once;
        std::atomic<bool> ready{false};
        ReadMappings view{nullptr, nullptr};
      };
      ReadMappings AliasMappings(Alias& alias, int advice, std::atomic<uint64_t>& fallbacks) {
        const ReadMappings ordinary{edgebody_ptr_, property_ptr_};
        if (!owns_e_map_ || !owns_p_map_) return ordinary;
        std::call_once(alias.once, [&] {
          char* bodies = MapAlias(e_path_, e_id_, edgebody_size_, advice);
          char* props = bodies ? MapAlias(p_path_, p_id_, property_size_, advice) : nullptr;
          if (!props) {
            if (bodies) munmap(bodies, edgebody_size_);
            fallbacks.fetch_add(1, std::memory_order_relaxed);
            return;
          }
          alias.view = {bodies, props};
          alias.ready.store(true, std::memory_order_release);
          if (advice == MADV_NORMAL) scan_created_.fetch_add(1, std::memory_order_relaxed);
        });
        return alias.ready.load(std::memory_order_acquire) ? alias.view : ordinary;
      }

      Alias point_, scan_;
      std::atomic<int> ordinary_advice_{MADV_NORMAL};
      inline static std::atomic<uint64_t> scan_created_{0}, scan_fallbacks_{0};
      char* edgebody_ptr_ = nullptr;
      char* property_ptr_ = nullptr;
      size_t edgebody_size_ = 0;
      size_t property_size_ = 0;
      size_t capacity = 0;
      void *data = nullptr;
      std::string e_path_;
      std::string p_path_;
      FileIdentity e_id_;
      FileIdentity p_id_;
      bool owns_e_map_ = false;
      bool owns_p_map_ = false;
      uintptr_t it_ = 0;
      bool bucket_file_ = false;
      std::chrono::steady_clock::time_point created_at_ =
          std::chrono::steady_clock::now();
  };

} // namespace lsmgraph
