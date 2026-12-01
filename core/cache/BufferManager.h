#pragma once

#include <fcntl.h>
#include <sys/mman.h>
#include <unistd.h>
#include <mutex>
#include <vector>
#include <limits>
#include <stdexcept>
#include <ostream>
#include "core/flags.h"
#include "core/graph/edge.h"
#include "core/DataStructs.h"

namespace lsmgraph
{
    template <typename T>
    class BufferSet
    {
    public:
        struct Stats {
          size_t allocated_buffers;
          size_t idle_buffers;
          size_t allocated_bytes;
          size_t idle_bytes;
        };

        BufferSet(int buffer_num = 0, size_t buffer_size = 0)
            : buffer_num_(buffer_num),
              buffer_size_(buffer_size),
              mutex()
        {
          if (buffer_num_ < 0 || (buffer_num_ > 0 && buffer_size_ == 0)) {
            throw std::invalid_argument("invalid buffer pool capacity");
          }
          free_prt_ = 0;
          free_list_.resize(buffer_num_);
          try {
            for (int i = 0; i < buffer_num_; i++) {
              T *buffer_prt = new T[buffer_size_];
              free_list_[free_prt_++] = buffer_prt;
            }
          } catch (...) {
            for (int i = 0; i < free_prt_; ++i) delete[] free_list_[i];
            throw;
          }
          free_prt_--;
          assert(free_prt_ == buffer_num_ - 1);
        }

        ~BufferSet()
        {
          // debug
          size_t mem_cost = buffer_num_ * buffer_size_ * sizeof(T);
          printf("~BufferManager buffer_num_=%d mem_cost=%.2fM\n", 
                 buffer_num_, mem_cost*1.0/1024/1024);
          for (int i = 0; i < buffer_num_; i++) {
            delete[] free_list_[i];
          }
          assert(free_prt_ == buffer_num_ - 1);
        }

        T* alloc()
        {
          T* pointer = nullptr;
          std::lock_guard<std::mutex> lock(mutex);
          if (free_prt_ >= 0) {
            pointer = free_list_[free_prt_--];
          } else if (free_prt_ == -1) {
            // std::cout << " free_num=0 free_prt_=" << free_prt_ << std::endl;
            // std::cout << " old_buffer_num=" << buffer_num_
            //           << " new_buffer_num=" << buffer_num_ * 2
            //           << std::endl;
            if (buffer_size_ == 0) {
              throw std::logic_error("cannot allocate a zero-sized buffer");
            }
            if (buffer_num_ > std::numeric_limits<int>::max() / 2) {
              throw std::length_error("buffer pool capacity overflow");
            }
            // A fully trimmed (or initially empty) pool must grow by one.
            const int additional = buffer_num_ == 0 ? 1 : buffer_num_;
            free_list_.resize(buffer_num_ + additional);
            for (int i = 0; i < additional; i++) {
              T *buffer_prt = new T[buffer_size_];
              free_list_[++free_prt_] = buffer_prt;
              ++buffer_num_;  // Keep successful allocations valid on bad_alloc.
            }
            pointer = free_list_[free_prt_--];
          } else {
            throw std::runtime_error("no free buffer.");
          }
          if (FLAGS_diag_memory_objects) diagnostic_checked_out_.push_back(pointer);
          return pointer;
        }

        void free(T* pointer)
        {

          std::lock_guard<std::mutex> lock(mutex);
          if (FLAGS_diag_memory_objects && pointer) {
            auto it=std::find(diagnostic_checked_out_.begin(),diagnostic_checked_out_.end(),pointer);
            if (it!=diagnostic_checked_out_.end()) diagnostic_checked_out_.erase(it);
          }
          if (pointer != nullptr && free_prt_ < buffer_num_ - 1) {
            free_list_[++free_prt_] = pointer;
          } else {
            throw std::runtime_error("erro: free buffer.");
          }
        }

        int free_num() {
          std::lock_guard<std::mutex> lock(mutex);
          return free_prt_ + 1;
        }

        Stats GetStats() {
          std::lock_guard<std::mutex> lock(mutex);
          const size_t bytes_per_buffer = buffer_size_ * sizeof(T);
          return {static_cast<size_t>(buffer_num_),
                  static_cast<size_t>(free_prt_ + 1),
                  static_cast<size_t>(buffer_num_) * bytes_per_buffer,
                  static_cast<size_t>(free_prt_ + 1) * bytes_per_buffer};
        }

        void DiagnosticRanges(DiagnosticMemory& m) {
          std::lock_guard<std::mutex> lock(mutex);
          for (int i=0;i<=free_prt_;++i) m.Range("compaction_idle",free_list_[i],buffer_size_*sizeof(T));
          for (auto ptr:diagnostic_checked_out_) m.Range("compaction_busy",ptr,buffer_size_*sizeof(T));
        }

        void DumpMemoryObjects(std::ostream& out, const char* name) {
          std::lock_guard<std::mutex> lock(mutex);
          const size_t buffer_bytes = buffer_size_ * sizeof(T);
          out << "{\"object\":\"compaction_pool\",\"name\":\"" << name
              << "\",\"address\":" << reinterpret_cast<uintptr_t>(free_list_.data())
              << ",\"bytes\":" << free_list_.capacity() * sizeof(T*)
              << ",\"allocated_buffers\":" << buffer_num_
              << ",\"idle_buffers\":" << free_prt_ + 1
              << ",\"buffer_bytes\":" << buffer_bytes
              << ",\"allocated_bytes\":" << buffer_num_ * buffer_bytes
              << ",\"idle_bytes\":" << (free_prt_ + 1) * buffer_bytes << "}\n";
          for (int i = 0; i <= free_prt_; ++i) {
            out << "{\"object\":\"compaction_idle_buffer\",\"name\":\"" << name
                << "\",\"ordinal\":" << i
                << ",\"address\":" << reinterpret_cast<uintptr_t>(free_list_[i])
                << ",\"bytes\":" << buffer_bytes << "}\n";
          }
        }

        // Only [0, free_prt_] owns idle buffers. Entries beyond that range
        // may be stale aliases of checked-out buffers and must not be freed.
        // Checked-out buffers can be returned normally after this operation.
        size_t ReleaseIdleBuffers() {
          std::lock_guard<std::mutex> lock(mutex);
          const int released = free_prt_ + 1;
          for (int i = 0; i < released; ++i) {
            delete[] free_list_[i];
            free_list_[i] = nullptr;
          }
          buffer_num_ -= released;
          free_prt_ = -1;
          free_list_.resize(buffer_num_);
          return static_cast<size_t>(released) * buffer_size_ * sizeof(T);
        }

    private:
        int buffer_num_;
        const size_t buffer_size_;
        std::vector<T*> free_list_;
        std::vector<T*> diagnostic_checked_out_;
        int free_prt_;
        std::mutex mutex;
    };

    class BufferManager {
    public:
      BufferManager(int max_index_buffer_num = 0, 
                    size_t max_index_buffer_size = 0,
                    int index_buffer_num = 0, 
                    size_t index_buffer_size = 0,
                    int EdgeBody_buffer_num = 0, 
                    size_t EdgeBody_buffer_size = 0,
                    int Property_buffer_num = 0, 
                    size_t Property_buffer_size = 0) :
                    max_indexBuffer_(max_index_buffer_num, max_index_buffer_size),
                    indexBuffer_(index_buffer_num, index_buffer_size),
                    edgeBodyBuffer_(EdgeBody_buffer_num, EdgeBody_buffer_size),
                    propertyBuffer_(Property_buffer_num, Property_buffer_size) {
        
      }

      Index* GetMaxIndexBuffer() {
        return max_indexBuffer_.alloc();
      }

      void FreeMaxIndexBuffer(Index* prt) {
        max_indexBuffer_.free(prt);
      }

      int GetMaxIndexBufferNum() {
        return max_indexBuffer_.free_num();
      }

      Index* GetIndexBuffer() {
        return indexBuffer_.alloc();
      }

      void FreeIndexBuffer(Index* prt) {
        indexBuffer_.free(prt);
      }

      int GetIndexBufferNum() {
        return indexBuffer_.free_num();
      }

      EdgeBody_t* GetEdgeBodyBuffer() {
        return edgeBodyBuffer_.alloc();
      }

      void FreeEdgeBodyBuffer(EdgeBody_t* prt) {
        edgeBodyBuffer_.free(prt);
      }

      int GetEdgeBodyBufferNum() {
        return edgeBodyBuffer_.free_num();
      }

      char* GetPropertyBuffer() {
        return propertyBuffer_.alloc();
      }

      void FreePropertyBuffer(char* prt) {
        propertyBuffer_.free(prt);
      }

      int GetPropertyBufferNum() {
        return propertyBuffer_.free_num();
      }

      size_t ReleaseIdleBuffers() {
        return max_indexBuffer_.ReleaseIdleBuffers() +
               indexBuffer_.ReleaseIdleBuffers() +
               edgeBodyBuffer_.ReleaseIdleBuffers() +
               propertyBuffer_.ReleaseIdleBuffers();
      }

      void DiagnosticRanges(DiagnosticMemory& m) {
        max_indexBuffer_.DiagnosticRanges(m);
        indexBuffer_.DiagnosticRanges(m);
        edgeBodyBuffer_.DiagnosticRanges(m);
        propertyBuffer_.DiagnosticRanges(m);
      }
      void DumpMemoryObjects(std::ostream& out) {
        max_indexBuffer_.DumpMemoryObjects(out, "max_index");
        indexBuffer_.DumpMemoryObjects(out, "index");
        edgeBodyBuffer_.DumpMemoryObjects(out, "edge_body");
        propertyBuffer_.DumpMemoryObjects(out, "property");
      }

    private:
      BufferSet<Index> max_indexBuffer_;
      BufferSet<Index> indexBuffer_;
      BufferSet<EdgeBody_t> edgeBodyBuffer_;
      BufferSet<char> propertyBuffer_;
    };

} // namespace lsmgraph
