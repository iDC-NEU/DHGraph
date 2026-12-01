#pragma once

#include <cstdint>
#include <atomic>
#include <string>
#include "core/types.h"
#include "core/graph/edge.h"
#include "core/MemTable.h"
#include "core/edge_iterator_base.h"
#include "core/graph/edge.h"

namespace lsmgraph {
/**
   * 注意: 此类仅用于映射到mmap文件的sst.
  */
#ifndef NO_VIRTUAL
  class SSTEdgeIterator : public EdgeIteratorBase {
    public:
      SSTEdgeIterator(EdgeBody_t* body_data,
                      char* property_data,
                      size_t body_num,
                      FileId_t fid=INVALID_File_ID)
          : body_data_(body_data),
            property_data_(property_data),
            body_num_(body_num),
            body_cursor_(body_data),
            fid_(fid),
            body_end_(body_data_ + body_num_) {
          // init();
      }

      SSTEdgeIterator() = default;

      // MemEdgeIterator(const MemEdgeIterator &) = default;

      // MemEdgeIterator(MemEdgeIterator &&) = default;

      void init() {
      }

      bool valid() const override {
        // return !(body_cursor_ == body_data_ + body_num_);
        return body_cursor_ < body_end_;
      }

      void next() {
        // while(valid()) {
          body_cursor_++;
          // __builtin_prefetch(body_cursor_ + 1, 0);
        //   break; // 找到合法且它不是删除或者需要过滤的就返回
        // }
      }

      VertexId_t dst_id() const override {
        // if (!valid()) {
        //   return INVALID_VERTEX_ID;
        // } else {
          return body_cursor_->get_dst();
        // }
      }

      Marker_t marker() const override {
        // if (!valid()) {
        //   return false;
        // } else {
          return body_cursor_->get_marker();
        // }
      }

      SequenceNumber_t sequence() const override {
        // if (!valid()) {
        //   return INVALID_VERTEX_ID;
        // } else {
          return body_cursor_->get_seq();
        // }
      }

      EdgeProperty_t edge_data() const override {
        if (!valid()) {
          return EdgeProperty_t();
        } else {
          return EdgeProperty_t(
                  property_data_ + body_cursor_->get_prop_pointer(),
                  (body_cursor_ + 1)->get_prop_pointer()
                    - body_cursor_->get_prop_pointer());
        }
      }
      void property_view(const char** pp, size_t* pl) const {
        if (!valid()) {
          *pp = nullptr;
          *pl = 0;
        } else {
          EdgePropertyOffset_t off = body_cursor_->get_prop_pointer();
          EdgePropertyOffset_t nxt = (body_cursor_ + 1)->get_prop_pointer();
          *pp = property_data_ + off;
          *pl = (nxt > off) ? (nxt - off) : 0;
        }
      }

      Slice edge_slice_data() {
        if (!valid()) {
          return EdgeProperty_t();
        } else {
          return Slice(
                  property_data_ + body_cursor_->get_prop_pointer(),
                  (body_cursor_ + 1)->get_prop_pointer()
                    - body_cursor_->get_prop_pointer());
        }
      }

      bool empty() const override{
        return !body_data_;
      }

      size_t size() const override {
        return body_num_; // we need to merge before we can count
      }

      FileId_t get_fid() const override {
        return fid_;
      }

      bool IsMemTable() const override {
        return is_mem_table;
      }

    private:
      EdgeBody_t* body_data_;
      char* property_data_;
      size_t body_num_;
      EdgeBody_t* body_cursor_;
      EdgeBody_t* body_end_;
      FileId_t fid_;
      bool is_mem_table = false;
  };
#else

  class SSTEdgeIterator:public EdgeIteratorBase {
  public:
    SSTEdgeIterator(EdgeBody_t *body_data,
                    char *property_data,
                    size_t body_num,
                    FileId_t fid = INVALID_File_ID)
            : body_data_(body_data),
              property_data_(property_data),
              body_num_(body_num),
              body_cursor_(body_data),
              fid_(fid),
              body_end_(body_data_ + body_num) {
      // init();
    }

    SSTEdgeIterator() = default;

    // MemEdgeIterator(const MemEdgeIterator &) = default;

    // MemEdgeIterator(MemEdgeIterator &&) = default;

    void init() {
    }

    bool valid() const {
      // return !(body_cursor_ == body_data_ + body_num_);
      return body_cursor_ < body_end_;
    }

    void next() {
      // while(valid()) {
      body_cursor_++;
      // __builtin_prefetch(body_cursor_ + 1, 0);
      //   break; // 找到合法且它不是删除或者需要过滤的就返回
      // }
    }

    VertexId_t dst_id() const {
      // if (!valid()) {
      //   return INVALID_VERTEX_ID;
      // } else {
      return body_cursor_->get_dst();
      // }
    }

    Marker_t marker() const {
      // if (!valid()) {
      //   return false;
      // } else {
      return body_cursor_->get_marker();
      // }
    }

    SequenceNumber_t sequence() const {
      // if (!valid()) {
      //   return INVALID_VERTEX_ID;
      // } else {
      return body_cursor_->get_seq();
      // }
    }

    EdgeProperty_t edge_data() const {
      if (!valid()) {
        return EdgeProperty_t();
      } else {
        return EdgeProperty_t(
                property_data_ + body_cursor_->get_prop_pointer(),
                (body_cursor_ + 1)->get_prop_pointer()
                - body_cursor_->get_prop_pointer());
      }
    }
    void property_view(const char** pp, size_t* pl) const {
      if (!valid()) {
        *pp = nullptr;
        *pl = 0;
      } else {
        EdgePropertyOffset_t off = body_cursor_->get_prop_pointer();
        EdgePropertyOffset_t nxt = (body_cursor_ + 1)->get_prop_pointer();
        *pp = property_data_ + off;
        *pl = (nxt > off) ? (nxt - off) : 0;
      }
    }

    Slice edge_slice_data() {
      if (!valid()) {
        return EdgeProperty_t();
      } else {
        return Slice(
                property_data_ + body_cursor_->get_prop_pointer(),
                (body_cursor_ + 1)->get_prop_pointer()
                - body_cursor_->get_prop_pointer());
      }
    }

    bool empty() const {
      return !body_data_;
    }

    size_t size() const {
      return body_num_; // we need to merge before we can count
    }

    FileId_t get_fid() const {
      return fid_;
    }

//    bool IsMemTable() const {
//      return is_mem_table;
//    }

  private:
    EdgeBody_t *body_data_;
    EdgeBody_t *body_cursor_;
    EdgeBody_t *body_end_;
    size_t body_num_;
    FileId_t fid_;
    char *property_data_;
//    bool is_mem_table = false;
  };

#endif
}
