#include <string>
#include <iostream>
#include <atomic>
#include <cassert>
#include <mutex>
#include <iostream> // 包含iostream头文件
#include <fstream>  // 包含fstream头文件
#include "../core/types.h"

using namespace lsmgraph;
using order_t = uint8_t;

struct EdgeBody_t {
  VertexId_t dst_;
  SequenceNumber_t seq_;
  EdgePropertyOffset_t prop_pointer_;
  Marker_t marker_;

  EdgeBody_t(VertexId_t dst=INVALID_VERTEX_ID, SequenceNumber_t seq = 0,
             EdgePropertyOffset_t prop_pointer = 0x00, Marker_t marker = false)
      : dst_{dst}, seq_{seq}, prop_pointer_{prop_pointer}, marker_{marker} {}
  
  friend bool operator < (const EdgeBody_t& rhs1, const EdgeBody_t& rhs2) {
    if (rhs1.dst_ < rhs2.dst_) {
        return true;
    } else if (rhs1.dst_ == rhs2.dst_) {
        return rhs1.seq_ > rhs2.seq_; // The newer the time, the higher the front.
    }
    return false;
  }
  // debug
  void print(std::string label = "") const {
    if (label != "")
      printf("print edge information (%s):\n", label.c_str());
      std::cout << "  dst_: " << dst_ << "  seq_: " << seq_ 
                << "  marker_: " << marker_ 
                << "  prop_pointer_: " << prop_pointer_
                << std::endl;
  }
};

#include "../core/cache/BlockManager.h"
#include "../core/cache/SSTDataCache.h"
#include "../util/livegraph/futex.hpp"



int main(int argc, char** argv) {
    
  std::string e_path = "/data/lsmgraph_data/uk-2002/866.sst";
  // std::string p_path = "/data/lsmgraph_data/compaction_test2/0.sst_p";
  std::string p_path = e_path + "_p";
  int edge_body_size = 2664424;

  clock_t start_time = clock();

  SSTDataCache sstcache(e_path, edge_body_size, p_path);

  char *body_buffer = sstcache.GetEdgeData();

  for (int i = 0; i < edge_body_size; i++) {
    EdgeBody_t* body = 
              reinterpret_cast<EdgeBody_t *>(body_buffer+i*sizeof(EdgeBody_t));
    body->print();
    if (i > 20) {
      break;
    }
  }

  std::cout << " property: " 
            << std::string_view(sstcache.GetPropertyData(), 100) 
            << std::endl;

  // 计时结束
  clock_t end_time = clock();
  double elapsed_time = static_cast<double>(end_time - start_time) / CLOCKS_PER_SEC;
  std::cout << "读取耗时: " << elapsed_time << " 秒" << std::endl;

  return 0;
}
