#include <set>
#include <string>
#include <iostream>
#include <unordered_map>
#include <chrono>
#include <vector>
#include <algorithm>
#include <random>
#include <memory.h>
#include "include/edge.h"
#include "../util/thread_pool.h"

// using VertexId_t = uint64_t;                      // vertex id
// using SequenceNumber_t = int64_t;                 // timestamp 
// using VertexProperty_t = std::array<char, 8>;    // vertex property
// // using VertexProperty_t = std::string;             // vertex property
// using VertexOffset_t = uint32_t;                  // vertex address offset

// using EdgeOffset_t = uint32_t;                    // edge address offset
// using Marker_t = bool;                            // marker bit
// // using EdgeProperty_t = Slice;                     // edge property
// using EdgeProperty_t = std::string;                     // edge property
// using EdgePropertyOffset_t = uint32_t;            // edge property address offset

// class Edge {
// public:
//   Edge(VertexId_t src, VertexId_t dis=0xffffff, SequenceNumber_t seq = 0) 
//   : src_{src}, dst_{dis}, seq_{seq}{ }
//   VertexId_t src_;
//   VertexId_t dst_;
//   SequenceNumber_t seq_;
//   EdgeOffset_t prev_pointer_;
//   Marker_t marker_;
//   EdgePropertyOffset_t prop_pointer_;
//   EdgeProperty_t property_; // In memory, edge properties stay with the edge
// };

// class EdgeBody_t
// {
// public:
//   EdgeBody_t(VertexId_t dis=0xffffff, SequenceNumber_t seq = 0) 
//   : src_{src}, dst_{dis}, seq_{seq}{ }
//   VertexId_t dst_;
//   SequenceNumber_t seq_;
//   EdgePropertyOffset_t prop_pointer_;
//   Marker_t marker_;
// };


int main() {
  // cmd: g++ test_set.cpp -lpthread && ./a.out

  int num = 1e6;
  int time = 5;


  // 测试向set中插入不用类型的数据: int, pair, Edge, EdgeBody
  //    结论: 插入的越复杂，时间越长，此外对于edge,属性size越大，插入时间越长.
if (1) {
  {
    double all_time = 0;
      for (int t = 0; t < time; t++) {
      std::set<int> set;
      std::chrono::steady_clock::time_point t1 = std::chrono::steady_clock::now();
      for (int i = 0; i < num; i++) {
        set.insert(i);
      }
      std::chrono::steady_clock::time_point t2 = std::chrono::steady_clock::now();
      std::chrono::duration<double> time_span = std::chrono::duration_cast<std::chrono::duration<double>>(t2 - t1);
      all_time += time_span.count();
    }
    std::cout << "  插入int time: " 
            << all_time / time
            << " sec" << std::endl;
  }

  {
    double all_time = 0;
    
    for (int t = 0; t < time; t++) {
      std::set<std::pair<int, int>> set;
      std::chrono::steady_clock::time_point t1 = std::chrono::steady_clock::now();
      for (int i = 0; i < num; i++) {
        set.insert(std::pair<int, int>(i, i));
      }
      std::chrono::steady_clock::time_point t2 = std::chrono::steady_clock::now();
      std::chrono::duration<double> time_span = std::chrono::duration_cast<std::chrono::duration<double>>(t2 - t1);
        all_time += time_span.count();
    }
    std::cout << "  插入pair time: " 
            << all_time / time
            << " sec" << std::endl;
  }


  {
    double all_time = 0;
    
    for (int t = 0; t < time; t++) {
      std::set<lsmgraph::EdgeBody_t> set;
      std::chrono::steady_clock::time_point t1 = std::chrono::steady_clock::now();
      for (int i = 0; i < num; i++) {
        set.insert(lsmgraph::EdgeBody_t(i * i * i * i % 9734721, i * i % 1000, i, i));
      }
      std::chrono::steady_clock::time_point t2 = std::chrono::steady_clock::now();
      std::chrono::duration<double> time_span = std::chrono::duration_cast<std::chrono::duration<double>>(t2 - t1);
        all_time += time_span.count();
    }
    std::cout << "  插入EdgeBody_t time: " 
            << all_time / time
            << " sec" << std::endl;
  }


  {
    double all_time = 0;
    
    for (int t = 0; t < time; t++) {
      std::set<lsmgraph::Edge> set;
      std::chrono::steady_clock::time_point t1 = std::chrono::steady_clock::now();
      for (int i = 0; i < num; i++) {
        set.insert(lsmgraph::Edge(i * i * i % 9734721, i * i % 1000, i, i, i, i, "i-i"));
      }
      std::chrono::steady_clock::time_point t2 = std::chrono::steady_clock::now();
      std::chrono::duration<double> time_span = std::chrono::duration_cast<std::chrono::duration<double>>(t2 - t1);
        all_time += time_span.count();
    }
    std::cout << "  插入Edge time: " 
            << all_time / time
            << " sec" << std::endl;
  }

  {
    double all_time = 0;
    
    for (int t = 0; t < time; t++) {
      std::set<lsmgraph::Edge> set;
      std::chrono::steady_clock::time_point t1 = std::chrono::steady_clock::now();
      for (int i = 0; i < num; i++) {
        set.insert(lsmgraph::Edge(i * i * i % 9734721, i * i % 1000, i, i, i, i, "i-i"));
      }
      std::chrono::steady_clock::time_point t2 = std::chrono::steady_clock::now();
      std::chrono::duration<double> time_span = std::chrono::duration_cast<std::chrono::duration<double>>(t2 - t1);
        all_time += time_span.count();
    }
    std::cout << "  插入Edge time: " 
            << all_time / time
            << " sec" << std::endl;
  }

  {
    double all_time = 0;
    
    for (int t = 0; t < time; t++) {
      std::set<lsmgraph::Edge> set;
      std::chrono::steady_clock::time_point t1 = std::chrono::steady_clock::now();
      for (int i = 0; i < num; i++) {
        set.insert(lsmgraph::Edge(i * i * i * i % 9734721, i * i % 1000, i, i, i, i, "i222222222222222222222222222222222222222222222222222222222222222222222222222222222222222222222222222222222222222"));
      }
      std::chrono::steady_clock::time_point t2 = std::chrono::steady_clock::now();
      std::chrono::duration<double> time_span = std::chrono::duration_cast<std::chrono::duration<double>>(t2 - t1);
        all_time += time_span.count();
    }
    std::cout << "  插入Edge2 time: " 
            << all_time / time
            << " sec" << std::endl;
  }
  {
    double all_time = 0;
    
    for (int t = 0; t < time; t++) {
      std::set<lsmgraph::Edge> set;
      std::chrono::steady_clock::time_point t1 = std::chrono::steady_clock::now();
      for (int i = 0; i < num; i++) {
        set.insert(lsmgraph::Edge(i * i * i % 9734721, i * i % 1000, i, i, i, i, "i-i"));
      }
      std::chrono::steady_clock::time_point t2 = std::chrono::steady_clock::now();
      std::chrono::duration<double> time_span = std::chrono::duration_cast<std::chrono::duration<double>>(t2 - t1);
        all_time += time_span.count();
    }
    std::cout << "  插入Edge time: " 
            << all_time / time
            << " sec" << std::endl;
  }

  {
    double all_time = 0;
    
    for (int t = 0; t < time; t++) {
      std::set<lsmgraph::EdgeBody_t> set;
      std::chrono::steady_clock::time_point t1 = std::chrono::steady_clock::now();
      for (int i = 0; i < num; i++) {
        set.insert(lsmgraph::EdgeBody_t(i * i * i * i % 9734721, i * i % 1000, i, i));
      }
      std::chrono::steady_clock::time_point t2 = std::chrono::steady_clock::now();
      std::chrono::duration<double> time_span = std::chrono::duration_cast<std::chrono::duration<double>>(t2 - t1);
        all_time += time_span.count();
    }
    std::cout << "  插入EdgeBody_t time: " 
            << all_time / time
            << " sec" << std::endl;
  }
}


  // 测试复用set中的空间
if (0) {
  {
    double all_time = 0;
    double all_time_2 = 0;
    for (int t = 0; t < time; t++) {
      {
        std::set<int> set;
        std::chrono::steady_clock::time_point t1 = std::chrono::steady_clock::now();
        for (int i = 0; i < num/2; i++) {
          set.insert(i);
        }
        std::chrono::steady_clock::time_point t2 = std::chrono::steady_clock::now();
        std::chrono::duration<double> time_span = std::chrono::duration_cast<std::chrono::duration<double>>(t2 - t1);
        all_time += time_span.count();
      }
      {
        std::set<int> set;
        std::chrono::steady_clock::time_point t1 = std::chrono::steady_clock::now();
        for (int i = num/2; i < num; i++) {
          set.insert(i);
        }
        std::chrono::steady_clock::time_point t2 = std::chrono::steady_clock::now();
        std::chrono::duration<double> time_span = std::chrono::duration_cast<std::chrono::duration<double>>(t2 - t1);
        all_time_2 += time_span.count();
      }
    }
    std::cout << "  插入1int time: " 
            << all_time / time
            << " sec" << std::endl;
    std::cout << "  插入2int time: " 
            << all_time_2 / time
            << " sec" << std::endl;
  }
  {
    double all_time = 0;
    double all_time_2 = 0;
    for (int t = 0; t < time; t++) {
        std::set<int> set;
      {
        std::chrono::steady_clock::time_point t1 = std::chrono::steady_clock::now();
        for (int i = 0; i < num/2; i++) {
          set.insert(i);
        }
        std::chrono::steady_clock::time_point t2 = std::chrono::steady_clock::now();
        std::chrono::duration<double> time_span = std::chrono::duration_cast<std::chrono::duration<double>>(t2 - t1);
        all_time += time_span.count();
      }
      {
        // std::set<int> set;
        set.clear();
        std::chrono::steady_clock::time_point t1 = std::chrono::steady_clock::now();
        for (int i = num/2; i < num; i++) {
          set.insert(i);
        }
        std::chrono::steady_clock::time_point t2 = std::chrono::steady_clock::now();
        std::chrono::duration<double> time_span = std::chrono::duration_cast<std::chrono::duration<double>>(t2 - t1);
        all_time_2 += time_span.count();
      }
    }
    std::cout << "  插入1int time: " 
            << all_time / time
            << " sec" << std::endl;
    std::cout << "  插入2int time: " 
            << all_time_2 / time
            << " sec" << std::endl;
  }


}


  return 0;
}

/*
output:

  插入int time: 0.554694 sec
  插入pair time: 0.6043 sec
  插入EdgeBody_t time: 0.92341 sec
  插入Edge time: 1.14627 sec
  插入Edge time: 1.21134 sec
  插入Edge2 time: 1.39758 sec
  插入Edge time: 1.23278 sec
  插入EdgeBody_t time: 1.10425 sec

*/