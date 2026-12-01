#include <set>
#include <string>
#include <iostream>
#include <unordered_map>
#include <chrono>
#include <vector>
#include <algorithm>
#include <random>
#include <memory.h>
#include <queue>
#include <fstream>
#include "include/edge.h"
#include "../util/arena.h"
#include "../MemTable.h"

int main () {
  // cmd: g++ test_arena.cpp -std=c++17 && ./a.out

    lsmgraph::Arena<lsmgraph::NewEdge> edge_arena(1 << 20);
    size_t num = 1048576;

    {
        std::unordered_map<lsmgraph::VertexId_t, lsmgraph::NewEdge*> vertex_map;
        vertex_map.reserve(1<<20);
        std::chrono::steady_clock::time_point t1 = std::chrono::steady_clock::now();
        for (int i = 0; i < num; i++) {
            auto tempEdge_ = edge_arena.GetANode();
            vertex_map.emplace(i, tempEdge_);
            // std::cout << "i=" << i << " is_full=" << tempEdge_->isfull() << std::endl;
            // std::cout << "i=" << i << " is_full=" << vertex_map[i]->isfull() << std::endl;
        }

        std::cout << "\n vertex_map.size=" << vertex_map.size() << std::endl;
        std::cout << " vertex_map.max_size=" << vertex_map.max_size() << std::endl;

        edge_arena.Reset();
        std::chrono::steady_clock::time_point t2 = std::chrono::steady_clock::now();
        std::chrono::duration<double> time_span = std::chrono::duration_cast<std::chrono::duration<double>>(t2 - t1);
        std::cout << "  Arena time: " 
                  << time_span.count()
                  << " sec" << std::endl;
    }

    {
        std::unordered_map<lsmgraph::VertexId_t, lsmgraph::NewEdge*> vertex_map;
        vertex_map.reserve(1<<20);
        std::chrono::steady_clock::time_point t1 = std::chrono::steady_clock::now();
        for (int i = 0; i < num; i++) {
            lsmgraph::NewEdge *tempEdge_ = new lsmgraph::NewEdge();
            vertex_map.emplace(i, tempEdge_);
            // std::cout << "i=" << i << " is_full=" << tempEdge_->isfull() << std::endl;
            // std::cout << "i=" << i << " is_full=" << vertex_map[i]->isfull() << std::endl;
        }

        std::cout << "\n vertex_map.size=" << vertex_map.size() << std::endl;
        std::cout << " vertex_map.max_size=" << vertex_map.max_size() << std::endl;

        std::chrono::steady_clock::time_point t2 = std::chrono::steady_clock::now();
        std::chrono::duration<double> time_span = std::chrono::duration_cast<std::chrono::duration<double>>(t2 - t1);
        std::cout << "  New edge time: " 
                  << time_span.count()
                  << " sec" << std::endl;
    }

  return 0;
}

/*
output:

 nodelist_.size()=1048576

 vertex_map.size=1048576
 vertex_map.max_size=768614336404564650
  Arena time: 0.242531 sec

 vertex_map.size=1048576
 vertex_map.max_size=768614336404564650
  New edge time: 0.473876 sec

*/