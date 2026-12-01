// #define TEST_MEM_TIME_QPS

#include "util/loader.h"
#include "lsmstore.h"
#include "core/types.h"
#include "core/graph/vertex.h"
#include "core/graph/edge.h"
#include <string.h>
#include <iostream>
#include <fstream>
#include <algorithm>
#include <chrono>
#include <omp.h>

using vertex_t = lsmgraph::VertexId_t;

#include "core/flags.h"


using namespace lsmgraph;

// Data: 平均度数: 1 2 4 8 16 32 64 128 256 512 1024

// NOTE： 测试：/home/yusong/code/LSMGraph/core/neighbors.h:
//             553行`height = RandomHeight();` 注释和不注释

int main(int argc, char **argv) {

  // using NeighBors = SkipList<Edge, EdgeComparator>;  // 支持读写并发
  using NeighBors = NewEdgeSL;   // 无序的支持读写并发,排序的会有数组移动不支持并发
  // using NeighBors = List;  // 支持读写并发

  // NeighBors neighbors = NeighBors();

  // load
  string filename = argv[1];
  ifstream infile;
  infile.open(filename);
  // ifstream infile("/data/diff_avgdegree/avgdegree_1.e");
  vector<pair<int, int>> edges;
  int u, v;
  int max_id = 0;
  while (infile >> u >> v)
  {
      edges.emplace_back(make_pair(u, v));
      max_id = max(max_id, u);
      max_id = max(max_id, v);
  }
  infile.close();
  int edge_num = edges.size();
  cout << "============================================ " << endl;
  cout << "edge_num = " << edges.size() << endl;
  int vertex_num = max_id + 1;
  cout << "vertex_num = " << vertex_num << endl;

  double insert_time_sum = 0;
  double query_time_sum = 0;
  double travel_time_sum = 0;
  int test_time = 5;

  for (int test_i = 0; test_i < test_time; test_i++) {
    std::vector<NeighBors> neighbors(vertex_num);  // TODO: vertex_num

    // insert each edge
    std::chrono::steady_clock::time_point t1 = std::chrono::steady_clock::now();
    for(auto edge : edges){
      VertexId_t src = edge.first;
      VertexId_t dst = edge.second;
      SequenceNumber_t seq = 1;
      Marker_t marker = 0; 
      EdgeProperty_t property = std::to_string(src) + "-" + std::to_string(dst);
      neighbors[src].put_edge(dst, seq, marker, property);
    }
    std::chrono::steady_clock::time_point t2 = std::chrono::steady_clock::now();
    std::chrono::duration<double> insert_edge_time = std::chrono::duration_cast<std::chrono::duration<double>>(t2 - t1);
    std::cout << "insert_edge_time:\t" << insert_edge_time.count() << std::endl;
    insert_time_sum += insert_edge_time.count();

    // VertexId_t src = 2;
    // VertexId_t dst = 9;
    // SequenceNumber_t seq = 1;
    // Marker_t marker = 0; 
    // EdgeProperty_t property = std::to_string(src) + "-" + std::to_string(dst);
    // neighbors[src].put_edge(dst, seq, marker, property);


    // query edges of graph 20%
    std::string p;
    int edgesToProcess = edge_num * 0.2; 
    int processedEdges = 0; 

    std::chrono::steady_clock::time_point t3 = std::chrono::steady_clock::now();
    for(auto edge : edges){
      if (processedEdges >= edgesToProcess) break;

      VertexId_t src = edge.first;
      VertexId_t dst = edge.second;
      neighbors[src].get(dst, &p);
      // std::cout << "p=" << p << std::endl;

      processedEdges++;
    }
    std::chrono::steady_clock::time_point t4 = std::chrono::steady_clock::now();
    std::chrono::duration<double> query_edge_time = std::chrono::duration_cast<std::chrono::duration<double>>(t4 - t3);
    std::cout << "query_edge_time:\t" << query_edge_time.count() << std::endl;
    query_time_sum += query_edge_time.count();

    // travel
    size_t sum_src_id = 0;
    size_t sum_dst_id = 0;
    std::chrono::steady_clock::time_point t5 = std::chrono::steady_clock::now();
    for (VertexId_t src = 0; src < vertex_num; src++) {
      NeighBors::MemEdgeIterator it = NeighBors::MemEdgeIterator(
                    &neighbors[src]);
      for (; it.valid(); it.next()) {
        sum_src_id += src;
        sum_dst_id += it.dst_id();
      }
    }
    std::chrono::steady_clock::time_point t6 = std::chrono::steady_clock::now();
    std::chrono::duration<double> travel_time = std::chrono::duration_cast<std::chrono::duration<double>>(t6 - t5);
    std::cout << "travel_time:\t" << travel_time.count() << std::endl;
    travel_time_sum += travel_time.count();

    std::cout << "sum_src_id = " << sum_src_id << std::endl <<"sum_dst_id = " << sum_dst_id << std::endl;
    cout << "============================================ " << endl;
  }

  std::cout << "@insert_time_ave:\t" << insert_time_sum/test_time << std::endl;
  std::cout << "@query_time_ave:\t" << query_time_sum/test_time << std::endl;
  std::cout << "@travel_time_ave:\t" << travel_time_sum/test_time << std::endl;

  return 0;
}

// make test_skiplist && ./test_skiplist