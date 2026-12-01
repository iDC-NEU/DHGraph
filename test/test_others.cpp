#include <string>
#include <iostream>
#include <unordered_map>
#include <chrono>
#include <vector>
#include <algorithm>
#include <random>
#include <set>

#define  FirstEdgeNum 5

class Edge {
public:
  uint64_t a[5];
};

class NewEdge
{
public:
  bool full_;//判断数组是否装满
  Edge dst_[FirstEdgeNum];
  int cnt_=2;
  std::set<Edge> *list_;
};

int main () {
  // cmd: g++ test_others.cpp && ./a.out

  int vertex_node_num = 916428;
  {
    // 普通
    std::unordered_map<int, int> vertex_map;
    std::vector<int> id_s(vertex_node_num);
    for (int i = 0; i < vertex_node_num; i++) {
      id_s.push_back(i);
    }
    std::mt19937 g(0);
    std::shuffle(id_s.begin(), id_s.end(), g);
    
    std::chrono::steady_clock::time_point t1 = std::chrono::steady_clock::now();
    for (auto i : id_s) {
      vertex_map.emplace(i, 0);
    }

    std::chrono::steady_clock::time_point t2 = std::chrono::steady_clock::now();
    std::chrono::duration<double> time_span = std::chrono::duration_cast<std::chrono::duration<double>>(t2 - t1);
    std::cout << "  插入int time 1: " 
            << time_span.count()
            << " sec" << std::endl;
    std::cout << "    map.size=" << vertex_map.size() << std::endl;
  }

  {
    // no if
    std::unordered_map<int, NewEdge*> vertex_map;
    std::vector<int> id_s(vertex_node_num);
    for (int i = 0; i < vertex_node_num; i++) {
      id_s.push_back(i);
    }
    std::mt19937 g(0);
    std::shuffle(id_s.begin(), id_s.end(), g);
    
    std::chrono::steady_clock::time_point t1 = std::chrono::steady_clock::now();
    for (auto i : id_s) {
      NewEdge *tempEdge_ = new NewEdge();
      vertex_map.emplace(i, tempEdge_);
    }

    std::chrono::steady_clock::time_point t2 = std::chrono::steady_clock::now();
    std::chrono::duration<double> time_span = std::chrono::duration_cast<std::chrono::duration<double>>(t2 - t1);
    std::cout << "  插入对象 time 2: " 
            << time_span.count()
            << " sec" << std::endl;
    std::cout << "    map.size=" << vertex_map.size() << std::endl;
  }

  {
    // 插入前加if
    std::unordered_map<int, NewEdge*> vertex_map;
    std::vector<int> id_s(vertex_node_num);
    for (int i = 0; i < vertex_node_num; i++) {
      id_s.push_back(i);
    }
    std::mt19937 g(0);
    std::shuffle(id_s.begin(), id_s.end(), g);
    
    std::chrono::steady_clock::time_point t1 = std::chrono::steady_clock::now();
    for (auto i : id_s) {
      if (vertex_map.find(i) == vertex_map.end()) {
        NewEdge *tempEdge_ = new NewEdge();
        vertex_map.emplace(i, tempEdge_);
      }
    }

    std::chrono::steady_clock::time_point t2 = std::chrono::steady_clock::now();
    std::chrono::duration<double> time_span = std::chrono::duration_cast<std::chrono::duration<double>>(t2 - t1);
    std::cout << "  **插入前加if time 3: " 
            << time_span.count()
            << " sec" << std::endl;
    std::cout << "    map.size=" << vertex_map.size() << std::endl;
  }
  {
    // 提前分配空间
    std::unordered_map<int, NewEdge*> vertex_map;
    vertex_map.reserve(vertex_node_num);
    std::vector<int> id_s(vertex_node_num);
    for (int i = 0; i < vertex_node_num; i++) {
      id_s.push_back(i);
    }
    std::mt19937 g(0);
    std::shuffle(id_s.begin(), id_s.end(), g);
    
    std::chrono::steady_clock::time_point t1 = std::chrono::steady_clock::now();
    for (auto i : id_s) {
      if (vertex_map.find(i) == vertex_map.end()) {
        NewEdge *tempEdge_ = new NewEdge();
        vertex_map.emplace(i, tempEdge_);
      }
    }

    std::chrono::steady_clock::time_point t2 = std::chrono::steady_clock::now();
    std::chrono::duration<double> time_span = std::chrono::duration_cast<std::chrono::duration<double>>(t2 - t1);
    std::cout << "  提前分配map空间 time 4: " 
            << time_span.count()
            << " sec" << std::endl;
    std::cout << "    map.size=" << vertex_map.size() << std::endl;
  }
  {
    // 提前分配空间, 提前申请对象
    std::unordered_map<int, NewEdge*> vertex_map;
    vertex_map.reserve(vertex_node_num);
    std::vector<int> id_s(vertex_node_num);
    for (int i = 0; i < vertex_node_num; i++) {
      id_s.push_back(i);
    }
    std::mt19937 g(0);
    std::shuffle(id_s.begin(), id_s.end(), g);

    std::vector<NewEdge*> free_nodes(vertex_node_num);
    for (int i = 0; i < vertex_node_num; i++) {
      NewEdge *tempEdge_ = new NewEdge();
      free_nodes.push_back(tempEdge_);
    }
    
    std::chrono::steady_clock::time_point t1 = std::chrono::steady_clock::now();
    for (auto i : id_s) {
      if (vertex_map.find(i) == vertex_map.end()) {
        NewEdge *tempEdge_ = free_nodes.back();
        free_nodes.pop_back();
        vertex_map.emplace(i, tempEdge_);
      }
    }
    std::chrono::steady_clock::time_point t2 = std::chrono::steady_clock::now();
    std::chrono::duration<double> time_span = std::chrono::duration_cast<std::chrono::duration<double>>(t2 - t1);
    std::cout << "  提前分配map空间, 提前申请edge对象 time 5: " 
            << time_span.count()
            << " sec" << std::endl;
    std::cout << "    map.size=" << vertex_map.size() << std::endl;
  }
  {
    // 提前分配空间, 提前申请对象
    std::unordered_map<int, NewEdge*> vertex_map;
    vertex_map.reserve(vertex_node_num);
    std::vector<int> id_s(vertex_node_num);
    for (int i = 0; i < vertex_node_num; i++) {
      id_s.push_back(i);
    }
    std::mt19937 g(0);
    std::shuffle(id_s.begin(), id_s.end(), g);

    std::vector<NewEdge*> free_nodes(vertex_node_num);
    for (int i = 0; i < vertex_node_num; i++) {
      NewEdge *tempEdge_ = new NewEdge();
      free_nodes.push_back(tempEdge_);
    }
    
    int prt_i = 0;
    std::chrono::steady_clock::time_point t1 = std::chrono::steady_clock::now();
    for (auto i : id_s) {
      if (vertex_map.find(i) == vertex_map.end()) {
        NewEdge *tempEdge_ = free_nodes[prt_i++];
        vertex_map.emplace(i, tempEdge_);
      }
    }
    std::chrono::steady_clock::time_point t2 = std::chrono::steady_clock::now();
    std::chrono::duration<double> time_span = std::chrono::duration_cast<std::chrono::duration<double>>(t2 - t1);
    std::cout << "  提前分配map空间, 提前申请edge对象 time 6: " 
            << time_span.count()
            << " sec" << std::endl;
    std::cout << "    map.size=" << vertex_map.size() << std::endl;
  }
  {
    // 提前分配空间, 提前申请对象
    std::unordered_map<int, NewEdge*> vertex_map;
    vertex_map.reserve(vertex_node_num);
    std::vector<int> id_s(vertex_node_num);
    for (int i = 0; i < vertex_node_num; i++) {
      id_s.push_back(i);
    }
    std::mt19937 g(0);
    std::shuffle(id_s.begin(), id_s.end(), g);

    
    int prt_i = 0;
    std::vector<NewEdge> free_nodes(vertex_node_num);
    
    std::chrono::steady_clock::time_point t1 = std::chrono::steady_clock::now();
    for (auto i : id_s) {
      if (vertex_map.find(i) == vertex_map.end()) {
        NewEdge& tempEdge_ = free_nodes[prt_i++];
        vertex_map.emplace(i, &tempEdge_);
      }
    }
    std::chrono::steady_clock::time_point t2 = std::chrono::steady_clock::now();
    std::chrono::duration<double> time_span = std::chrono::duration_cast<std::chrono::duration<double>>(t2 - t1);
    std::cout << "  提前分配map空间, 提前申请edge对象 time 7: " 
            << time_span.count()
            << " sec" << std::endl;
    std::cout << "    map.size=" << vertex_map.size() << std::endl;
  }
}