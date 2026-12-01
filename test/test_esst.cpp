#include "core/lsmstore.h"
#include <iostream>
#include "core/types.h"
#include "core/graph/vertex.h"
#include "core/graph/edge.h"
#include <string.h>
#include "core/MemTable.h"
#include <thread>
#include <chrono>
#include "util/rocksdb/heap.h"

using namespace std::chrono_literals;

// 必须在debug模型实现运行!!!

int main()
{

  lsmgraph::ROCKSDB_NAMESPACE::BinaryHeap<int*, std::less<int*>> minheap;
  // std::priority_queue<int*, std::vector<int*>,std::less<int*>> minheap;


  std::vector<int> vec = {1, 5, 6, 7, 8, 9};
  for (auto& v : vec) {
    minheap.push(&v);
  }

  while (!minheap.empty()) {
    int* v = minheap.top();
    minheap.pop();
    std::cout << (*v) << std::endl;
  }


  /***************************** Test Insert Edge *****************************/
  std::cout << "---------------- test Insert Edge (mem)----------" << std::endl;
  // lsmgraph::LSMStore gStore("./graphdata", 100);
  lsmgraph::LSMGraph *gStore_p;
  lsmgraph::LSMGraph::open("./lsmgraph_data", 100, &gStore_p);  // ssd
  lsmgraph::LSMGraph& gStore = *(gStore_p);

  FLAGS_OPEN_SSTDATA_CACHE = false;

  lsmgraph::EdgeProperty_t property = "abc";
  gStore.put_edge(0, 2, "0-2");
  gStore.put_edge(0, 0, "0-0");
  gStore.put_edge(1, 2, "1-2");
  gStore.put_edge(2, 3, "2-32");
  gStore.put_edge(3, 4, "3-4");
  gStore.put_edge(4, 5, "4-5");
  gStore.put_edge(5, 6, "5-6");
  gStore.put_edge(5, 1, "5-1");
  gStore.put_edge(5, 7, "5-7");
  gStore.put_edge(5, 2, "2-2");
  gStore.put_edge(6, 7, "6-7");
  gStore.put_edge(6, 1, "6-1");
  gStore.put_edge(0, 1, "0-1");
  gStore.put_edge(12, 15, "12-15");
   //gStore.print_memTable("test Insert Edge");
  std::cout << "-------------------------------------------\n\n\n" << std::endl;


  // /*****************************  Test del Edge  *****************************/
  std::cout << "----------------  test del Edge ----------" << std::endl;
  assert(gStore.del_edge(0, 0) == lsmgraph::Status::kOk);
  assert(gStore.del_edge(0, 1) == lsmgraph::Status::kOk);
  assert(gStore.del_edge(4, 5) == lsmgraph::Status::kOk);
  assert(gStore.del_edge(5, 6) == lsmgraph::Status::kOk);
  assert(gStore.del_edge(6, 1) == lsmgraph::Status::kOk);
  assert(gStore.del_edge(6, 6) == lsmgraph::Status::kNotFound);
  assert(gStore.del_edge(0, 6) == lsmgraph::Status::kNotFound);
  assert(gStore.del_edge(9, 9) == lsmgraph::Status::kNotFound);
  assert(gStore.del_edge(0, 0) == lsmgraph::Status::kDelete);


  std::cout << " sleep..." << std::endl;
  std::this_thread::sleep_for(2000ms); // 线程休眠5ms

  // /*****************************  Test get Edge  *****************************/
  std::cout << "\n\n----------------  test get Edge ----------" << std::endl;
//   lsmgraph::EdgeProperty_t res_property = "";
  std::string res_property = "";
  assert(gStore.get_edge(0, 0, &res_property) == lsmgraph::Status::kDelete);
  assert(res_property == "");

  res_property = "";
  assert(gStore.get_edge(0, 1, &res_property) == lsmgraph::Status::kDelete);
  assert(res_property == "");

  res_property = "";
  assert(gStore.get_edge(4, 5, &res_property) == lsmgraph::Status::kDelete);
  assert(res_property == "");

  res_property = "";
  assert(gStore.get_edge(5, 6, &res_property) == lsmgraph::Status::kDelete);
  assert(res_property == "");

  res_property = "";
  assert(gStore.get_edge(6, 1, &res_property) == lsmgraph::Status::kDelete);
  assert(res_property == "");

  res_property = "";
  assert(gStore.get_edge(0, 2, &res_property) == lsmgraph::Status::kOk);
  assert(res_property == "0-2");

  res_property = "";
  assert(gStore.get_edge(6, 7, &res_property) == lsmgraph::Status::kOk);
  assert(res_property == "6-7");


  res_property = "";
  assert(gStore.get_edge(12, 15, &res_property) == lsmgraph::Status::kOk);
  std::cout << "res_property=" << res_property << std::endl;
  const char* dataPtr = res_property.data();
  std::cout << "res_property: " << static_cast<const void*>(dataPtr) << std::endl;
  assert(res_property == "12-15");


  gStore.put_edge(0, 0, "0-0-2");
  gStore.put_edge(0, 1, "0-1-2");
  gStore.put_edge(4, 5, "4-5");
  gStore.put_edge(4, 6, "4-6");
  gStore.put_edge(11, 12, "11-12");

  std::cout << " sleep..." << std::endl;
  std::this_thread::sleep_for(2000ms); // 线程休眠5ms

  res_property = "";
  std::cout << " gStore.get_edge(0, 0, &res_property)=" << gStore.get_edge(0, 0, &res_property) << std::endl;
  assert(gStore.get_edge(0, 0, &res_property) == lsmgraph::Status::kOk);
  assert(res_property == "0-0-2");

  res_property = "";
  assert(gStore.get_edge(0, 1, &res_property) == lsmgraph::Status::kOk);
  assert(res_property == "0-1-2");

  res_property = "";
  assert(gStore.get_edge(4, 5, &res_property) == lsmgraph::Status::kOk);
  assert(res_property == "4-5");

  res_property = "";
  assert(gStore.get_edge(4, 6, &res_property) == lsmgraph::Status::kOk);
  assert(res_property == "4-6");

  res_property = "";
  assert(gStore.get_edge(11, 12, &res_property) == lsmgraph::Status::kOk);
  assert(res_property == "11-12");

  assert(gStore.del_edge(4, 5) == lsmgraph::Status::kOk);

  std::cout << "\n\n-------------------------------------------\n\n\n" << std::endl;


  /***************************** Test Get Edges *****************************/
  std::cout << "---------------- test Get Edges ----------" << std::endl;
  std::vector<lsmgraph::Edge> edges; 

  gStore.print_memTable("test Get Edges");

  std::cout << " ++find all adj edges of vertex 0:" << std::endl;
  edges.clear();
  gStore.get_edges(0, edges);
  std::cout << "    edges.size=" << edges.size() << std::endl;
  for(auto e : edges) {
    e.print();
  }
  std::cout << "----------------------------------------------" << std::endl;

  std::cout << " ++find all adj edges of vertex 4:" << std::endl;
  edges.clear();
  gStore.get_edges(4, edges);
  std::cout << "    edges.size=" << edges.size() << std::endl;
  for(auto e : edges) {
    e.print();
  }
  std::cout << "----------------------------------------------" << std::endl;


  // gStore.print_memTable("test Get Edges");

  std::cout << "-------------------------------------------\n\n\n" << std::endl;


  std::cout << "******** Finish all the tests! **************\n\n\n" << std::endl;
  
  delete gStore_p;

  return 0;
}
