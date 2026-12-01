#include "lsmstore.h"
#include "SkipList.h"
#include <iostream>
#include "types.h"
#include "vertex.h"
#include "edge.h"
#include <string.h>

int main(int argc, char** argv)
{
  google::ParseCommandLineFlags(&argc, &argv, true);
  // lsmgraph::KVStore kvStore("./data");
  // kvStore.put(1, "1");
  // kvStore.put(2, "2");
  // kvStore.put(3, "3");

  // lsmgraph::VertexId_t id_1 = 1;
  // kvStore.put(id_1, "key1");

  // std::cout << kvStore.get(1) << std::endl;
  // std::cout << kvStore.get(2) << std::endl;
  // std::cout << kvStore.get(3) << std::endl;


  /***************************** Test Vertex **********************************/
  std::cout << "---------------- test vertex ---------------------" << std::endl;
  lsmgraph::VertexProperty_t vproperty = {'a', 'b', 'c', 'd', 'e', 'f', 'g', 'h'};
  // std::string str(15, 'a');
  // // strcpy(vproperty, str.c_str());
  // str.copy(vproperty, str.length() + 1);
  lsmgraph::Vertex vertex(0, 01, 0x11, vproperty);
  vertex.print();
  vertex.set_id(12);
  std::cout << " id=" << vertex.id() << "\n\n\n"  << std::endl;


  /***************************** Test Edge **********************************/
  std::cout << "---------------- test edge ---------------------" << std::endl;
  lsmgraph::Edge edge(2, 3, 01, 0x22, 0, 0x33);
  edge.print();
  edge.set_source(12);
  std::cout << " source=" << edge.source() << "\n\n\n" << std::endl;


  /***************************** Test Insert Edge *****************************/
  std::cout << "---------------- test Insert Edge (mem)----------" << std::endl;
  lsmgraph::EdgeProperty_t property = "abc";
  lsmgraph::VertexId_t src = 0;
  lsmgraph::VertexId_t dis = 0;
  lsmgraph::KVStore gStore("./graphdata");
  gStore.put_edge(src, dis, "0-0");
  gStore.put_edge(0, 2, "0-2");
  gStore.put_edge(1, 2, "1-2");
  gStore.put_edge(2, 3, "2-3");
  gStore.put_edge(3, 4, "3-4");
  gStore.put_edge(4, 5, "4-5");
  gStore.put_edge(5, 6, "5-6");
  gStore.put_edge(5, 1, "5-1");
  gStore.put_edge(5, 7, "5-7");
  gStore.put_edge(5, 2, "2-2");
  gStore.put_edge(6, 7, "6-7");
  gStore.put_edge(6, 1, "6-1");
  gStore.put_edge(0, 1, "0-1");
  gStore.print_memTable("skiplist");
  std::cout << "---finish insert edge.\n\n\n" << std::endl;


  /*****************************  Test get Edge  *****************************/
  std::cout << "----------------  test get Edge (mem)----------" << std::endl;

  std::string res_property = "";
  std::cout << "search 0,0, result:" << gStore.get_edge(0, 0, &res_property) << " property=" << res_property << std::endl;
  res_property = "";
  std::cout << "search 0,1, result:" << gStore.get_edge(0, 1, &res_property) << " property=" << res_property << std::endl;
  res_property = "";
  std::cout << "search 6,7, result:" << gStore.get_edge(6, 7, &res_property) << " property=" << res_property << std::endl;
  res_property = "";
  std::cout << "search 7,7, result:" << gStore.get_edge(7, 7, &res_property) << " property=" << res_property << std::endl;
  std::cout << "---finish get edge.\n\n\n" << std::endl;


  /*****************************  Test del Edge  *****************************/
  std::cout << "----------------  test del Edge (mem)----------" << std::endl;

  std::cout << "del_edge 0,0, result:" << gStore.del_edge(0, 0) << std::endl;
  std::cout << "del_edge 0,1, result:" << gStore.del_edge(0, 1) << std::endl;
  std::cout << "del_edge 4,5, result:" << gStore.del_edge(4, 5) << std::endl;
  std::cout << "del_edge 5,6, result:" << gStore.del_edge(5, 6) << std::endl;
  std::cout << "del_edge 6,1, result:" << gStore.del_edge(6, 1) << std::endl;
  std::cout << "del_edge 6,1, result:" << gStore.del_edge(6, 1) << std::endl;
  std::cout << "del_edge 6,6, result:" << gStore.del_edge(6, 6) << std::endl;
  std::cout << "del_edge 9,9, result:" << gStore.del_edge(9, 9) << std::endl;

  res_property = "";
  std::cout << "search 0,0, result:" << gStore.get_edge(0, 0, &res_property) << " property=" << res_property << std::endl;
  res_property = "";
  std::cout << "search 0,1, result:" << gStore.get_edge(0, 1, &res_property) << " property=" << res_property << std::endl;
  res_property = "";
  std::cout << "search 4,5, result:" << gStore.get_edge(4, 5, &res_property) << " property=" << res_property << std::endl;
  res_property = "";
  std::cout << "search 5,6, result:" << gStore.get_edge(5, 6, &res_property) << " property=" << res_property << std::endl;
  res_property = "";
  std::cout << "search 6,1, result:" << gStore.get_edge(6, 1, &res_property) << " property=" << res_property << std::endl;

  gStore.print_memTable("skiplist");

  gStore.put_edge(0, 1, "0-1_2");
  res_property = "";
  std::cout << "search   0,1, result:" << gStore.get_edge(0, 1, &res_property) << " property=" << res_property << std::endl;
  std::cout << "del_edge 0,1, result:" << gStore.del_edge(0, 1) << std::endl;
  res_property = "";
  std::cout << "search   0,1, result:" << gStore.get_edge(0, 1, &res_property) << " property=" << res_property << std::endl;

  gStore.print_memTable("skiplist");
  std::cout << "---finish del edge.\n\n\n" << std::endl;


  /*****************************  Test get Adj  *****************************/
  std::cout << "----------------  test get Adj (mem)----------" << std::endl;
  std::vector<lsmgraph::Edge> edges; 

  std::cout << " find all adj edges of vertex 0:" << std::endl;
  edges.clear();
  gStore.get_edges(0, edges);
  std::cout << "    edges.size=" << edges.size() << std::endl;
  for(auto e : edges) {
    e.print();
  }
  std::cout << "----------------------------------------------" << std::endl;

  std::cout << " find all adj edges of vertex 2:" << std::endl;
  edges.clear();
  gStore.get_edges(2, edges);
  std::cout << "    edges.size=" << edges.size() << std::endl;
  for(auto e : edges) {
    e.print();
  }
  std::cout << "----------------------------------------------" << std::endl;

  std::cout << " find all adj edges of vertex 5:" << std::endl;
  edges.clear();
  gStore.get_edges(5, edges);
  std::cout << "    edges.size=" << edges.size() << std::endl;
  for(auto e : edges) {
    e.print();
  }
  std::cout << "----------------------------------------------\n\n\n" << std::endl;

  // SkipList skipList;
  // skipList.put(1, "1");
  // skipList.put(2, "2");
  // skipList.put(3, "3");
  // skipList.save2SSTable(".", 1);

  google::ShutDownCommandLineFlags();

  return 0;
}
