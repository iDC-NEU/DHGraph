#include "../util/loader.h"
#include "lsmstore.h"
#include "SkipList.h"
#include "types.h"
#include "vertex.h"
#include "edge.h"
#include <string.h>
#include <iostream>
#include <fstream>
#include <algorithm>
#include <chrono>

int main(int argc, char** argv) {
  lsmgraph::LSMStore gStore("./graphdata");

  // std::string input_filename = "../dataset/test.e";
  std::string input_filename = "/home/yusong/dataset/google/google.e";
  // std::string input_filename = "/media/yusong/3c27b4ef-6251-475f-9ffb-ab809b2da7b2/dataset/uk-2002/uk-2002.e";
  // std::string dataset_name = "google"; // uk-2002 google
  // std::string input_filename = "/mnt2/neu/yusong/dataset/large/" + dataset_name + "/" + dataset_name + ".e";
  GraphData<lsmgraph::VertexId_t> graph(input_filename);
  graph.shuffle_edge();
  // graph.print_graph();

  /***************************** Test Insert Edge *****************************/
  std::cout << "\n--------------------Insert Edge-------------------" << std::endl;
  // double insert_time = clock();
  std::chrono::steady_clock::time_point t1 = std::chrono::steady_clock::now();
  for (auto e : graph.edges_pairs) {
    lsmgraph::VertexId_t src = e.first;
    lsmgraph::VertexId_t dis = e.second;
    std::string property = std::to_string(e.first) + "-" + std::to_string(e.second);
    gStore.put_edge(src, dis, property);
  }
  std::chrono::steady_clock::time_point t2 = std::chrono::steady_clock::now();
  std::chrono::duration<double> time_span = std::chrono::duration_cast<std::chrono::duration<double>>(t2 - t1);
  std::cout << "  Insert edge time: " 
          << time_span.count()
          << " sec" << std::endl;

  std::cout << "\n******** Finish all the tests! **************\n\n" << std::endl;
  return 0;
}
