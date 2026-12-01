// #define TEST_MEM_TIME_QPS
#define TEST_P99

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

#include "app/bfs.h"
#include "app/tc.h"
#include "app/sssp.h"
#include "app/pagerank.h"
#include "app/scan.h"
#include "app/khop.h"
#include "app/lp.h"
#include "app/ppr.h"
#include "app/cc.h"
#include "core/flags.h"

void load_data(GraphData<vertex_t>& graphdata) {
  std::string dataset_name = FLAGS_dataset_name; // uk-2002 google uk-2005
  std::string input_filename = FLAGS_dataset_path;

  double before = utils::get_memory_usage();
  graphdata.load(input_filename);
  // graphdata.count_info();
  // graph.print_graph();
  if (FLAGS_shuffle_edge == true 
      && dataset_name.find("sf") == std::string::npos) {
    graphdata.shuffle_edge();
    // graphdata.WriteToBinaryFile(input_filename + ".b.random.b");
  } else {
    std::cout << " no shuffle edges." << std::endl;
  }
  double over = utils::get_memory_usage();
  printf("  @Load dataset Memory usage(GB): %.3f\n", over - before);
}

vertex_t random_uniform_int(const vertex_t min = 0, const vertex_t max = 1) {
  unsigned seed = 2000;
  static thread_local std::mt19937 generator(seed);
  std::uniform_int_distribution<vertex_t> distribution(min, max);
  return distribution(generator);
}



void run_app(GraphData<vertex_t>& graphdata, lsmgraph::LSMGraph *txn){
      /******************************** Test APP ********************************/
    std::string alg_app = FLAGS_alg_app;
    int repeat_time = FLAGS_test_times;
    std::vector<std::string> alg_app_set = {
                                            "scan"
                                            ,"khop"
                                            ,"bfs"
                                            ,"pagerank"
                                            , "sssp"
                                            , "lp"
                                            , "tc"
                                            , "cc"
                                            };
    if (alg_app != "all") {
      alg_app_set.clear();
      // alg_app_set.emplace_back(alg_app);
      std::stringstream ss(alg_app);
      char delimiter = ',';
      std::string item;
      while (std::getline(ss, item, delimiter)) {
          if (!item.empty()) {
              alg_app_set.push_back(item);
              std::cout << item << std::endl;
          }
      }
    }

    // 拿到当前snapshot
    lsmgraph::SequenceNumber_t seq = txn->get_sequence();
    if (FLAGS_LOAD_OLD_DATA == true) {
      seq = lsmgraph::MAX_SEQ_ID;
    }
    std::cout << "\n Note readable seq: " << seq << std::endl;

    // 线程暂停1秒: 等数据落盘完成
    std::this_thread::sleep_for(std::chrono::seconds(3));

    for (auto& alg_app : alg_app_set) {
      std::cout << "\n--------------------Run " << alg_app 
                << "-------------------" << std::endl;
      double all_run_time = 0;
      double before = utils::get_memory_usage();
      for (int i = 0; i < repeat_time; i++) {
        std::cout << "  alg_app: " << alg_app << std::endl;
        std::chrono::steady_clock::time_point t1 = std::chrono::steady_clock::now();
        vertex_t vertex_num = graphdata.node_num;
        double before = utils::get_memory_usage();
        if (alg_app == "bfs") {
          run_bfs(txn, seq);
        } else if (alg_app == "cc") {
          run_cc(txn, seq);
        } else if (alg_app == "tc") {
          run_tc(txn, seq);
        } else if (alg_app == "sssp") {
          run_sssp(txn, seq);
        } else if (alg_app == "pagerank") {
          run_pagerank(*txn, seq);
        } else if (alg_app == "ppr") {
          run_ppr(*txn, seq);
        } else if (alg_app == "lp") {
          run_lp(*txn, seq);
        } else if (alg_app == "scan") {
          run_scan(txn, seq);
        } else if (alg_app == "khop") {
          run_khop(txn, FLAGS_khop, seq);
        } else {
          std::cout << "No this type, alg_app_type=" << alg_app << std::endl;
        }
        std::chrono::steady_clock::time_point t2 
            = std::chrono::steady_clock::now();
        std::chrono::duration<double> time_span 
            = std::chrono::duration_cast<std::chrono::duration<double>>(t2 - t1);
        all_run_time += time_span.count();
        double over = utils::get_memory_usage();
        std::cout << " run_time=" << time_span.count() 
                  << " run_mem=" << (over - before)
                  << std::endl;
        utils::get_io_info(alg_app + "_" + std::to_string(i) + "_");
      }

      std::cout << "Run time(sec): " << std::endl;
      std::cout << "  @" << alg_app << ": " 
                << all_run_time / repeat_time
                << std::endl;
      double over = utils::get_memory_usage();
      printf("  %s Memory usage(GB): %.3f\n", alg_app.c_str(), over - before);

      txn->breakdown(alg_app);
    }

    utils::get_io_info("app_");
}

int main(int argc, char** argv) {
  std::cout<<"ok!\n";
    google::ParseCommandLineFlags(&argc, &argv, true);
    
    std::cout << "Total test started" << std::endl;
    
    // 这里可以添加测试逻辑
     lsmgraph::LSMGraph *txn;
     std::string db_path = FLAGS_db_path;
    lsmgraph::LSMGraph::open(db_path, 100, &txn);  // ssd
    for (vertex_t i = 0; i < 100; i++) {
        std::string data = std::to_string(i);
        auto src = txn->new_vertex();
        // std::cout << " src=" << src << std::endl;
        // ToDo:
        txn->put_vertex(src, data);
      }
    for(vertex_t i = 0; i < 100; i+=2){
      for(vertex_t j = 0; j < 100; j+=3){
        vertex_t src = i;
        vertex_t dst = j;
        std::string property = "edge_" + std::to_string(src) + "_" + std::to_string(dst);
        txn->put_edge(src, dst, property);
      }
    }
        
    for(vertex_t i = 0; i < 100; i+=2){
      for(vertex_t j = 0; j < 100; j+=3){
        vertex_t src = i;
        vertex_t dst = j;
        std::string property;
        txn->get_edge(src, dst, &property);
        std::cout<<"src="<<src<<" dst="<<dst<<" property="<<property<<std::endl;
      }
    }
    
    
    google::ShutDownCommandLineFlags();
    return 0;
}