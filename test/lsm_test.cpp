//
// Created by lyk on 2023/5/17.
//
#include "util/loader.h"
#include "lsmstore.h"
#include "core/types.h"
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
#include "core/flags.h"
#include "util/timer.h"
// #include "core/utils.h"

#define TEST_N 30 //00000 //00000 //00000
size_t edge_num = TEST_N * 5;


// cmd: make lsm_test && ./lsm_test -max_subcompactions=8 -thread_num=16 -shuffle_edge=true -memtable_num=2 -support_mulversion=1 -test_times=1 -read_p=10000 -reserve_node=1 -khop=2 -khop_num=1000 -ppr_threshold=0.0001 -ppr_maxstep=50 -source=0

int main(int argc, char** argv) {
    // cmd: make compaction-test && sudo ./compaction-test -dataset_name=google -alg_app=all -max_subcompactions=8 -thread_num=16 -shuffle_edge=true
    google::ParseCommandLineFlags(&argc, &argv, true);

    FLAGS_db_path = "/data/lsmgraph_data/compaction_test";
    std::string db_path = FLAGS_db_path; // "/data/lsmgraph_data/uk-2002"

#ifndef NDEBUG
    std::cout << "[Debug Mode...]" << std::endl;
#else
    std::cout << "[Release Mode...]" << std::endl;
#endif
    lsmgraph::LSMGraph *gStore;
    std::cout << "TEST_N=" << TEST_N << std::endl;
    std::cout << " edge_num=" << edge_num << std::endl;
    std::cout << " BODY_BUFFER_SIZE=" << lsmgraph::BODY_BUFFER_SIZE << std::endl;
    // lsmgraph::LSMGraph::open("./lsmgraph_data", TEST_N, &gStore);

    double open_before = utils::get_memory_usage();
    lsmgraph::LSMGraph::open(db_path, TEST_N, &gStore);
    double open_over = utils::get_memory_usage();
    printf("Open Memory usage: %.3f GB\n", open_over - open_before);

    auto seed = time(0);
    srand(0);
    std::vector<std::pair<int, int>> edges;
    edges.reserve(edge_num);
    for(int i=0; i<edge_num; i++) {
      lsmgraph::VertexId_t src = rand() % (TEST_N / 1);
      lsmgraph::VertexId_t dst = rand() % (TEST_N / 1);
      edges.emplace_back(src, dst);
      std::cout << " src=" << src
                << " dst=" << dst
                << std::endl;
    }

    {
      std::cout << "\n--------------Graph Write vertex ----------" << std::endl;
      double before = utils::get_memory_usage();
      for (int i = 0; i < TEST_N; i++) {
        gStore->new_vertex(i);
      }
      double over = utils::get_memory_usage();
      printf("Vertex Memory usage: %.3f GB\n", over - before);
      utils::get_io_info("wv_");
    }

  
    Timer t;
    // debug
    FLAGS_thread_num= 1;

    {
      std::cout << "\n---------------Graph Write edge -----------" << std::endl;
      std::cout << " Test write:" << std::endl;
      double before = utils::get_memory_usage();
      #pragma omp parallel for num_threads(FLAGS_thread_num)
      for(int i = 0; i < edge_num; i++) {
        // printf("ID: %d, Max threads: %d, Num threads: %d \n",omp_get_thread_num(),
        //        omp_get_max_threads(), omp_get_num_threads());
        lsmgraph::VertexId_t src = edges[i].first;
        lsmgraph::VertexId_t dst = edges[i].second;
        // std::cout << " i=" << i
        //           << " src=" << src
        //           << " dst=" << dst
        //           << " p=" << std::to_string(src)+"-"+std::to_string(dst)
        //           << std::endl;

        // if (i == 6) {
        //   gStore->del_edge(3, 6);
        // } else if (i == 10) {
        //   gStore->del_edge(9, 1);
        // } else if (i == 15) {
        //   gStore->del_edge(0, 6);
        // }
        // if (i == 6) {
        //   gStore->del_edge_sep(3, 6);
        // } else if (i == 10) {
        //   gStore->del_edge_sep(9, 1);
        // } else if (i == 15) {
        //   gStore->del_edge_sep(0, 6);
        // }

        if (FLAGS_LOAD_OLD_DATA == false) {
          gStore->put_edge(src, dst, std::to_string(src)+"-"+std::to_string(dst));
        }
      }
      std::cout << " finish write." << std::endl;
      double over = utils::get_memory_usage();
      printf("Edge Memory usage: %.3f GB\n", over - before);
      std::cout << " write_time=" << t.GetDurationSec() 
                << " sec" << std::endl;
      std::cout << " write iops(Mops): " 
                << edge_num/t.GetDurationUs()
                << " QPS: " << edge_num/t.GetDurationSec()
                << std::endl;
      t.Reset();
      utils::get_io_info("we_");
    }

    // 等所有immemtable落盘以及compaction完成，才能构建sstdatacache.
    while (gStore->GetCompactionState()) {
      std::this_thread::sleep_for(std::chrono::microseconds(2)); 
    }
    std::this_thread::sleep_for(std::chrono::seconds(2)); 

    // if (FLAGS_OPEN_SSTDATA_CACHE == true) {
    //   gStore->load_sstdatacache();
    // }

    // test get_edge
    if (1) {
      std::cout << "\n------------------Graph Query--------------" << std::endl;
      std::cout << " Test query:" << std::endl;
      t.Reset();
      #pragma omp parallel for num_threads(FLAGS_thread_num)
      for(int i = 0; i < edge_num; i++) {
        // omp_get_max_threads(), omp_get_num_threads());
        lsmgraph::VertexId_t src = edges[i].first;
        lsmgraph::VertexId_t dst = edges[i].second;
        std::string property;
        std::cout << "i=" << i 
                  << " src=" << src
                  << " dst=" << dst
                  << std::endl;
        lsmgraph::Status s = gStore->get_edge(src, dst, &property);
        if (s != lsmgraph::Status::kDelete 
            && property != (std::to_string(src) + "-" + std::to_string(dst))) {
          std::cout << " error:"
                    << " src=" << src
                    << " dst=" << dst
                    << " propery=" << property 
                    << " status=" << int(s)
                    << std::endl;
          exit(0);
        }
        assert(s == lsmgraph::Status::kOk && property == (std::to_string(src) + "-" + std::to_string(dst)));
      }
      std::cout << " finish query." << std::endl;
      std::cout << " read_time=" << t.GetDurationSec() 
              << " sec" << std::endl;
      std::cout << " read iops(Mops): " 
                << edge_num/t.GetDurationUs()
                << " QPS: " << edge_num/t.GetDurationSec()
                << std::endl;
      t.Reset();
      utils::get_io_info("re_");
    }

    // test APP
    {
      std::string alg_app = FLAGS_alg_app;
      int repeat_time = 1;
      std::cout << " repeat_time=" << repeat_time << std::endl;
      std::vector<std::string> alg_app_set = {
                                              "scan"
                                              // ",bfs"
                                              // ,"pagerank"
                                              // ,"sssp"
                                              // , 
                                              // "tc"
                                              };
      // if (alg_app != "all") {
      //   alg_app_set.clear();
      //   alg_app_set.emplace_back(alg_app);
      // }

      for (auto& alg_app : alg_app_set) {
        std::cout << "\n--------------------Test " << alg_app 
                  << "-------------------" << std::endl;
        std::chrono::steady_clock::time_point t1 = std::chrono::steady_clock::now();

        vertex_t vertex_num = TEST_N;

        std::cout << "  alg_app: " << alg_app << std::endl;
        for (int i = 0; i < repeat_time; i++) {
          if (alg_app == "bfs") {
            run_bfs(gStore);
          } else if (alg_app == "tc") {
            run_tc(gStore);
          } else if (alg_app == "sssp") {
            run_sssp(gStore);
          } else if (alg_app == "pagerank") {
            run_pagerank(*gStore);
          } else if (alg_app == "scan") {
            run_scan(gStore);
          } else {
            std::cout << "No this type, alg_app_type=" << FLAGS_alg_app << std::endl;
          }
        }

        std::chrono::steady_clock::time_point t2 = std::chrono::steady_clock::now();
        std::chrono::duration<double> time_span = std::chrono::duration_cast<std::chrono::duration<double>>(t2 - t1);
        std::cout << "Run time(sec): " << std::endl;
        std::cout << "  @" << alg_app << ": " 
                  << time_span.count() / repeat_time
                  << std::endl;
        // std::cout << " count_time=" << txn.count_time/3 << std::endl;
      }
    }

  delete gStore;
  std::cout << "finish." << std::endl;

  google::ShutDownCommandLineFlags();
  return 0;
}
