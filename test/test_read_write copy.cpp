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

void write_edge(const int write_thread_num,const GraphData<vertex_t>& graphdata, 
                const size_t edge_begin, const size_t edge_end,
                lsmgraph::LSMGraph* txn, const std::string opt_name="") {
  if (edge_begin > edge_end || edge_end > graphdata.edge_num) {
    std::cout << " edge_begin=" << edge_begin
              << " edge_end=" << edge_end
              << std::endl;
    exit(1);
  }
  std::cout << "\n------------------- write_edge ----------------" << std::endl;
  std::cout << "  @write_thread_num: " << write_thread_num << std::endl;
  double before = utils::get_memory_usage();
  std::chrono::steady_clock::time_point t1 = std::chrono::steady_clock::now();
  #pragma omp parallel for num_threads(write_thread_num)
  for (size_t i = edge_begin; i < edge_end; i++) {
      auto& e = graphdata.edges_pairs[i];
      vertex_t src = e.first;
      vertex_t dst = e.second;
      std::string property = std::to_string((src + dst) % 64);
      txn->put_edge(src, dst, property);
      if (FLAGS_directed == false) {
        property = std::to_string((src + dst) % 64);
        txn->put_edge(dst, src, property);
      }
  }
  std::chrono::steady_clock::time_point t2 = std::chrono::steady_clock::now();
  std::chrono::duration<double> time_span 
      = std::chrono::duration_cast<std::chrono::duration<double>>(t2 - t1);
  std::cout << "  @" + opt_name + ": " 
          << time_span.count()
          << std::endl;
  std::cout << "  # of insert: " 
            << edge_end - edge_begin << std::endl;
  std::cout << "  @" + opt_name + " QPS: " 
            << (edge_end - edge_begin) 
                / time_span.count() 
            << std::endl;
  double over = utils::get_memory_usage();
  printf("  @%s Memory usage(GB): %.3f\n", opt_name.c_str(), over - before);
}

void read_edge(const int read_thread_num, const GraphData<vertex_t>& graphdata,
               const size_t edge_begin, const size_t edge_end,
               lsmgraph::LSMGraph* txn, const bool seq, 
               const std::string opt_name="") {
  std::cout << "\n------------------- read edge -----------------" << std::endl;
  std::cout << "  @read_thread_num: " << read_thread_num << std::endl;
  double before = utils::get_memory_usage();
  int max_times = 1;
  int start_thread_num = read_thread_num;
  int max_thread_num = read_thread_num;
  size_t p = FLAGS_read_p;  // just query 1/p of all edges
  std::cout << " @p: " << p << std::endl;
  std::cout << " @seq: " << seq << std::endl;

  assert(edge_begin + 1 < edge_end);
  size_t read_edge_num = (edge_end - edge_begin) / p;
  for (int thread = start_thread_num; thread <= max_thread_num; thread *= 2) {
    std::cout << " @thread: " << thread << std::endl;
    double query_time = 0;
    for (int t = 0; t < max_times; t++) {
      std::cout << "  time_id: " << t << std::endl;
      std::chrono::steady_clock::time_point t1 
          = std::chrono::steady_clock::now();
      std::vector<std::thread> threads;
      threads.reserve(thread);
      size_t read_edge_num_per_thread = read_edge_num / thread;

      for (int thread_id = 0; thread_id < thread; thread_id++) {
        threads.emplace_back([&] (int thread_id) {
          if (seq == false) {
            std::random_device rd;
            std::mt19937 gen(rd());
            std::uniform_int_distribution<vertex_t> dis(edge_begin, edge_end-1);
            for (size_t i = 0; i < read_edge_num_per_thread; i++) {
              vertex_t edge_id = dis(gen);
              auto& e = graphdata.edges_pairs[edge_id];
              vertex_t src = e.first;
              vertex_t dst = e.second;
              // std::string_view property = txn->get_edge(src, dst);
              std::string property;
              lsmgraph::Status s = txn->get_edge(src, dst, &property);
              assert(property == std::to_string((src + dst) % 64));
              if (property != std::to_string((src + dst) % 64)) {
                std::cout << "error: src=" << src
                          << " dst=" << dst
                          << " propery=" << property 
                          << " i=" << i
                          << std::endl;
                exit(0);
              }
            }
          } else {
            for (size_t i = thread_id * read_edge_num_per_thread; 
                 i < (thread_id + 1) * read_edge_num_per_thread; i++) {
            // for (size_t i = edge_begin; i < edge_end; i++) {
            //   if (i % p == 0) {
              auto& e = graphdata.edges_pairs[i];
              vertex_t src = e.first;
              vertex_t dst = e.second;
              // std::string_view property = txn->get_edge(src, dst);
              std::string property;
              lsmgraph::Status s = txn->get_edge(src, dst, &property);
              assert(property == std::to_string((src + dst) % 64));
              if (property != std::to_string((src + dst) % 64)) {
                std::cout << "error: src=" << src
                          << " dst=" << dst
                          << " propery=" << property 
                          << " i=" << i
                          << std::endl;
                exit(0);
              }
            }
          }
        }, thread_id);
      }
      for (auto& thrd : threads) {
        thrd.join();
      }
      std::chrono::steady_clock::time_point t2 
          = std::chrono::steady_clock::now();
      std::chrono::duration<double> time_span 
          = std::chrono::duration_cast<std::chrono::duration<double>>(t2 - t1);
      query_time += time_span.count();
      std::cout << "    time_span=" << time_span.count() << std::endl;
    }
    query_time /= max_times;
    std::cout << "  @Query: " 
              << query_time
              << std::endl;
    std::cout << "  # of query: " << read_edge_num 
              << std::endl;
    std::cout << "  @Query QPS: " 
              << read_edge_num / query_time 
              << std::endl;
  }
  double over = utils::get_memory_usage();
  printf("  @Read Edge Memory usage(GB): %.3f\n", over - before);
}

int main(int argc, char** argv) {
    google::ParseCommandLineFlags(&argc, &argv, true);

#ifndef NDEBUG
    std::cout << "[Debug Mode...]" << std::endl;
#else
    std::cout << "[Release Mode...]" << std::endl;
#endif

    printf("ID: %d, Max threads: %d, Num threads: %d \n",omp_get_thread_num(),
            omp_get_max_threads(), omp_get_num_threads());

    // load data
    GraphData<vertex_t> graphdata;
    load_data(graphdata);

    // open system
    std::string db_path = FLAGS_db_path; // "/data/lsmgraph_data/uk-2002"
    assert(db_path.size() > 0);
    double open_before = utils::get_memory_usage();
    lsmgraph::LSMGraph *txn;
    lsmgraph::LSMGraph::open(db_path, graphdata.node_num, &txn);  // ssd
    double open_over = utils::get_memory_usage();
    printf("  Opendb Memory usage(GB): %.3f\n", open_over - open_before);

    /***************************** Test Insert Vertex *************************/
    {
      std::cout << "\n--------------Insert Vertex----------------" << std::endl;
      double before = utils::get_memory_usage();
      std::chrono::steady_clock::time_point t1 
          = std::chrono::steady_clock::now();
      for (vertex_t i = 0; i < graphdata.node_num; i++) {
        std::string data = std::to_string(i);
        auto src = txn->new_vertex();
        // std::cout << " src=" << src << std::endl;
        // ToDo:
        txn->put_vertex(src, data);
      }
      std::chrono::steady_clock::time_point t2 
          = std::chrono::steady_clock::now();
      std::chrono::duration<double> time_span 
          = std::chrono::duration_cast<std::chrono::duration<double>>(t2 - t1);
      std::cout << "  @Insert Vertex time: " 
                << time_span.count()
                << std::endl;
      double over = utils::get_memory_usage();
      printf("  @Vertex Memory usage(GB): %.3f\n", over - before);
    }

    // ToDo: 下面的就不能用了，需要试试构建: fid->mmap的映射
    
    // 等所有immemtable落盘以及compaction完成，才能构建sstdatacache.
    // std::cout << " wait for the write task to complete..." << std::endl;
    // while (txn->GetCompactionState()) {
    //   std::this_thread::sleep_for(std::chrono::microseconds(20)); 
    // }
    // std::this_thread::sleep_for(std::chrono::seconds(30)); 


    // if (FLAGS_OPEN_SSTDATA_CACHE == true) {
    //   double before = utils::get_memory_usage();
    //   std::chrono::steady_clock::time_point t1 = std::chrono::steady_clock::now();
    //   txn->load_sstdatacache();
    //   std::chrono::steady_clock::time_point t2 = std::chrono::steady_clock::now();
    //   std::chrono::duration<double> time_span = std::chrono::duration_cast<std::chrono::duration<double>>(t2 - t1);
    //   std::cout << "  load_sstdatacache time: " 
    //           << time_span.count()
    //           << " sec" << std::endl;
    //   double over = utils::get_memory_usage();
    //   printf("  load_sstdatacache Memory usage: %.3f GB\n", over - before);
    // }

    bool seq = false;

    if (1) {
      /***************************** Test Insert Edge ***************************/
      float inc_rate = 0.8;
      int write_thread_num = FLAGS_thread_num/2; // 分一半给compaction?
      int read_thread_num = FLAGS_thread_num;

      size_t static_edge_num = graphdata.edges_pairs.size() * inc_rate;
      {
        std::cout << "  @inc_edge_rate: " << inc_rate << std::endl;

        write_edge(write_thread_num, graphdata, 0, static_edge_num, txn, 
                   "Insert edge time1");

        size_t write_begin = static_edge_num;
        size_t write_end = graphdata.edges_pairs.size();
        write_edge(write_thread_num, graphdata, write_begin, write_end, 
                   txn, "Insert edge time2");
      }
      utils::get_io_info("w_");

      /***************************** Test Query Edge ****************************/
      {
        size_t read_begin = 0;
        size_t read_end = static_edge_num;
        read_edge(read_thread_num, graphdata, 
                  read_begin, read_end, txn, seq, "read edge time");
      }
      utils::get_io_info("r_");
    } else {
      if (FLAGS_support_mulversion == false) {
        std::cout << " error: must open mulversion flag." << std::endl;
        exit(0);
      }
      // 1.load base data
      float inc_rate = 0.8;
      size_t write_thread_num = FLAGS_thread_num / 2;
      size_t read_thread_num = FLAGS_thread_num / 2;
      size_t static_edge_num = graphdata.edges_pairs.size() * inc_rate;
      std::cout << "  @inc_edge_rate: " << inc_rate << std::endl;

      write_edge(write_thread_num, graphdata, 0, static_edge_num, txn, 
                 "Insert edge time1");

      // 2.insert edge and read edge simultaneously
      std::thread writer([&] {
        size_t write_begin = static_edge_num;
        size_t write_end = graphdata.edges_pairs.size();
        write_edge(write_thread_num, graphdata, write_begin, write_end, 
                   txn, "Insert edge time2");
      });
      std::thread reader([&] {
        size_t read_begin = 0;
        size_t read_end = static_edge_num;
        read_edge(read_thread_num, graphdata, 
                  read_begin, read_end, txn, seq, "read edge time");
      });
      writer.join();
      reader.join();
      utils::get_io_info("rw_");
    }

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
          run_bfs(txn);
        } else if (alg_app == "tc") {
          run_tc(txn);
        } else if (alg_app == "sssp") {
          run_sssp(txn);
        } else if (alg_app == "pagerank") {
          run_pagerank(*txn);
        } else if (alg_app == "ppr") {
          run_ppr(*txn);
        } else if (alg_app == "lp") {
          run_lp(*txn);
        } else if (alg_app == "scan") {
          run_scan(txn);
        } else if (alg_app == "khop") {
          run_khop(txn, FLAGS_khop);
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
    }

    utils::get_io_info("app_");

    std::cout << "\n******** Finish all the tests! **************\n\n" << std::endl;

    delete txn;
    std::cout << "finish." << std::endl;

    google::ShutDownCommandLineFlags();
    return 0;
}