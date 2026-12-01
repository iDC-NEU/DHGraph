#include <cstdio>
#include <map>
#include <mutex>
#include <random>
#include <string>
#include <iostream>
#include <fstream>
#include <algorithm>
#include <chrono>
#include <stdio.h>
#include <fcntl.h>
#include <sys/mman.h>
#include <unistd.h>

#include <omp.h>
#include <sys/stat.h>
#include <cassert>

#include <gflags/gflags.h>
#include <gflags/gflags_declare.h>
#include "../../util/loader.h"
#include "../../core/utils.h"

using vertex_t = uint64_t;
using namespace utils;

// #define TEST_MEM_TIME_QPS

template <typename vertex_t>
struct Edge_struct {
  Edge_struct(vertex_t src, vertex_t dst) {
    this->src = src;
    this->dst = dst;
  }
  vertex_t src;
  vertex_t dst;
} __attribute__((packed));

template <typename vertex_t, typename value_t>
struct Edge_struct_weight {
  Edge_struct_weight(vertex_t src, vertex_t dst, value_t weight) {
    this->src = src;
    this->dst = dst;
    this->weight = weight;
  }
  vertex_t src;
  vertex_t dst;
  vertex_t pad = 0;
  value_t  weight;
} __attribute__((packed));

DEFINE_string(dataset_name, "google", "dataset name");
DEFINE_string(dataset_path, "google.e", "specific data path");
DEFINE_string(alg_app, "bfs", "graph algorithms name, or all apps");
DEFINE_bool(directed, true, "if directed graph is ture, else false");
DEFINE_bool(shuffle_edge, true, "if shuffle_edgee");
DEFINE_bool(open_rw_concurrent, false, "Concurrent reading and writing");
DEFINE_int32(thread_num, 1, "thread number");
DEFINE_int32(khop, 2, "khop number");
DEFINE_int32(khop_num, 1000, "khop query number");
DEFINE_int32(test_times, 1, "test_times");
DEFINE_int64(read_p, 1, "read edges of 1/p all edges");
DEFINE_int32(ppr_maxstep, 50, "ppr max step");
DEFINE_double(ppr_threshold, 0.001, "ppr threshold");
DEFINE_uint64(source, 0, "source node of the app");
DEFINE_int32(del_rate, 100, "delete rate");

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

void write_edge(int write_thread_num, GraphData<vertex_t>& graphdata, 
                size_t edge_begin, size_t edge_end,
                std::string opt_name="") {
  std::cout << "\n------------------- write_edge ----------------" << std::endl;
  std::cout << "  @write_thread_num: " << write_thread_num << std::endl;

  int del_rate = FLAGS_del_rate;
  std::cout << "  @del rate: " << del_rate << std::endl;


  int fd;
  fd = open((FLAGS_dataset_name + ".mbf.e").c_str(), O_CREAT | O_RDWR, 0644);
  if (fd == -1) {
      perror("无法打开文件");
      return ;
  }

  double before = utils::get_memory_usage();
  std::chrono::steady_clock::time_point t1 = std::chrono::steady_clock::now();

#ifdef TEST_MEM_TIME_QPS
    // 每个1%打印: mem, IO, i/time
  std::mutex mtx;  // 定义互斥锁
  std::chrono::steady_clock::time_point pre_time = std::chrono::steady_clock::now();
#endif

  #pragma omp parallel for num_threads(write_thread_num)
  for (size_t i = edge_begin; i < edge_end; i++) {
    auto& e = graphdata.edges_pairs[i];
    vertex_t src = e.first;
    vertex_t dst = e.second;
    std::string property = std::to_string((src + dst) % 64);
    // txn.put_edge(src, 0, dst, property);

    Edge_struct_weight<uint32_t, uint32_t> 
      edge(static_cast<uint32_t>(src),
            static_cast<uint32_t>(dst),
            (src+dst) % 64);

    // 写入数据
    off_t offset = (i - edge_begin) * sizeof(edge);  // 偏移量
    ssize_t bytes_written = pwrite(fd, &edge, sizeof(edge), offset);
    if (bytes_written == -1) {
        perror("写入数据失败");
    }

    // delete some edges
    if (del_rate != 0 && i % del_rate == 0) {
      size_t eid = random_uniform_int(0, graphdata.edge_num - 1);
      // txn.del_edge(graphdata.edges_pairs[eid].first, 0, 
      //               graphdata.edges_pairs[eid].second);
    }

    if (FLAGS_directed == false) {
      property = std::to_string((src + dst) % 64);
      // txn.put_edge(dst, 0, src, property);
    }
  }
  std::chrono::steady_clock::time_point t2 = std::chrono::steady_clock::now();
  std::chrono::duration<double> time_span = std::chrono::duration_cast<std::chrono::duration<double>>(t2 - t1);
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

int main (int argc, char** argv) {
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


  bool seq = false;

  if (FLAGS_open_rw_concurrent == false) {
    /***************************** Test Insert Edge ***************************/
#ifdef TEST_MEM_TIME_QPS
    float inc_rate = 1; //0.8;
#else
    float inc_rate = 0.8;
#endif    
    int write_thread_num = FLAGS_thread_num;
    int read_thread_num = FLAGS_thread_num;

    size_t static_edge_num = graphdata.edges_pairs.size() * inc_rate;
    {
      std::cout << "  @inc_edge_rate: " << inc_rate << std::endl;

      write_edge(write_thread_num, graphdata, 0, static_edge_num, 
                 "Insert edge time1");

      size_t write_begin = static_edge_num;
      size_t write_end = graphdata.edges_pairs.size();
      write_edge(write_thread_num, graphdata, write_begin, write_end,
                 "Insert edge time2");
    }
    utils::get_io_info("w_");
  }

    std::cout << "\n******** Finish all the tests! **************\n\n" << std::endl;

    google::ShutDownCommandLineFlags();

  return 0;
}

// cmd: g++ test_read_write.cpp -o mbf_write -O3 -lgflags -fopenmp -dataset_name=google -dataset_path= -thread_num=