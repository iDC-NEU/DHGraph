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
#include <atomic>
#include <sys/resource.h>
#include <signal.h>
#include <execinfo.h>

using vertex_t = lsmgraph::VertexId_t;

// Crash diagnostics: print the fault address + backtrace to stderr before
// dying so silent mid-write exits (segfault/bus/abort) are visible in the
// tee'd log.
static void crash_handler(int sig, siginfo_t* si, void* ctx) {
    void* frames[32];
    int n = backtrace(frames, 32);
    fprintf(stderr, "\n[CRASH] signal=%d (%s)\n",
            sig, sig == SIGSEGV ? "SIGSEGV" : sig == SIGBUS ? "SIGBUS" : "SIGABRT");
    if (si != nullptr && (sig == SIGSEGV || sig == SIGBUS)) {
        fprintf(stderr, "[CRASH] fault addr=%p (si_code=%d, %s)\n",
                si->si_addr, si->si_code,
                si->si_code == SEGV_ACCERR ? "SEGV_ACCERR" :
                si->si_code == SEGV_MAPERR ? "SEGV_MAPERR" : "other");
    }
    backtrace_symbols_fd(frames, n, 2);
    _exit(128 + sig);
}

#include "app/bfs.h"
#include "app/tc.h"
#include "app/sssp.h"
#include "test/paired_benchmark.h"
#include "test/bfs_layout_dump.h"
#include <iomanip>
#include "app/pagerank.h"
#include "app/scan.h"
#include "app/khop.h"
#include "app/lp.h"
#include "app/ppr.h"
#include "app/cc.h"
#include "core/flags.h"
#include <filesystem>
#include <malloc.h>
#include <cerrno>
#include <sstream>

// Diagnostic controls are off by default and never change the graph workload.
// A controller may normalize the page cache at the quiescent ready/go boundary.
DEFINE_string(read_phase_diagnostic_dir, "", "Directory for read-transition memory snapshots");
DEFINE_bool(read_phase_pause, false, "Wait for controller cache-normalization acknowledgment before each diagnostic stage");
DEFINE_bool(read_phase_trim_compaction_buffers, false, "Release idle compaction buffers once before algorithms");
DEFINE_string(bfs_layout_dump_dir, "", "Diagnostic: after the last BFS, write the small-vertex layout and BFS distances to this directory (test/bfs_layout_dump.h)");
DEFINE_bool(read_phase_reorder_index_slots, false, "Diagnostic: move index slots into vertex-ID order once before algorithms");
DEFINE_bool(read_phase_trim_index_metadata, false, "Shrink unused index metadata capacity once before algorithms");
DEFINE_bool(read_phase_repeat_after_trim, false, "Diagnostic: repeat the same algorithms after releasing idle compaction buffers");
DEFINE_bool(read_phase_repeat_after_metadata_trim, false, "Diagnostic: add a third read stage after shrinking unused index metadata capacity");
static std::string read_diagnostic_stage = "baseline";

static void read_phase_snapshot(lsmgraph::LSMStore* store, const std::string& tag) {
  if (FLAGS_read_phase_diagnostic_dir.empty()) return;
  namespace fs = std::filesystem;
  const fs::path dir(FLAGS_read_phase_diagnostic_dir);
  fs::create_directories(dir);
  const std::string prefix = read_diagnostic_stage + "-" + tag;
  for (const char* name : {"smaps", "smaps_rollup", "maps", "status", "numa_maps"}) {
    std::ifstream in(std::string("/proc/self/") + name, std::ios::binary);
    std::ofstream out(dir / (prefix + "-" + name + ".txt"), std::ios::binary);
    if (!in || !out) throw std::runtime_error("cannot capture read-phase process snapshot");
    out << in.rdbuf();
    if (!out) throw std::runtime_error("cannot write read-phase process snapshot");
  }
  {
    std::ofstream out(dir / (prefix + "-objects.jsonl"));
    if (!out) throw std::runtime_error("cannot open read-phase object snapshot");
    std::ostringstream objects;
    store->DumpMemoryObjects(objects);
    std::istringstream rows(objects.str());
    std::string row;
    const size_t page = static_cast<size_t>(sysconf(_SC_PAGESIZE));
    while (std::getline(rows, row)) {
      const auto address_key = row.find("\"address\":");
      const auto bytes_key = row.find("\"bytes\":");
      if (address_key == std::string::npos || bytes_key == std::string::npos || row.back() != '}')
        throw std::runtime_error("invalid memory-object diagnostic row");
      const uintptr_t address = std::stoull(row.substr(address_key + 10));
      const size_t bytes = std::stoull(row.substr(bytes_key + 8));
      size_t resident = 0;
      int error = 0;
      if (bytes) {
        const uintptr_t base = address - address % page;
        const size_t length = ((address - base + bytes + page - 1) / page) * page;
        std::vector<unsigned char> pages(length / page);
        if (mincore(reinterpret_cast<void*>(base), length, pages.data()) == 0) {
          for (const auto flags : pages) if (flags & 1) resident += page;
        } else {
          error = errno;
        }
      }
      // mincore does not read object contents. Page-aligned covers can overlap
      // across nearby allocations; these values must not be blindly summed.
      out << row.substr(0, row.size() - 1) << ",\"resident_page_cover_bytes\":";
      if (error) out << "null"; else out << resident;
      out << ",\"mincore_errno\":" << error << "}\n";
    }
    if (!out) throw std::runtime_error("cannot write read-phase object snapshot");
  }
#if defined(__GLIBC__)
  const auto malloc_path = (dir / (prefix + "-malloc.xml")).string();
  FILE* output = fopen(malloc_path.c_str(), "w");
  if (!output) throw std::runtime_error("cannot open allocator snapshot");
  const int result = malloc_info(0, output);
  const int closed = fclose(output);
  if (result || closed) throw std::runtime_error("cannot write allocator snapshot");
#endif
  std::cout << "[READ_DIAGNOSTIC_SNAPSHOT] stage=" << read_diagnostic_stage
            << " tag=" << tag << " pid=" << getpid() << std::endl;
}

static void read_phase_boundary(lsmgraph::LSMStore* store) {
  if (FLAGS_read_phase_diagnostic_dir.empty()) return;
  read_phase_snapshot(store, "ready");
  if (FLAGS_read_phase_pause) {
    // Drop all ordinary and bucket SST PTEs before the controller hashes,
    // syncs and evicts their file cache. drop_caches alone cannot guarantee
    // eviction of mapped pages. Index mappings are deliberately unchanged.
    store->DropReadSSTPagesForDiagnostic();
    namespace fs = std::filesystem;
    const fs::path dir(FLAGS_read_phase_diagnostic_dir);
    const fs::path ready = dir / (read_diagnostic_stage + ".ready");
    const fs::path go = dir / (read_diagnostic_stage + ".go");
    if (fs::exists(ready) || fs::exists(go))
      throw std::runtime_error("diagnostic handshake files already exist");
    {
      std::ofstream out(ready.string() + ".tmp");
      out << "pid=" << getpid() << "\nstage=" << read_diagnostic_stage << '\n';
      if (!out) throw std::runtime_error("cannot write diagnostic ready marker");
    }
    fs::rename(ready.string() + ".tmp", ready);
    std::cout << "[READ_DIAGNOSTIC_WAIT] stage=" << read_diagnostic_stage << std::endl;
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::minutes(5);
    while (!fs::exists(go)) {
      if (std::chrono::steady_clock::now() > deadline)
        throw std::runtime_error("read-phase controller acknowledgment timed out");
      std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }
    std::ifstream input(go);
    std::string acknowledgment;
    std::getline(input, acknowledgment);
    if (acknowledgment != "continue")
      throw std::runtime_error("invalid read-phase controller acknowledgment");
  }
  std::cout << "[READ_DIAGNOSTIC_BEGIN] stage=" << read_diagnostic_stage << std::endl;
}

static void trim_read_phase_buffers(lsmgraph::LSMStore* store) {
  read_phase_snapshot(store, "before-trim");
  const auto begin = std::chrono::steady_clock::now();
  const size_t bytes = store->ReleaseIdleCompactionBuffers();
#if defined(__GLIBC__)
  malloc_trim(0);
#endif
  const double seconds = std::chrono::duration<double>(std::chrono::steady_clock::now() - begin).count();
  std::cout << "[READ_DIAGNOSTIC_TRIM] released_bytes=" << bytes << " seconds=" << seconds << std::endl;
  read_phase_snapshot(store, "after-trim");
}

static void trim_read_phase_metadata(lsmgraph::LSMStore* store) {
  read_phase_snapshot(store, "before-trim");
  const auto begin = std::chrono::steady_clock::now();
  const auto result = store->TrimReadIndexMetadata();
#if defined(__GLIBC__)
  malloc_trim(0);
#endif
  const double seconds = std::chrono::duration<double>(std::chrono::steady_clock::now() - begin).count();
  std::cout << "[READ_DIAGNOSTIC_METADATA_TRIM] capacity_before_bytes=" << result.capacity_before_bytes
            << " capacity_after_bytes=" << result.capacity_after_bytes << " seconds=" << seconds << std::endl;
  read_phase_snapshot(store, "after-trim");
}

#ifdef TEST_P99
std::vector<std::vector<uint64_t>> tl_microsecond_latencies;

uint64_t getTimePoint() {
  auto now = std::chrono::system_clock::now();
  auto now_micros = std::chrono::time_point_cast<std::chrono::microseconds>(now);
  auto value = now_micros.time_since_epoch();
  return value.count();
}

void print_p99(int thread_num) {
  std::vector<uint64_t> microsecond_latencies;
  for (uint64_t t_i = 0; t_i < thread_num; ++t_i) {
    microsecond_latencies.insert(microsecond_latencies.end(), tl_microsecond_latencies[t_i].begin(), tl_microsecond_latencies[t_i].end());
  }
  
  if (0) {
    std::cout << "Shuffle samples " << microsecond_latencies.size() << std::endl;
    std::random_device rd;
    std::mt19937 g(rd());
    std::shuffle(microsecond_latencies.begin(), microsecond_latencies.end(), g);

    // write out 400 samples
    std::ofstream latency_file;
    std::ofstream::openmode open_flags = std::ios::app;
    std::string filename = "latency_samples_p99.csv";
    bool csv_initialized = std::filesystem::exists(filename);
    latency_file.open(filename, open_flags);
    if (!csv_initialized) {
        latency_file << "workload,tag,ReadRatio,YCSB_tuple_count,zipf,latency" << std::endl;
    }
    for(uint64_t s_i =0; s_i < 1000; s_i++){
        latency_file << microsecond_latencies[s_i] << std::endl;
    }
    latency_file.close();
    
  }
  std::cout << "Sorting Latencies"
            << "\n";
  std::cout << "@p.size: " << microsecond_latencies.size() << std::endl;

  std::sort(microsecond_latencies.begin(), microsecond_latencies.end());
  
  // 婵犵數鍋涢ˇ顓㈠礉瀹ュ绀堥柣妤€鐗婄紞鍥煙閹冩毐婵絽顦甸弻娑樜旀担鍦紱缂傚倸绉撮幊妯侯嚕? 闁诲海鏁婚崑濠囧窗濮樿缍?us

  std::cout << "@min: " << microsecond_latencies[0] << std::endl;
  std::cout << "@median: " 
            << microsecond_latencies[microsecond_latencies.size() / 2] 
            << std::endl;
  std::cout << "@max: " << microsecond_latencies.back() << std::endl;
  // mean
  uint64_t sum =0 ;
  for (uint64_t s_i =0; s_i < microsecond_latencies.size(); s_i++){
    sum += microsecond_latencies[s_i];
  }
  std::cout << "@mean: " << (sum/microsecond_latencies.size()) << std::endl;


  for (float p = 0.90; p < 1; p += 0.01) {
    std::cout << "@" << p << ": " 
              << (microsecond_latencies[(int)(microsecond_latencies.size() * p)])
              << std::endl;
  }
  std::cout << "@" << 0.999 << ": " 
            << (microsecond_latencies[(int)(microsecond_latencies.size() * 0.999)])
            << std::endl;
}
#endif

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

double write_edge(const int write_thread_num,const GraphData<vertex_t>& graphdata,
                  const size_t edge_begin, const size_t edge_end,
                  lsmgraph::LSMGraph* txn, const std::string opt_name,
                  const bool count_P99 = false) {
  if (edge_begin > edge_end || edge_end > graphdata.edge_num) {
    std::cout << " Error: edge_begin=" << edge_begin
              << " edge_end=" << edge_end
              << std::endl;
    exit(1);
  }
  std::cout << "\n------------------- write_edge ----------------" << std::endl;
  std::cout << "  @write_thread_num: " << write_thread_num << std::endl;
  int del_rate = FLAGS_del_rate;
  std::cout << "  @del rate: " << del_rate << std::endl;

  double before = utils::get_memory_usage();
  std::chrono::steady_clock::time_point t1 = std::chrono::steady_clock::now();

#ifdef TEST_MEM_TIME_QPS
    // 婵犳鍣徊鐣屾崲鐎ｎ喗鐓?%闂備胶鎳撻悘姘跺箰缁嬭法鏆? mem, IO, i/time
  std::mutex mtx;  // 闂佽姘﹂～澶愭儗椤斿墽涓嶉柣鏂挎憸椤╂煡鏌熼悜妯诲鞍闁诲繘浜跺?
  std::chrono::steady_clock::time_point pre_time = std::chrono::steady_clock::now();
#endif

#ifdef TEST_P99
  size_t sample_num = 1e6;
  size_t sample_gap = 1;
  if (count_P99 == true) {
    sample_gap = (edge_end - edge_begin) / sample_num;
    if (sample_gap < 1) {
      sample_gap = 1;
    }
    std::cout << "  @sample_num: " << sample_num << std::endl;
    std::cout << "  @sample_gap: " << sample_gap << std::endl;
  }
  std::vector<vertex_t> del_nums;
  if (count_P99 == true) {
    del_nums.resize(tl_microsecond_latencies.size(), 0);
  }
#endif

    size_t total_edges = edge_end - edge_begin;
  std::atomic<size_t> write_completed{0};
  constexpr size_t kBatchSize = 1024;
  #pragma omp parallel num_threads(write_thread_num)
  {
    // Batch inserts per thread: put_edges_batch amortizes the per-edge
    // promotion atomic RMW. The P99 latency path keeps per-edge put_edge.
    std::vector<lsmgraph::LSMGraph::BatchEdge> batch;
    batch.reserve(kBatchSize);
    auto flush_batch = [&]() {
      if (!batch.empty()) {
        txn->put_edges_batch(batch);
        batch.clear();
      }
    };
    #pragma omp for schedule(static)
    for (size_t i = edge_begin; i < edge_end; i++) {
      auto& e = graphdata.edges_pairs[i];
      vertex_t src = e.first;
      vertex_t dst = e.second;
      std::string property = std::to_string((src + dst) % 64);
#ifdef TEST_P99
      if (count_P99 == true && i % sample_gap == 0) {
        auto start = getTimePoint();

        txn->put_edge(src, dst, property);

        auto end = getTimePoint();
        int t_id = omp_get_thread_num(); // 缂傚倷鐒﹀畷妯衡枖閺囥垹鐓濈紒顖滎劊
        tl_microsecond_latencies[t_id].push_back(end - start);
        } else {
          batch.push_back({src, dst, std::move(property)});
          if (batch.size() >= kBatchSize) flush_batch();
        }
#else
        batch.push_back({src, dst, std::move(property)});
        if (batch.size() >= kBatchSize) flush_batch();
#endif

      // delete some edges
      if (del_rate != 0 && i % del_rate == 0) {
        size_t eid = random_uniform_int(0, graphdata.edge_num - 1);
#ifdef TEST_P99
        int t_id = omp_get_thread_num(); // 缂傚倷鐒﹀畷妯衡枖閺囥垹鐓濈紒顖滎劊
        if (count_P99 == true) {
          del_nums[t_id]++;
        }
        if (count_P99 == true && del_nums[t_id] % sample_gap == 0) {
          auto start = getTimePoint();

          txn->del_edge_sep(graphdata.edges_pairs[eid].first,
                            graphdata.edges_pairs[eid].second);

          auto end = getTimePoint();
          tl_microsecond_latencies[t_id].push_back(end - start);
        } else {
          txn->del_edge_sep(graphdata.edges_pairs[eid].first,
                            graphdata.edges_pairs[eid].second);
        }
#else
        txn->del_edge_sep(graphdata.edges_pairs[eid].first,
                          graphdata.edges_pairs[eid].second);
#endif
      }
      if (FLAGS_directed == false) {
        property = std::to_string((src + dst) % 64);
        batch.push_back({dst, src, std::move(property)});
        if (batch.size() >= kBatchSize) flush_batch();
      }
#ifdef TEST_MEM_TIME_QPS
        if (i % (graphdata.edge_num / 100) == 0) {
        std::chrono::steady_clock::time_point now_time = std::chrono::steady_clock::now();
        std::chrono::duration<double> time_span 
            = std::chrono::duration_cast<std::chrono::duration<double>>(now_time - pre_time);
        pre_time = now_time;
        // mem, time, QPS
        std::chrono::duration<double> all_time_span = std::chrono::duration_cast<std::chrono::duration<double>>(now_time - t1);
        mtx.lock();
        std::cout << utils::get_memory_usage() // mem
                  << "\t"
                  << time_span.count()  // time
                  << "\t"
                  << (graphdata.edge_num / 10 / time_span.count()) // QPS
                  << "\t"
                  << all_time_span.count() // all time
                  << std::endl;
        mtx.unlock();
        }
#endif
      // write progress
      size_t cur = write_completed.fetch_add(1, std::memory_order_relaxed) + 1;
      size_t report_step = total_edges / 20; if (report_step < 1) report_step = 1;
      if (cur % report_step == 0) {
        #pragma omp critical
        std::cout << "  write progress: " << (cur * 100 / total_edges) << "%" << std::endl;
      }
    }
    flush_batch();  // flush each thread's tail (must not lose edges)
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
#ifdef TEST_P99
  size_t del_sum = 0;
  for (auto n : del_nums) {
    del_sum += n;
    printf(" del_num: %ld\n", n);
  }
  printf("del_sum: %ld\n", del_sum);
#endif
  return time_span.count();
}

// Common benchmark adapter, identical in both engines. Samples are prepared
// after all algorithm timings, then point calls alone are timed.
void benchmark_point_reads(const GraphData<vertex_t>& graphdata,
                           size_t window, lsmgraph::LSMGraph* txn) {
  if (!FLAGS_read_p || !window) throw std::runtime_error("invalid point-read window/divisor");
  const size_t count = window / FLAGS_read_p;
  if (!count) throw std::runtime_error("point-read sample is empty");
  std::ifstream input(FLAGS_dataset_path, std::ios::binary);
  if (!input) throw std::runtime_error("cannot open point-read input");
  std::vector<std::pair<vertex_t,vertex_t>> queries(count);
  std::mt19937_64 random(42);
  uint64_t query_hash = 1469598103934665603ULL;
  for (auto& query : queries) {
    // Rejection sampling avoids modulo bias and is independent of STL distributions.
    const uint64_t bound = window, reject = -bound % bound;
    uint64_t value;
    do { value=random(); } while (value<reject);
    const uint64_t row=value%bound;
    uint64_t pair[2];input.seekg(row*sizeof(pair));input.read(reinterpret_cast<char*>(pair),sizeof(pair));
    if (!input) throw std::runtime_error("short point-read input");
    query={pair[0],pair[1]};
    query_hash=(query_hash^row)*1099511628211ULL;
    query_hash=(query_hash^pair[0])*1099511628211ULL;
    query_hash=(query_hash^pair[1])*1099511628211ULL;
  }
  input.close();
  std::cout<<"[POINT_BEGIN] count="<<count<<" seed=42 query_hash="<<query_hash<<" phase=after_algorithms"<<std::endl;
  std::atomic<uint64_t> completed{0},errors{0};
  const size_t threads=FLAGS_thread_num;
  if (!threads) throw std::runtime_error("point-read thread count is zero");
  std::vector<std::thread> workers;workers.reserve(threads);
  struct rusage before,after;getrusage(RUSAGE_SELF,&before);
  const auto start=std::chrono::steady_clock::now();
  for (size_t thread=0;thread<threads;++thread) workers.emplace_back([&,thread] {
    uint64_t done=0,bad=0;
    for (size_t i=thread;i<count;i+=threads) {
      const auto [src,dst]=queries[i];
      try {
        std::string property;
        const auto status=txn->get_edge(src,dst,&property);
        if (status!=lsmgraph::kOk || property!=std::to_string((src+dst)%64)) ++bad;
      } catch (...) { ++bad; }
      ++done;
    }
    completed.fetch_add(done);errors.fetch_add(bad);
  });
  for(auto& worker:workers)worker.join();
  const double seconds=std::chrono::duration<double>(std::chrono::steady_clock::now()-start).count();
  getrusage(RUSAGE_SELF,&after);
  std::cout<<std::setprecision(12)<<"[POINT_RESULT] {\"queries\":"<<count<<",\"completed\":"<<completed.load()
    <<",\"errors\":"<<errors.load()<<",\"threads\":"<<threads<<",\"seed\":42,\"query_hash\":"<<query_hash
    <<",\"seconds\":"<<seconds<<",\"qps\":"<<count/seconds
    <<",\"minor_faults\":"<<after.ru_minflt-before.ru_minflt<<",\"major_faults\":"<<after.ru_majflt-before.ru_majflt
    <<",\"phase\":\"after_algorithms\"}"<<std::endl;
  if(completed!=count || errors)throw std::runtime_error("point-read validation failed");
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
  if (FLAGS_read_src_filter) {
    // Guard against an empty src range: the sampling loop below would
    // otherwise spin forever. One pre-scan over the query window is cheap.
    bool found = false;
    for (size_t i = edge_begin; i < edge_end && !found; i++) {
      vertex_t s = graphdata.edges_pairs[i].first;
      if (s >= FLAGS_read_src_begin && s <= FLAGS_read_src_end) {
        found = true;
      }
    }
    if (!found) {
      std::cout << "  @read_src_filter: no edge with src in ["
                << FLAGS_read_src_begin << ", " << FLAGS_read_src_end
                << "] within [" << edge_begin << ", " << edge_end
                << "); aborting read." << std::endl;
      exit(1);
    }
  }
  static std::atomic<size_t> read_errors{0};  // count mismatches
  for (int thread = start_thread_num; thread <= max_thread_num; thread *= 2) {
    std::cout << " @thread: " << thread << std::endl;
    double query_time = 0;
    for (int t = 0; t < max_times; t++) {
      std::cout << "  time_id: " << t << std::endl;
      std::chrono::steady_clock::time_point t1
          = std::chrono::steady_clock::now();
      struct rusage ru_before, ru_after;
      getrusage(RUSAGE_SELF, &ru_before);
      std::vector<std::thread> threads;
      threads.reserve(thread);
      size_t read_edge_num_per_thread = read_edge_num / thread;

      // Optional src-id range filter: when --read_src_filter is set, only
      // query edges whose src falls in [read_src_begin, read_src_end]. This
      // is how the large-vertex read specialization test reads ONLY the
      // synthetic large-degree vertices from the full injected dataset.
      auto is_target_src = [](vertex_t src) {
        if (!FLAGS_read_src_filter) return true;
        return src >= FLAGS_read_src_begin && src <= FLAGS_read_src_end;
      };

      for (int thread_id = 0; thread_id < thread; thread_id++) {
        threads.emplace_back([&] (int thread_id) {
          if (seq == false) {
            std::random_device rd;
            std::mt19937 gen(rd());
            std::uniform_int_distribution<vertex_t> dis(edge_begin, edge_end-1);
            for (size_t i = 0; i < read_edge_num_per_thread; ) {
              vertex_t edge_id = dis(gen);
              auto& e = graphdata.edges_pairs[edge_id];
              vertex_t src = e.first;
              if (!is_target_src(src)) continue;
              vertex_t dst = e.second;
              // std::string_view property = txn->get_edge(src, dst);
              std::string property;
              lsmgraph::Status s = txn->get_edge(src, dst, &property);
              assert(property == std::to_string((src + dst) % 64));
              if (property != std::to_string((src + dst) % 64)) {
                read_errors.fetch_add(1, std::memory_order_relaxed);
              }
              i++;
            }
          } else {
            for (size_t i = thread_id * read_edge_num_per_thread; 
                 i < (thread_id + 1) * read_edge_num_per_thread; i++) {
            // for (size_t i = edge_begin; i < edge_end; i++) {
            //   if (i % p == 0) {
              auto& e = graphdata.edges_pairs[i];
              vertex_t src = e.first;
              if (!is_target_src(src)) continue;
              vertex_t dst = e.second;
              // std::string_view property = txn->get_edge(src, dst);
              std::string property;
              lsmgraph::Status s = txn->get_edge(src, dst, &property);
              assert(property == std::to_string((src + dst) % 64));
              if (property != std::to_string((src + dst) % 64)) {
                read_errors.fetch_add(1, std::memory_order_relaxed);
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
      getrusage(RUSAGE_SELF, &ru_after);
      query_time += time_span.count();
      std::cout << "    time_span=" << time_span.count() << std::endl;
      // Page-fault diagnosis without perf: minor faults are reclaim/re-faults
      // that stay in memory, major faults are disk reads. If the query phase
      // is cold-page bound under the 34G cgroup, majflt will be ~O(queries).
      fprintf(stderr, "    @minflt_delta: %ld  @majflt_delta: %ld\n",
              (long)(ru_after.ru_minflt - ru_before.ru_minflt),
              (long)(ru_after.ru_majflt - ru_before.ru_majflt));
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
  if (read_errors > 0) {
    std::cout << "  @read_errors: " << read_errors << std::endl;
  }
  // Always report large-vertex read-path hit counters: they show how many
  // point queries were served by memtables vs bucket SSTs (the design's
  // large-vertex fast path) and are key diagnostics under 34G.
  fprintf(stderr, "  @read_memtable_hits: %lu\n", lsmgraph::g_lv_fastpath_edges.load());
  fprintf(stderr, "  @read_bucket_hits: %lu\n", lsmgraph::g_lv_delta_count.load());
  double over = utils::get_memory_usage();
  printf("  @Read Edge Memory usage(GB): %.3f\n", over - before);
}


// An --alg_app token "sssp:<mode>:<width>:<view>" (e.g. sssp:bucket:16:1)
// runs SSSP with those settings; any other token runs as is with the
// command-line SSSP flags. Returns the algorithm to run.
std::string apply_alg_variant(const std::string& token,
                              const std::string& mode, uint32_t width, bool view) {
  FLAGS_sssp_frontier_mode = mode;
  FLAGS_sssp_bucket_width = width;
  FLAGS_sssp_property_view = view;
  if (token.rfind("sssp:", 0) != 0) return token;
  std::stringstream ss(token.substr(5));
  std::string m, w, v;
  if (!std::getline(ss, m, ':') || !std::getline(ss, w, ':') || !std::getline(ss, v) ||
      w.empty() || w.size() > 9 || w.find_first_not_of("0123456789") != std::string::npos ||
      (v != "0" && v != "1")) {
    throw std::runtime_error("invalid SSSP variant " + token);
  }
  FLAGS_sssp_frontier_mode = m;
  FLAGS_sssp_bucket_width = static_cast<uint32_t>(std::stoul(w));
  FLAGS_sssp_property_view = v == "1";
  return "sssp";
}

// --sst_read_advice as an madvise value, or -1 when it names no hint.
int sst_read_advice_value() {
  if (FLAGS_sst_read_advice == "normal") return MADV_NORMAL;
  if (FLAGS_sst_read_advice == "random") return MADV_RANDOM;
  return -1;
}

void run_app(GraphData<vertex_t>& graphdata, lsmgraph::LSMGraph *txn){
      /******************************** Test APP ********************************/
    const std::string sssp_mode = FLAGS_sssp_frontier_mode;
    const uint32_t sssp_width = FLAGS_sssp_bucket_width;
    const bool sssp_view = FLAGS_sssp_property_view;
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

    // 闂備胶鎳撻崲鏌ユ倶濠靛鏄ョ€光偓閸愶缚姹楅梺瑙勫劤閸熷潡路閸楃辈apshot
    lsmgraph::SequenceNumber_t seq = txn->get_sequence();
    if (FLAGS_LOAD_OLD_DATA == true) {
      seq = lsmgraph::MAX_SEQ_ID;
    }
    std::cout << "\n Note readable seq: " << seq << std::endl;

    // 缂傚倷鐒﹀畷妯衡枖閺囥垹鐓濆┑鍌滎焾濮规煡鏌涚仦鍓х叝缂?缂? 缂傚倷鐒︾粙鎴λ囨导鏉戞辈闁绘梻鍘х粻鍙夈亜閺冣偓鐎笛囧磿娴煎瓨鐓熼柍鍝勪紖椤忓牊鍋╂い鎺戝缁?
    // Consolidation already happened before the read phase (see main); here we
    // only make sure the regular LSM is stable before running algorithms.
    txn->WaitForBackgroundFlush();


    // Force compact residual L0 files to eliminate L0 scan overhead
    txn->ForceCompactL0();
    if (FLAGS_read_phase_trim_compaction_buffers) {
      read_diagnostic_stage = "trimmed";
      trim_read_phase_buffers(static_cast<lsmgraph::LSMStore*>(txn));
    }
    if (FLAGS_read_phase_trim_index_metadata) {
      read_diagnostic_stage = "memory_trimmed";
      trim_read_phase_metadata(static_cast<lsmgraph::LSMStore*>(txn));
    }
    if (FLAGS_read_phase_reorder_index_slots) {
      const auto begin = std::chrono::steady_clock::now();
      const auto r = static_cast<lsmgraph::LSMStore*>(txn)->ReorderIndexSlotsForReads();
      std::cout << "[INDEX_SLOT_REORDER] {\"seconds\":"
                << std::chrono::duration<double>(std::chrono::steady_clock::now() - begin).count()
                << ",\"moved\":[";
      for (size_t i = 0; i < r.moved.size(); ++i) std::cout << (i ? "," : "") << r.moved[i];
      std::cout << "],\"base\":[";
      for (size_t i = 0; i < r.base.size(); ++i) std::cout << (i ? "," : "") << r.base[i];
      std::cout << "]}" << std::endl;
    }
    // The existing L0 barrier remains unchanged. The diagnostic only waits
    // for idle work and scans index metadata, outside every algorithm timer.
    static_cast<lsmgraph::LSMStore*>(txn)->DumpSmallVertexLayerStats("before_algorithms");
    read_phase_boundary(static_cast<lsmgraph::LSMStore*>(txn));
    for (auto& alg_app : alg_app_set) {
      std::cout << "\n--------------------Run " << alg_app
                << "-------------------" << std::endl;
      const std::string algorithm =
          apply_alg_variant(alg_app, sssp_mode, sssp_width, sssp_view);
      double all_run_time = 0;
      double before = utils::get_memory_usage();
      for (int i = 0; i < repeat_time; i++) {
        std::cout << "  alg_app: " << alg_app << std::endl;
        std::vector<int64_t> paired_distances;
        std::chrono::steady_clock::time_point t1 = std::chrono::steady_clock::now();
        vertex_t vertex_num = graphdata.node_num;
        double before = utils::get_memory_usage();
        if (algorithm == "bfs") {
          if(run_bfs(txn, seq, &paired_distances))throw std::runtime_error("BFS failed");
        } else if (algorithm == "cc") {
          run_cc(txn, seq);
        } else if (algorithm == "tc") {
          run_tc(txn, seq);
        } else if (algorithm == "sssp") {
          if(run_sssp(txn, seq, &paired_distances))throw std::runtime_error("SSSP failed");
        } else if (algorithm == "pagerank") {
          run_pagerank(*txn, seq);
        } else if (algorithm == "ppr") {
          run_ppr(*txn, seq);
        } else if (algorithm == "lp") {
          run_lp(*txn, seq);
        } else if (algorithm == "scan") {
          run_scan(txn, seq);
        } else if (algorithm == "khop") {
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
        if (algorithm == "bfs" && i + 1 == repeat_time && !FLAGS_bfs_layout_dump_dir.empty())
          lsmgraph::BfsLayoutDump::Dump(static_cast<lsmgraph::LSMStore*>(txn), paired_distances,
                                        FLAGS_bfs_layout_dump_dir);
        // Every SSSP variant must reproduce the same distance digest.
        if(algorithm=="bfs"||algorithm=="sssp")lsmgraph::PairedBenchmark::Distances(algorithm,i,paired_distances);
        utils::get_io_info(alg_app + "_" + std::to_string(i) + "_");
      }

      std::cout << "Run time(sec): " << std::endl;
      std::cout << "  @" << alg_app << ": " 
                << all_run_time / repeat_time
                << std::endl;
      double over = utils::get_memory_usage();
      printf("  %s Memory usage(GB): %.3f\n", alg_app.c_str(), over - before);

      lsmgraph::print_edge_counters(alg_app);
      lsmgraph::reset_edge_counters();
      txn->breakdown(alg_app);
    }

    utils::get_io_info("app_");
}

int main(int argc, char** argv) {
    struct sigaction sa;
    memset(&sa, 0, sizeof(sa));
    sa.sa_sigaction = crash_handler;
    sa.sa_flags = SA_SIGINFO;
    sigemptyset(&sa.sa_mask);
    sigaction(SIGSEGV, &sa, nullptr);
    sigaction(SIGBUS, &sa, nullptr);
    sigaction(SIGABRT, &sa, nullptr);

    google::ParseCommandLineFlags(&argc, &argv, true);
    if ((FLAGS_read_phase_pause || FLAGS_read_phase_repeat_after_trim) && FLAGS_read_phase_diagnostic_dir.empty()) {
      std::cerr << "read-phase staged diagnostics require read_phase_diagnostic_dir" << std::endl;
      return 2;
    }
    if (FLAGS_read_phase_reorder_index_slots && (FLAGS_open_rw_concurrent || !FLAGS_release_write_memory)) {
      std::cerr << "read_phase_reorder_index_slots requires stopped writers and release_write_memory=true" << std::endl;
      return 2;
    }
    if ((!FLAGS_read_phase_diagnostic_dir.empty() || FLAGS_read_phase_trim_compaction_buffers || FLAGS_read_phase_trim_index_metadata ||
         FLAGS_read_phase_repeat_after_trim) && (FLAGS_open_rw_concurrent || !FLAGS_release_write_memory)) {
      std::cerr << "read-phase diagnostics require stopped writers and release_write_memory=true" << std::endl;
      return 2;
    }
    if ((FLAGS_read_phase_trim_compaction_buffers || FLAGS_read_phase_trim_index_metadata) && FLAGS_read_phase_repeat_after_trim) {
      std::cerr << "choose initial trim or repeat-after-trim, not both" << std::endl;
      return 2;
    }
    if (FLAGS_read_phase_repeat_after_metadata_trim && !FLAGS_read_phase_repeat_after_trim) {
      std::cerr << "metadata trim diagnostic requires repeat_after_trim" << std::endl;
      return 2;
    }
    if (FLAGS_small_vertex_layer_stats && FLAGS_open_rw_concurrent) {
      std::cerr << "small_vertex_layer_stats requires open_rw_concurrent=false" << std::endl;
      return 2;
    }
    if (sst_read_advice_value() < 0) {
      std::cerr << "sst_read_advice must be normal or random" << std::endl;
      return 2;
    }
    if (FLAGS_three_layer_file_compaction && (FLAGS_open_rw_concurrent || FLAGS_LOAD_OLD_DATA || !FLAGS_support_mulversion)) {
      std::cerr << "three_layer_file_compaction requires a fresh DB and stopped readers/writers with versioned index" << std::endl;
      return 2;
    }
    if (FLAGS_three_layer_target != "deepest" && FLAGS_three_layer_target != "bottom") {
      std::cerr << "three_layer_target must be deepest or bottom" << std::endl;
      return 2;
    }
    if (FLAGS_three_layer_merge != "borrow" && FLAGS_three_layer_merge != "two" &&
        FLAGS_three_layer_merge != "all") {
      std::cerr << "three_layer_merge must be borrow, two or all" << std::endl;
      return 2;
    }
    if (FLAGS_compaction_pick != "pointer" && FLAGS_compaction_pick != "overlap") {
      std::cerr << "compaction_pick must be pointer or overlap" << std::endl;
      return 2;
    }
    if (FLAGS_three_layer_trigger != "dirty" && FLAGS_three_layer_trigger != "scan" &&
        FLAGS_three_layer_trigger != "ahead") {
      std::cerr << "three_layer_trigger must be dirty, scan or ahead" << std::endl;
      return 2;
    }
    if (FLAGS_three_layer_online && (FLAGS_open_rw_concurrent || FLAGS_LOAD_OLD_DATA || !FLAGS_support_mulversion)) {
      std::cerr << "three_layer_online requires a fresh DB, versioned index and no concurrent readers" << std::endl;
      return 2;
    }

#ifndef NDEBUG
    std::cout << "[Debug Mode...]" << std::endl;
#else
    std::cout << "[Release Mode...]" << std::endl;
#endif

    printf("ID: %d, Max threads: %d, Num threads: %d \n",omp_get_thread_num(),
            omp_get_max_threads(), omp_get_num_threads());

    // load data
    printf("[DIAG] FLAGS_large_vertex=%u\n", FLAGS_large_vertex);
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
      // A reopened store (--LOAD_OLD_DATA) already restored its vertices from
      // file.info; creating them again ran the ids past the memtable arrays.
      for (vertex_t i = 0; !FLAGS_LOAD_OLD_DATA && i < graphdata.node_num; i++) {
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

    // ToDo: 濠电偞鍨堕幐鎼侇敄婢跺鐒藉ù鐓庣摠閸庡秹鏌涢弴銊ヤ簼闁汇劍鍨甸埥澶愬箻瀹曞泦銉╂煕韫囨棑鑰块柟顔荤矙婵℃悂濡堕崶褎娅撻梻浣瑰缁嬫垿鎯岄崒姘モ偓鎺楀礈娴ｇ懓鏆繛杈剧悼閺咁偄危閹间焦鍋ｉ柛銉ｅ妽缁€鍐煟鎼搭喖鐏犳い? fid->mmap闂備焦鐪归崝宀€鈧凹鍘煎嵄鐟滃繑绂?
    
    // 缂傚倷鐒︾粙鎴λ囬悧鍫熸珷鐎广儱顦€氬鈹戞径灞剧memtable闂備浇袙閸嬫捇鏌ｉ敐鍛拱缁惧墽顭堥湁闁绘﹩鍠栭崝姘扁偓娈垮枤椤箰mpaction闂佽娴烽幊鎾诲嫉椤掑嫬鍨傛慨妯垮煐閺咁剟鎮橀悙鏉戝姢妞ゃ倕鎳橀弻銈団偓鍦Т琚氶梺璇插瘨閸ㄤ即顢氬▎鎴ｅС濠碘剝鏁刣atacache.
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

    if (FLAGS_open_rw_concurrent == false) {
      /***************************** Test Insert Edge ***************************/
#ifdef TEST_MEM_TIME_QPS
    float inc_rate = 1; //0.8;
#else
    float inc_rate = 0.8;
#endif  
      int write_thread_num = FLAGS_thread_num/2; // 闂備礁鎲＄敮鎺懳涢弮鍌滃崥闁圭虎鍠栫涵鈧繝鐢靛Т鐎氼噣鎳滅粋绱€mpaction?
      int read_thread_num = FLAGS_thread_num;
      double write_phase1_seconds = 0.0;
      double write_phase2_seconds = 0.0;
      bool write_timing_valid = false;

      size_t static_edge_num = graphdata.edges_pairs.size() * inc_rate;
      if (static_edge_num > graphdata.edges_pairs.size()) {
        static_edge_num = graphdata.edges_pairs.size();
      }
      if (FLAGS_LOAD_OLD_DATA == false) {
        std::cout << "  @inc_edge_rate: " << inc_rate << std::endl;

        write_phase1_seconds = write_edge(
            write_thread_num, graphdata, 0, static_edge_num, txn,
            "Insert edge time1");

      // ===== Write verification: sample-read edges immediately after Phase 1 =====
      {
        std::cout << "  @write_verify: sampling 100 edges..." << std::endl;
        size_t verify_fail = 0;
        std::mt19937 gen(42);
        std::uniform_int_distribution<size_t> dis(0, static_edge_num - 1);
        for (int vi = 0; vi < 100; vi++) {
          size_t edge_id = dis(gen);
          auto& e = graphdata.edges_pairs[edge_id];
          std::string property;
          lsmgraph::Status s = txn->get_edge(e.first, e.second, &property);
          std::string expected = std::to_string((e.first + e.second) % 64);
          if (property != expected) {
            verify_fail++;
            std::cout << "    VERIFY_FAIL edge_id=" << edge_id
                      << " src=" << e.first << " dst=" << e.second
                      << " expected=" << expected << " got=[" << property << "]"
                      << std::endl;
          }
        }
        std::cout << "  @write_verify: " << verify_fail << "/100 failed" << std::endl;
        if (verify_fail > 0) {
          std::cout << "  WARNING: writes NOT persisting correctly!" << std::endl;
        } else {
          std::cout << "  OK: all sampled writes verified." << std::endl;
        }
      }


#ifdef TEST_P99
        tl_microsecond_latencies.resize(write_thread_num);
#endif

        size_t write_begin = static_edge_num;
        size_t write_end = graphdata.edges_pairs.size();
        write_phase2_seconds = write_edge(
            write_thread_num, graphdata, write_begin, write_end,
            txn, "Insert edge time2", true);
        write_timing_valid = true;
        // Online three-layer jobs stay on until the compactions these writes
        // queued are done (WaitForBackgroundFlush below): those ordinary
        // rounds are part of the writes and form three-layer vertices too.

#ifdef TEST_P99
        print_p99(write_thread_num);
#endif

      } else {
        // pass 
        std::cout << " open LOAD_OLD_DATA is true." << std::endl;
      }
      utils::get_io_info("w_");

      // debug
      // {
      //   std::this_thread::sleep_for(std::chrono::seconds(100)); 
      //   std::cout << "++++++++++++++ this is a debug version: " << std::endl;
      //   txn->debug();
      // }

      // debug
      // {
      //   FLAGS_thread_num = 1;
      // }

      /***************************** Test Query Edge ****************************/
      {
        size_t read_begin = 0;
        size_t read_end = static_edge_num;
        // Wait for all background tasks (flush + compaction) to complete before reading
        txn->WaitForBackgroundFlush();
        // The writes' compaction backlog is done: online jobs end here; the
        // final pass below (--three_layer_file_compaction) handles what they left.
        static_cast<lsmgraph::LSMStore*>(txn)->SetOnlineThreeLayer(false);
        static_cast<lsmgraph::LSMStore*>(txn)->DumpSmallVertexLayerStats("after_writes_before_large_migration");


        // Migrate promoted vertices as configured, retaining live tails through the reads.
#ifdef LSMG_THREE_LAYER_EXPERIMENT
        static_cast<lsmgraph::LSMStore*>(txn)->PrepareForBufferedReads();
#else
        if (FLAGS_migrate_large_vertex) {
          txn->ConsolidateLargeVertices();
        } else {
          txn->SaveLargeMemTable();
        }
#endif
        double delta_compaction_seconds =
            txn->GetLastDeltaCompactionSeconds();
        // Time the configured maintenance of existing SSTs separately.
        auto final_start=std::chrono::steady_clock::now();
        if(FLAGS_three_layer_file_compaction){
#ifdef LSMG_THREE_LAYER_EXPERIMENT
          static_cast<lsmgraph::LSMStore*>(txn)->CompactThreeLayerFilesToBottom();
#else
          throw std::runtime_error("DB4 baseline cannot enable three-layer compaction");
#endif
        }else{txn->WaitForBackgroundFlush();txn->ForceCompactL0();txn->WaitForBackgroundFlush();}
        double three_layer_seconds=std::chrono::duration<double>(std::chrono::steady_clock::now()-final_start).count();
        if (write_timing_valid) {
          double total_write_seconds = write_phase1_seconds
                                     + write_phase2_seconds
                                     + delta_compaction_seconds + three_layer_seconds;
          size_t total_write_edges = graphdata.edges_pairs.size();
          std::cout << "\n---------------- write phase summary ----------------"
                    << std::endl;
          std::cout << "  @Write phase1 time(sec): "
                    << write_phase1_seconds << std::endl;
          std::cout << "  @Write phase2 time(sec): "
                    << write_phase2_seconds << std::endl;
          std::cout << "  @Delta compaction time(sec): "
                    << delta_compaction_seconds << std::endl;
          std::cout << "  @Write total time(sec): "
                    << total_write_seconds << std::endl;
          std::cout << "  @Final maintenance time(sec): " << three_layer_seconds << std::endl;
          std::cout << "  # of write: " << total_write_edges << std::endl;
          // Logical input edge IDs: two VertexId_t values per input edge.
          std::cout << "[WRITE_PHASE_IO] ";
          lsmgraph::WriteMaintenanceIOJson(std::cout, txn->GetMaintenanceStats(),
              total_write_edges * 2 * sizeof(lsmgraph::VertexId_t));
          std::cout << std::endl;
#ifdef LSMG_THREE_LAYER_EXPERIMENT
          {
            const auto steps = static_cast<lsmgraph::LSMStore*>(txn)->GetL1StepStats();
            std::cout << "[L1_STEP_STATS] {\"steps\":" << steps.steps
                      << ",\"direct_moves\":" << steps.direct_moves
                      << ",\"l2_input_files\":" << steps.l2_input_files
                      << ",\"l2_steps\":" << steps.l2_steps
                      << ",\"l2_direct_moves\":" << steps.l2_direct_moves
                      << ",\"overlap_picks\":" << steps.overlap_picks
                      << ",\"parallel_range_skips\":" << steps.parallel_range_skips << "}" << std::endl;
          }
#endif
          if (total_write_seconds > 0.0) {
            std::cout << "  @Write overall DPS: "
                      << total_write_edges / total_write_seconds
                      << std::endl;
          }
        }
        // Deterministic point queries follow the algorithms, matching the prior server experiment.
      }
      utils::get_io_info("r_");

      // ===== Preload all SST data via mmap before algorithms =====
      if (FLAGS_OPEN_SSTDATA_CACHE == true) {
        double before_load = utils::get_memory_usage();
        std::chrono::steady_clock::time_point t1 = std::chrono::steady_clock::now();
        txn->load_sstdatacache();
        std::chrono::steady_clock::time_point t2 = std::chrono::steady_clock::now();
        std::chrono::duration<double> load_span = std::chrono::duration_cast<std::chrono::duration<double>>(t2 - t1);
        std::cout << "  @load_sstdatacache time: " << load_span.count() << " sec" << std::endl;
        double over_load = utils::get_memory_usage();
        printf("  @load_sstdatacache Memory usage(GB): %.3f\n", over_load - before_load);
      }
      // ===== Report total SST data size for I/O amplification analysis =====
      {
        std::vector<std::string> files;
        utils::scanDir(FLAGS_db_path, files);
        size_t total_sst_bytes = 0;
        size_t total_sstp_bytes = 0;
        int sst_count = 0, sstp_count = 0;
        for (auto& f : files) {
          std::string full_path = FLAGS_db_path + "/" + f;
          struct stat st;
          if (stat(full_path.c_str(), &st) == 0) {
            if (f.size() >= 6 && f.substr(f.size() - 6) == ".sst_p") {
              total_sstp_bytes += st.st_size;
              sstp_count++;
            } else if (f.size() >= 4 && f.substr(f.size() - 4) == ".sst") {
              total_sst_bytes += st.st_size;
              sst_count++;
            }
          }
        }
        size_t total = total_sst_bytes + total_sstp_bytes;
        printf("  @total_sst_data_files: %d .sst + %d .sst_p\n", sst_count, sstp_count);
        printf("  @total_sst_data_size(GB): %.3f (edges: %.3f, props: %.3f)\n",
               total / 1024.0 / 1024 / 1024,
               total_sst_bytes / 1024.0 / 1024 / 1024,
               total_sstp_bytes / 1024.0 / 1024 / 1024);
      }

      // ===== Input edge data during the algorithms =====
      // By default the loaded input stays resident, so under the memory cap
      // the algorithms read the SSTs from disk instead of an all-cached store.
      // --release_input_before_algorithms restores the 10-29 behavior.
      if (FLAGS_release_input_before_algorithms) {
        double before_rel = utils::get_memory_usage();
        graphdata.edges_pairs.clear();
        graphdata.edges_pairs.shrink_to_fit();
        std::cout << "  @release graphdata done" << std::endl;
        double over_rel = utils::get_memory_usage();
        printf("  @release graphdata Memory freed(GB): %.3f\n", before_rel - over_rel);
      } else {
        printf("  @input graphdata kept resident(GB): %.3f\n",
               graphdata.edges_pairs.capacity() * sizeof(graphdata.edges_pairs[0]) / 1024.0 / 1024 / 1024);
      }

      // 闂佸搫顦遍崕鎰板礈濞嗘垟鍋撻棃娑樼骇缂佸顦叅妞ゅ繐鎳嶇划顖炴煟閻斿憡纾婚柤瀹犳硾閳绘捇骞夐崳鎲?block 闂備礁鎼粔鍫曞储瑜忓Σ鎰板焺閸愨晙姘﹀┑鐐村灦缁娀寮ㄩ懞銉х闁哄鍩堥崕鎾绘煟?
      // 闂傚倸鍊稿ú鐘诲磻閹剧粯鍋￠柡鍥ㄤ亢閸忓矂鏌ｉ埄鍐ㄧ仴妞ゆ洏鍎靛畷銊╊敇閻愯弓绱熼梻鍌欑贰閸犳捇宕濆畝鍕柈闁规儳鐏堥崑鎾绘偡閻楀牊鎷遍梺?
      // std::cout << " wait for the write task to complete..." << std::endl;
      // while (txn->GetCompactionState()) {
      //   std::this_thread::sleep_for(std::chrono::microseconds(20)); 
      // }
      // std::this_thread::sleep_for(std::chrono::seconds(30));
      // txn->convert_to_sst_block();

      // The hint covers the algorithms and point reads only; later
      // maintenance reads its inputs with the normal read-around again.
      auto* store = static_cast<lsmgraph::LSMStore*>(txn);
      if (sst_read_advice_value() != MADV_NORMAL) {
        printf("  @sst_read_advice: %s files=%zu\n", FLAGS_sst_read_advice.c_str(),
               store->AdviseSSTReads(sst_read_advice_value()));
      }
      run_app(graphdata, txn);
      read_phase_snapshot(store, "after-algorithms");
      if (!FLAGS_read_phase_diagnostic_dir.empty())
        std::cout << "[READ_DIAGNOSTIC_END] stage=" << read_diagnostic_stage << std::endl;
      if (FLAGS_read_phase_repeat_after_trim) {
        read_diagnostic_stage = "trimmed";
        trim_read_phase_buffers(store);
        run_app(graphdata, txn);
        read_phase_snapshot(store, "after-algorithms");
        std::cout << "[READ_DIAGNOSTIC_END] stage=" << read_diagnostic_stage << std::endl;
      }
      if (FLAGS_read_phase_repeat_after_metadata_trim) {
        read_diagnostic_stage = "metadata_trimmed";
        trim_read_phase_metadata(store);
        run_app(graphdata, txn);
        read_phase_snapshot(store, "after-algorithms");
        std::cout << "[READ_DIAGNOSTIC_END] stage=" << read_diagnostic_stage << std::endl;
      }
      store->DumpSmallVertexLayerStats("after_algorithms");
      benchmark_point_reads(graphdata,static_edge_num,txn);
      if (sst_read_advice_value() != MADV_NORMAL) {
        store->AdviseSSTReads(MADV_NORMAL);
      }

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
      if (static_edge_num > graphdata.edges_pairs.size()) {
        static_edge_num = graphdata.edges_pairs.size();
      }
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
        // read_edge(read_thread_num, graphdata, 
        //           read_begin, read_end, txn, seq, "read edge time");
        run_app(graphdata, txn);
      });
      writer.join();
      reader.join();
      utils::get_io_info("rw_");
    }

    std::cout << "\n******** Finish all the tests! **************\n\n" << std::endl;

    delete txn;
    std::cout << "finish." << std::endl;

    google::ShutDownCommandLineFlags();
    return 0;
}
