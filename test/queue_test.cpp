#include <iostream>
#include "../util/concurrent_queue.h"
#include "omp.h"

int main() {
  // cmd: g++ -fopenmp queue_test.cpp && ./a.out
  grape::BlockingQueue<int> fids_1;
  // grape::NonblockingQueue<int> fids_1;
  long long N = 10000000;

  std::cout << "omp_get_max_threads=" << omp_get_max_threads() << std::endl;

  double insert_time = clock();
  std::chrono::steady_clock::time_point t1 = std::chrono::steady_clock::now();
  #pragma omp parallel for
  for (int i = 1; i <= N; i++) {
    fids_1.Put(i);
    int thread_id = omp_get_thread_num();
    // std::cout << "tid=" << thread_id << std::endl;
  }
  std::chrono::steady_clock::time_point t2 = std::chrono::steady_clock::now();
  std::chrono::duration<double> time_span = std::chrono::duration_cast<std::chrono::duration<double>>(t2 - t1);
  std::cout << "  #Run time: " 
            << time_span.count()
            << " sec" << std::endl;

  long long sum = 0;
  while (fids_1.Size() > 0) {
    int a;
    fids_1.Get(a);
    sum += a;
    // std::cout << a << std::endl;
  }
  std::cout << " sum=" << sum << std::endl;
  std::cout << " right=" << (N+1)*N/2 << std::endl;

  return 0;
}