#include <set>
#include <string>
#include <iostream>
#include <unordered_map>
#include <chrono>
#include <vector>
#include <algorithm>
#include <random>
#include <memory.h>
#include "include/edge.h"
#include "../util/thread_pool.h"
#include "../util/worker_pool.h"
// ThreadPool worker_pool_2(1);

double sub_thread_time = 0;
double put_edge_time = 0;

class A {
    private:

    ThreadPool worker_pool;
    public:
    A(int i):worker_pool(i ){
    } 
    static void savefile(size_t cnt) {
        std::chrono::steady_clock::time_point t1 = std::chrono::steady_clock::now();
        size_t sum = 0;
        for (size_t i = 0; i < cnt; i++) {
            if (i == 1e9) {

            }
            sum++;
        }
        std::cout << "  cnt=" << cnt << " sum=" << sum << std::endl;
        std::chrono::steady_clock::time_point t2 = std::chrono::steady_clock::now();
        std::chrono::duration<double> time_span = std::chrono::duration_cast<std::chrono::duration<double>>(t2 - t1);
        sub_thread_time += time_span.count();
    }

    void put_edge () {
      std::chrono::steady_clock::time_point t1 = std::chrono::steady_clock::now();
      for(int i = 0; i < 5; i++) {
        // pass
      }
      std::chrono::steady_clock::time_point t2 = std::chrono::steady_clock::now();
      std::chrono::duration<double> time_span = std::chrono::duration_cast<std::chrono::duration<double>>(t2 - t1);
      put_edge_time += time_span.count();
    }

    void f(size_t cnt) {
        std::chrono::steady_clock::time_point t1 = std::chrono::steady_clock::now();
        size_t sum = 0;

        for (long long i = 0; i < cnt; i++) {
            put_edge();
            if (i % int(1e7) == 0) {
                worker_pool.enqueue(savefile, 10e8);    // 1
                // worker_pool_2.enqueue(savefile, 10e8);  // 2
                // savefile(10e8);                         // 3
                std::cout << "--" << std::endl;
            }
            sum++;
        }
        std::cout << "  main: cnt=" << cnt << " sum=" << sum << std::endl;
        std::chrono::steady_clock::time_point t2 = std::chrono::steady_clock::now();
        std::chrono::duration<double> time_span = std::chrono::duration_cast<std::chrono::duration<double>>(t2 - t1);
        std::cout << "     thread: "
                  << time_span.count()
                  << " sec" << std::endl;
    }
};

int main() {
  // cmd: g++ test_thread_pool.cpp -lpthread && ./a.out

  std::chrono::steady_clock::time_point t1 = std::chrono::steady_clock::now();


  // worker_pool.enqueue(f, 1e9);
 // worker_pool.enqueue(f, 1e10);
 {

  A a(1);
  a.f(1e8);
    //ThreadPool worker_pool(1);
    //worker_pool.enqueue(f2, 5e9);
  std::chrono::steady_clock::time_point t2 = std::chrono::steady_clock::now();
  std::chrono::duration<double> time_span = std::chrono::duration_cast<std::chrono::duration<double>>(t2 - t1);
  std::cout << "  ==sub_thread_time: " 
          << sub_thread_time
          << " sec" << std::endl;
  std::cout << "  ==put_edge_time: " 
          << put_edge_time
          << " sec" << std::endl;
  std::cout << "  ==all time: " 
          << time_span.count()
          << " sec" << std::endl;
 }

  std::chrono::steady_clock::time_point t2 = std::chrono::steady_clock::now();
  std::chrono::duration<double> time_span = std::chrono::duration_cast<std::chrono::duration<double>>(t2 - t1);
  std::cout << "real stop: sub_thread_time: " 
          << sub_thread_time
          << " sec" << std::endl;
  std::cout << "real stop: all time: " 
          << time_span.count()
          << " sec" << std::endl;

  std::cout << "exe next line..." << std::endl;


  return 0;
}

/*
output:

单线程
  main: cnt=100000000 sum=100000000
     thread: 17.2492 sec
  ==sub_thread_time: 9.63397 sec
  ==put_edge_time: 2.7149 sec
  ==all time: 17.2493 sec
~ThreadPool
real stop: sub_thread_time: 9.63397 sec
real stop: all time: 17.2494 sec
exe next line...

多线程
  main: cnt=100000000 sum=100000000
     thread: 7.79304 sec
  ==sub_thread_time: 6.8456 sec
  ==put_edge_time: 2.71892 sec
  ==all time: 7.79312 sec
  cnt=1000000000 sum=1000000000
  cnt=1000000000 sum=1000000000
  cnt=1000000000 sum=1000000000
~ThreadPool
real stop: sub_thread_time: 9.76674 sec
real stop: all time: 9.76705 sec
exe next line...


*/