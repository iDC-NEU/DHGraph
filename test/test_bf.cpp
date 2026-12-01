// ref: https://github.com/mavam/libbf

#include <iostream>
#include <bf/all.hpp>
#include <iostream>
#include <set>
#include <random>

void test_bf() {
  int num = 1000;
  bf::basic_bloom_filter b(0.01, num);
  std::set<int> set;

  std::cout << " bf size =" << sizeof(b) << std::endl;

  // 随机数生成器
  std::random_device rd; // 真实随机数生成器
  std::mt19937 gen(rd()); // 以随机数生成器为种子的 Mersenne Twister 引擎
  std::uniform_int_distribution<> distr(0, 10000); // 均匀分布

  // 生成并输出随机整数
  // int random_number = distr(gen);


  for (int i = 0; i < num; i++) {
    int random_number = distr(gen);
    b.add(random_number);
    set.insert(random_number);
  }

  int count = 0;
  for (int i = 0; i < num; i++) {
    int random_number = distr(gen);
    if (b.lookup(random_number) && set.find(random_number) == set.end()) {
      count++;
    }
  }

  std::cout << "false count = " << count 
            << " false positive = " << (count*1.0/num) << std::endl;
}

int main()
{
  bf::basic_bloom_filter b(0.8, 100);

  // Add two elements.
  b.add("foo");
  b.add(42);

  // Test set membership
  std::cout << b.lookup("foo") << std::endl;  // 1
  std::cout << b.lookup("bar") << std::endl;  // 0
  std::cout << b.lookup(42) << std::endl;     // 1

  // Remove all elements.
  b.clear();
  std::cout << b.lookup("foo") << std::endl;  // 0
  std::cout << b.lookup(42) << std::endl;     // 0

  test_bf();

  return 0;
}
// cmd: g++ test_bf.cpp  -lbf -o test_bf && ./test_bf