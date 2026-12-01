#include <bitset>
#include <iostream>
#include <string.h>
#include <mutex>
#include <cassert>
#include <vector>
#include <set>
#include <random>
#include <memory>
#include "../core/MurmurHash3.h"

template <std::size_t NUM>
class BloomFilterVarySize {
private:
    static constexpr std::size_t actual_size = NUM * 10; // 0.99
    std::bitset<actual_size> bitSet;
public:
    BloomFilterVarySize() {bitSet.reset();
        std::cout << " actual_size=" << actual_size << std::endl;
    }
    BloomFilterVarySize(char *buf);
    BloomFilterVarySize(const BloomFilterVarySize &other);
    BloomFilterVarySize& operator=(const BloomFilterVarySize& other);
    void add(const uint64_t &key);
    void add(const uint64_t &key1, const uint64_t &key2);
    bool contains(const uint64_t &key);
    bool contains(const uint64_t &key1, const uint64_t &key2);
    void save2Buffer(char* buf);
    void reset() {bitSet.reset();}
    void merge(const BloomFilterVarySize &other);
    std::bitset<actual_size> *getSet() {return &bitSet;}
};

template <std::size_t NUM>
BloomFilterVarySize<NUM>::BloomFilterVarySize(char *buf) {
    memcpy((char*)&bitSet, buf, actual_size/8);
}

template <std::size_t NUM>
BloomFilterVarySize<NUM>::BloomFilterVarySize(const BloomFilterVarySize &other) {
    bitSet = other.bitSet;
}

template <std::size_t NUM>
BloomFilterVarySize<NUM>& BloomFilterVarySize<NUM>::operator=(const BloomFilterVarySize& other) {
    if (this == &other) {
        return *this;
    }
    bitSet = other.bitSet;
    return *this;
}

template <std::size_t NUM>
void BloomFilterVarySize<NUM>::add(const uint64_t &key) {
    uint32_t hashVal[4] = {0};
    MurmurHash3_x64_128(&key, sizeof(key), 1, &hashVal);
    bitSet.set(hashVal[0] % actual_size);
    bitSet.set(hashVal[1] % actual_size);
    bitSet.set(hashVal[2] % actual_size);
    bitSet.set(hashVal[3] % actual_size);
}

template <std::size_t NUM>
void BloomFilterVarySize<NUM>::add(const uint64_t &key1, const uint64_t &key2) {
    const uint64_t key = (key1 % 4294967291) << 32 | (key2 % 4294967291);
    uint32_t hashVal[4] = {0};
    MurmurHash3_x64_128(&key, sizeof(key), 1, &hashVal);
    bitSet.set(hashVal[0] % actual_size);
    bitSet.set(hashVal[1] % actual_size);
    bitSet.set(hashVal[2] % actual_size);
    bitSet.set(hashVal[3] % actual_size);
}

template <std::size_t NUM>
bool BloomFilterVarySize<NUM>::contains(const uint64_t &key) {
    uint32_t hashVal[4] = {0};
    MurmurHash3_x64_128(&key, sizeof(key), 1, &hashVal);
    return (bitSet[hashVal[0] % actual_size]
            && bitSet[hashVal[1] % actual_size]
            && bitSet[hashVal[2] % actual_size]
            && bitSet[hashVal[3] % actual_size]);
}

template <std::size_t NUM>
bool BloomFilterVarySize<NUM>::contains(const uint64_t &key1, const uint64_t &key2) {
    const uint64_t key = (key1 % 4294967291) << 32 | (key2 % 4294967291);
    uint32_t hashVal[4] = {0};
    MurmurHash3_x64_128(&key, sizeof(key), 1, &hashVal);
    return (bitSet[hashVal[0] % actual_size]
            && bitSet[hashVal[1] % actual_size]
            && bitSet[hashVal[2] % actual_size]
            && bitSet[hashVal[3] % actual_size]);
}

template <std::size_t NUM>
void BloomFilterVarySize<NUM>::save2Buffer(char *buf) {
    memcpy(buf, (char*)&bitSet, actual_size/8);
}

template <std::size_t NUM>
void BloomFilterVarySize<NUM>::merge(const BloomFilterVarySize &other) {
    bitSet |= other.bitSet;
}

void test_bf() {
  const int num = 4000000;
  BloomFilterVarySize<num> b;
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
    if (b.contains(random_number) && set.find(random_number) == set.end()) {
      count++;
    }
  }

  std::cout << "false count = " << count 
            << " false positive = " << (count*1.0/num) << std::endl;
}

void test_bf_merge() {
  std::cout << "---------------- test_bf_merge -------------" << std::endl;
  const int num = 400000;
  const int elenum = 400000;
  std::set<int> set;

  std::unique_ptr<BloomFilterVarySize<elenum>> 
    b = std::make_unique<BloomFilterVarySize<elenum>>();
  std::unique_ptr<BloomFilterVarySize<elenum>> 
    b1 = std::make_unique<BloomFilterVarySize<elenum>>();
  std::unique_ptr<BloomFilterVarySize<elenum>> 
    b2 = std::make_unique<BloomFilterVarySize<elenum>>();
  std::unique_ptr<BloomFilterVarySize<elenum>> 
    b3 = std::make_unique<BloomFilterVarySize<elenum>>();

  std::cout << " test_bf_merge b size =" << sizeof(*b) << std::endl;
  std::cout << " test_bf_merge b size (MB)=" << sizeof(*b)/(1.0*1024*1024) << std::endl;

  // 随机数生成器
  std::random_device rd; // 真实随机数生成器
  std::mt19937 gen(rd()); // 以随机数生成器为种子的 Mersenne Twister 引擎
  std::uniform_int_distribution<> distr(0, num*10); // 均匀分布

  // 生成并输出随机整数
  // int random_number = distr(gen);

  for (int i = 0; i < num/3; i++) {
    int random_number = distr(gen);
    b1->add(random_number);
    set.insert(random_number);
  }
  for (int i = 0; i < num/3; i++) {
    int random_number = distr(gen);
    b2->add(random_number);
    set.insert(random_number);
  }
  for (int i = 0; i < num/3; i++) {
    int random_number = distr(gen);
    b3->add(random_number);
    set.insert(random_number);
  }

  b->merge(*b1);
  b->merge(*b2);
  b->merge(*b3);

  int count = 0;
  int error_count = 0;
  for (int i = 0; i < num; i++) {
    int random_number = distr(gen);
    if (b->contains(random_number) && set.find(random_number) == set.end()) {
      count++;
    }
    if (b->contains(random_number) == false && set.find(random_number) != set.end()) {
      error_count++;
    }
  }

//   std::cout << b->contains(0, 10000) << std::endl;

  std::cout << "false count = " << count 
            << " false positive = " << (count*1.0/num) << std::endl;
  std::cout << "error_count count = " << error_count 
            << " error_count positive = " << (error_count*1.0/num) << std::endl;
}

void test_bf_merge_edge() {
  std::cout << "---------------- test_bf_merge_edge -------------" << std::endl;
  const int num = 261501;
  const int elenum = 261501;
  std::set<std::pair<int, int>> set;

  std::unique_ptr<BloomFilterVarySize<elenum>> 
    b = std::make_unique<BloomFilterVarySize<elenum>>();
  std::unique_ptr<BloomFilterVarySize<elenum>> 
    b1 = std::make_unique<BloomFilterVarySize<elenum>>();
  std::unique_ptr<BloomFilterVarySize<elenum>> 
    b2 = std::make_unique<BloomFilterVarySize<elenum>>();
  std::unique_ptr<BloomFilterVarySize<elenum>> 
    b3 = std::make_unique<BloomFilterVarySize<elenum>>();

  std::cout << " test_bf_merge b size =" << sizeof(*b) << std::endl;
  std::cout << " test_bf_merge b size (MB)=" << sizeof(*b)/(1.0*1024*1024) << std::endl;

  // 随机数生成器
  std::random_device rd; // 真实随机数生成器
  std::mt19937 gen(rd()); // 以随机数生成器为种子的 Mersenne Twister 引擎
  std::uniform_int_distribution<> distr(0, num*10); // 均匀分布

  // 生成并输出随机整数
  // int random_number = distr(gen);

  for (int i = 0; i < num/3; i++) {
    int random_number = distr(gen);
    b1->add(random_number % num, random_number);
    set.insert(std::pair<int, int>(random_number % num, random_number));
  }
  for (int i = 0; i < num/3; i++) {
    int random_number = distr(gen);
    b2->add(random_number % num, random_number);
    set.insert(std::pair<int, int>(random_number % num, random_number));
  }
  for (int i = 0; i < num/3; i++) {
    int random_number = distr(gen);
    b3->add(random_number % num, random_number);
    set.insert(std::pair<int, int>(random_number % num, random_number));
  }

  b->merge(*b1);
  b->merge(*b2);
  b->merge(*b3);

  int count = 0;
  int error_count = 0;
  for (int i = 0; i < num; i++) {
    int random_number = distr(gen);
    if (b->contains(random_number % num, random_number) 
        && set.find(std::pair<int, int>(random_number % num, random_number)) == set.end()) {
      count++;
    }
    if (b->contains(random_number % num, random_number) == false 
        && set.find(std::pair<int, int>(random_number % num, random_number)) != set.end()) {
      error_count++;
    }
  }

  std::cout << "false count = " << count 
            << " false positive = " << (count*1.0/num) << std::endl;
  std::cout << "error_count count = " << error_count 
            << " error_count positive = " << (error_count*1.0/num) << std::endl;
}

int main() {
    const int NUM = 10;

    BloomFilterVarySize<NUM> obj21; // 实际 bitset 大小为 80
    BloomFilterVarySize<NUM> obj22; // 实际 bitset 大小为 80

    for(int i = 0; i < 10; i++) {
        obj21.add(i);
        obj22.add(i * 2);
    }

    for (int i = 0; i < 10; i++) {
        assert(obj21.contains(i));
        assert(obj22.contains(i * 2));
    }

    test_bf();
    test_bf_merge();
    test_bf_merge_edge();

    return 0;
}
// cmd: g++ -std=c++17 test_bf_3.cpp && ./a.ou