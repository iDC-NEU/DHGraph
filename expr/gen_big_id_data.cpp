#include <iostream>
#include <fstream>
#include <random>
#include <vector>
#include <algorithm>
#include <iostream>

using vertex_t = int64_t;

vertex_t random_uniform_int(const vertex_t min = 0, const vertex_t max = 1) {
  unsigned seed = 2000;
  static thread_local std::mt19937 generator(seed);
  std::uniform_int_distribution<vertex_t> distribution(min, max);
  return distribution(generator);
}

// 生成随机图
void generateRandomGraph(const std::string& filepath, const vertex_t min_id, 
                         const vertex_t max_id, const vertex_t edge_num) {
  // 创建顶点和边容器
  std::vector<vertex_t> vertices;
  std::vector<std::pair<vertex_t, vertex_t>> edges;

  // 生成边
  vertex_t count = 0;
  for (vertex_t i = 0; i < edge_num; ++i) {
    vertex_t src = random_uniform_int(min_id, max_id);
    vertex_t dst = random_uniform_int(min_id, max_id);
    edges.push_back({src, dst});
    ++count;
  }

  // 写入文件
  std::ofstream outfile(filepath);
  if (outfile.is_open()) {
    for (const auto& edge : edges) {
      outfile << edge.first << " " << edge.second << std::endl;
    }
    outfile.close();
    std::cout << "Graph data has been written to " << filepath << std::endl;
  } else {
    std::cout << "Unable to open file: " << filepath << std::endl;
  }
}

int main(int argc, char* argv[]) {
  if (argc != 5) {
    std::cout << "Usage: " << argv[0] << " <filepath> <min_id> <max_id> <edge_num>" << std::endl;
    return 1;
  }

  std::string filepath = argv[1];
  vertex_t min_id = std::stoi(argv[2]);
  vertex_t max_id = std::stoi(argv[3]);
  vertex_t edge_num = std::stoi(argv[4]);

  generateRandomGraph(filepath, min_id, max_id, edge_num);

  return 0;
}

// g++ /home/yusong/code/LSMGraph/expr/gen_big_id_data.cpp -o gen_big_id_data.out && ./gen_big_id_data.out gen_data.e 10 18 10
// g++ /home/yusong/code/LSMGraph/expr/gen_big_id_data.cpp -o gen_big_id_data.out && ./gen_big_id_data.out /data_old/dataset/big_id_1b/big_id_1b.e 50000000 100000000 1000000000