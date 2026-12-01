#include <algorithm>
#include <fstream>
#include <iostream>
#include <vector>

using vertex_t = uint32_t;
using weight_t = float;

struct vertex {
  vertex_t      predecessor;
  weight_t      distance;
  unsigned long active_phase : 63;
  unsigned long changed : 1;
} __attribute__((__packed__));

int main() {
  std::ifstream input("../vertices", std::ios::binary);
  if (!input.is_open()) {
    std::cerr << "file open failed" << std::endl;
    exit(-1);
  }

  vertex              tmp;
  std::vector<vertex> vertices;
  std::ofstream       output("../log/vertices.txt");
  while (input.read(( char * )(&tmp), sizeof(vertex))) {
    vertices.push_back(tmp);
    // printf("%d %f %lu %d", tmp.predecessor, tmp.distance, tmp.active_phase, tmp.changed);
  }
  std::sort(vertices.begin(), vertices.end(), [](const vertex &lhs, const vertex &rhs) {
    if (lhs.distance == rhs.distance) {
      return lhs.predecessor < rhs.predecessor;
    }
    return lhs.distance < rhs.distance;
  });
  for (auto v : vertices) {
    output << v.predecessor << " " << v.distance << "\n";
  }
  output.close();

  return 0;
}