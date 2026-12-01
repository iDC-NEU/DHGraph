#include <string.h>
#include <iostream>
#include <fstream>
#include <algorithm>
#include <chrono>
#include <random>
#include <sys/stat.h>
#include <cassert>
#include <sstream>

template <typename VERTEX_T>
class GraphData {
public:
  GraphData() {}

  GraphData(std::string input_filename, std::string type="") {
    input_filename_ = input_filename;
    get_type(type);
    double load_time = clock();
    std::cout << "\nLoad Graph..." << std::endl;
    std::cout << "     path=" << input_filename_ << std::endl;
    std::cout << "     type=" << type << std::endl;

    if (type == "txt") {
      LoadGraphDataTxtFile(input_filename_);
    } else if (type == "binary") {
      LoadGraphDataBinaryFile(input_filename_);
    } else {
      std::cout << "No this file type!" << std::endl;
    }

    std::cout << "  @node_num: " << node_num << std::endl;
    std::cout << "  @edge_num: " << edge_num << std::endl;
    std::cout << "  ave_degree=" << (edge_num*1.0/node_num) << std::endl;
    std::cout << "  Load dataset time: " 
          << (clock() - load_time) / CLOCKS_PER_SEC
          << " sec" << std::endl;
    if (type == "txt") {
      WriteToBinaryFile(input_filename_ + ".b");
    }
  }

  void get_type(std::string& type) {
    if (type == "" && input_filename_.length() >= 2 
        && input_filename_.substr(input_filename_.length() - 2) == ".b") {
      type = "binary";
    } else {
      type = "txt";
    }
  }

  void load(std::string input_filename="", std::string type="") {
    input_filename_ = input_filename;
    get_type(type);
    double load_time = clock();
    std::cout << "\nLoad Graph..." << std::endl;
    std::cout << "     path=" << input_filename_ << std::endl;
    std::cout << "     type=" << type << std::endl;

    if (type == "txt") {
      LoadGraphDataTxtFile(input_filename_);
    } else if (type == "binary") {
      LoadGraphDataBinaryFile(input_filename_);
    } else {
      std::cout << "No this file type!" << std::endl;
    }

    std::cout << "  @node_num: " << node_num << std::endl;
    std::cout << "  @edge_num: " << edge_num << std::endl;
    std::cout << "  ave_degree=" << (edge_num*1.0/node_num) << std::endl;
    std::cout << "  Load dataset time: " 
          << (clock() - load_time) / CLOCKS_PER_SEC
          << " sec" << std::endl;
    if (type == "txt") {
      WriteToBinaryFile(input_filename_ + ".b");
    }
  }

  void LoadGraphDataTxtFile(std::string input_filename=""){
    // read graphdata from file
    std::ifstream infile(input_filename);

    if (!infile) {
      std::cout << "error opening source: " << input_filename << std::endl;
      exit(0);
    }

    VERTEX_T max_vid = 0;
    VERTEX_T u, v;
    bool directed = true;
    std::string line;
    while (std::getline(infile, line)) {
      if (line.empty() || line[0] == '%' || line[0] == '#') {
        continue; // skip lines starting with '%' or '#'
      }
      std::istringstream iss(line);
      iss >> u >> v;
      edges_pairs.emplace_back(std::make_pair(u, v));
      max_vid = max_vid < u ? u : max_vid;
      max_vid = max_vid < v ? v : max_vid;
      if (directed == false) {
        edges_pairs.emplace_back(std::make_pair(v, u));
      }
    }
    infile.close();

    // build graph
    node_num = max_vid + 1;
    edge_num = edges_pairs.size();
  }

void LoadGraphDataBinaryFile(std::string input_filename = "") {
    // read graphdata from file
    size_t file_size = GetFileSize(input_filename.data());
    std::ifstream file(input_filename, std::ios::binary);

    edge_num = file_size / 2 / sizeof(VERTEX_T);

    if (!file) {
        std::cout << "error opening source: " << input_filename << std::endl;
        exit(-1);
    }

    const size_t vertex_pair_size = 2 * sizeof(VERTEX_T);
    // buffer_size必须是2 * sizeof(VERTEX_T)的整数倍
    // 4M
    const size_t buffer_size = (4096*1024 / vertex_pair_size) * vertex_pair_size; 
    char* edge_buffer = new char[buffer_size];
    int64_t offset = 0;
    VERTEX_T max_vid = 0;
    VERTEX_T u, v;
    std::cout << " @space_cost(M): " << (sizeof(std::pair<VERTEX_T, VERTEX_T>) 
                 * edge_num / 1024.0 / 1024) << std::endl;
    edges_pairs.reserve(edge_num);

    while (offset < file_size) {
        size_t read_size = std::min(buffer_size, file_size - offset);
        file.read(edge_buffer, read_size);

        for (size_t i = 0; i < read_size / vertex_pair_size; i++) {  // 从buffer读
            u = *(VERTEX_T*)(edge_buffer + i * vertex_pair_size);
            v = *(VERTEX_T*)(edge_buffer + (i * 2 + 1) * sizeof(VERTEX_T));
            edges_pairs.emplace_back(std::make_pair(u, v));
            max_vid = std::max({max_vid, u, v});
        }

        offset += read_size;
    }

    file.close();
    delete[] edge_buffer;

    // build graph
    node_num = max_vid + 1;
    edge_num = edges_pairs.size();
  }

  void LoadGraphDataBinaryFileOnce(std::string input_filename=""){
    // read graphdata from file
    size_t file_size = GetFileSize(input_filename.data());
    std::ifstream file(input_filename, std::ios::binary);

    edge_num = file_size / 2 / sizeof(VERTEX_T);

    if(!file) {
        std::cout << "error opening source: " << input_filename << std::endl;
        exit(-1);
    }
    char *edge_buffer = new char[file_size];
    file.read(edge_buffer, file_size);
    int64_t offset = 0;
    VERTEX_T max_vid = 0;
    VERTEX_T u, v;
    std::cout << " @space_cost(M): " << (sizeof(std::pair<VERTEX_T, VERTEX_T>)
                 *edge_num/1024.0/1024) << std::endl;
    edges_pairs.reserve(edge_num);
    for (size_t i = 0; i < edge_num; i++) { // 从buffer读
      u = *(VERTEX_T*)(edge_buffer + offset);
      offset += sizeof(VERTEX_T);
      v = *(VERTEX_T*)(edge_buffer + offset);
      offset += sizeof(VERTEX_T);
      edges_pairs.emplace_back(std::make_pair(u, v));
      max_vid = max_vid < u ? u : max_vid;
      max_vid = max_vid < v ? v : max_vid;
    }
    file.close();
    delete[] edge_buffer;

    // build graph
    node_num = max_vid + 1;
    edge_num = edges_pairs.size();
  }

  void WriteToBinaryFileOnce(std::string path) {
    double write_time = clock();

    std::ofstream outfile(path, std::ios::out | std::ios::binary);
    int64_t length = edges_pairs.size() * sizeof(VERTEX_T) * 2;
    std::cout << " lenght=" << length << std::endl;
    char *edge_buffer = new char[length];
    int64_t offset = 0;
    int64_t edge_num = 0;
    for (auto& edge : edges_pairs) {
        VERTEX_T u = edge.first;
        VERTEX_T v = edge.second;
        *(VERTEX_T*)(edge_buffer + offset) = u;
        offset += sizeof(VERTEX_T);
        *(VERTEX_T*)(edge_buffer + offset) = v;
        offset += sizeof(VERTEX_T);
        edge_num++;
    }
    std::cout << " write edge_num=" << edge_num << std::endl;
    outfile.write(edge_buffer, offset);
    delete[] edge_buffer;

    outfile.close();
    std::cout << " write to: " << path << std::endl;
    std::cout << "  WriteToBinaryFile time: " 
              << (clock() - write_time) / CLOCKS_PER_SEC
              << " sec" << std::endl;
  }

  void WriteToBinaryFile(std::string path) {
    double write_time = clock();

    std::ofstream outfile(path, std::ios::out | std::ios::binary);
    int64_t length = edges_pairs.size() * sizeof(VERTEX_T) * 2;
    const size_t vertex_pair_size = 2 * sizeof(VERTEX_T);
    int64_t max_buffer_size = (4096*1024 / vertex_pair_size) * vertex_pair_size;
    char* edge_buffer = new char[max_buffer_size];
    std::cout << " length=" << length 
              << "  write_buffer=" << max_buffer_size
              << std::endl;

    size_t write_size = 0;
    size_t edge_id = 0;
    while (edge_id < edges_pairs.size()) {
      int64_t offset = 0;
      while (offset < max_buffer_size && edge_id < edges_pairs.size()) {
        auto& edge = edges_pairs[edge_id++];
        VERTEX_T u = edge.first;
        VERTEX_T v = edge.second;
        *(VERTEX_T*)(edge_buffer + offset) = u;
        offset += sizeof(VERTEX_T);
        *(VERTEX_T*)(edge_buffer + offset) = v;
        offset += sizeof(VERTEX_T);
        write_size += sizeof(VERTEX_T) * 2;
      }
      outfile.write(edge_buffer, offset);
    }
    if (edge_id != edges_pairs.size() || write_size != length) {
      std::cout << " error: write edge_num=" << edge_id
                << " write byte=" << write_size
                << std::endl;
      exit(0);
    }

    outfile.close();
    delete[] edge_buffer;
    std::cout << " write to: " << path << std::endl;
    std::cout << "  WriteToBinaryFile time: " 
              << (clock() - write_time) / CLOCKS_PER_SEC
              << " sec" << std::endl;
  }

  size_t GetFileSize (const char *fileName) {
    if (fileName == NULL) {
      return 0;
    }
    struct stat statbuf;
    stat(fileName, &statbuf);
    return statbuf.st_size;
  }


  void shuffle_edge() {
    if (input_filename_.size() > 0
        && input_filename_.find(".random") != std::string::npos) {
      printf("  Contains '.random', needn't to shuffle_edge.\n");
      return;
    }
    std::cout << "\nshuffle_edge..." << std::endl;
    std::mt19937 g(0);
    std::shuffle(edges_pairs.begin(), edges_pairs.end(), g);
  }

  void count_info() {
    std::cout << "\nInfo of the graph:" << std::endl;
    VERTEX_T u, v;
    edges_adjlist.resize(node_num);
    std::vector<size_t> degree(node_num+1, 0);

    for (size_t i = 0; i < edges_pairs.size(); i++) {
        u = edges_pairs[i].first;
        degree[u]++;
    }

    // count info of degree
    size_t all_degree = 0;
    size_t max_degree = 0;
    size_t min_degree = 0xffffffff;
    size_t min_degree_k = 0;
    size_t max_degree_vertex = 0;
    size_t min_degree_vertex = 0;
    // for (auto p : edges_adjlist) {
    for (size_t i = 0; i < degree.size(); i++) {
      size_t d = degree[i];
      all_degree += d;
      if (min_degree > d) {
        min_degree = d;
        min_degree_vertex = i;
      }
      if (max_degree < d) {
        max_degree = d;
        max_degree_vertex = i;
      }
      if(d < 10) {
        min_degree_k += 1;
      }
    }
    assert(all_degree == edges_pairs.size());
    std::cout << "  ave_degree=" << (all_degree/node_num) << std::endl;
    std::cout << "  min_degree=" << (min_degree) << std::endl;
    std::cout << "  max_degree=" << (max_degree) << std::endl;
    std::cout << "  min_degree_vertex=" << (min_degree_vertex) << std::endl;
    std::cout << "  max_degree_vertex=" << (max_degree_vertex) << std::endl;
    std::cout << "  min_degree_k=" << (min_degree_k*1.0/node_num) << std::endl;
  }

  void print_graph() {
    std::cout << "------------print_graph-----------" << std::endl;
    std::cout << "node_num=" << node_num << std::endl;
    std::cout << "edges:" << edge_num << std::endl;
    for(auto pair : edges_pairs) {
      std::cout << " " << pair.first << " " << pair.second << std::endl;
    }
    std::cout << "------------------------------------" << std::endl;
  }

public:
  VERTEX_T node_num;
  uint64_t edge_num;
  std::vector<std::pair<VERTEX_T, VERTEX_T> > edges_pairs;
  std::vector<std::vector<VERTEX_T>> edges_adjlist;
  std::string input_filename_;
};

int main(int argc, char** argv) {

    {
      GraphData<int64_t> graphdata;
      // /dataset/uk-2007/uk-2007.e.b.random.b
      // std::string input_filename = "/dataset/google/google.e.b.random.b";
      std::string input_filename = argv[1];
      // graphdata.LoadGraphDataBinaryFile(input_filename);
      graphdata.LoadGraphDataBinaryFileOnce(input_filename);
      graphdata.count_info();
    }

    return 0;
}
// cmd: g++ find_max_source.cpp && ./a.out /dataset/google/google.e.b.random.b