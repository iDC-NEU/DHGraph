#include <vector>
#include "core/types.h"
#include "core/graph/edge.h"
#include "core/DataStructs.h"
#include "core/config.h"
#include "src/file.cpp"
#include <iostream>
#include <gflags/gflags.h>
#include <string.h>
#include <iostream>
#include <fstream>
#include <algorithm>
#include <chrono>
#include <vector>
#include <iostream>

int main(int argc,char **argv) {
  // ./exe path [source_vertex_num]
  google::ParseCommandLineFlags(&argc, &argv, true);

  std::string path = argv[1];
  int len = 20;
  if (argc > 2) {
    len = std::stoi(argv[2]);
  }
  lsmgraph::print_ssTable(path, len);

  google::ShutDownCommandLineFlags();
  return 0;
}