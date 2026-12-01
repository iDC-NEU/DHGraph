#include <set>
#include <string>
#include <iostream>
#include <unordered_map>
#include <chrono>
#include <vector>
#include <algorithm>
#include <random>
#include <memory.h>
#include <queue>
#include <fstream>
#include "include/edge.h"
#include "../util/arena.h"
#include "../MemTable.h"

using namespace lsmgraph;

static void get_edge_frome_file1(Edge& edge, std::string* value) {
// static void get_edge_frome_file(Edge& edge, std::string& value) {
    std::string property_ = "abc";
    property_ += "ef";
    edge.set_property(property_);

    value->assign(edge.property().data(), edge.property().size());
    std::cout << "  property_=" << property_ << std::endl;
    std::cout << "  value=" << (*value) << std::endl;
}

static void get_edge_frome_file(Edge& edge, std::string* value) {
// static void get_edge_frome_file(Edge& edge, std::string& value) {
    std::string property_ = "abc";
    property_ += "ef";

    *value = std::move(property_);
    // edge.set_property(std::string_view(*value));
    edge.set_property(*value);
    std::cout << "  property_=" << property_ << std::endl;
    std::cout << "  value=" << (*value) << std::endl;
}

void get_edge(VertexId_t src, VertexId_t dis, EdgeProperty_t& property, std::string* value) {
// void get_edge(VertexId_t src, VertexId_t dis, EdgeProperty_t& property, std::string& value) {
    Edge edge(src, dis);
    get_edge_frome_file(edge, value);
    property = edge.property(); // return result.
}

int main () {
    // cmd: g++ test_string_view.cpp -std=c++17 && ./a.out

    lsmgraph::EdgeProperty_t res_property = "";
    //   std::string res_property = "";
    std::string value;
    get_edge(0, 0, res_property, &value);   // 传地址
    // get_edge(0, 0, res_property, value);   // 传引用
    std::cout << "res_property=" << res_property << std::endl;
    std::cout << " value=" << value << std::endl;
    

  return 0;
}

/*
output:

  property_=
  value=abcef
res_property=abcef
 value=abcef

*/