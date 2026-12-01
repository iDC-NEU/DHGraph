/*
Copyright (c) 2023 The LSMGraph Authors, Northeastern University

   Licensed under the Apache License, Version 2.0 (the "License");
   you may not use this file except in compliance with the License.
   You may obtain a copy of the License at

       http://www.apache.org/licenses/LICENSE-2.0

   Unless required by applicable law or agreed to in writing, software
   distributed under the License is distributed on an "AS IS" BASIS,
   WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
   See the License for the specific language governing permissions and
   limitations under the License.
*/
#pragma once
#include <algorithm>
#include "MemTable.h"
#include <iostream>
#include <fstream>
#include "core/file.h"

namespace lsmgraph {


/// @brief Read all information about the target edge, including property, 
///        from the given edge offset.
/// @param file 
/// @param edge 
/// @param it 
/// @param obj_offset: offset of edge
/// @param  
static void get_edge_frome_file(std::ifstream& file, Edge& edge,
                          uint32_t obj_offset, 
                          std::string& efile_path, 
                          size_t all_edge_num,
                          std::string* property) {
  uint32_t edge_body_size = sizeof(EdgeBody_t);

  std::ifstream p_file(efile_path + "_p", std::ios::binary);
  if(!p_file) {
      printf("Lost file: %s_p", (efile_path.c_str()));
      exit(-1);
  }

  file.seekg(obj_offset);

  // read edgebody
  EdgeBody_t edge_body;
  file.read(reinterpret_cast<char*>(&edge_body), sizeof(EdgeBody_t));
  EdgePropertyOffset_t prop_pointer_ = edge_body.get_prop_pointer();

  edge.set_destination(edge_body.get_dst());
  edge.set_sequence(edge_body.get_seq());
//   edge.set_prop_pointer(edge_body.prop_pointer_);
  edge.set_marker(edge_body.get_marker());

  // get property
  //    check if the object edge is last edge in the efile.
  //             + edge_body_size * all_edge_num;
  // if (obj_offset + edge_body_size < last_edge_end_offset) {
    // read next_edgebody
    EdgeBody_t next_edgebody;
    file.seekg(obj_offset + edge_body_size);
    file.read(reinterpret_cast<char*>(&next_edgebody), sizeof(EdgeBody_t));
    std::cout << "       next edge: ";
    next_edgebody.print();
    EdgePropertyOffset_t next_prop_pointer_ = next_edgebody.get_prop_pointer();
    
    uint32_t length = next_prop_pointer_ - prop_pointer_;
    if (length > 0) {
    //   char *buf = new char[length + 1];
    //   buf[length] = '\0';
    //   p_file.seekg(prop_pointer_);
    //   p_file.read(buf, length);
    //   property.append(buf);
    //   delete[] buf;
      
      property->resize(length);            // 调整输出字符串的大小以容纳文件内容
      p_file.seekg(prop_pointer_);
      p_file.read(&(*property)[0], length);  // 从文件中读取指定数量的字符
      edge.set_property(*property);
    }
  // } else {
  //   p_file.seekg(prop_pointer_);
  //   std::string temp;
  //   p_file >> temp;
  //   *property = std::move(temp);
  //   edge.set_property(*property);
  // }
  // edge.print(" debug: in get_edge_frome_file");

  p_file.close();
}


 static void print_ssTable(std::string path, int print_size) {
    std::cout << "\n---------------(read sst from file)----------------" << std::endl;
    std::cout << " print_size=" << print_size << std::endl;
    // std::string path = "./graphdata/level-1/4.sst";
    std::ifstream file(path, std::ios::binary);
    if(!file) {
        printf("Fail to open file %s\n", path.c_str());
        exit(-1);
    }
    std::cout << "open sst file: " << path << std::endl;

    // load head
    lsmgraph::Header header;
    int head_offset = -(HEADER_SIZE);
    file.seekg(head_offset, std::ios::end);
    file.read((char*)&header, sizeof(lsmgraph::Header));

    std::cout<< "Head: " << std::endl;
    std::cout << "  header.timeStamp:" << header.timeStamp << std::endl;
    std::cout << "  header.size:" << header.size << std::endl;
    std::cout << "  header.index_size:" << header.index_size << std::endl;
    std::cout << "  header.minKey:" << header.minKey << std::endl;
    std::cout << "  header.maxKey:" << header.maxKey << std::endl;


    // load index
    uint32_t index_pair_size = (sizeof(lsmgraph::VertexId_t) + 4);
    lsmgraph::VertexId_t srcId = UINT64_MAX;
    uint32_t body_offset = UINT32_MAX;


    file.seekg(header.size * sizeof(lsmgraph::EdgeBody_t), std::ios::beg);
    std::cout << "Index:" << std::endl;
    std::vector<lsmgraph::Index> index_list;
    for (int i = 1; i <= header.index_size && i < print_size; i++) {
        std::cout << "  index_" << i << ": ";
        lsmgraph::Index index;
        file.read((char*)&index, sizeof(lsmgraph::Index));
        index_list.push_back(index);
        std::cout << " type.size=" << sizeof(lsmgraph::Index)
                  << " srcId:" << index.key
                  << " body_offset:" << index.offset << std::endl;
    }


    // read edge including property
    std::cout << "Edge:" << std::endl;
    for (size_t i = 0; i < index_list.size() - 1 && i < print_size; i++) {
        uint32_t e_start = index_list[i].offset;
        uint32_t e_end = index_list[i+1].offset;
        std::cout << " src=" << index_list[i].key << std::endl;
        file.seekg(e_start, std::ios::beg);
        for (uint32_t adr = e_start; adr < e_end; adr += sizeof(lsmgraph::EdgeBody_t)) {
            std::string p;
            lsmgraph::Edge edge(index_list[i].key);
            get_edge_frome_file(file, edge, adr, path, header.size, &p);
            edge.print();
        }
    }

    std::cout << "---------------finish------------\n" << std::endl;

    file.close();
}



}  // namespace lsmgraph