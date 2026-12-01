/**
 * 测试新的level_index
 * todo:
 *  1.构建新的文件格式: https://app.diagrams.net/#G1oD6nucT7zjMQwyI8onlExy665NMUA7K1#%7B%22pageId%22%3A%225-qJ-gb4AzTDRXjsd4xy%22%7D
 *  2.构建新文件的遍历方法
 *  3.测试新的level_index方案
 *  4.编写压缩的测试
*/

#pragma once

#include <chrono>
#include <algorithm>
#include <iostream>
#include <fstream>
#include <thread>
#include <string.h>
#include <iostream>
#include <fstream>
#include <algorithm>
#include <chrono>
#include <omp.h>

#include "util/loader.h"
#include "lsmstore.h"
#include "core/types.h"
#include "io/file_io.h"
#include "core/DataStructs.h"

using namespace lsmgraph;

#define TEST_N 7 //00000 //00000 //00000
size_t edge_num = TEST_N * 2;

// |e0, e1, e2, e2'| 
// |<src0, offset0>, <src1, offset1>, <src1', offset1'>, offset_num |
// | <src0>, <csr...>|
// |bloom filter| header |
void write_csr_segment_file() {
  // std::string e_filename = eFileName(temp_currentTime);
  int src_vertex_num = TEST_N;
  int edge_each_vertex = 3;
  int write_all_edge_num = src_vertex_num * edge_each_vertex;
  int BLOCK = 2;

  uint32_t EdgeBody_size = sizeof(EdgeBody_t);
  uint32_t index_pair_size = sizeof(Index);
  uint32_t sizeof_vid = sizeof(VertexId_t);
  uint64_t property_size = 0;
  uint64_t real_efile_size = HEADER_SIZE + BLOOM_FILTER_SIZE
                              + EdgeBody_size 
                                * (write_all_edge_num + src_vertex_num / BLOCK + 2)
                              + (src_vertex_num + src_vertex_num / BLOCK + 2) 
                                * index_pair_size
                              + sizeof(EdgeOffset_t) * (src_vertex_num / BLOCK + 2);
  char *efile_buffer = new char[real_efile_size];
  // char *pfile_buffer = new char[property_size];
  std::string properties = "";

  std::cout << " real_efile_size=" << real_efile_size << std::endl;

  std::vector<Index> indexes;
  std::vector<EdgeOffset_t> block_index;
  EdgeOffset_t edge_offset = 0;
  size_t edge_write_num = 0;
  size_t seg_write_num = 0;
  int block_id = 0;

  int i = 0;
  int seq = 0;
  for(int i = 0; i < src_vertex_num; i++) {
    // VertexId_t src = rand() % (TEST_N / 1);
    VertexId_t src = i;

    // 写入index
    if (src / BLOCK != block_id) {
      block_id = src / BLOCK;

      // index加哨兵 -> 改为添加index num
      indexes.emplace_back(INVALID_VERTEX_ID, edge_offset);
      // edge加哨兵
      EdgeBody_t edgebody(INVALID_VERTEX_ID, INVALID_VERTEX_ID, property_size, 0);
      *(EdgeBody_t *) (efile_buffer + edge_offset) = edgebody;
      edge_write_num += 1;
      edge_offset += sizeof(edgebody);

      std::cout << " indexes_offset=" << edge_offset << std::endl;

      std::memcpy(efile_buffer + edge_offset, indexes.data(), 
                  indexes.size() * index_pair_size);
      edge_offset += indexes.size() * index_pair_size;
      seg_write_num += 1;

      // 记录block的索引
      assert(indexes.size() > 0);
      block_index.push_back(edge_offset);

      // 添加index num
      EdgeOffset_t offset_num = indexes.size();
      *(EdgeOffset_t *) (efile_buffer + edge_offset) = offset_num;
      edge_offset += sizeof(EdgeOffset_t);
      
      indexes.clear();
      std::cout << " write index." << std::endl;
      std::cout << "--------------" << std::endl;
    }

    std::cout << "src=" << src << std::endl;
    indexes.emplace_back(src, edge_offset);

    for (int j = 0; j < edge_each_vertex; j++) {
      VertexId_t dst = rand() % (TEST_N / 1);
      std::string property = std::to_string(src)+"-"+std::to_string(dst);
      properties += property;

      // edges.emplace_back(src, dst);
      EdgeBody_t edgebody(dst, seq++, property_size, 0);
      *(EdgeBody_t *) (efile_buffer + edge_offset) = edgebody;
      edge_write_num += 1;
      property_size += property.size();
      edge_offset += sizeof(edgebody);

      std::cout << "  src=" << src
                << " dst=" << dst
                << " property=" << property
                << std::endl;
    }
  }
  // 写入index
  if (indexes.size() != 0) {
    // index加哨兵
    indexes.emplace_back(INVALID_VERTEX_ID, edge_offset);
    // edge加哨兵
    EdgeBody_t edgebody(INVALID_VERTEX_ID, INVALID_VERTEX_ID, property_size, 0);
    *(EdgeBody_t *) (efile_buffer + edge_offset) = edgebody;
    edge_write_num += 1;
    edge_offset += sizeof(edgebody);

    std::memcpy(efile_buffer + edge_offset, indexes.data(), 
                indexes.size() * index_pair_size);
    edge_offset += indexes.size() * index_pair_size;
    seg_write_num += 1;

    // 记录block的索引
    assert(indexes.size() > 0);
    block_index.push_back(edge_offset);

    // 添加index num
    EdgeOffset_t offset_num = indexes.size();
    *(EdgeOffset_t *) (efile_buffer + edge_offset) = offset_num;
    edge_offset += sizeof(EdgeOffset_t);

    indexes.clear();
    std::cout << " write index." << std::endl;
    std::cout << "--------------" << std::endl;
  }

  // 写入 block_index
  std::memcpy(efile_buffer + edge_offset, block_index.data(), 
              block_index.size() * sizeof(EdgeOffset_t));
  edge_offset += block_index.size() * sizeof(EdgeOffset_t);

  // 写一个 BloomFilter
  BloomFilter filter;
  filter.save2Buffer(efile_buffer + edge_offset);
  edge_offset += BLOOM_FILTER_SIZE;

  // 写一个header
  Header header;
  header.timeStamp = 0;
  header.size = edge_write_num;
  header.index_size = block_index.size();  // block index num
  header.minKey = 0;
  header.maxKey = src_vertex_num-1;
  *(Header *) (efile_buffer + edge_offset) = header;
  edge_offset += sizeof(Header);

  std::cout << "edge_offset=" << edge_offset << std::endl;

  assert(real_efile_size >= edge_offset); 

  std::cout << "src_vertex_num=" << src_vertex_num << std::endl;
  std::cout << "edge_each_vertex=" << edge_each_vertex << std::endl;
  std::cout << "edge_write_num=" << edge_write_num << std::endl;
  std::cout << "BLOCK=" << BLOCK << std::endl;
  std::cout << "EdgeBody_size=" << EdgeBody_size << std::endl;
  std::cout << "index_pair_size=" << index_pair_size << std::endl;
  std::cout << "Header=" << sizeof(Header) << std::endl;

  std::string e_filename = "./" + std::to_string(0) + ".sst";
  std::cout << "e_filename=" << e_filename << std::endl;
  FileIO file(e_filename);
  if (file.Open(O_WRONLY | O_CREAT | O_TRUNC) == false) {
    std::cerr << "Failed to open file for writing." << std::endl;
    exit(1);
  }
  file.Write(efile_buffer, edge_offset);

  delete[] efile_buffer;
  // delete[] pfile_buffer;
}

// 完全从文件解析边数据
void read_csr_segment_file() {
  std::cout << "\n---------------(read segment from file)----------------" 
            << std::endl;
  std::string path = "./" + std::to_string(0) + ".sst";
  std::cout << "path=" << path << std::endl;

  int e_file_fd = open(path.c_str(), O_RDONLY);
  if(e_file_fd == -1) {
      printf("Fail to open file %s\n", path.c_str());
      exit(-1);
  }
  std::cout << "open sst file: " << path << std::endl;


  // 获取文件大小
  struct stat fileStat;
  if (fstat(e_file_fd, &fileStat) == -1) {
      std::cerr << "Error getting file size: " << strerror(errno) << std::endl;
      close(e_file_fd);
      exit(-1);
  }
  ssize_t fileSize = fileStat.st_size;

  // 计算读取起始位置
  ssize_t head_offset = fileSize - HEADER_SIZE;
  if (head_offset < 0) {
      std::cerr << "File is too small to contain a header of size " 
                << HEADER_SIZE << std::endl;
      close(e_file_fd);
      exit(-1);
  }

  // load head
  lsmgraph::Header header;
  ssize_t bytesRead = pread(e_file_fd, &header, HEADER_SIZE, head_offset);
  assert(bytesRead == HEADER_SIZE);

  std::cout<< "Head: " << std::endl;
  std::cout << "  header.timeStamp:" << header.timeStamp << std::endl;
  std::cout << "  header.size:" << header.size << std::endl;
  std::cout << "  header.index_size:" << header.index_size << std::endl;
  std::cout << "  header.minKey:" << header.minKey << std::endl;
  std::cout << "  header.maxKey:" << header.maxKey << std::endl;

  // load block index
  std::vector<EdgeOffset_t> block_index;
  block_index.resize(header.index_size);
  ssize_t block_index_offset = fileSize - HEADER_SIZE - BLOOM_FILTER_SIZE
                               - block_index.size() * sizeof(EdgeOffset_t);

  bytesRead = pread(e_file_fd, block_index.data(), 
                            block_index.size() * sizeof(EdgeOffset_t),
                            block_index_offset);
  assert(bytesRead == block_index.size() * sizeof(EdgeOffset_t));

  // load edge
  for (size_t i = 0; i < block_index.size(); ++i) {
    std::cout << "block index " << i << ": " << block_index[i] << std::endl;

    // load restart index
    ssize_t offset = block_index[i];
    std::vector<Index> index_list;
    Index index;
    // pread(e_file_fd, &index, sizeof(Index), offset);
    // index_list.push_back(index);
    // offset += sizeof(Index);
    // std::cout << "  index: " << index.key << ", " << index.offset << std::endl;

    // while(index.key != INVALID_VERTEX_ID) {
    //   pread(e_file_fd, &index, sizeof(Index), offset);
    //   index_list.push_back(index);
    //   offset += sizeof(Index);
    //   std::cout << "  index: " << index.key << ", " << index.offset << std::endl;
    // }

    EdgeOffset_t offset_num = 0;
    pread(e_file_fd, &offset_num, sizeof(offset_num), offset);
    index_list.resize(offset_num);
    offset = offset - sizeof(Index) * offset_num; 
    std::cout << " offset_num=" << offset_num << std::endl;
    std::cout << " offset=" << offset << std::endl;

    pread(e_file_fd, index_list.data(), sizeof(Index) * offset_num, offset);
    for (auto index : index_list) {
      std::cout << "  index: " << index.key << ", " << index.offset << std::endl;
    }

    // load edge
    for (size_t i = 0; i < index_list.size() - 1; i++) {
      EdgeOffset_t e_start = index_list[i].offset;
      EdgeOffset_t e_end = index_list[i+1].offset;
      std::cout << " src=" << index_list[i].key << std::endl;
      
      for (EdgeOffset_t adr = e_start; 
           adr < e_end; adr += sizeof(lsmgraph::EdgeBody_t)) {
        std::string p;
        EdgeBody_t edge;
        pread(e_file_fd, &edge, sizeof(EdgeBody_t), adr);
        edge.print();
      }
    }

  }

  close(e_file_fd);
}

void read_csr_segment_file_by_level_index() {

}

int main() {

  VertexId_t src = rand() % (TEST_N / 1);

  write_csr_segment_file();

  read_csr_segment_file();

  read_csr_segment_file_by_level_index();

  return 0;
}
