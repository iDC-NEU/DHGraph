#include <vector>
#include "core/types.h"
#include "core/graph/edge.h"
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

#include <bf/all.hpp>

#include "io/file_io.h"
#include "core/DataStructs.h"

using namespace lsmgraph;

// using BLOCK_BloomFilter = BloomFilter;
using BLOCK_BloomFilter = bf::basic_bloom_filter;

struct Blockindex {
  VertexId_t max_id;
  EdgeOffset_t offset;
  EdgeOffset_t size;

  Blockindex() : max_id(0), offset(0), size(0) {}
  Blockindex(VertexId_t maxId, EdgeOffset_t off, EdgeOffset_t sz)
    : max_id(maxId), offset(off), size(sz) {}

  void print() const {
      std::cout << "max_id: " << max_id << ", offset: " << offset 
                << ", size: " << size << std::endl;
  }
};

struct CSRBlockIndex {
  std::vector<Blockindex> block_index;
  // std::vector<BLOCK_BloomFilter*> bf_list; // 每个块一个
  BLOCK_BloomFilter* bfiter; // 每个CSR一个

  CSRBlockIndex() 
    : bfiter(nullptr) {}

  CSRBlockIndex(double fp, size_t capacity) 
    : bfiter(new BLOCK_BloomFilter(fp, capacity)) {}

  CSRBlockIndex(CSRBlockIndex&& other) noexcept
    : block_index(std::move(other.block_index)), bfiter(other.bfiter) {
    other.bfiter = nullptr;
  }

  CSRBlockIndex& operator=(CSRBlockIndex&& other) noexcept {
    if (this != &other) {
      block_index = std::move(other.block_index);
      delete bfiter;
      bfiter = other.bfiter;
      other.bfiter = nullptr;
    }
    return *this;
  }

  CSRBlockIndex& operator=(const CSRBlockIndex& other) = delete;

  CSRBlockIndex(const CSRBlockIndex& other) = delete;

  ~CSRBlockIndex() {
    if (bfiter != nullptr) {
      // std::cout << " deleting bfiter" << std::endl;
      delete bfiter;
    }
  }

  // 二分查找函数
  Blockindex* find_block(VertexId_t vid) {
    if (block_index.empty()) {
      return nullptr;
    }

    int low = 0;
    int high = block_index.size() - 1;

    while (low <= high) {
      //  std::cout << "  -low=" << low << " , high=" << high << " vid=" << vid << std::endl;
      int mid = low + (high - low) / 2;
      if (block_index[mid].max_id < vid) {
          low = mid + 1;
      } else {
          high = mid - 1;
      }
    }

    // std::cout << " low=" << low << " , high=" << high << " vid=" << vid << std::endl;

    // 检查 low 的位置
    if (low < block_index.size() && block_index[low].max_id >= vid) {
        return &block_index[low];
    }

    return nullptr;
  }

};

std::map<FileId_t, CSRBlockIndex> fid_2_csr_block_index;


// 遍历sst
void travel_ssTable(const std::string path, const size_t print_size = 10) {
  std::cout << "\n---------------(read sst from file)----------------" 
            << std::endl;
  std::cout << " print_size=" << print_size << std::endl;

  // std::string path = "./graphdata/level-1/4.sst";

  std::ifstream file(path, std::ios::binary);
  if(!file) {
      printf("Fail to open file %s\n", path.c_str());
      exit(-1);
  }
  std::cout << "open sst file: " << path << std::endl;

  // load head
  Header header;
  int head_offset = -(HEADER_SIZE);
  file.seekg(head_offset, std::ios::end);
  file.read((char*)&header, sizeof(Header));

  std::cout<< "Head: " << std::endl;
  std::cout << "  header.timeStamp:" << header.timeStamp << std::endl;
  std::cout << "  header.size:" << header.size << std::endl;
  std::cout << "  header.index_size:" << header.index_size << std::endl;
  std::cout << "  header.minKey:" << header.minKey << std::endl;
  std::cout << "  header.maxKey:" << header.maxKey << std::endl;


  // load index
  VertexId_t srcId = UINT64_MAX;
  uint32_t body_offset = UINT32_MAX;


  file.seekg(header.size * sizeof(EdgeBody_t), std::ios::beg);
  // std::cout << "Index:" << std::endl;
  std::vector<Index> index_list;
  for (int i = 1; i <= header.index_size && i < print_size; i++) {
      // std::cout << "  index_" << i << ": ";
      Index index;
      file.read((char*)&index, sizeof(Index));
      index_list.push_back(index);
      // std::cout << " type.size=" << sizeof(Index)
      //           << " srcId:" << index.key
      //           << " body_offset:" << index.offset << std::endl;
  }

  long long edge_vid_sum = 0;

  for (int i = 0; i < index_list.size() - 1 && i < print_size; i++) {
    uint32_t e_start = index_list[i].offset;
    uint32_t e_end = index_list[i+1].offset;
    VertexId_t src = index_list[i].key;

    // std::cout << " src=" << src << std::endl;

    assert(e_end >= e_start);
    int edge_num = (e_end - e_start) / sizeof(EdgeBody_t) + 1;
    std::vector<EdgeBody_t> edge_list(edge_num);

    // 读取边
    file.seekg(e_start, std::ios::beg);
    if (!file.read(reinterpret_cast<char*>(edge_list.data()), 
                   edge_num * sizeof(EdgeBody_t))) {
      std::cerr << "Error reading edge_list." << std::endl;
      return ;
    }
    // 遍历边
    for (size_t j = 0; j < edge_list.size() - 1; j++) {
      EdgeBody_t& edge = edge_list[j];
      // edge.print();
      edge_vid_sum += src * edge.get_dst();
    }
  }
  std::cout << " check_edge_vid_sum=" << edge_vid_sum << std::endl;
  file.close();
  std::cout << "---------------finish------------\n" << std::endl;
}

// sst file 转为 csr_block 格式
void sst_to_blocks(const std::string path, 
                   const FileId_t fid, const size_t print_size = 10) {
  std::cout << "\n---------------(sst to block)----------------" 
            << std::endl;
  std::cout << " print_size=" << print_size << std::endl;

  // std::string path = "./graphdata/level-1/4.sst";

  std::ifstream file(path, std::ios::binary);
  if(!file) {
      printf("Fail to open file %s\n", path.c_str());
      exit(-1);
  }
  std::cout << "open sst file: " << path << std::endl;

  // load head
  Header header;
  int head_offset = -(HEADER_SIZE);
  file.seekg(head_offset, std::ios::end);
  file.read((char*)&header, sizeof(Header));

  std::cout<< "Head: " << std::endl;
  std::cout << "  header.timeStamp:" << header.timeStamp << std::endl;
  std::cout << "  header.size:" << header.size << std::endl;
  std::cout << "  header.index_size:" << header.index_size << std::endl;
  std::cout << "  header.minKey:" << header.minKey << std::endl;
  std::cout << "  header.maxKey:" << header.maxKey << std::endl;


  // load index
  VertexId_t srcId = UINT64_MAX;
  uint32_t body_offset = UINT32_MAX;


  file.seekg(header.size * sizeof(EdgeBody_t), std::ios::beg);
  // std::cout << "Index:" << std::endl;
  std::vector<Index> index_list;
  for (int i = 1; i <= header.index_size && i < print_size; i++) {
    // std::cout << "  index_" << i << ": ";
    Index index;
    file.read((char*)&index, sizeof(Index));
    index_list.push_back(index);
    // std::cout << " type.size=" << sizeof(Index)
    //           << " srcId:" << index.key
    //           << " body_offset:" << index.offset << std::endl;
  }


  VertexId_t src_vertex_num = header.index_size;
  VertexId_t write_all_edge_num = header.size;

  int BLOCK_SIZE = 4 * 1024;
  fid_2_csr_block_index[fid] = CSRBlockIndex(0.01, header.index_size);
  CSRBlockIndex& csr_block_index = fid_2_csr_block_index[fid];

  uint32_t EdgeBody_size = sizeof(EdgeBody_t);
  uint32_t index_pair_size = sizeof(Index);
  uint32_t sizeof_vid = sizeof(VertexId_t);
  uint64_t property_size = 0;
  int estimated_block_num = (EdgeBody_size * write_all_edge_num)
                            + (index_pair_size * src_vertex_num)
                            + (sizeof(EdgeOffset_t) * src_vertex_num);
  uint64_t real_efile_size = HEADER_SIZE + BLOOM_FILTER_SIZE
                              + EdgeBody_size 
                                * (write_all_edge_num 
                                   + estimated_block_num + 2)
                              + (src_vertex_num 
                                 + estimated_block_num + 2) 
                                * index_pair_size
                              + sizeof(EdgeOffset_t) 
                                * (estimated_block_num + 2);
  char *efile_buffer = new char[real_efile_size];

  std::cout << "\n real_efile_size=" << real_efile_size << std::endl;

  std::vector<Index> indexes;
  std::vector<EdgeOffset_t> block_index;
  EdgeOffset_t edge_offset = 0;
  size_t edge_write_num = 0;
  size_t seg_write_num = 0;
  // int block_id = 0;

  // read all edges in the sst
  std::cout << "read edge:" << std::endl;

  size_t i = 0;
  size_t src_cnt = 0;
  // BLOCK_BloomFilter* bfilter = new BLOCK_BloomFilter();
  VertexId_t block_max_vid = 0;
  VertexId_t block_offset = 0;
  for (i = 0; i < index_list.size() - 1 && i < print_size; i++) {
    uint32_t e_start = index_list[i].offset;
    uint32_t e_end = index_list[i+1].offset;
    VertexId_t src = index_list[i].key;

    // 写入index
    size_t temp_size = edge_offset - block_offset + sizeof(EdgeBody_t)
                      + (indexes.size() + 1) * index_pair_size
                      + sizeof(EdgeOffset_t);
    // if (src_cnt / BLOCK_SIZE != block_id) {
      // block_id = src_cnt / BLOCK_SIZE;
    if (temp_size >= BLOCK_SIZE) {

      // index加哨兵 -> 改为添加index num
      indexes.emplace_back(INVALID_VERTEX_ID, edge_offset);
      // edge加哨兵
      EdgeBody_t edgebody(INVALID_VERTEX_ID, INVALID_VERTEX_ID, 
                          property_size, 0);
      *(EdgeBody_t *) (efile_buffer + edge_offset) = edgebody;
      edge_write_num += 1;
      edge_offset += sizeof(edgebody);

      // std::cout << " indexes_offset=" << edge_offset << std::endl;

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
      
      std::cout << " write a block: block_size=" << temp_size 
                << " , edge_offset=" << edge_offset
                << " , src_num=" << indexes.size()
                << " , seg_write_num=" << seg_write_num
                << std::endl;
      std::cout << "--------------" << std::endl;

      indexes.clear();

      assert(edge_offset > block_offset);
      csr_block_index.block_index.emplace_back(block_max_vid, block_offset,
                                               edge_offset - block_offset);
      block_offset = edge_offset;
      // csr_block_index.bf_list.push_back(bfilter);
      // bfilter = new BloomFilter();
    }

    // std::cout << " src=" << src << std::endl;
    indexes.emplace_back(src, edge_offset);
    src_cnt++;
    block_max_vid = src;
    // bfilter->add(src);
    csr_block_index.bfiter->add(src);

    assert(e_end >= e_start);
    int edge_num = (e_end - e_start) / sizeof(EdgeBody_t) + 1;
    std::vector<EdgeBody_t> edge_list(edge_num);

    // 读取边
    file.seekg(e_start, std::ios::beg);
    if (!file.read(reinterpret_cast<char*>(edge_list.data()), 
                   edge_num * sizeof(EdgeBody_t))) {
      std::cerr << "Error reading edge_list." << std::endl;
      return ;
    }
    // 遍历边
    for (size_t j = 0; j < edge_list.size() - 1; j++) {
      EdgeBody_t& edge = edge_list[j];
      // edge.print();

      // write block file
      *(EdgeBody_t *) (efile_buffer + edge_offset) = edge;
      edge_write_num += 1;
      property_size += edge_list[j+1].get_prop_pointer() 
                       - edge.get_prop_pointer();
      edge_offset += sizeof(edge);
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

    assert(edge_offset > block_offset);
    csr_block_index.block_index.emplace_back(block_max_vid, block_offset,
                                              edge_offset - block_offset);
    block_offset = edge_offset;
    // csr_block_index.bf_list.push_back(bfilter);
    // bfilter = new BloomFilter();

    std::cout << " write last block." << std::endl;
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

  {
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
    std::cout << "edge_write_num=" << edge_write_num << std::endl;
    std::cout << "BLOCK_SIZE=" << BLOCK_SIZE << std::endl;
    std::cout << "EdgeBody_size=" << EdgeBody_size << std::endl;
    std::cout << "index_pair_size=" << index_pair_size << std::endl;
    std::cout << "Header=" << sizeof(Header) << std::endl;
    std::cout << "block_num=" << seg_write_num << std::endl;

    std::string e_filename = path + ".blk";
    std::cout << "path=" << path << std::endl;
    std::cout << "e_filename=" << e_filename << std::endl;
    FileIO block_file(e_filename);
    if (block_file.Open(O_WRONLY | O_CREAT | O_TRUNC) == false) {
      std::cerr << "Failed to open file for writing." << std::endl;
      exit(1);
    }
    block_file.Write(efile_buffer, edge_offset);
  }

  std::cout << "---------------finish------------\n" << std::endl;

  delete[] efile_buffer;
  file.close();
}

// 完全从csr_block文件解析边数据
void read_csr_segment_file(const std::string path) {
  std::cout << "\n---------------(read block from file)----------------" 
            << std::endl;
  // std::string path = "./" + std::to_string(0) + ".sst";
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
  long long edge_vid_sum = 0;
  for (size_t i = 0; i < block_index.size(); ++i) {
    std::cout << "\nblock index " << i << ": " << block_index[i] << std::endl;

    // load restart index
    ssize_t offset = block_index[i];
    std::vector<Index> index_list;
    Index index;

    EdgeOffset_t offset_num = 0;
    pread(e_file_fd, &offset_num, sizeof(offset_num), offset);
    index_list.resize(offset_num);
    offset = offset - sizeof(Index) * offset_num; 
    // std::cout << " offset_num=" << offset_num << std::endl;
    // std::cout << " offset=" << offset << std::endl;

    pread(e_file_fd, index_list.data(), sizeof(Index) * offset_num, offset);
    // for (auto index : index_list) {
    //   std::cout << "  index: " << index.key << ", " << index.offset << std::endl;
    // }

    // load edge
    for (size_t i = 0; i < index_list.size() - 1; i++) {
      EdgeOffset_t e_start = index_list[i].offset;
      EdgeOffset_t e_end = index_list[i+1].offset;
      // std::cout << " src=" << index_list[i].key << std::endl;
      
      for (EdgeOffset_t adr = e_start; 
           adr < e_end; adr += sizeof(lsmgraph::EdgeBody_t)) {
        std::string p;
        EdgeBody_t edge;
        pread(e_file_fd, &edge, sizeof(EdgeBody_t), adr);
        // edge.print();
        edge_vid_sum += index_list[i].key * edge.get_dst();
      }
    }
  }
  std::cout << " check_edge_vid_sum=" << edge_vid_sum << std::endl;

  close(e_file_fd);
}

void get_edge_by_vid_and_block_index(const Blockindex* block_index,
                                     const VertexId_t vid) {
  std::string path = "/data/lsmgraph_data/google/0.sst.blk";
  int e_file_fd = open(path.c_str(), O_RDONLY);
  if(e_file_fd == -1) {
      printf("Fail to open file %s\n", path.c_str());
      exit(-1);
  }
  std::cout << "open sst file: " << path << std::endl;

  block_index->print();

  // load block data from file
  char *efile_buffer = new char[block_index->size];
  ssize_t bytesRead = pread(e_file_fd, efile_buffer, 
                            block_index->size,
                            block_index->offset);
  assert(bytesRead == block_index->size);

  // load index num
  EdgeOffset_t offset_num = 0;
  std::memcpy(&offset_num, 
              efile_buffer + block_index->size - sizeof(EdgeOffset_t), 
              sizeof(EdgeOffset_t));

  // load index
  assert(efile_buffer + block_index->size 
         > sizeof(EdgeOffset_t) + sizeof(Index) * offset_num);
  Index* index_list = reinterpret_cast<Index*>(efile_buffer 
                          + block_index->size 
                          - sizeof(EdgeOffset_t)
                          - sizeof(Index) * offset_num);
  
  // std::cout << "+++++++++ offset_num=" << offset_num << std::endl;

  // find restart point
  int obj_index_i = -1;
  for (size_t i = 0; i < offset_num; i++){
    Index& index = index_list[i];
    // std::cout << "  index: " << index.key << ", " << index.offset << std::endl;
    if (index.key == vid) {
      obj_index_i = i;
      break;
    }
  }
  if (obj_index_i == -1) {
    std::cout << "  no such vertex" << std::endl;
    return;
  }

  assert(obj_index_i < offset_num - 1);
  EdgeOffset_t e_start = index_list[obj_index_i].offset;
  EdgeOffset_t e_end = index_list[obj_index_i+1].offset;
  // std::cout << " src=" << index_list[obj_index_i].key << std::endl;

  EdgeBody_t* edge_list = reinterpret_cast<EdgeBody_t*>(efile_buffer 
                              + e_start - block_index->offset);
  
  // travel each edge
  for (size_t i = 0; i< (e_end - e_start) / sizeof(lsmgraph::EdgeBody_t);
        i++) {
    EdgeBody_t& edge = edge_list[i];
    // edge.print();
  }

  delete [] efile_buffer;
}

void query_edges_by_vid_and_block_index(const FileId_t fid, 
                                        const VertexId_t vid) {
  CSRBlockIndex& csr_block_index = fid_2_csr_block_index[fid];

  Blockindex* block_index = csr_block_index.find_block(vid);

  if (block_index != nullptr) {
    block_index->print();
    // 利用block index 读具体的边数据
    get_edge_by_vid_and_block_index(block_index, vid);
  } else {
    std::cout << "  not found vid=" << vid << std::endl;
  }
}

void query() {
  std::cout << "\n\n---------------query---------------" << std::endl;

  FileId_t fid = 0;

  CSRBlockIndex& csr_block_index = fid_2_csr_block_index[fid];

  for (auto & index : csr_block_index.block_index) {
    index.print();
  }

  for (int i = 0; i < 10; i++) {
    std::cout << "\nquery vid: " << i << std::endl;
    // TODO: 先用bf check
    if (csr_block_index.bfiter->lookup(i) == true) {
      query_edges_by_vid_and_block_index(fid, i);
    } else {
      std::cout << " filter: not found vid=" << i << std::endl;
    }
  }
}

int main(int argc,char **argv) {
  // ./exe path [source_vertex_num]
  google::ParseCommandLineFlags(&argc, &argv, true);

  std::string path = argv[1];
  int len = 20;
  if (argc > 2) {
    len = std::stoi(argv[2]);
  }
  
  travel_ssTable(path, len);

  sst_to_blocks(path, 0, len);

  read_csr_segment_file(path + ".blk");

  query();

  google::ShutDownCommandLineFlags();
  return 0;
}

// make -j4  test_sst_to_blocks && sudo ./test_sst_to_blocks /data/lsmgraph_data/google/0.sst 10