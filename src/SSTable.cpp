#include "core/SSTable.h"
#include <fstream>
#include <iostream>
#include <string.h>
#include "file.h"
#include "utils.h"
#include "core/commonfunc.h"

namespace lsmgraph {

SSTableCache::SSTableCache(const std::string dir, 
                           SSTDataManager& sstdata_manager)
                           : sstdata_manager_(sstdata_manager) {
    path = dir;
    std::ifstream file(dir, std::ios::binary);
    if(!file) {
        printf("Fail to open file %s\n", dir.c_str());
        exit(-1);
    }
    // load header
    int offset = -(HEADER_SIZE);
    file.seekg(offset, std::ios::end);
    file.read((char*)&header, sizeof(lsmgraph::Header));
    int64_t index_length = header.index_size;

    char *indexBuf = new char[index_length * 12];
    file.seekg(header.size * sizeof(lsmgraph::EdgeBody_t), std::ios::beg);

    file.read(indexBuf, index_length * 12);
    int j = 0;
    //ToDo: just load index of level-0
    for(int32_t i = 0; i < index_length; ++i) {
        indexes.push_back(Index(*(uint64_t*)(indexBuf + 12*i), *(uint32_t*)(indexBuf + 12*i + 8)));
    }

    // for (auto& index : indexes) {
    //   std::cout << " index: " << index.key << " " << index.offset << std::endl;
    // }

    sstdata_manager_.put_data(header.timeStamp, header.size, reinterpret_cast<uintptr_t>(this));

    delete[] indexBuf;
    file.close();

}

Header SSTableCache::readHeadFromFile(const std::string dir) {
  std::ifstream file(dir, std::ios::binary);
  if(!file) {
      printf("Fail to open file %s\n", dir.c_str());
      exit(-1);
  }
  // load header
  Header header;
  int offset = -(HEADER_SIZE);
  file.seekg(offset, std::ios::end);
  file.read((char*)&header, sizeof(lsmgraph::Header));
  return header;
}

// query the offset of the src
int SSTableCache::get(const uint64_t &src)
{
    return find(src, 0, indexes.size() - 1);
}

// Query the offset of the src. Edge-level existence is checked by the caller
// with binary search; there is no per-SST bloom filter anymore.
int SSTableCache::get(const uint64_t &src, const uint64_t &dst)
{
    return find(src, 0, indexes.size() - 1);
}

// return location of <key, offset> in indexes, not location of edge
int SSTableCache::find(const uint64_t &key, int start, int last)
{
    // std::shared_lock r_lock(rw_latch_);
    // if(start > end)
    //     return -1;
    // if(start == end) {
    //     if(indexes[start].key == key)
    //         return start;
    //     else
    //         return -1;
    // }
    // int mid = (start + end) / 2;
    // if(indexes[mid].key == key)
    //     return mid;
    // else if(indexes[mid].key < key)
    //     return find(key, mid + 1, end);
    // else
    //     return find(key, start, mid - 1);

  // ToDo: 根据二分阈值FLAGS_OPEN_SSTDATA_CACHE决定是否二分查找
	while (start <= last) {
		// int mid = (start + last) >> 1;
		int mid = start + ((last - start) >> 1);
		if (indexes[mid].key == key) {
			return mid;
		} else if (indexes[mid].key < key) {
			start = mid + 1;
		} else {
      last = mid - 1;
    }
	}
	return -1;
}

// Returns a position of iterator pointing to the first element in the range 
// [start,last) which does not compare less than key.
int SSTableCache::low_bound(const uint64_t &key, int start, int last) {

  auto it = std::lower_bound(indexes.begin() + start, 
                             indexes.begin() + last, 
                             key, 
                             [](const Index &index, uint64_t key){
                               return index.key < key;
                             });
  return it - indexes.begin();
}

// Returns a position of iterator pointing to the first element in the range 
// [start,last) which does not compare less than key.
int SSTableCache::low_bound(const uint64_t &key, 
                            int start, 
                            int last, 
                            char *indexBuf) {
  while (start < last) {
    int mid = (start + last) / 2;
    VertexId_t mid_val = *(uint64_t*)(indexBuf + mid*12);
    if (mid_val >= key) {
      last = mid;
		} else {
      start = mid + 1; // sizeof(index)=8+4
    }
  }
  return start;
}

// 注意使用完，需要释放指针: delte indexBuf
char* SSTableCache::GetIndex() {
  std::ifstream file(path, std::ios::binary);
  if (!file) {
      printf("Fail to open file %s\n", path.c_str());
      exit(-1);
  }
  // std::cout << " path=" << it->path << " level=" << level << std::endl;
  int64_t index_length = header.index_size;
  char *indexBuf = new char[index_length * 12];
  file.seekg(header.size * sizeof(lsmgraph::EdgeBody_t), std::ios::beg);

  file.read(indexBuf, index_length * 12);
  file.close();
  return indexBuf;
}

void SSTableCache::Ref() {
    refs.fetch_add(1);
}

void SSTableCache::Unref() {
    // std::cout << " refs=" << refs.load(std::memory_order_relaxed)
    //           << " unref..." << std::endl;
    int32_t old_refs = refs.fetch_sub(1);
    assert(old_refs >= 1);
    if (old_refs == 1) { // means refs = 0
        // std::cout << "    deleting this file, fid=" 
        //           << header.timeStamp
        //           << " ref=" << refs.load(std::memory_order_acquire)
        //           << std::endl;
        // ToDo: delete file, 也可以在交由后台线程去异步删除
        sstdata_manager_.del_data(header.timeStamp);
        auto rt = utils::rmfile(eFileName(header.timeStamp).c_str());
        assert(rt == 0);
        rt = utils::rmfile(pFileName(header.timeStamp).c_str());
        assert(rt == 0);
        delete this; // 删除自己
    }
}

int32_t SSTableCache::Getref() {
    return refs.load(std::memory_order_acquire);
}


}  // namespace lsmgraph
