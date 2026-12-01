#pragma once
// Included only in the isolated soc-live benchmark driver, after algorithm timing.
#include <cstdlib>
#include <sys/mman.h>
#include <sys/stat.h>
#include <fcntl.h>
#include <unistd.h>
#include <algorithm>
#include <cstring>
#include <stdexcept>
#include <vector>
inline void VerifySocLive(lsmgraph::LSMGraph* graph){
  const char* path=std::getenv("LSMG_SOC_CSR");if(!path)return;
  int fd=open(path,O_RDONLY);if(fd<0)throw std::runtime_error("reference CSR open");
  struct stat st{};if(fstat(fd,&st)){close(fd);throw std::runtime_error("reference CSR stat");}
  void* raw=mmap(nullptr,st.st_size,PROT_READ,MAP_PRIVATE,fd,0);close(fd);
  if(raw==MAP_FAILED)throw std::runtime_error("reference CSR mmap");
  struct Mapping{void* ptr;size_t size;~Mapping(){munmap(ptr,size);}} mapping{raw,size_t(st.st_size)};
  auto* data=static_cast<const char*>(raw);uint64_t n,m;memcpy(&n,data,8);memcpy(&m,data+8,8);
  if(n!=graph->get_max_vertex_num() || uint64_t(st.st_size)!=16+(n+1)*8+m*4)throw std::runtime_error("reference CSR bounds");
  auto* offsets=reinterpret_cast<const uint64_t*>(data+16);
  auto* neighbors=reinterpret_cast<const uint32_t*>(data+16+(n+1)*8);
  std::vector<uint32_t> actual;uint64_t records=0;
  for(uint64_t src=0;src<n;++src){
    actual.clear();
    for(auto it=graph->get_edges(src);it.valid();it.next()){
      auto dst=it.dst_id();
      if(dst>=n || it.edge_data()!=std::to_string((src+dst)%64))
        throw std::runtime_error("soc-live neighbor/property mismatch src="+std::to_string(src));
      actual.push_back(dst);++records;
    }
    std::sort(actual.begin(),actual.end());
    if(actual.size()!=offsets[src+1]-offsets[src] ||
        !std::equal(actual.begin(),actual.end(),neighbors+offsets[src]))
      throw std::runtime_error("soc-live full adjacency mismatch src="+std::to_string(src));
  }
  if(records!=m)throw std::runtime_error("soc-live full edge count mismatch");
  std::cout<<"[SOC_LIVE_ORACLE] vertices="<<n<<" records="<<records<<" errors=0"<<std::endl;
}
