// Independent CSR reference. No storage-engine headers or implementation.
#include <algorithm>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <limits>
#include <numeric>
#include <queue>
#include <stdexcept>
#include <vector>
using namespace std;
void check(bool ok,const char* reason){if(!ok)throw runtime_error(reason);}
template<class T> void write_vector(const string& path,const vector<T>& values){
  ofstream out(path,ios::binary);out.write(reinterpret_cast<const char*>(values.data()),values.size()*sizeof(T));check(bool(out),"write reference vector");
}
int main(int argc,char** argv){
 try {
  check(argc==5,"dataset, output directory, vertices, source required");
  const string dataset=argv[1],root=argv[2];const uint64_t n=stoull(argv[3]),source=stoull(argv[4]);
  const uint64_t bytes=filesystem::file_size(dataset),m=bytes/16;
  check(bytes%16==0 && source<n && n<UINT32_MAX,"input size/source");
  vector<uint64_t> offsets(n+1,0);uint64_t edge[2];
  ifstream in(dataset,ios::binary);check(bool(in),"open dataset");
  while(in.read(reinterpret_cast<char*>(edge),16)){
    check(edge[0]<n&&edge[1]<n,"vertex bound");++offsets[edge[0]+1];
  }
  check(in.eof()&&in.gcount()==0,"truncated input");
  partial_sum(offsets.begin(),offsets.end(),offsets.begin());check(offsets.back()==m,"edge count");
  vector<uint32_t> neighbors(m);auto cursor=offsets;in.clear();in.seekg(0);
  while(in.read(reinterpret_cast<char*>(edge),16))neighbors[cursor[edge[0]]++]=edge[1];
  cursor.clear();cursor.shrink_to_fit();
  for(uint64_t src=0;src<n;++src){
    auto a=neighbors.begin()+offsets[src],b=neighbors.begin()+offsets[src+1];sort(a,b);
    check(adjacent_find(a,b)==b,"duplicate directed input edge");
  }
  {
    ofstream out(root+"/reference.csr",ios::binary);out.write(reinterpret_cast<const char*>(&n),8);out.write(reinterpret_cast<const char*>(&m),8);
    out.write(reinterpret_cast<const char*>(offsets.data()),offsets.size()*8);
    out.write(reinterpret_cast<const char*>(neighbors.data()),neighbors.size()*4);check(bool(out),"CSR write");
  }
  const int64_t infinity=numeric_limits<int64_t>::max();vector<int64_t> distances(n,infinity);
  vector<uint32_t> queue(n);size_t head=0,tail=0;queue[tail++]=source;distances[source]=0;
  while(head<tail){auto u=queue[head++];for(auto i=offsets[u];i<offsets[u+1];++i){auto v=neighbors[i];if(distances[v]==infinity){distances[v]=distances[u]+1;queue[tail++]=v;}}}
  uint64_t bfs_sum=0,bfs_reachable=tail;for(auto d:distances)if(d!=infinity)bfs_sum+=d;
  write_vector(root+"/bfs.bin",distances);queue.clear();queue.shrink_to_fit();
  fill(distances.begin(),distances.end(),infinity);distances[source]=0;
  using Entry=pair<int64_t,uint32_t>;priority_queue<Entry,vector<Entry>,greater<Entry>> heap;heap.emplace(0,source);
  while(!heap.empty()){
    auto [distance,u]=heap.top();heap.pop();if(distance!=distances[u])continue;
    for(auto i=offsets[u];i<offsets[u+1];++i){auto v=neighbors[i];auto candidate=distance+(uint64_t(u)+v)%64;
      if(candidate<uint64_t(distances[v])){distances[v]=candidate;heap.emplace(candidate,v);}}
  }
  uint64_t sssp_sum=0,sssp_reachable=0;for(auto d:distances)if(d!=infinity){sssp_sum+=d;++sssp_reachable;}
  write_vector(root+"/sssp.bin",distances);
  ofstream meta(root+"/reference.json");
  meta<<"{\"vertices\":"<<n<<",\"edges\":"<<m<<",\"source\":"<<source
      <<",\"bfs_sum\":"<<bfs_sum<<",\"bfs_reachable\":"<<bfs_reachable
      <<",\"sssp_sum\":"<<sssp_sum<<",\"sssp_reachable\":"<<sssp_reachable<<"}\n";
  cout<<"[REFERENCE] vertices="<<n<<" edges="<<m<<" bfs="<<bfs_sum<<" sssp="<<sssp_sum<<endl;
  return 0;
 }catch(const exception& e){cerr<<"[REFERENCE FAIL] "<<e.what()<<endl;return 1;}
}
