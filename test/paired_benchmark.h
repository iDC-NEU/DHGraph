#pragma once
#include <array>
#include <fstream>
#include <limits>
#include <stdexcept>
#include <vector>
namespace lsmgraph {
class PairedBenchmark {
  inline static std::vector<uint64_t> reached_;
  inline static std::array<uint64_t,2> bfs_digest_{},sssp_digest_{};
  inline static bool have_bfs_=false,have_sssp_=false;
  static uint64_t Mix(uint64_t x){x^=x>>30;x*=0xbf58476d1ce4e5b9ULL;x^=x>>27;x*=0x94d049bb133111ebULL;return x^(x>>31);}
 public:
  // Called only AFTER the algorithm's t2 timestamp. Never instrument an edge.
  static void Distances(const std::string& algorithm,int repetition,std::vector<int64_t>& distances){
    uint64_t hash_xor=0,hash_sum=0,reached=0,sum=0;
    std::vector<uint64_t> mask;
    if(algorithm=="bfs")mask.resize((distances.size()+63)/64);
    for(size_t u=0;u<distances.size();++u){
      const auto value=distances[u];const auto h=Mix(uint64_t(value)^Mix(u));hash_xor^=h;hash_sum+=h;
      if(value!=std::numeric_limits<int64_t>::max()){
        if(value<0)throw std::runtime_error("negative paired distance");
        ++reached;sum+=uint64_t(value);if(algorithm=="bfs")mask[u/64]|=uint64_t{1}<<(u%64);
      }
    }
    auto& digest=algorithm=="bfs"?bfs_digest_:sssp_digest_;auto& have=algorithm=="bfs"?have_bfs_:have_sssp_;
    std::array<uint64_t,2> current{hash_xor,hash_sum};
    if(have&&digest!=current)throw std::runtime_error("algorithm repetitions disagree on full distance digest");
    if(algorithm=="bfs"){
      if(have&&reached_!=mask)throw std::runtime_error("BFS reach masks disagree");
      reached_.swap(mask);
    }
    digest=current;have=true;
    std::cout<<"[PAIRED_RESULT] {\"algorithm\":\""<<algorithm<<"\",\"repetition\":"<<repetition
      <<",\"vertices\":"<<distances.size()<<",\"reached\":"<<reached<<",\"sum\":"<<sum
      <<",\"distance_hash_xor\":"<<hash_xor<<",\"distance_hash_sum\":"<<hash_sum<<"}\n";
    std::vector<int64_t>().swap(distances);
  }
};
}
