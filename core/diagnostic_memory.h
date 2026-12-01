#pragma once
#include <algorithm>
#include <array>
#include <cstdint>
#include <fcntl.h>
#include <limits>
#include <map>
#include <mutex>
#include <ostream>
#include <stdexcept>
#include <string>
#include <sys/syscall.h>
#include <unistd.h>
#include <vector>

namespace lsmgraph {
// Attribute only the bytes of each owned range that overlap a present anonymous
// page. File-backed mappings and hash bookkeeping estimates are kept separate.
class DiagnosticMemory {
  struct Totals { uint64_t capacity=0, anon=0, file=0, estimated=0; };
  std::map<std::string, Totals> totals_;
  std::map<std::string,uint64_t> counters_;
  int fd_;
  const size_t page_ = static_cast<size_t>(getpagesize());
  static constexpr size_t entries = 512;
  struct Block {
    uint64_t key = UINT64_MAX;
    std::array<uint64_t, entries> pte{};
  };
  std::vector<Block> cache_{64};
 public:
  DiagnosticMemory() : fd_(open("/proc/self/pagemap", O_RDONLY | O_CLOEXEC)) {
    if (fd_<0) throw std::runtime_error("open pagemap for memory diagnostic");
  }
  ~DiagnosticMemory() { close(fd_); }
  void Count(const char* key, uint64_t n) { counters_[key]+=n; }
  void Estimate(const char* key, uint64_t bytes) { totals_[key].estimated+=bytes; }
  void Range(const char* key, const void* ptr, uint64_t n) {
    auto& t=totals_[key];
    if (!n) return;
    if (!ptr) throw std::runtime_error("null diagnostic range");
    t.capacity+=n;
    uintptr_t a=reinterpret_cast<uintptr_t>(ptr);
    const uintptr_t stop=a+n;
    while (a<stop) {
      const uint64_t vpn=a/page_, k=vpn/entries;
      auto& b=cache_[k%cache_.size()];
      if (b.key!=k) {
        if (pread(fd_,b.pte.data(),sizeof(b.pte),k*sizeof(b.pte))!=sizeof(b.pte))
          throw std::runtime_error("read pagemap for memory diagnostic");
        b.key=k;
      }
      const uint64_t end=std::min<uintptr_t>(stop, (k+1)*entries*page_);
      for (;a<end;) {
        uint64_t e=b.pte[(a/page_)%entries];
        size_t len=std::min<uintptr_t>(end-a, page_-a%page_);
        if (e & (uint64_t{1}<<63)) {
          if (e & (uint64_t{1}<<61)) t.file+=len;
          else t.anon+=len;
        }
        a+=len;
      }
    }
  }
  template<class T> void Vector(const char* key,const std::vector<T>& v) {
    Range(key,v.data(),v.capacity()*sizeof(T));
  }
  void Print(std::ostream& out) const {
    for (const auto& p:totals_) {
      const auto& t=p.second;
      out << "range " << p.first << ' ' << t.capacity << ' ' << t.anon << ' ' << t.file << ' ' << t.estimated << '\n';
    }
    for (const auto& p:counters_) out << "count " << p.first << ' ' << p.second << '\n';
  }
};

struct DiagnosticScratchRegistry {
  std::mutex mutex;
  std::map<long,std::array<size_t,3>> threads;
  static DiagnosticScratchRegistry& Get() { static DiagnosticScratchRegistry r; return r; }
  static void Dump(DiagnosticMemory& probe,std::ostream& out) {
    auto& r=Get();
    std::lock_guard<std::mutex> guard(r.mutex);
    probe.Estimate("dedup_scratch",0);
    for (const auto& item:r.threads) {
      const auto& b=item.second;
      probe.Estimate("dedup_scratch",b[0]+b[1]+b[2]);
      out << "tls " << item.first << ' ' << b[0] << ' ' << b[1] << ' ' << b[2] << '\n';
    }
  }
};
struct DiagnosticThreadScratch {
  const long tid=syscall(SYS_gettid);
  std::array<size_t,3> current{};
  void Publish(std::array<size_t,3> bytes) {
    if (bytes==current) return;
    auto& r=DiagnosticScratchRegistry::Get();
    std::lock_guard<std::mutex> guard(r.mutex);
    r.threads[tid]=current=bytes;
  }
  ~DiagnosticThreadScratch() {
    auto& r=DiagnosticScratchRegistry::Get();
    std::lock_guard<std::mutex> guard(r.mutex);
    r.threads.erase(tid);
  }
};
}  // namespace lsmgraph
