#include "core/lsmstore.h"
#include <filesystem>
#include <functional>
#include <memory>
#include <set>
#include <cstdlib>

namespace lsmgraph {
namespace {
void Check(bool ok, const std::string& message) {
  if (!ok) throw std::runtime_error("three-layer file compaction: " + message);
}
// Literals in the per-edge path must not allocate when the check passes.
void Check(bool ok, const char* message) {
  if (!ok) Check(false, std::string(message));
}
void SyncFile(const std::string& path, bool directory = false) {
  int fd = open(path.c_str(), O_RDONLY | (directory ? O_DIRECTORY : 0));
  Check(fd >= 0, "open for sync " + path);
  int rc = fsync(fd); close(fd); Check(rc == 0, "fsync " + path);
}
void CrashAt(const char* stage) {
  const char* requested = std::getenv("LSMG_THREE_LAYER_CRASH");
  if (requested && std::string(requested) == stage) _exit(86);
}
template<class T> T Load(const char* ptr) {
  T value; memcpy(&value, ptr, sizeof(T)); return value;
}
class Mapping {
 public:
  ~Mapping() { Close(); }
  void Close() { if (data) munmap(const_cast<char*>(data), size); data = nullptr; size = 0; }
  void Open(const std::string& path) {
    Close(); int fd = open(path.c_str(), O_RDONLY);
    Check(fd >= 0, "open " + path);
    struct stat st{}; int rc = fstat(fd, &st);
    if (rc || st.st_size < 0) { close(fd); Check(false, "stat " + path); }
    size = st.st_size;
    if (size) {
      void* ptr = mmap(nullptr, size, PROT_READ, MAP_PRIVATE, fd, 0);
      if (ptr == MAP_FAILED) { close(fd); Check(false, "mmap " + path); }
      data = static_cast<char*>(ptr);
    }
    close(fd);
  }
  const char* data = nullptr;
  size_t size = 0;
};

// The current record of one merge input, in (src, body) order.
class InputStream {
 public:
  virtual ~InputStream() = default;
  virtual void Advance() = 0;
  bool valid = false;
  VertexId_t src = 0;
  EdgeBody_t body;
  FileId_t fid = 0;
  Slice property;
};

// One active file per level, including its properties. Does not open every
// selected SST simultaneously. Each level must retain DB4's disjoint src ranges.
class LevelStream : public InputStream {
 public:
  using Authority = std::function<bool(VertexId_t, unsigned, FileId_t, uint32_t, uint32_t)>;
  LevelStream(unsigned layer, std::vector<SSTableCache*> files, Authority authority,
              WholeFileCompactionResult& result)
      : layer_(layer), files_(std::move(files)), authority_(authority), result_(result) {
    for (size_t i = 1; i < files_.size(); ++i)
      Check(files_[i-1]->header.maxKey < files_[i]->header.minKey,
            "overlapping input files within L" + std::to_string(layer));
    Advance();
  }
  void Advance() override {
    valid = false;
    for (;;) {
      if (!current_ || record_ >= current_->header.size - 1) {
        if (file_ == files_.size()) { edges_.Close(); props_.Close(); return; }
        current_ = files_[file_++]; fid = current_->header.timeStamp;
        edges_.Open(current_->path); props_.Open(current_->path + "_p");
        const auto& h = current_->header;
        Check(h.size >= 1 && h.index_size >= 1 &&
              edges_.size == h.size*sizeof(EdgeBody_t) + h.index_size*sizeof(Index) + sizeof(Header),
              "input SST layout");
        record_ = 0; index_ = 0;
        if (h.size == 1) continue;
        ReadRange();
      }
      const size_t offset = record_ * sizeof(EdgeBody_t);
      if (offset >= end_) { ++index_; ReadRange(); }
      body = Load<EdgeBody_t>(edges_.data + offset);
      auto next = Load<EdgeBody_t>(edges_.data + offset + sizeof(EdgeBody_t));
      ++record_; ++result_.input_records;
      if (!authoritative_) { ++result_.dropped_stale_records; continue; }
      const size_t begin_prop = body.get_prop_pointer(), end_prop = next.get_prop_pointer();
      Check(begin_prop <= end_prop && end_prop <= props_.size, "input property bounds");
      property = Slice(end_prop == begin_prop ? "" : props_.data + begin_prop, end_prop - begin_prop);
      valid = true; return;
    }
  }
 private:
  void ReadRange() {
    const auto& h = current_->header;
    Check(index_ + 1 < h.index_size, "missing adjacency boundary");
    const char* ptr = edges_.data + h.size*sizeof(EdgeBody_t) + index_*sizeof(Index);
    auto a = Load<Index>(ptr), b = Load<Index>(ptr + sizeof(Index));
    src = a.key; end_ = b.offset;
    Check(a.offset == record_*sizeof(EdgeBody_t) && a.offset < b.offset &&
          b.offset <= (h.size-1)*sizeof(EdgeBody_t), "input adjacency bounds");
    authoritative_ = authority_(src, layer_, fid, a.offset, b.offset);
  }
  unsigned layer_;
  std::vector<SSTableCache*> files_;
  Authority authority_;
  WholeFileCompactionResult& result_;
  Mapping edges_, props_;
  SSTableCache* current_ = nullptr;
  size_t file_ = 0, record_ = 0, index_ = 0, end_ = 0;
  bool authoritative_ = false;
};

// Borrowed slices of one level (--three_layer_merge=borrow): each is one
// vertex's current range in a file the job does not rewrite, read straight
// from that file. The file keeps the now-stale copy; the next ordinary
// compaction of it drops the copy because the vertex has no slot there any
// more (L1 files are rewritten on every L0->L1 round).
class FragmentStream : public InputStream {
 public:
  FragmentStream(std::vector<ThreeLayerBorrow> borrows, WholeFileCompactionResult& result)
      : borrows_(std::move(borrows)), result_(result) {
    std::sort(borrows_.begin(), borrows_.end(),
              [](const auto& a, const auto& b) { return a.src < b.src; });
    for (size_t i = 1; i < borrows_.size(); ++i)
      Check(borrows_[i-1].src < borrows_[i].src, "two borrowed slices of one vertex in one level");
    Advance();
  }
  void Advance() override {
    valid = false;
    for (;;) {
      if (record_ >= end_) {
        if (next_ == borrows_.size()) { edges_.Close(); props_.Close(); return; }
        const auto& b = borrows_[next_++];
        if (b.fid != open_fid_) {
          edges_.Open(eFileName(b.fid)); props_.Open(pFileName(b.fid)); open_fid_ = b.fid;
        }
        Check(b.begin < b.end && b.begin % sizeof(EdgeBody_t) == 0 &&
              b.end + sizeof(EdgeBody_t) <= edges_.size, "borrowed slice bounds");
        src = b.src; fid = b.fid;
        record_ = b.begin / sizeof(EdgeBody_t); end_ = b.end / sizeof(EdgeBody_t);
        ++result_.borrowed_slices; result_.borrowed_bytes += b.end - b.begin;
        continue;
      }
      const size_t offset = record_ * sizeof(EdgeBody_t);
      body = Load<EdgeBody_t>(edges_.data + offset);
      // The next record (the next vertex's first one, or the sentinel) ends
      // this record's property bytes.
      auto next = Load<EdgeBody_t>(edges_.data + offset + sizeof(EdgeBody_t));
      ++record_; ++result_.input_records;
      const size_t begin_prop = body.get_prop_pointer(), end_prop = next.get_prop_pointer();
      Check(begin_prop <= end_prop && end_prop <= props_.size, "borrowed property bounds");
      property = Slice(end_prop == begin_prop ? "" : props_.data + begin_prop, end_prop - begin_prop);
      valid = true; return;
    }
  }
 private:
  std::vector<ThreeLayerBorrow> borrows_;
  WholeFileCompactionResult& result_;
  Mapping edges_, props_;
  FileId_t open_fid_ = INVALID_File_ID;
  size_t next_ = 0, record_ = 0, end_ = 0;
};

// Disjoint, ascending [first, last] src ranges a job rewrites.
using Segments = std::vector<std::pair<VertexId_t, VertexId_t>>;

// Stages complete SSTs without publishing any index. Only the per-output src
// index is buffered; body and property output use bounded standard I/O buffers.
// An output file never spans two segments: the gap between them can hold a
// target-level file the job does not rewrite, and level ranges stay disjoint.
class Output {
 public:
  Output(const std::string& directory, uint64_t& next, std::vector<Header>& headers,
         std::vector<std::string>& created, WholeFileCompactionResult& result,
         DelRecordManage& deletions, const Segments& segments)
      : dir_(directory), next_(next), headers_(headers), created_(created),
        result_(result), deletions_(deletions), segments_(segments) {}
  void Add(const InputStream& input) {
    if (input.src != last_src_) {
      while (segment_ < segments_.size() && input.src > segments_[segment_].second) {
        Finish(); ++segment_;
      }
      Check(segment_ < segments_.size() && input.src >= segments_[segment_].first,
            "input source outside the job's segments");
    }
    if (open_ && input.src != last_src_ &&
        SST_CAPACITY_RESERVE + sizeof(Header) + (records_+1)*sizeof(EdgeBody_t) +
          (indexes_.size()+2)*sizeof(Index) >= MAX_EFILE_SiZE) Finish();
    if (!open_) Start(input.src);
    Check(records_*sizeof(EdgeBody_t) < UINT32_MAX - sizeof(EdgeBody_t), "edge offset overflow");
    Check(properties_ + input.property.size() <= (UINT32_MAX >> 1), "property offset overflow");
    if (indexes_.empty() || input.src != last_src_)
      indexes_.emplace_back(input.src, records_*sizeof(EdgeBody_t));
    auto body = input.body;
    body.set_prop_pointer(properties_); body.set_marker(input.body.get_marker());
    edge_.write(reinterpret_cast<const char*>(&body), sizeof(body));
    prop_.write(input.property.data(), input.property.size());
    Check(bool(edge_) && bool(prop_), "write body/property");
    // Keep deletion times by (new fid, original sequence). Historical reads
    // retain the same deletion semantics; old mappings are not destructively moved.
    EidToTimeMap* map = nullptr; SequenceNumber_t time;
    if (deletions_.find_eidmap(input.fid, map) &&
        deletions_.get_time(map, body.get_seq(), time))
      deletions_.put_fid_and_record(header_.timeStamp, body.get_seq(), time);
    properties_ += input.property.size(); ++records_; last_src_ = input.src;
    ++result_.output_records;
  }
  void Finish() {
    if (!open_) return;
    EdgeBody_t sentinel(INVALID_VERTEX_ID, 0, properties_, false);
    edge_.write(reinterpret_cast<const char*>(&sentinel), sizeof(sentinel));
    indexes_.emplace_back(INVALID_VERTEX_ID, records_*sizeof(EdgeBody_t));
    header_.size = records_ + 1; header_.index_size = indexes_.size(); header_.maxKey = last_src_;
    edge_.write(reinterpret_cast<const char*>(indexes_.data()), indexes_.size()*sizeof(Index));
    edge_.write(reinterpret_cast<const char*>(&header_), sizeof(header_));
    edge_.flush(); prop_.flush(); Check(bool(edge_) && bool(prop_), "flush output");
    edge_.close(); prop_.close(); SyncFile(path_); SyncFile(path_ + "_p");
    result_.output_bytes += std::filesystem::file_size(path_) + std::filesystem::file_size(path_ + "_p");
    ++result_.output_files; headers_.push_back(header_); open_ = false;
  }
 private:
  void Start(VertexId_t first) {
    // Crash leftovers are unreferenced by file.info. Never overwrite them.
    do { header_.timeStamp = __sync_fetch_and_add(&next_, 1);
         path_ = dir_ + "/" + std::to_string(header_.timeStamp) + ".sst";
    } while (std::filesystem::exists(path_) || std::filesystem::exists(path_ + "_p"));
    Check(header_.timeStamp < INVALID_File_ID, "file ID overflow");
    int fd = open(path_.c_str(), O_WRONLY|O_CREAT|O_EXCL, 0644);
    Check(fd >= 0, "create output"); close(fd); created_.push_back(path_);
    fd = open((path_ + "_p").c_str(), O_WRONLY|O_CREAT|O_EXCL, 0644);
    Check(fd >= 0, "create property output"); close(fd); created_.push_back(path_ + "_p");
    edge_.open(path_, std::ios::binary|std::ios::trunc); prop_.open(path_ + "_p", std::ios::binary|std::ios::trunc);
    Check(bool(edge_) && bool(prop_), "open output streams");
    header_.minKey = first; records_ = properties_ = 0; indexes_.clear(); open_ = true;
  }
  const std::string& dir_; uint64_t& next_;
  std::vector<Header>& headers_; std::vector<std::string>& created_;
  WholeFileCompactionResult& result_; DelRecordManage& deletions_;
  const Segments& segments_; size_t segment_ = 0;
  std::ofstream edge_, prop_; std::vector<Index> indexes_;
  Header header_; std::string path_; VertexId_t last_src_ = INVALID_VERTEX_ID;
  uint64_t records_ = 0, properties_ = 0; bool open_ = false;
};
}


unsigned LSMStore::SmallVertexPositions(VertexId_t src, bool check_large_set,
                                        ThreeLayerPositions& out) {
#ifndef MMAP_DIFF_SIZE_LEVEL_INDEX
  throw std::runtime_error("requires DB4 variable-size index");
#else
  if (vertex_state_[src].load() & kLargeVertexFlagBit) return 0;
  if (check_large_set && large_vertex_set_.count(src)) return 0;
  int n = 0; char* ptr = vid_to_mullevelIndex_.get_level_index_ptr_by_vid(src, n);
  if (!n) return 0;
  MulLevelIndexWithDiffSize index(ptr, n); unsigned count = 0;
  for (int i=0; i<n; ++i)
    if (index.get_fileID(i) != INVALID_File_ID && index.get_offset(i) < index.get_next_offset(i)) {
      Check(count < out.size(), "more effective positions than levels");
      out[count++] = {index.get_level_id(i), index.get_fileID(i),
                      index.get_offset(i), index.get_next_offset(i)};
    }
  return count;
#endif
}

unsigned LSMStore::ThreeLayerTarget(const ThreeLayerPositions& positions, unsigned count) const {
  if (FLAGS_three_layer_target == "bottom") return LEVEL_INDEX_SIZE;
  unsigned deepest = 0;
  for (unsigned i=0; i<count; ++i) deepest = std::max(deepest, positions[i].level);
  // Three distinct levels among L1-L4 always reach L3 or L4.
  Check(deepest >= 3 && deepest <= LEVEL_INDEX_SIZE, "three-layer target outside L3-L4");
  return deepest;
}

namespace {
// Merges [first, last] ranges into disjoint ascending segments.
Segments MergeRanges(std::vector<std::pair<VertexId_t, VertexId_t>> ranges) {
  std::sort(ranges.begin(), ranges.end());
  Segments out;
  for (const auto& r : ranges) {
    if (!out.empty() && r.first <= out.back().second) out.back().second = std::max(out.back().second, r.second);
    else out.push_back(r);
  }
  return out;
}
bool Overlaps(const Segments& segments, VertexId_t first, VertexId_t last) {
  for (const auto& s : segments) if (first <= s.second && last >= s.first) return true;
  return false;
}

// How one job merges a candidate (--three_layer_merge), with its positions
// sorted deepest first: the first `whole` positions' files are merged whole,
// positions [whole, used) are borrowed as slices, the rest stay.
//   all:    every position whole.
//   two:    the two deepest whole, the rest stay (it ends on two levels).
//   borrow: the two deepest whole, the rest borrowed (it ends on one level).
// The upper levels' files have the widest key ranges (L1 holds the least
// data, so one L1 file spans the range of dozens of L3 files, all of which a
// merge into L3 must rewrite); "two" and "borrow" never merge them whole.
struct MergePlan { unsigned whole, used; };
MergePlan PlanMerge(ThreeLayerPositions& positions, unsigned count) {
  std::sort(positions.begin(), positions.begin() + count,
            [](const auto& a, const auto& b) { return a.level > b.level; });
  if (FLAGS_three_layer_merge == "all") return {count, count};
  if (FLAGS_three_layer_merge == "two") return {std::min(count, 2u), std::min(count, 2u)};
  return {std::min(count, 2u), count};
}

void AddCandidate(ThreeLayerSelection& sel, VertexId_t src, const ThreeLayerPositions& p,
                  MergePlan plan) {
  ++sel.trigger_vertices;
  for (unsigned i=0; i<plan.whole; ++i) sel.files.at(p[i].level-1).insert(p[i].fid);
  for (unsigned i=plan.whole; i<plan.used; ++i)
    sel.borrows.push_back({src, p[i].level, p[i].fid, p[i].begin, p[i].end});
}

uint64_t SlotKey(VertexId_t src, unsigned level) { return (uint64_t(src) << 3) | level; }
}

void LSMStore::MergeSelectedToLevel(ThreeLayerSelection& sel, unsigned target,
                                    VertexId_t vertices, bool online, bool& committed,
                                    WholeFileCompactionResult& result) {
#ifndef MMAP_DIFF_SIZE_LEVEL_INDEX
  throw std::runtime_error("requires DB4 variable-size index");
#else
  Check(target >= 1 && target <= LEVEL_INDEX_SIZE, "target level");
  auto& selected = sel.files;
  for (unsigned level=target+1; level<=LEVEL_INDEX_SIZE; ++level)
    Check(selected[level-1].empty(), "selected file below the target level");
  // Target-level closure per segment: every target file overlapping a
  // selected range joins the job, which may widen that range; nothing else is
  // added. Upper-level files do not become inputs because they share a range,
  // and borrowed slices do not widen a segment.
  std::vector<std::pair<VertexId_t, VertexId_t>> ranges;
  for (unsigned level=1; level<=target; ++level)
    for (auto* file : *fileMetaCache[level]) if (selected[level-1].count(file->header.timeStamp))
      ranges.emplace_back(file->header.minKey, file->header.maxKey);
  Segments segments = MergeRanges(ranges);
  bool changed;
  do {
    changed = false;
    for (auto* file : *fileMetaCache[target])
      if (!selected[target-1].count(file->header.timeStamp) &&
          Overlaps(segments, file->header.minKey, file->header.maxKey)) {
        selected[target-1].insert(file->header.timeStamp);
        ranges.emplace_back(file->header.minKey, file->header.maxKey);
        changed = true;
      }
    if (changed) segments = MergeRanges(ranges);
  } while (changed);
  // A slice inside a file the job merges whole is already read from that
  // file; borrowing it as well would write it twice.
  std::array<std::vector<ThreeLayerBorrow>, LEVEL_INDEX_SIZE> borrows;
  std::unordered_set<uint64_t> borrowed_slots;
  for (const auto& b : sel.borrows) {
    Check(b.level >= 1 && b.level < target, "borrowed slice not above the target");
    if (selected[b.level-1].count(b.fid)) continue;
    Check(Overlaps(segments, b.src, b.src), "borrowed vertex outside the job's segments");
    borrows[b.level-1].push_back(b);
    borrowed_slots.insert(SlotKey(b.src, b.level));
  }
  result.target_level = target;
  result.segments += segments.size();
  std::array<std::vector<SSTableCache*>, LEVEL_INDEX_SIZE> inputs;
  for (unsigned level=1; level<=target; ++level) {
    for (auto* file : *fileMetaCache[level]) if (selected[level-1].count(file->header.timeStamp)) {
      inputs[level-1].push_back(file);
      result.input_bytes += std::filesystem::file_size(file->path) + std::filesystem::file_size(file->path + "_p");
    }
    result.input_files[level-1] += inputs[level-1].size();
    Check(inputs[level-1].size() == selected[level-1].size(), "index references unknown input fid");
    // Each level stream expects ascending, disjoint src ranges.
    std::sort(inputs[level-1].begin(), inputs[level-1].end(),
              [](auto* a, auto* b) { return a->header.minKey < b->header.minKey; });
  }
  auto authority = [&](VertexId_t src, unsigned level, FileId_t fid, uint32_t begin, uint32_t end) {
    Check(src < vertices, "source out of bounds");
    int n=0; char* ptr=vid_to_mullevelIndex_.get_level_index_ptr_by_vid(src,n);
    if (!n) return false;
    MulLevelIndexWithDiffSize index(ptr,n);
    for (int i=0;i<n;++i) if (index.get_level_id(i)==level)
      return index.get_fileID(i)==fid && index.get_offset(i)==begin && index.get_next_offset(i)==end;
    return false;
  };
  // Atomic DB4-compatible file.info: input files survive until the replacement
  // list and all output SSTs are durable. Recovery rebuilds indexes from that
  // list. This does not upgrade DB4's separate deletion-map durability protocol.
  // Online jobs skip it: during the writes file.info is only written at close,
  // as for ordinary compaction.
  auto manifest = [&](const std::vector<Header>* outputs) {
    const std::string tmp = dataDir + "/file.info.three-layer.tmp";
    std::ofstream out(tmp, std::ios::binary|std::ios::trunc);
    auto put=[&](const auto& value){out.write(reinterpret_cast<const char*>(&value),sizeof(value));};
    VertexId_t next_vertex = vertex_id_.load()+1; int levels=fileMetaCache.size(); put(next_vertex); put(levels);
    for (int level=0; level<levels; ++level) {
      int count=0;
      for (auto* file : *fileMetaCache[level])
        if (!outputs || level==0 || !selected[level-1].count(file->header.timeStamp)) ++count;
      if (outputs && level==int(target)) count+=outputs->size();
      put(count);
      for (auto* file : *fileMetaCache[level])
        if (!outputs || level==0 || !selected[level-1].count(file->header.timeStamp)) put(file->header.timeStamp);
      if (outputs && level==int(target)) for (const auto& header : *outputs) put(header.timeStamp);
    }
    out.flush(); Check(bool(out), "write file.info"); out.close(); SyncFile(tmp);
    Check(rename(tmp.c_str(), (dataDir + "/file.info").c_str())==0,"publish file.info"); SyncFile(dataDir,true);
  };
  if (!online) manifest(nullptr);
  std::vector<Header> outputs; std::vector<std::string> created;
  try {
    std::vector<std::unique_ptr<InputStream>> streams;
    for (unsigned i=0;i<LEVEL_INDEX_SIZE;++i)
      streams.push_back(std::make_unique<LevelStream>(i+1,inputs[i],authority,result));
    for (unsigned i=0;i<LEVEL_INDEX_SIZE;++i)
      if (!borrows[i].empty()) streams.push_back(std::make_unique<FragmentStream>(borrows[i],result));
    Output output(dataDir,currentTime,outputs,created,result,del_record_manager_,segments);
    for (;;) {
      int best=-1;
      for (int i=0;i<int(streams.size());++i) if (streams[i]->valid) {
        auto& a=*streams[i];
        if (best<0 || a.src<streams[best]->src || (a.src==streams[best]->src && a.body<streams[best]->body)) best=i;
      }
      if (best<0) break;
      output.Add(*streams[best]); streams[best]->Advance();
    }
    output.Finish(); SyncFile(dataDir,true); CrashAt("outputs");
    if (!online) manifest(&outputs);
    committed=true; CrashAt("manifest");
    // Sealed: no reader/writer is admitted during publication. Online:
    // writers only touch the MemTable and L0, and every other index writer is
    // a compaction, which cannot run while this job holds the compactor.
    // Retain every untouched source slot (including any below the target);
    // selected and borrowed positions are replaced by the new target range.
    uint64_t borrowed_published = 0;
    for (const auto& header : outputs) {
      const auto path=dataDir+"/"+std::to_string(header.timeStamp)+".sst";
      auto cache=std::make_unique<SSTableCache>(path,sstdata_manager_);
      for (size_t j=0;j+1<cache->indexes.size();++j) {
        VertexId_t src=cache->indexes[j].key;
        vertex_rwlocks_[src].WriteLock();
        try {
          int n=0; char* old=vid_to_mullevelIndex_.get_level_index_ptr_by_vid(src,n);
          MulLevelIndexWithDiffSize index(old,n);
          struct Slot {unsigned level;FileId_t fid;uint32_t begin,end;};
          std::vector<Slot> keep; FileId_t min_l0=n?index.get_min_level_0_fid():0;
          for (int i=0;i<n;++i) if (index.get_fileID(i)!=INVALID_File_ID && index.get_offset(i)<index.get_next_offset(i)) {
            auto level=index.get_level_id(i);
            if (borrowed_slots.count(SlotKey(src,level))) { ++borrowed_published; continue; }
            if (!selected.at(level-1).count(index.get_fileID(i))) {
              Check(level!=target,"unselected target overlap");
              keep.push_back({level,index.get_fileID(i),index.get_offset(i),index.get_next_offset(i)});
            }
          }
          keep.push_back({target,static_cast<FileId_t>(header.timeStamp),cache->indexes[j].offset,cache->indexes[j+1].offset});
          VertexId_t array_id=0;
          char* ptr=vid_to_mullevelIndex_.get_new_level_index_ptr_by_vid_and_level_num(src,keep.size(),array_id);
          MulLevelIndexWithDiffSize updated(ptr,keep.size()); updated.set_min_level_0_fid(min_l0);
          for (size_t i=0;i<keep.size();++i) updated.set_level_data(i,keep[i].level,keep[i].fid,keep[i].begin,keep[i].end);
          if (n) vid_to_mullevelIndex_.recycle_array_id(src,n);
          vid_to_mullevelIndex_.set_level_num_by_vid(src,keep.size());
          vid_to_mullevelIndex_.set_array_id_by_vid(src,array_id);
          // max level = deepest occupied level + 1; keep a deeper retained slot.
          vertex_max_level_[src]=std::max<int>(vertex_max_level_[src], int(target)+1);
        } catch (...) {vertex_rwlocks_[src].WriteUnlock();throw;}
        vertex_rwlocks_[src].WriteUnlock();
      }
      cache->indexes.clear(); cache->indexes.shrink_to_fit();
      std::lock_guard<std::mutex> lock(*compactor_.LevelMutex(target));
      fileMetaCache[target]->push_back(cache.release());
    }
    Check(borrowed_published == borrowed_slots.size(), "every borrowed slot was replaced");
    std::vector<SSTableCache*> retired;
    for (unsigned level=1;level<=target;++level) {
      std::lock_guard<std::mutex> lock(*compactor_.LevelMutex(level));
      auto& files=*fileMetaCache[level];
      files.erase(std::remove_if(files.begin(),files.end(),[&](SSTableCache* file){
        if (!selected[level-1].count(file->header.timeStamp)) return false;
        retired.push_back(file); return true;
      }),files.end());
      std::sort(files.begin(),files.end(),[](auto* a,auto* b){return a->header.minKey<b->header.minKey;});
      if (level==target)  // the only level that gained files
        for (size_t i=1;i<files.size();++i)
          Check(files[i-1]->header.maxKey<files[i]->header.minKey,"overlapping target-level files after publication");
    }
    for (auto* file : retired) {
      if (online) {
        // The last reference deletes the mapping and both files, exactly as
        // for the inputs of an ordinary compaction.
        file->Unref();
      } else {
        sstdata_manager_.del_data(file->header.timeStamp);
        Check(unlink(file->path.c_str())==0 && unlink((file->path+"_p").c_str())==0,"retire input file");
        delete file;
      }
    }
    if (online) global_version_id_.fetch_add(1, std::memory_order_acq_rel);
    SyncFile(dataDir,true);
  } catch (...) {
    if (!committed) for (const auto& path : created) std::filesystem::remove(path);
    // After durable publication callers must terminate/reopen on error; the
    // write gate stays closed rather than admitting writes to a partial index.
    throw;
  }
#endif
}

namespace {
// Candidates grouped by target level (index target - 3, i.e. L3 and L4).
using TargetSelections = std::array<ThreeLayerSelection, 2>;
}

WholeFileCompactionResult LSMStore::CompactThreeLayerFilesToBottom() {
  Check(!FLAGS_open_rw_concurrent && FLAGS_support_mulversion && !FLAGS_LOAD_OLD_DATA,
        "requires a fresh DB, versioned index and externally stopped readers/writers");
#ifndef MMAP_DIFF_SIZE_LEVEL_INDEX
  throw std::runtime_error("requires DB4 variable-size index");
#else
  const auto started = std::chrono::steady_clock::now();
  std::unique_lock<std::mutex> phase(checkpoint_mu_);
  uint64_t epoch = write_gate_epoch_.fetch_add(1, std::memory_order_acq_rel);
  Check(!(epoch & 1), "write gate already closed");
  bool committed = false, finished = false;
  struct Gate { std::atomic<uint64_t>& gate; uint64_t epoch; bool& committed; bool& finished;
    ~Gate() { if (!committed || finished) gate.store(epoch+2, std::memory_order_release); }
  } gate{write_gate_epoch_, epoch, committed, finished};
  while (active_writers_[(epoch>>1)&1].load(std::memory_order_acquire)) std::this_thread::yield();
  sequence_generation_.fetch_add(1, std::memory_order_acq_rel);
  DrainBackgroundFlushes();
  if (memTable_.load()->GetListLength()) { RotateMemTableForCheckpoint(); DrainBackgroundFlushes(); }
  ForceCompactL0(); DrainBackgroundFlushes();
  auto before = CollectSmallVertexLayerStats();
  DumpSmallVertexLayerStats("before_three_layer_compaction");
  Check(compactor_.SetState(false, true), "compactor busy");
  struct State { Compaction& c; ~State() { c.SetState(true, false); } } state{compactor_};
  WholeFileCompactionResult result;
  const auto vertices = std::min<VertexId_t>(vertex_id_.load(), max_vertex_num_);
  ThreeLayerPositions positions;
  // One job per target level, L3 first, rescanning after each job until no
  // vertex is on >= 3 levels. Moving a position into a deeper level never
  // adds a layer and every job removes at least one from its candidates, so
  // this converges; carried vertices keep their count or drop.
  for (unsigned round=0; ; ++round) {
    TargetSelections by_target;
    for (VertexId_t src = 0; src < vertices; ++src) {
      const unsigned count = SmallVertexPositions(src, true, positions);
      if (count < 3) continue;
      const MergePlan plan = PlanMerge(positions, count);
      AddCandidate(by_target.at(ThreeLayerTarget(positions, plan.used) - 3), src, positions, plan);
    }
    const uint64_t candidates = by_target[0].trigger_vertices + by_target[1].trigger_vertices;
    if (round == 0) {
      result.trigger_vertices = candidates;
      Check(candidates == before.by_count[3].vertices + before.by_count[4].vertices,
            "trigger count changed during sealed phase");
    }
    if (!candidates) break;
    Check(round < 4 * LEVEL_INDEX_SIZE, "three-layer jobs do not converge");
    const unsigned target = by_target[0].trigger_vertices ? 3 : 4;
    MergeSelectedToLevel(by_target[target-3], target, vertices, false, committed, result);
  }
  if (!result.trigger_vertices) {
    finished = true;
    result.seconds = std::chrono::duration<double>(std::chrono::steady_clock::now()-started).count();
    std::cout << "[THREE_LAYER_FILE_COMPACTION] {\"trigger_vertices\":0,\"seconds\":" << result.seconds << "}" << std::endl;
    return result;
  }
  finished=true; compactor_.SetState(true,false);
  auto after=CollectSmallVertexLayerStats();
  Check(after.by_count[3].vertices==0 && after.by_count[4].vertices==0,"three-layer debt remains");
  Check(after.indexed_records==before.indexed_records,"indexed record conservation");
  DumpSmallVertexLayerStats("after_three_layer_compaction");
  result.seconds=std::chrono::duration<double>(std::chrono::steady_clock::now()-started).count();
  std::cout << "[THREE_LAYER_FILE_COMPACTION] {\"trigger_vertices\":" << result.trigger_vertices
            << ",\"target\":\"" << FLAGS_three_layer_target << "\",\"merge\":\"" << FLAGS_three_layer_merge
            << "\",\"target_level\":" << result.target_level
            << ",\"segments\":" << result.segments << ",\"input_files\":[";
  for (unsigned i=0;i<result.input_files.size();++i) std::cout << (i?",":"") << result.input_files[i];
  std::cout << "],\"borrowed_slices\":" << result.borrowed_slices << ",\"borrowed_bytes\":" << result.borrowed_bytes
            << ",\"output_files\":" << result.output_files << ",\"input_records\":" << result.input_records
            << ",\"output_records\":" << result.output_records << ",\"input_bytes\":" << result.input_bytes
            << ",\"output_bytes\":" << result.output_bytes << ",\"dropped_stale_records\":" << result.dropped_stale_records
            << ",\"seconds\":" << result.seconds << "}" << std::endl;
  maintenance_io_.whole_file_compaction.Complete(result.input_bytes + result.borrowed_bytes, result.output_bytes);
  return result;
#endif
}

void LSMStore::NoteLevelStep(int level, VertexId_t first, VertexId_t last) {
  // Only L1->L2 steps give a vertex newer L2 data on top of older L3/L4 data.
  if (level != 1 || !online_three_layer_.load(std::memory_order_acquire) ||
      FLAGS_three_layer_trigger != "dirty") return;
  std::lock_guard<std::mutex> lock(dirty_ranges_mu_);
  for (auto& r : dirty_ranges_)
    if (first <= r.second + 1 && last + 1 >= r.first) {
      r.first = std::min(r.first, first); r.second = std::max(r.second, last); return;
    }
  dirty_ranges_.emplace_back(first, last);
}

// Samples every 64th small vertex's effective L1+ positions. Runs in the
// compactor's slot, where no other index writer is active.
void LSMStore::SampleLayerTimeline() {
  if (!FLAGS_three_layer_timeline_ms || !write_phase_.load(std::memory_order_acquire)) return;
  const auto now = std::chrono::steady_clock::now();
  if (timeline_last_.time_since_epoch().count() &&
      now - timeline_last_ < std::chrono::milliseconds(FLAGS_three_layer_timeline_ms)) return;
  timeline_last_ = now;
  const auto vertices = std::min<VertexId_t>(vertex_id_.load(), max_vertex_num_);
  ThreeLayerPositions positions;
  std::array<uint64_t, LEVEL_INDEX_SIZE + 1> by_count{};
  for (VertexId_t src = 0; src < vertices; src += 64)
    ++by_count[SmallVertexPositions(src, false, positions)];
  uint64_t nonempty = 0, layers = 0, ge3 = 0;
  for (unsigned c = 1; c <= LEVEL_INDEX_SIZE; ++c) {
    nonempty += by_count[c]; layers += c * by_count[c]; if (c >= 3) ge3 += by_count[c];
  }
  std::cout << "[SMALL_VERTEX_LAYER_TIMELINE] {\"seconds\":"
            << std::chrono::duration<double>(now - timeline_start_).count()
            << ",\"sampled_nonempty\":" << nonempty << ",\"by_count\":[";
  for (unsigned c = 0; c <= LEVEL_INDEX_SIZE; ++c) std::cout << (c ? "," : "") << by_count[c];
  std::cout << "],\"ge3_fraction\":" << (nonempty ? double(ge3) / nonempty : 0.0)
            << ",\"mean_layers\":" << (nonempty ? double(layers) / nonempty : 0.0)
            << ",\"l3_l4_files\":[" << fileMetaCache[3]->size() << "," << fileMetaCache[4]->size()
            << "]}" << std::endl;
}

// One online cycle: find small vertices on >= 3 levels (ahead of the L1
// compaction pointer, in the dirty ranges, or round-robin), group them by
// target level and, for each group that holds enough of them (or reached the
// byte budget), merge them into that level.
// Runs from the compactor's after-compaction hook, so no other compaction runs
// meanwhile; writers keep writing to the MemTable and L0. A vertex merged here
// can gain upper levels again from later writes; it is found again later.
void LSMStore::OnlineThreeLayerTick() {
#ifdef MMAP_DIFF_SIZE_LEVEL_INDEX
  SampleLayerTimeline();
  if (!online_three_layer_.load(std::memory_order_acquire)) return;
  const auto vertices = std::min<VertexId_t>(vertex_id_.load(), max_vertex_num_);
  if (!vertices) return;
  const VertexId_t windows = std::max<uint32_t>(1, FLAGS_three_layer_online_windows);
  const VertexId_t window = std::max<VertexId_t>(1, (vertices + windows - 1) / windows);
  const bool dirty = FLAGS_three_layer_trigger == "dirty";
  const bool ahead = FLAGS_three_layer_trigger == "ahead";
  auto l0_files = [&] {
    l0_versionset_->VersionLock();
    const size_t n = l0_versionset_->GetCurrent()->GetLevel0Files()->size();
    l0_versionset_->VersionUnLock();
    return n;
  };

  // The [begin, end) ranges this cycle scans. A vertex needs an L3/L4 file to
  // be on three levels, so ahead and dirty ranges are clamped to where those
  // exist. ahead: the L1 files the next round's L1->L2 steps will take, where
  // L1 data has been building up the longest. dirty: the front dirty range.
  // scan: the next round-robin window.
  VertexId_t deep_lo = INVALID_VERTEX_ID, deep_hi = 0;
  if (dirty || ahead)
    for (unsigned level = 3; level <= LEVEL_INDEX_SIZE; ++level) {
      std::lock_guard<std::mutex> lock(*compactor_.LevelMutex(level));
      for (auto* file : *fileMetaCache[level]) {
        deep_lo = std::min(deep_lo, file->header.minKey); deep_hi = std::max(deep_hi, file->header.maxKey);
      }
    }
  std::vector<std::pair<VertexId_t, VertexId_t>> ranges;
  VertexId_t begin = 0, end = 0;
  if (ahead) {
    // No L1->L2 step since the last cycle: the same files are still next.
    const auto pointer = compactor_.L1CompactPointer();
    if (ahead_scanned_ && pointer == ahead_last_pointer_) return;
    ahead_scanned_ = true; ahead_last_pointer_ = pointer;
    if (deep_lo == INVALID_VERTEX_ID) return;
    const size_t files = FLAGS_three_layer_ahead_files
        ? FLAGS_three_layer_ahead_files
        : std::max<size_t>(l0_files(), getLevelMaxSize(0));
    for (const auto& r : compactor_.NextL1Ranges(files)) {
      const VertexId_t lo = std::max(r.first, deep_lo), hi = std::min({r.second, deep_hi, vertices - 1});
      if (lo <= hi) ranges.emplace_back(lo, hi + 1);
    }
    if (ranges.empty()) return;
  } else if (dirty) {
    std::lock_guard<std::mutex> lock(dirty_ranges_mu_);
    while (!dirty_ranges_.empty()) {
      auto& r = dirty_ranges_.front();
      const VertexId_t lo = std::max(r.first, deep_lo), hi = std::min({r.second, deep_hi, vertices - 1});
      if (deep_lo == INVALID_VERTEX_ID || lo > hi) { dirty_ranges_.pop_front(); continue; }
      begin = lo; end = std::min<VertexId_t>(hi + 1, lo + window);
      break;
    }
    if (begin == end) return;
    ranges.emplace_back(begin, end);
  } else {
    begin = online_cursor_ < vertices ? online_cursor_ : 0;
    end = std::min(vertices, begin + window);
    ranges.emplace_back(begin, end);
  }
  const uint64_t budget = uint64_t(FLAGS_three_layer_online_budget_mb) << 20;
  ThreeLayerPositions positions;

  struct Scan { TargetSelections sel; std::array<bool, 2> budget_hit{}; std::array<VertexId_t, 2> stop{}; };
  // Selects each target group's work within the budget (bytes of the whole
  // files above the target plus borrowed slices; the target-level overlap is
  // added by the merge). A group stops at its first candidate that would
  // exceed it; the scan stops when every group has.
  auto scan = [&](VertexId_t from, VertexId_t to) {
    std::unordered_map<FileId_t, uint64_t> file_bytes;
    for (unsigned level=1; level<LEVEL_INDEX_SIZE; ++level) {
      std::lock_guard<std::mutex> lock(*compactor_.LevelMutex(level));
      for (auto* file : *fileMetaCache[level])
        file_bytes[file->header.timeStamp] = file->header.size * sizeof(EdgeBody_t);
    }
    Scan s; s.stop = {to, to};
    std::array<uint64_t, 2> selected_bytes{};
    for (VertexId_t src = from; src < to; ++src) {
      if (s.budget_hit[0] && s.budget_hit[1]) break;
      const unsigned count = SmallVertexPositions(src, false, positions);
      if (count < 3) continue;
      const MergePlan plan = PlanMerge(positions, count);
      const unsigned target = ThreeLayerTarget(positions, plan.used), g = target - 3;
      if (s.budget_hit[g]) continue;
      auto& sel = s.sel[g];
      uint64_t added = 0;
      for (unsigned i=0; i<plan.whole; ++i)
        if (positions[i].level < target && !sel.files[positions[i].level-1].count(positions[i].fid))
          added += file_bytes[positions[i].fid];
      for (unsigned i=plan.whole; i<plan.used; ++i) added += positions[i].end - positions[i].begin;
      if (sel.trigger_vertices && selected_bytes[g] + added > budget) {
        s.budget_hit[g] = true; s.stop[g] = src; continue;
      }
      selected_bytes[g] += added;
      AddCandidate(sel, src, positions, plan);
    }
    return s;
  };
  // --three_layer_online_min_vertices is per full window; a shorter slice (a
  // dirty range, the last window) needs the same candidate density. With
  // borrowed upper slices a job's cost grows with its key range, not with a
  // fixed overhead, so density is what makes a job worth running.
  auto qualifies = [&](const Scan& s, unsigned g) {
    const VertexId_t scanned = s.stop[g] - begin;  // stop = end of the scan unless the budget hit
    const uint64_t need = std::max<uint64_t>(
        1, (uint64_t(FLAGS_three_layer_online_min_vertices) * scanned + window - 1) / window);
    return s.sel[g].trigger_vertices && (s.budget_hit[g] || s.sel[g].trigger_vertices >= need);
  };

  for (const auto& range : ranges) {
  begin = range.first; end = range.second;
  Scan s = scan(begin, end);
  // Resume where the earliest budget stop left candidates unprocessed.
  VertexId_t resume = end;
  for (unsigned g=0; g<2; ++g) if (s.budget_hit[g]) resume = std::min(resume, s.stop[g]);
  if (dirty) {
    std::lock_guard<std::mutex> lock(dirty_ranges_mu_);
    auto& r = dirty_ranges_.front();
    if (resume > r.second) dirty_ranges_.pop_front(); else r.first = resume;
  } else if (!ahead) {
    online_cursor_ = resume < vertices ? resume : 0;
  }
  {
    std::lock_guard<std::mutex> lock(online_stats_mu_);
    ++online_stats_.cycles; online_stats_.scanned_vertices += resume - begin;
  }
  for (unsigned g=0; g<2; ++g) {
    if (g == 1 && qualifies(s, 0)) s = scan(begin, resume);  // the L3 job changed the files
    if (!qualifies(s, g)) continue;
    if (ahead && g == 0) {
      // Take every L2 file of the range, not only the candidates': the next
      // L1->L2 step then has no L2 overlap here and just relabels its file
      // instead of rewriting L2 data this job is about to move anyway.
      const VertexId_t last = (s.budget_hit[0] ? s.stop[0] : end) - 1;
      std::lock_guard<std::mutex> lock(*compactor_.LevelMutex(2));
      for (auto* file : *fileMetaCache[2])
        if (file->header.minKey <= last && file->header.maxKey >= begin)
          s.sel[0].files[1].insert(file->header.timeStamp);
    }
    const auto started = std::chrono::steady_clock::now();
    const size_t l0_before = l0_files();
    WholeFileCompactionResult result;
    result.trigger_vertices = s.sel[g].trigger_vertices;
    bool committed = false;
    MergeSelectedToLevel(s.sel[g], g + 3, vertices, true, committed, result);
    result.seconds = std::chrono::duration<double>(std::chrono::steady_clock::now()-started).count();
    maintenance_io_.whole_file_compaction.Complete(result.input_bytes + result.borrowed_bytes,
                                                   result.output_bytes);
    uint64_t job = 0;
    {
      std::lock_guard<std::mutex> lock(online_stats_mu_);
      job = ++online_stats_.jobs;
      (g == 0 ? online_stats_.jobs_to_l3 : online_stats_.jobs_to_l4)++;
      online_stats_.target_level_files += result.input_files[g + 2];
      online_stats_.trigger_vertices += result.trigger_vertices;
      for (auto n : result.input_files) online_stats_.input_files += n;
      online_stats_.borrowed_slices += result.borrowed_slices;
      online_stats_.borrowed_bytes += result.borrowed_bytes;
      online_stats_.output_files += result.output_files;
      online_stats_.input_bytes += result.input_bytes;
      online_stats_.output_bytes += result.output_bytes;
      online_stats_.seconds += result.seconds;
    }
    std::cout << "[THREE_LAYER_ONLINE] {\"job\":" << job << ",\"trigger\":\"" << FLAGS_three_layer_trigger
              << "\",\"range\":[" << begin << "," << (s.budget_hit[g] ? s.stop[g] : resume)
              << "],\"target_level\":" << g + 3 << ",\"segments\":" << result.segments
              << ",\"budget_hit\":" << (s.budget_hit[g] ? "true" : "false")
              << ",\"trigger_vertices\":" << result.trigger_vertices << ",\"input_files\":[";
    for (unsigned i=0;i<result.input_files.size();++i) std::cout << (i?",":"") << result.input_files[i];
    std::cout << "],\"borrowed_slices\":" << result.borrowed_slices << ",\"borrowed_bytes\":" << result.borrowed_bytes
              << ",\"output_files\":" << result.output_files << ",\"input_bytes\":" << result.input_bytes
              << ",\"output_bytes\":" << result.output_bytes << ",\"seconds\":" << result.seconds
              << ",\"l0_files_before\":" << l0_before << ",\"l0_files_after\":" << l0_files()
              << "}" << std::endl;
  }
  }
#endif
}

void LSMStore::SetOnlineThreeLayer(bool enabled) {
  if (!enabled) write_phase_.store(false, std::memory_order_release);
  const bool was = online_three_layer_.exchange(enabled, std::memory_order_acq_rel);
  if (was && !enabled) {
    const auto s = GetOnlineThreeLayerStats();
    std::cout << "[THREE_LAYER_ONLINE_SUMMARY] {\"target\":\"" << FLAGS_three_layer_target
              << "\",\"merge\":\"" << FLAGS_three_layer_merge << "\",\"trigger\":\"" << FLAGS_three_layer_trigger
              << "\",\"cycles\":" << s.cycles
              << ",\"scanned_vertices\":" << s.scanned_vertices << ",\"jobs\":" << s.jobs
              << ",\"jobs_to_l3\":" << s.jobs_to_l3 << ",\"jobs_to_l4\":" << s.jobs_to_l4
              << ",\"trigger_vertices\":" << s.trigger_vertices << ",\"input_files\":" << s.input_files
              << ",\"target_level_files\":" << s.target_level_files
              << ",\"borrowed_slices\":" << s.borrowed_slices << ",\"borrowed_bytes\":" << s.borrowed_bytes
              << ",\"output_files\":" << s.output_files << ",\"input_bytes\":" << s.input_bytes
              << ",\"output_bytes\":" << s.output_bytes << ",\"seconds\":" << s.seconds << "}"
              << std::endl;
  }
}

OnlineThreeLayerStats LSMStore::GetOnlineThreeLayerStats() const {
  std::lock_guard<std::mutex> lock(online_stats_mu_);
  return online_stats_;
}
}
