//
// Created by lyk on 2023/5/16.
//
#include "core/SSTable.h"
#include <fstream>
#include <iostream>
#include <string>
#include <queue>
#include <stdlib.h>
#include <optional>
#include <fcntl.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <thread>

#include "core/file.h"
#include "core/utils.h"
#include "core/lsmstore.h"
#include "core/types.h"
#include "core/graph/edge.h"
#include "core/graph/edge_record.h"
#include "core/compaction.h"
#include "core/DataStructs.h"
#include "core/cache/SSTDataCache.h"

namespace lsmgraph {

// Edge bodies plus property bytes of one vertex's [offset, next_offset) slice.
// The body at next_offset (next src or the file sentinel) bounds the properties.
static uint64_t BorrowedSliceBytes(SSTDataCache* data, uint32_t offset,
                                   uint32_t next_offset) {
  const auto* bodies =
      reinterpret_cast<const EdgeBody_t*>(data->GetEdgeData() + offset);
  const size_t n = (next_offset - offset) / sizeof(EdgeBody_t);
  return (next_offset - offset) +
         (bodies[n].get_prop_pointer() - bodies[0].get_prop_pointer());
}

SSTableCache* Compaction::OverlapPick(const int level) {
  if (FLAGS_compaction_pick != "overlap" || level < 1 ||
      level + 1 >= static_cast<int>(fileMetaCache_.size())) return nullptr;
  if (level == 1) {
    const uint32_t every = FLAGS_compaction_pick_l1_every;
    if (!every || ++l1_pick_turn_ % every != 0) return nullptr;
  }
  SSTableCache* best = nullptr;
  uint64_t best_overlap = 0;
  for (auto f : *fileMetaCache_[level]) {
    uint64_t overlap = 0;
    for (auto next : *fileMetaCache_[level + 1])
      if (next->header.minKey <= f->header.maxKey && next->header.maxKey >= f->header.minKey)
        overlap += next->header.size;
    if (overlap > best_overlap) { best_overlap = overlap; best = f; }
  }
  if (best) ++l1_step_stats_.overlap_picks;
  return best;
}

/// is_grow鐞涖劎銇氶弰顖氭儊閸掆晝鏁ゅ鍙夋箒閼煎啫娲跨€甸€涚瑐鏉╂稖顢戦懠鍐ㄦ纯閹碘晛鐫?
/// 濞夈劍鍓? 鐎甸€涚艾level>=1娑撴柨顦跨痪璺ㄢ柤閺冨爼娓剁憰浣筋啎缂冾喕璐焒alse
bool Compaction::PickCompactioFile(const int level, const bool is_grow) {
  bool is_reverse = false;
  // Pick the first file that comes after compact_pointer_[level]
  // std::cout << "levle=" << level
  //           << " compact_pointer_[level]=" << compact_pointer_[level]
  //           << std::endl;
  // for (size_t i = 0; i < fileMetaCache_[level]->size(); i++) {
  // Only the main pick of a step: the extra parallel picks (is_grow == false)
  // must follow the pointer, which keeps them apart from this step's files.
  SSTableCache* overlap_pick = is_grow ? OverlapPick(level) : nullptr;
  if (overlap_pick) inputs_[0].push_back(overlap_pick);
  else for (auto f : *fileMetaCache_[level]) {
    // SSTableCache* f = (*fileMetaCache_[level])[i];
    // 濞夈劍鍓伴敍姘瑓闂堫澀濞囬悽鈺?>header.minKey閹存牞鈧崝->header.maxKey娴兼艾顕遍懛缈犵瑝娑撯偓閺嶉娈戦幀褑鍏橀敍瀹甶n娴兼艾顕遍懛?
    //      compaction韫囶偓绱濇担鍡樻Ц閸欘垵鍏樻导姘嚤閼锋挳銆婇悙鍦畱鏉堣娲块崝鐘插瀻閺侊絻鈧?
    if (compact_pointer_[level] == MAX_GLOBAL_SEQ ||
        f->header.minKey > compact_pointer_[level]) {
      inputs_[0].push_back(f);
      break;
    }
  }

  if (inputs_[0].empty()) {
    // Wrap-around to the beginning of the key space
    inputs_[0].push_back((*fileMetaCache_[level])[0]);
    is_reverse = true;
  }

  // Files in level 0 may overlap each other, so pick up all overlapping ones
  // 韫囧懘銆忔穱婵婄槈level-0閼煎啫娲块張澶夋唉閸欏娈戦弬鍥︽閸忋劑鍎撮柅澶嬪閸戠儤娼?
  if (level == 0) {
    VertexId_t smallest, largest;
    GetRange(inputs_[0], smallest, largest);
    // Note that the next call will discard the file we placed in
    // c->inputs_[0] earlier and replace it with an overlapping set
    // which will include the picked file.
    GetOverlappingInputs(0, smallest, largest, &inputs_[0]);
    assert(!inputs_[0].empty());
  }

  if (fileMetaCache_.size() > level + 1) {
    SetupOtherInputs(level, is_grow);
  } else {
    VertexId_t smallest, largest;
    GetRange(inputs_[0], smallest, largest);
    compact_pointer_[level] = largest; // update pointer
  }
  return is_reverse;
}

std::vector<std::pair<VertexId_t, VertexId_t>> Compaction::NextL1Ranges(size_t count) {
  std::vector<std::pair<VertexId_t, VertexId_t>> ranges;
  std::lock_guard<std::mutex> lock(*tablecache_mutex_[1]);
  const auto& files = *fileMetaCache_[1];
  if (files.empty()) return ranges;
  size_t next = 0;  // the wrap-around default, as in PickCompactioFile
  if (compact_pointer_[1] != MAX_GLOBAL_SEQ)
    for (size_t i = 0; i < files.size(); ++i)
      if (files[i]->header.minKey > compact_pointer_[1]) { next = i; break; }
  for (size_t i = 0; i < std::min(count, files.size()); ++i) {
    const auto* file = files[(next + i) % files.size()];
    // Keep the low-key segment separate when the pick order wraps around.
    if (!ranges.empty() && file->header.minKey >= ranges.back().first &&
        file->header.minKey <= ranges.back().second + 1)
      ranges.back().second = std::max<VertexId_t>(ranges.back().second, file->header.maxKey);
    else
      ranges.emplace_back(file->header.minKey, file->header.maxKey);
  }
  return ranges;
}

// Stores the minimal range that covers all entries in inputs1 and inputs2
// in *smallest, *largest.
// REQUIRES: inputs is not empty
// ToDo: 鎼存棁顕氱悮顐＄喘閸栨牭绱濊ぐ鎼噀vel>=1閺冭绱濋弰顖涙箒鎼村繒娈戦敍灞肩瑝闂団偓鐟曚礁鍙忛柈銊﹀笓鎼村骏绱?
void Compaction::GetRange2(const std::vector<SSTableCache*>& inputs1,
                           const std::vector<SSTableCache*>& inputs2,
                           VertexId_t& smallest, VertexId_t& largest) {
  std::vector<SSTableCache*> all = inputs1;
  all.insert(all.end(), inputs2.begin(), inputs2.end());
  GetRange(all, smallest, largest);
}

// Stores the minimal range that covers all entries in inputs in
// *smallest, *largest.
// REQUIRES: inputs is not empty
// ToDo: 閸欘垯浜掔紒鎾虫値inputs閻ㄥ嫬鐪伴弫棰佺喘閸栨牭绱濈€甸€涚艾level>=1閻ㄥ嫭妲搁張澶婄碍閻ㄥ嫸绱濋弮鐘绘付闁秴宸?
void Compaction::GetRange(const std::vector<SSTableCache*>& inputs,
                        VertexId_t& smallest, VertexId_t& largest) {
  assert(!inputs.empty());
  for (size_t i = 0; i < inputs.size(); i++) {
    SSTableCache* f = inputs[i];
    if (i == 0) {
      smallest = f->header.minKey;
      largest = f->header.maxKey;
    } else {
      if (f->header.minKey < smallest) {
        smallest = f->header.minKey;
      }
      if (f->header.maxKey > largest) {
        largest = f->header.maxKey;
      }
    }
  }
}

// Store in "*inputs" all files in "level" that overlap [begin,end]
void Compaction::GetOverlappingInputs(const int level, const VertexId_t begin,
                                    const VertexId_t end,
                                    std::vector<SSTableCache*>* inputs) {
  assert(level >= 0);
  assert(level < MAX_LEVEL);
  inputs->clear();
  VertexId_t user_begin = begin, user_end = end;

  std::vector<SSTableCache*>& fileMetaCache_level = *fileMetaCache_[level];
  for (size_t i = 0; i < fileMetaCache_[level]->size();) {
    SSTableCache* f = fileMetaCache_level[i++];
    const VertexId_t file_start = f->header.minKey;
    const VertexId_t file_limit = f->header.maxKey;
    if (file_limit < user_begin) {
      // "f" is completely before specified range; skip it
    } else if (file_start > user_end) {
      // "f" is completely after specified range; skip it
    } else {
      inputs->push_back(f);
      if (level == 0) {
        // Level-0 files may overlap each other.  So check if the newly
        // added file has expanded the range.  If so, restart search.
        if (file_start < user_begin) {
          user_begin = file_start;
          inputs->clear();
          i = 0;
        } else if (file_limit > user_end) {
          user_end = file_limit;
          inputs->clear();
          i = 0;
        }
      }
    }
  }
}

// find files in level n+1 and update files in level n
void Compaction::SetupOtherInputs(const int pre_level, const bool is_grow) {
  assert(pre_level >= 0);
  VertexId_t smallest, largest;
  GetRange(inputs_[0], smallest, largest);

  GetOverlappingInputs(pre_level + 1, smallest, largest, &inputs_[1]);

  // Get entire range covered by compaction
  VertexId_t all_start, all_limit;
  GetRange2(inputs_[0], inputs_[1], all_start, all_limit);

  // See if we can grow the number of inputs in "level" without
  // changing the number of "level+1" files we pick up.
  if (is_grow && !inputs_[1].empty()) {
    std::vector<SSTableCache*> expanded0;
    GetOverlappingInputs(pre_level, all_start, all_limit, &expanded0);
    // AddBoundaryInputs(icmp_, current_->files_[level], &expanded0);
    if (expanded0.size() > inputs_[0].size()) {
      VertexId_t new_start, new_limit;
      GetRange(expanded0, new_start, new_limit);
      std::vector<SSTableCache*> expanded1;
      GetOverlappingInputs(pre_level + 1, new_start, new_limit, &expanded1);
      // AddBoundaryInputs(icmp_, current_->files_[pre_level + 1], &expanded1);
      if (expanded1.size() == inputs_[1].size()) {
        smallest = new_start;
        largest = new_limit;
        inputs_[0] = expanded0;
        inputs_[1] = expanded1;  // 鏉╂瑤閲滈弰顖欑瑝閺勵垱婀伴煬顐＄鐎规矮绱伴惄鍝ョ搼閿?
        GetRange2(inputs_[0], inputs_[1], all_start, all_limit);
      }
    }
  }

  // Compute the set of grandparent files that overlap this compaction
  // (parent == level+1; grandparent == level+2)
  // if (level + 2 < config::kNumLevels) {
  //   GetOverlappingInputs(level + 2, &all_start, &all_limit,
  //                                  &grandparents_);
  // }

  // Update the place where we will do the next compaction for this level.
  // We update this immediately instead of waiting for the VersionEdit
  // to be applied so that if the compaction fails, we will try a different
  // key range next time.
  compact_pointer_[pre_level] = largest;
  last_merge_max_key_ = std::max(largest, all_limit);
}

// ToDo: 鐏忓棜顫﹂柅澶嬪閻ㄥ嫭鏋冩禒鏈电矤cache娑擃厼鍨归梽銈忕礉娴ｅ棙妲搁崷銊ヮ樋閻楀牊婀伴幆鍛枌娑撳褰查懗鎴掔瑝閼冲€熺箹娑斿牆浠?
// level=0閺? 閺冪姴绨惃鍕剁礉闂団偓鐟曚副(m*k)閺屻儲澹? k閺勭棤nputs_[level]閻ㄥ墕ize, m閺勭棗ache[level]閻ㄥ墕ize
// level>=1閺? 閺堝绨惃鍕剁礉闂団偓鐟曚副(m+k)閺屻儲澹?
// 閸欏倹鏆焒ree_space: 鐞涖劎銇氶弰顖氭儊闁插﹥鏂侀崗鍓佲敄闂?
void Compaction::RemoveCache(const int level, const int inputs_index,
                             bool free_space) {
    if (level >= fileMetaCache_.size()
        || merged_fids_[inputs_index].size() == 0) {
      return;
    }
    // level-0 delete merged files
    if (FLAGS_support_mulversion == true && level == 0 && inputs_index == 0) {
      return ;
    }
  // if (level == 0) {
    std::lock_guard<std::mutex> lock(*tablecache_mutex_[level]);
    auto iter = fileMetaCache_[level]->begin();
    while (iter != fileMetaCache_[level]->end()) {
      bool is_del = false;
      if (merged_fids_[inputs_index].find((*iter)->header.timeStamp)
          != merged_fids_[inputs_index].end()) {
        is_del = true;
      }
      if (is_del) {
        // std::cout << " erase=" << (*iter)->path << std::endl;
        if (free_space) {
          delete *iter; // 閸ョ姳璐熸稉瀣桨閻ㄥ垾rase楠炴湹绗夋导姘跺櫞閺€鎯у従缁屾椽妫?
        }
        iter = fileMetaCache_[level]->erase(iter);
      } else {
        ++iter;
      }
    }
  // } else {
  //   if (level >= fileMetaCache_.size() || inputs_[inputs_index].size() == 0) {
  //     return ;
  //   }
  //   std::lock_guard<std::mutex> lock(tablecache_mutex_);
  //   auto iter = fileMetaCache_[level]->begin();
  //   int input_p = 0; // inputs_濮ｅ繋绔存稉顏勫帗缁辩娀鍏樻稉鈧€规矮绱扮悮顐ｅ閸掓壆娈?
  //   while (iter != fileMetaCache_[level]->end()) {
  //     bool is_del = false;
  //     if (input_p < inputs_[inputs_index].size() &&
  //         (*iter)->header.timeStamp
  //         == inputs_[inputs_index][input_p]->header.timeStamp) {
  //       is_del = true;
  //       input_p++;
  //     }
  //     if (is_del) {
  //       std::cout << " erase=" << (*iter)->path << std::endl;
  //       if (free_space) {
  //         delete *iter; // 閸ョ姳璐熸稉瀣桨閻ㄥ垾rase楠炴湹绗夋导姘跺櫞閺€鎯у従缁屾椽妫?
  //       }
  //       iter = fileMetaCache_[level]->erase(iter);
  //     } else {
  //       ++iter;
  //     }
  //   }
  // }
}

// 鐏忓棙鏋冩禒鑸垫杹閸忋儱绶熼崚鐘绘珟闂冪喎鍨?
void Compaction::RemoveFile() {
  // std::cout << " here is really delte file..." << std::endl;
  // remove all merged file
  for (auto del_fid : merged_fids_[0]) {
      delete_fids_set_.Put(del_fid);
  }
  for (auto del_fid : merged_fids_[1]) {
      delete_fids_set_.Put(del_fid);
  }
}

// 鐏忓棙鏋冩禒鏈电矤绾句胶娲忛崚鐘绘珟
void Compaction::RealRemoveFile() {
  // remove all merged file
  std::cout << " real remove files." << std::endl;
  while (delete_fids_set_.Size() > 0) {
      FileId_t fid = -1;
      delete_fids_set_.Get(fid);
      // std::cout << " remove fid=" << fid << std::endl;
      auto rt = utils::rmfile(eFileName(fid).c_str());
      assert(rt == 0);
      rt = utils::rmfile(pFileName(fid).c_str());
      assert(rt == 0);
  }
}

/*
// 閹笛嗩攽閻喐顒滈惃鍕竾缂傗晞绻冪粙瀣剁礉鐏忓棗顦挎稉鐛乤y闁插矂娼伴惃鍕瀮娴犳儼绻樼悰灞芥値楠?
// 閸忚渹缍嬮崑姘《閿?
//   1.閹碘偓閺堝ay闁姤鏂侀崗銉ョ垻娑擃叀绻樼悰灞惧笓鎼村骏绱濋悞璺烘倵娓氭繃顐兼径鍕倞閸棝銆婇崗鍐
void Compaction::DoCompactionWork_all_priorty(const int level, std::vector<Way>& ways) {
  // initialize priority_queue
  auto record_cmp =
          [](const std::pair<EdgeRecord, size_t> &r1, const std::pair<EdgeRecord, size_t> &r2) {
              return !(r1.first < r2.first);
          };
  std::priority_queue<std::pair<EdgeRecord, size_t>, 
                      std::vector<std::pair<EdgeRecord, size_t>>,
                      decltype(record_cmp)> buffer_queue(record_cmp);
  for(size_t i=0; i<ways.size(); i++) {
      ways[i].Init(); 
      auto edge_record = ways[i].NextEdgeRecord().value();
      buffer_queue.emplace(edge_record, i);
  }
  if(!utils::dirExists(dataDir+"/level-"+std::to_string(level+1))) {
      auto rt = utils::mkdir(dataDir+"/level-"+std::to_string(level+1));
      assert(rt == 0);
  }
  auto writer = SSTableWriter(fileMetaCache_, vid_to_levelIndex,
                              vid_to_mullevelIndex_,
                              vertex_futexes, vertex_rwlocks_,
                              vertex_max_level_,
                              min_level_0_fid_,
                              level, buffer_manager, 
                              tablecache_mutex_,
                              version_edit_,
                              sstdata_manager_, maintenance_io_ ? &maintenance_io_->leveled[level+1] : nullptr);
  uint64_t temp_currentTime = __sync_fetch_and_add(&currentTime, 1);
  writer.Init(eFileName(temp_currentTime), pFileName(temp_currentTime), buffer_queue.top().first.src_, temp_currentTime);

  int debug_num = 0;
  while(!buffer_queue.empty()) {
      auto [edge_record, way_index] = buffer_queue.top();
      buffer_queue.pop();
      // std::cout << "way_index=" << way_index << std::endl;;
      // edge_record.print();

      // write edge to output file
      if(!writer.Write(edge_record)) {
          // if output file full
          temp_currentTime = __sync_fetch_and_add(&currentTime, 1);
          writer.Init(eFileName(temp_currentTime), pFileName(temp_currentTime), edge_record.src_, temp_currentTime);
          bool rt = writer.Write(edge_record);
          assert(rt == true); // 鏉╂瑦顐奸崘娆忕箑妞ょ粯鍨氶崝鐕傜磼

          // print_ssTable(eFileName(level+1, currentTime - 1));

          SSTableCache *tableCache = new SSTableCache(eFileName(temp_currentTime)); // 娑撳秴绨茬拠銉ユ躬鏉╂瑦鐎绨峚blecache,鎼存棁顕氶崷鈥祃ushToDesk鏉╂柨娲栨稉鈧稉顏庣礉閸掔娀娅庨弮璁圭礉闂団偓鐟曚焦澧滈崝銊╁櫞閺€?
          if(fileMetaCache_.size() <= level+1) {
              fileMetaCache_.emplace_back(std::vector<SSTableCache*>());
          }
          fileMetaCache_[level+1]->push_back(tableCache);
          std::sort(fileMetaCache_[level+1]->begin(), fileMetaCache_[level+1]->end(), 
                        [](const SSTableCache *a, const SSTableCache *b){
            return (a->header).minKey < (b->header).minKey; // Sort minkey from small to large 
          });
      }

      auto new_edge_record_opt = ways[way_index].NextEdgeRecord();
      if(new_edge_record_opt == std::nullopt) {
          // a way runs out
          continue;
      }
      auto new_edge_record = new_edge_record_opt.value();
      // push the new record to heap
      buffer_queue.emplace(new_edge_record, way_index);
  }
  if (!writer.IsClear()) {
    writer.WriteEnd();
    // print_ssTable(eFileName(level+1, currentTime - 1));
    auto tableCache = new SSTableCache(eFileName(temp_currentTime - 1));
    if(fileMetaCache_.size() <= level+1) {
        fileMetaCache_.emplace_back();
    }
    fileMetaCache_[level+1]->push_back(tableCache);
    std::sort(fileMetaCache_[level+1]->begin(), fileMetaCache_[level+1]->end(), 
                        [](const SSTableCache *a, const SSTableCache *b){
      return (a->header).minKey < (b->header).minKey; // Sort minkey from small to large 
    });
  }
}
*/

/// 瑜版悋evel>=1閺冭绱漧evel閸滃evel+1濮ｅ繋绔寸仦鍌炲厴閺勵垱婀佹惔蹇曟畱閿涘本澧嶆禒銉ф纯閹恒儴绻樼悰灞肩癌鐠侯垰缍婇獮璺哄祮閸?
void Compaction::DoCompactionWorkTwoWay(const int level,

                                        const int inputs_0_size,
                                        const int inputs_1_size,
                                        std::vector<EdgeRecord>& edge_cache,
                                        std::vector<Way>& ways, MaintenanceIOJob* io_job) {
  assert(level >= 1);
  assert(inputs_0_size >= 1);
  // assert(inputs_1_size >= 1);
  // std::cout << "DoCompactionWorkTwoWay "  << level << std::endl;

  // [0, inputs_0_size) [inputs_0_size, inputs_1_size)
  int way_num = inputs_0_size + inputs_1_size;
  int level_way_ptr = 0;
  int next_level_way_ptr = inputs_0_size;
  int work_way = way_num;

  // std::cout << "test------------------3------------------------" << std::endl;
  // std::cout << "inputs_0_size=" << inputs_0_size
  //           << " inputs_1_size=" << inputs_1_size
  //           << std::endl;

  // std::cout << "Note running here....." << std::endl;

  edge_cache.resize(2);
  if (inputs_0_size > 0) {
    ways[level_way_ptr].Init();
    edge_cache[0] = ways[level_way_ptr].NextEdgeRecord().value();
  }
  if (inputs_1_size > 0) {
    ways[next_level_way_ptr].Init();
    edge_cache[1] = ways[next_level_way_ptr].NextEdgeRecord().value();
  }

  // find min edge
  int min_edge_index = 0;
  int min_way_index = level_way_ptr;
  if (inputs_1_size > 0 && edge_cache[1] < edge_cache[0]) {
    min_edge_index = 1;
    min_way_index = next_level_way_ptr;
  }

  auto writer = SSTableWriter(fileMetaCache_, vid_to_levelIndex,
                              vid_to_mullevelIndex_,
                              vertex_futexes, vertex_rwlocks_,
                              vertex_max_level_,
                              min_level_0_fid_,
                              level, buffer_manager,
                              tablecache_mutex_,
                              version_edit_,
                              sstdata_manager_, maintenance_io_ ? &maintenance_io_->leveled[level+1] : nullptr);
  uint64_t temp_currentTime = __sync_fetch_and_add(&currentTime, 1);
  writer.Init(eFileName(temp_currentTime),
              pFileName(temp_currentTime),
              edge_cache[min_edge_index].src_,
              temp_currentTime);
  for (int i = 0; i < inputs_0_size; i++) {
    writer.InsertInput0Fid(ways[i].GetFildId());
  }

#ifdef DEL_EDGE_SEPARATE
  std::vector<bool> way_have_del_edge(way_num, false);
  std::vector<EidToTimeMap*> way_map(way_num, nullptr);
  for (int i = 0; i < ways.size(); i++) {
    EidToTimeMap* deleted_edge_map;
    bool have_del_edge = del_record_manager_.find_eidmap(ways[i].GetFildId(),
                                                         deleted_edge_map);
    if (have_del_edge == true) {
      // std::cout << "+fid have a map." << std::endl;
      way_have_del_edge[i] = true;
      way_map[i] = deleted_edge_map;
    } else {
      // std::cout << " no find a map." << std::endl;
    }
  }
#endif

  /// obj: 鐏忓攱evel閻ㄥ嫭鏆熼幑顔兼値楠炶泛鍩宭evel+1
  /// opt: 鐏忓攱evel閸滃evel+1閻ㄥ嫭鏆熼幑顔跨箻鐞涘苯鎮庨獮鍓佹畱閸氬本妞傞敍宀冣偓鍐鐏?level+1)閹存牞鈧?level-1)閻ㄥ嫭鏆熼幑顔荤鐠у嘲鎮庨獮?
  ///  閸忚渹缍?
  ///    1.閸氬牆鑻熼弮璁圭礉婵″倹鐏夌拠銉┿€婇悙鍦畱level_index鐞氼偆鐤嗘稉铏光敄閸掓瑤绗夐棁鈧憰浣稿棘娑撳骸鎮庨獮璁圭礉閻╁瓨甯存稉瀣╃娑擃亪銆婇悙?
  ///    2.瑜版挸鎮庨獮鎯扮箖缁嬪浜堕崢鍡楀煂妞ゅ墎鍋閺冭绱濆Λ鈧弻銉ュ従level_index,鐠囪褰囬崗璺烘躬閸忔湹绮琹evel閻ㄥ嫪淇婇幁顖ょ礉婵″倹鐏夊陇鍐婚弶鈥叉
  ///    閸掓瑥濮為崗銉ュ煂閸氬牆鑻熼梼鐔峰灙娑擃叏绱濋崡鍐插閸忋儰绔存稉鐛乤y
  ///    3.閸氬牆鑻熼弮鑸电垼鐠佹澘鍑＄紒蹇撳棘娑撳海娈戦崗鏈电铂level閻ㄥ埐eve_index娑撳搫鍑opy閻樿埖鈧?
  ///    4.閺堚偓閸氬簼鎱ㄩ弨绛秂vel_index閺冭绱濋棁鈧憰浣哥殺鏉╂瑤绨虹敮锔界垼鐠佹壆娈戦崗銊╁劥閸欘亙璐熺粚?
#ifdef OPT_MERGE_MULTI_LEVEL
  VertexId_t last_src = INVALID_VERTEX_ID;
  int SMALL_DEGREE_T = FLAGS_multi_level_merge_degree;
  bool is_merge = false;
  std::vector<SSTEdgeIterator> iter_set;
  iter_set.reserve(2);
  // std::vector<bool> iter_state(LEVEL_INDEX_SIZE, false);
  EdgeRecord write_merge_edge;
  VertexId_t last_src_way[2] = {INVALID_VERTEX_ID, INVALID_VERTEX_ID};
  // 缂佺喕顓稿В蹇庨嚋iter, 楠炶泛顕惔鏀時c閺勵垰鎯侀張澶涚礉閹存牞鈧懎鍙忛柈銊︾槷鏉?
#endif

  // TODO: 鏉╂瑩鍣锋妯款吇娴滃棙鏆熼幑顕€娉﹀▽鈩冩箒闁插秴顦叉潏鐟版嫲闁插秴顦插ǎ璇插閸滃苯鍨归梽銈囨畱閹懎鍠岄敍灞芥儊閸掓瑩娓剁憰浣风箽鐠囦焦鐦￠弶陇绔熼崪灞藉従鐎电懓绨查惃?
  // 閸掔娀娅庢潏鍦彛閹搞劎娼冮敍宀冣偓灞肩瑝娴兼俺顫﹂幒鎺戠碍鐟欏嫬鍨崚鍡楃磻閿涘苯顩ч弸婊堟付鐟曚焦鏁幐渚婄礉閸掓瑥褰叉禒銉ヮ嚠marker閺嶅洩顔囨潻娑滎攽閻楄鐣╅惃鍕槱閻炲棎鈧?
#ifndef MERGE_LARGE_VERTEX
  while(work_way > 0) {
    auto& edge_record = edge_cache[min_edge_index];
    // std::cout << "\n--------------------------------" << std::endl;
    // edge_record.print();

#ifdef OPT_MERGE_MULTI_LEVEL
    if (last_src != edge_record.src_) {
      // std::cout << " last_src=" << last_src << std::endl;
      // 閸欘垯浜掗悽鈺゛x_level閺夈儴绻冨銈忕礉闁灝鍘ゅΛ鈧弻?
      while (true) {
        int small_it = -1;
        for (int i = 0; i < iter_set.size(); i++) {
          if (iter_set[i].valid() && (last_src < edge_record.src_
                                      || edge_record > iter_set[i])) {
            small_it = i;
          }
        }
        if (small_it == -1) {
          break;
        } else {
          // std::cout << " iter_set[small_it].edge_data()=" << iter_set[small_it].edge_data() << std::endl;
          // std::string property;
          // uint32_t length = iter_set[small_it].edge_data().size();
          // assert(length < 1024);
          // if (length > 0) {
          //   property.assign(iter_set[small_it].edge_data().c_str(), length);
          // }
          // write_merge_edge.print(); // debug
          write_merge_edge.SetValue(last_src,
                                    iter_set[small_it].dst_id(),
                                    iter_set[small_it].sequence(),
                                    iter_set[small_it].edge_slice_data(), // 鏉╂瑩鍣烽幏鍨煂閻ㄥ嫭妲竤tring_view
                                    iter_set[small_it].marker());
          // std::cout << " write to: ----1->" << std::endl;
          // // std::cout << " prop=" << write_merge_edge.prop_.ToString() << std::endl;
          // write_merge_edge.print(); // debug
          // std::cout << "property=" << property << std::endl;
        if (edge_record.src_ == 782302 && edge_record.dst_ == 782318) { fprintf(stderr, "[TRACE-COMPACT-WRITE] src=%lu dst=%lu seq=%lu level=%d\n", (unsigned long)edge_record.src_, (unsigned long)edge_record.dst_, (unsigned long)edge_record.seq_, level); }
          // write edge to output file
          if(!writer.Write(write_merge_edge)) { // if output file full
              // print_ssTable(eFileName(level+1, currentTime));
              temp_currentTime = __sync_fetch_and_add(&currentTime, 1);
              writer.Init(eFileName(temp_currentTime),
                          pFileName(temp_currentTime),
                          write_merge_edge.src_,
                          temp_currentTime);
              bool rt = writer.Write(write_merge_edge);
              assert(rt == true); // 鏉╂瑦顐奸崘娆忕箑妞ょ粯鍨氶崝鐕傜磼
          }
          iter_set[small_it].next();
        }
      }

      iter_set.clear();
      last_src = edge_record.src_;
      uint32_t fileID = 0;
      uint32_t offset = 0;
      uint32_t next_offset = 0;
      uint32_t adj_size_sum = 0;
      // TODO: use max_level
      MulLevelIndex& findex = vid_to_mullevelIndex_[last_src];
      for (int levelID = 0; levelID < LEVEL_INDEX_SIZE; levelID++) {
        if (levelID == level - 1 || levelID == level) {
          continue;
        }
        fileID = findex.get_fileID(levelID);
        if (fileID == INVALID_File_ID) {
          continue;
        }
        offset = findex.get_offset(levelID);
        next_offset = findex.get_next_offset(levelID);
        assert(next_offset >= offset);
        uint32_t adj_size = (next_offset - offset) / sizeof(EdgeBody_t);
        adj_size_sum += adj_size;
        // std::cout << " adj_size=" << adj_size << std::endl;
      }
      // std::cout << " find_last_src=" << last_src
      //           << " adj_size_sum=" << adj_size_sum << std::endl;
      if (adj_size_sum > 0 && adj_size_sum <= SMALL_DEGREE_T) {
        MulLevelIndex& findex = vid_to_mullevelIndex_[last_src];
        for (int levelID = 0; levelID < LEVEL_INDEX_SIZE; levelID++) {
          if (levelID == level - 1 || levelID == level) {
            continue;
          }
          fileID = findex.get_fileID(levelID);
          if (fileID == INVALID_File_ID) {
            continue;
          }
          offset = findex.get_offset(levelID);
          next_offset = findex.get_next_offset(levelID);
          assert(next_offset >= offset);
          uint32_t adj_size = (next_offset - offset) / sizeof(EdgeBody_t);
          SSTDataCache* sstcache = sstdata_manager_.get_data(fileID);
          assert(sstcache != nullptr);
          if (io_job) io_job->AddRange(BorrowedSliceBytes(sstcache, offset, next_offset));
          iter_set.emplace_back(
                        (EdgeBody_t *)(sstcache->GetEdgeData() + offset),
                        sstcache->GetPropertyData(),
                        adj_size,
                        fileID);
          // 闂団偓濮瑰倷鎱ㄩ弨纭呭嚡娴狅絽娅掗弽鍥唶閿涘矁銆冪粈楦款嚉閸愬懎顔愬鑼病鐞氱帪opy娴?
          findex.setCopyFlag(levelID, 1);
          // std::cout << " copy fid=" << fileID << std::endl;
        }
      }
    }

    {   // 鏉╂瑩鍣锋稉宥呯安鐠囥儲妲竐sle, 閼板本妲搁惇瀣Ц閸氾附婀佹潻顓濆敩閸?
      while (true) {
        int small_it = -1;
        for (int i = 0; i < iter_set.size(); i++) {
          if (iter_set[i].valid() && edge_record > iter_set[i]) {
            small_it = i;
          }
        }
        if (small_it == -1) {
          break;
        } else {
          // std::cout << " iter_set[small_it].edge_data()=" << iter_set[small_it].edge_data() << std::endl;
          // std::string property;
          // uint32_t length = iter_set[small_it].edge_data().size();
          // assert(length < 1024);
          // if (length > 0) {
          //   property.assign(iter_set[small_it].edge_data().c_str(), length);
          // }
          // write_merge_edge.print(); // debug
          write_merge_edge.SetValue(last_src,
                                    iter_set[small_it].dst_id(),
                                    iter_set[small_it].sequence(),
                                    iter_set[small_it].edge_slice_data(), // 鏉╂瑩鍣烽幏鍨煂閻ㄥ嫭妲竤tring_view
                                    iter_set[small_it].marker());
          // std::cout << " write to: ----2->" << std::endl;
          // // std::cout << " prop=" << write_merge_edge.prop_.ToString() << std::endl;
          // write_merge_edge.print(); // debug
          // std::cout << "property=" << property << std::endl;
          // write edge to output file
          if(!writer.Write(write_merge_edge)) { // if output file full
              // print_ssTable(eFileName(level+1, currentTime));
              temp_currentTime = __sync_fetch_and_add(&currentTime, 1);
              writer.Init(eFileName(temp_currentTime),
                          pFileName(temp_currentTime),
                          write_merge_edge.src_,
                          temp_currentTime);
              bool rt = writer.Write(write_merge_edge);
              assert(rt == true); // 鏉╂瑦顐奸崘娆忕箑妞ょ粯鍨氶崝鐕傜磼
          }
          iter_set[small_it].next();
        }
      }
    }
#endif

#ifdef DEL_EDGE_SEPARATE
    // Merge the deleted records of this edge, if they exist.
    // edge_record.print();
    // DelRecordManage& del_record_manager;
     if (way_have_del_edge[min_way_index] == true
        && edge_record.marker_ == false) {
      SequenceNumber_t eid = edge_record.seq_;
      SequenceNumber_t del_time;
      if (del_record_manager_.get_time(way_map[min_way_index], eid, del_time)) {
        // std::cout << " find eid->time: " << eid << "->" << del_time << std::endl;

        // FIXME: 濞夈劍鍓版潻娆撳櫡閻╁瓨甯撮崚鐘绘珟閸欘垵鍏樼€佃壈鍤ч弻鎰昂閺屻儴顕楅崷銊︽拱閺傚洣娆㈤崣顖濐潌閸撳稄绱濋弮鐘崇《鐠囪鍩屾潻娆愭蒋鐠佹澘缍?
        //   鎼存棁顕氶崗鍫ｎ唶瑜版洩绱濋悞璺烘倵鐎瑰本鍨氶崥搴礉閺傜増鏋冩禒璺哄讲鐟欎椒绠ｉ崥搴″灩闂勩倓浜掗崣濠冪垼鐠佹壆娈戦弫鐗堝祦閿涘苯鑻熸稉鍝勫晸閸忋儳娈戦崚鐘绘珟鐠佹澘缍嶆潪顒傂?
        //   閸掔増鏌婇惃鍕値楠炲墎鏁撻幋鎰畱閺傚洣娆㈡稉顓ㄧ礉濮濄倖妞傞崣顖欎簰閸掔娀娅庣亸杈╂畱hashmap娴?
        //   娑撹桨绨￠柆鍨帳鏉╂瑩鍣烽崚鐘绘珟閸氬函绱濈€佃壈鍤х悮顐㈠従娴犳牜鍤庣粙瀣梾濞村鍩岀€瑰綊鍣烘稉铏光敄閿涘瞼鍔ч崥搴ゎ嚢閸掓壆鈹栭惃?
        //   閹碘偓娴犮儱褰叉禒銉ュ帥閸旂姳閲滈崡鐘辩秴缁楋讣绱濇穱婵婄槈娑撳秳绱扮悮顐㈠灩闂?
        del_record_manager_.del_eid_frome_eidmap(way_map[min_way_index], eid);

#ifndef REAL_DELETE
        // write edge to output file
        // 鏉╂瑩鍣烽惃鍕拱閹板繑妲搁敍灞芥躬閸樼喎顫愰幓鎺戝弳閻ㄥ嫯绔熼崜宥夋桨閹绘帒鍙嗘稉鈧弶鈥冲灩闂勩倛绔熼惃鍕唶瑜版洩绱濇潻娆愮壉鐏忓崬鎷癛ocksDB鏉╄棄濮為崚鐘绘珟鏉堝湱娈?
        // 閹垮秳缍旂猾璁虫妧閿涘奔绲鹃弰顖氬従鐎圭偛褰叉禒銉┾偓澶嬪: 1.閻╁瓨甯村〒鍛倞鐠嬪啳绻栭弶陇绔?閸楀磭婀″锝呭灩闂?; 2.缂佹瑥甯慨瀣珶edge_record
        // 閺嶅洩顔囨担宥囩枂娴?鐏忚精顢戞禍鍡礉娑旂喎褰叉禒銉ょ箽鐠囦浇顕伴崣鏍ㄦ娑撳秳绱扮拠璇插絿鐎瑰啨鈧?
        // EdgeRecord del_edge_record(edge_record.src_,
        //                            edge_record.dst_,
        //                            del_time, "", 1);
        // if(!writer.Write(del_edge_record)) { // if output file full
        //     // print_ssTable(eFileName(level+1, currentTime));
        //     temp_currentTime = __sync_fetch_and_add(&currentTime, 1);
        //     writer.Init(eFileName(temp_currentTime),
        //                 pFileName(temp_currentTime),
        //                 edge_record.src_,
        //                 temp_currentTime);
        //     bool rt = writer.Write(edge_record);
        //     assert(rt == true); // 鏉╂瑦顐奸崘娆忕箑妞ょ粯鍨氶崝鐕傜磼
        // }
        // 娑撳娼伴柅澶嬪: 2
        edge_record.marker_ = true;
#endif
      }
    }
#endif

    // write edge to output file
#ifndef REAL_DELETE
    if(!writer.Write(edge_record)) { // if output file full
#else
    if(!way_have_del_edge[min_way_index] && !writer.Write(edge_record)) { // if output file full
#endif
        // print_ssTable(eFileName(level+1, currentTime));
        temp_currentTime = __sync_fetch_and_add(&currentTime, 1);
        writer.Init(eFileName(temp_currentTime),
                    pFileName(temp_currentTime),
                    edge_record.src_,
                    temp_currentTime);
        bool rt = writer.Write(edge_record);
        assert(rt == true); // 鏉╂瑦顐奸崘娆忕箑妞ょ粯鍨氶崝鐕傜磼
    }

    auto new_edge_record_opt = ways[min_way_index].NextEdgeRecord();
    if (edge_record.src_ == 782302 && edge_record.dst_ == 782318) { fprintf(stderr, "[TRACE-COMPACT-NEXT] src=%lu dst=%lu advancing from way fid=%lu level=%d\n", (unsigned long)edge_record.src_, (unsigned long)edge_record.dst_, (unsigned long)ways[min_way_index].GetFildId(), level); }

#ifdef OPT_MERGE_MULTI_LEVEL
    // 婵″倹鐏夐崚鍥ㄥ床娴滃敄ource,楠炴湹绗栫拠顧筼urce閸掓瑩娓剁憰浣诡梾濞村妲搁崥锔胯礋閸愭ぞ缍戞潏?
    // 婵″倹鐏夊鑼病鐞氱帪opy閸掓瑩娓剁憰浣界儲鏉╁洩顕歴ource閻ㄥ嫭澧嶉張澶婂毉鏉?
    int level_id = level + (min_way_index >= inputs_0_size);
    int index_i = (min_way_index >= inputs_0_size);
    while (new_edge_record_opt != std::nullopt
           && new_edge_record_opt.value().src_ != last_src_way[index_i]) {
      last_src_way[index_i] = new_edge_record_opt.value().src_;
      MulLevelIndex& findex = vid_to_mullevelIndex_[last_src_way[index_i]];
      // std::cout << "\n +level=" << (level_id) << std::endl;
      // std::cout << "      source=" << last_src_way[index_i]
      //           << " fid=" << findex.get_fileID(level_id - 1)
      //           << " index_i=" << index_i
      //           << " inputs_0_size=" << inputs_0_size
      //           << " min_edge_index=" << min_way_index
      //           << std::endl;
      // new_edge_record_opt.value().print(); // debug
      assert(level_id - 1 >= 0);
      if (findex.get_fileID(level_id - 1) == INVALID_File_ID) { // was copied
        do {
          new_edge_record_opt = ways[min_way_index].NextEdgeRecord();
          // std::cout << "      skip copied edge" << std::endl;
        } while (new_edge_record_opt != std::nullopt
                 && new_edge_record_opt.value().src_ == last_src_way[index_i]);
      } else {
        break;
      }
    }
#endif

    if(new_edge_record_opt == std::nullopt) {
      ways[min_way_index].FreeBuffer();
      work_way--;
      if (work_way <= 0) {
        break;
      }
      level_way_ptr += (min_edge_index == 0);
      next_level_way_ptr += (min_edge_index == 1);
      if (min_edge_index == 0 && level_way_ptr < inputs_0_size) {
        ways[level_way_ptr].Init();
        edge_cache[0] = ways[level_way_ptr].NextEdgeRecord().value();
    if (edge_cache[0].src_ == 782302 && edge_cache[0].dst_ == 782318) { fprintf(stderr, "[TRACE-COMPACT-READ] src=%lu dst=%lu from way0 fid=%lu level=%d\n", (unsigned long)edge_cache[0].src_, (unsigned long)edge_cache[0].dst_, (unsigned long)ways[level_way_ptr].GetFildId(), level); }
      } else if (min_edge_index == 1 && next_level_way_ptr < way_num) {
        assert(inputs_1_size > 0);
        ways[next_level_way_ptr].Init();
        edge_cache[1] = ways[next_level_way_ptr].NextEdgeRecord().value();
    if (edge_cache[1].src_ == 782302 && edge_cache[1].dst_ == 782318) { fprintf(stderr, "[TRACE-COMPACT-READ] src=%lu dst=%lu from way1 fid=%lu level=%d\n", (unsigned long)edge_cache[1].src_, (unsigned long)edge_cache[1].dst_, (unsigned long)ways[next_level_way_ptr].GetFildId(), level); }
      }
    } else {
      edge_cache[min_edge_index] = new_edge_record_opt.value();
    }

    // find min edge
    if (level_way_ptr == inputs_0_size) {
      min_edge_index = 1;
      min_way_index = next_level_way_ptr;
      assert(inputs_1_size > 0);
    } else if (next_level_way_ptr == way_num) {
      min_edge_index = 0;
      min_way_index = level_way_ptr;
    } else {
      assert(inputs_1_size > 0);
      min_edge_index = 0;
      min_way_index = level_way_ptr;
      if (edge_cache[1] < edge_cache[0]) {
        min_edge_index = 1;
        min_way_index = next_level_way_ptr;
      }
    }
  }

#ifdef OPT_MERGE_MULTI_LEVEL
  // 閸欘垵鍏橀張澶婂⒖娴? 閸楃ay闁晫鈹栨禍鍡礉娴ｅ攨tem濞岋紕鈹? 濮濄倖妞傞敍灞界安鐠囥儱鍘涢崗銊╁劥閹绘帒鍙嗘潻娑樺箵
  while (true) {
    int small_it = -1;
    for (int i = 0; i < iter_set.size(); i++) {
      if (iter_set[i].valid()) {
        small_it = i;
      }
    }
    if (small_it == -1) {
      break;
    } else {
      // std::cout << " iter_set[small_it].edge_data()=" << iter_set[small_it].edge_data() << std::endl;
      // std::string property;
      // uint32_t length = iter_set[small_it].edge_data().size();
      // assert(length < 1024);
      // if (length > 0) {
      //   property.assign(iter_set[small_it].edge_data().c_str(), length);
      // }
      // write_merge_edge.print(); // debug
      write_merge_edge.SetValue(last_src,
                                iter_set[small_it].dst_id(),
                                iter_set[small_it].sequence(),
                                iter_set[small_it].edge_slice_data(), // 鏉╂瑩鍣烽幏鍨煂閻ㄥ嫭妲竤tring_view
                                iter_set[small_it].marker());
      // std::cout << " write to: ----3->" << std::endl;
      // // std::cout << " prop=" << write_merge_edge.prop_.ToString() << std::endl;
      // write_merge_edge.print(); // debug
      // std::cout << "property=" << property << std::endl;
      // write edge to output file
      if(!writer.Write(write_merge_edge)) { // if output file full
          // print_ssTable(eFileName(level+1, currentTime));
          temp_currentTime = __sync_fetch_and_add(&currentTime, 1);
          writer.Init(eFileName(temp_currentTime),
                      pFileName(temp_currentTime),
                      write_merge_edge.src_,
                      temp_currentTime);
          bool rt = writer.Write(write_merge_edge);
          assert(rt == true); // 鏉╂瑦顐奸崘娆忕箑妞ょ粯鍨氶崝鐕傜磼
      }
      iter_set[small_it].next();
    }
  }
#endif
#else
  while (work_way > 0) {
    VertexId_t  cur_vertex = edge_cache[min_edge_index].src_;
    for (int i = 0, way_ptr = level_way_ptr; i < ((inputs_0_size > 0) + (inputs_1_size > 0)) && work_way > 0; ++i,
            way_ptr = next_level_way_ptr) {
      if (ways[way_ptr].IsReleased() || edge_cache[i].src_ != cur_vertex) {
        continue;
      }
      VertexId_t cur_src = edge_cache[i].src_;
#ifdef MMAP_DIFF_SIZE_LEVEL_INDEX
      // Only one fid is needed for the skip decision; avoid materializing a
      // full fixed MulLevelIndex for every vertex in every merge.
      int fileID = vid_to_mullevelIndex_->get_file_id_by_level(cur_src,
                                                                level + i);
#else
      MulLevelIndex &fidx = vid_to_mullevelIndex_[cur_src];
      int fileID = fidx.get_fileID(level - 1 + i);
#endif
      if (fileID != INVALID_File_ID ) {
        continue;
      }
#ifdef MERGE_LARGE_VERTEX_DEBUG
      printf("compaction level: %d, src: %lu, edge num: %lu\n",
             level - 1 + i,
             cur_src,
             (fidx.get_next_offset(level - 1 + i) - fidx.get_offset(level - 1 + i)) /sizeof (EdgeBody_t));
#endif

      while (edge_cache[i].src_ == cur_src) {
#ifdef MERGE_LARGE_VERTEX_DEBUG
        std::cout << "skip edge: "
               << " " <<  edge_cache[i].src_
               << " " <<  edge_cache[i].dst_
               << " " <<  edge_cache[i].seq_ << std::endl;
#endif
        auto new_edge_opt = ways[way_ptr].NextEdgeRecord();
        if (new_edge_opt == std::nullopt) {
          ways[way_ptr].FreeBuffer();
          work_way--;
          if (work_way <= 0) {
            break;
          }
          level_way_ptr += (i == 0);
          next_level_way_ptr += (i == 1);
          if (i == 0 && level_way_ptr < inputs_0_size) {
            ways[level_way_ptr].Init();
            edge_cache[0] = ways[level_way_ptr].NextEdgeRecord().value();
          } else if (i == 1 && next_level_way_ptr < way_num) {
            assert(inputs_1_size > 0);
            ways[next_level_way_ptr].Init();
            edge_cache[1] = ways[next_level_way_ptr].NextEdgeRecord().value();
          }
          break;
        } else {
          edge_cache[i] = new_edge_opt.value();
        }
      }
      if (level_way_ptr == inputs_0_size) {
        min_edge_index = 1;
        min_way_index = next_level_way_ptr;
        assert(inputs_1_size > 0);
      } else if (next_level_way_ptr == way_num) {
        min_edge_index = 0;
        min_way_index = level_way_ptr;
      } else {
        assert(inputs_1_size > 0);
        min_edge_index = 0;
        min_way_index = level_way_ptr;
        if (edge_cache[1] < edge_cache[0]) {
          min_edge_index = 1;
          min_way_index = next_level_way_ptr;
        }
      }
    }
    if (work_way < 0 || edge_cache[min_edge_index].src_ != cur_vertex) {
      continue;
    }

    while (work_way > 0 && cur_vertex == edge_cache[min_edge_index].src_) {
      auto& edge_record = edge_cache[min_edge_index];

#ifdef MERGE_LARGE_VERTEX_DEBUG
      printf("two way: %lu %lu %lu\n",edge_record.src_, edge_record.dst_, edge_record.seq_);
#endif
#ifdef DEL_EDGE_SEPARATE
      if (way_have_del_edge[min_way_index] == true
          && edge_record.marker_ == false) {
        SequenceNumber_t eid = edge_record.seq_;
        SequenceNumber_t del_time;
        if (del_record_manager_.get_time(way_map[min_way_index], eid, del_time)) {
          // std::cout << " find eid->time: " << eid << "->" << del_time << std::endl;

          EdgeRecord del_edge_record(edge_record.src_,
                                     edge_record.dst_,
                                     del_time, "", 1);
          // del_edge_record.print();
          // std::cout << " way_map[min_way_index].size="
          //           << way_map[min_way_index]->size()
          //           << std::endl;

          // FIXME: 濞夈劍鍓版潻娆撳櫡閻╁瓨甯撮崚鐘绘珟閸欘垵鍏樼€佃壈鍤ч弻鎰昂閺屻儴顕楅崷銊︽拱閺傚洣娆㈤崣顖濐潌閸撳稄绱濋弮鐘崇《鐠囪鍩屾潻娆愭蒋鐠佹澘缍?
          //   鎼存棁顕氶崗鍫ｎ唶瑜版洩绱濋悞璺烘倵鐎瑰本鍨氶崥搴礉閺傜増鏋冩禒璺哄讲鐟欎椒绠ｉ崥搴″灩闂勩倓浜掗崣濠冪垼鐠佹壆娈戦弫鐗堝祦閿涘苯鑻熸稉鍝勫晸閸忋儳娈戦崚鐘绘珟鐠佹澘缍嶆潪顒傂?
          //   閸掔増鏌婇惃鍕値楠炲墎鏁撻幋鎰畱閺傚洣娆㈡稉顓ㄧ礉濮濄倖妞傞崣顖欎簰閸掔娀娅庣亸杈╂畱hashmap娴?
          //   娑撹桨绨￠柆鍨帳鏉╂瑩鍣烽崚鐘绘珟閸氬函绱濈€佃壈鍤х悮顐㈠従娴犳牜鍤庣粙瀣梾濞村鍩岀€瑰綊鍣烘稉铏光敄閿涘瞼鍔ч崥搴ゎ嚢閸掓壆鈹栭惃?
          //   閹碘偓娴犮儱褰叉禒銉ュ帥閸旂姳閲滈崡鐘辩秴缁楋讣绱濇穱婵婄槈娑撳秳绱扮悮顐㈠灩闂?
          del_record_manager_.del_eid_frome_eidmap(way_map[min_way_index], eid);
          if (!writer.Write(del_edge_record)) { // if output file full
            // print_ssTable(eFileName(level+1, currentTime));
            temp_currentTime = __sync_fetch_and_add(&currentTime, 1);
            writer.Init(eFileName(temp_currentTime),
                        pFileName(temp_currentTime),
                        edge_record.src_,
                        temp_currentTime);
            bool rt = writer.Write(edge_record);
            assert(rt == true); // 鏉╂瑦顐奸崘娆忕箑妞ょ粯鍨氶崝鐕傜磼
          }
        }
      }
#endif
      if(!writer.Write(edge_record)) { // if output file full
//        lsmgraph::print_ssTable(eFileName(temp_currentTime), 10000);
//        std::cout << "---------------" << std::endl;
        temp_currentTime = __sync_fetch_and_add(&currentTime, 1);
        writer.Init(eFileName(temp_currentTime),
                    pFileName(temp_currentTime),
                    edge_record.src_,
                    temp_currentTime);
        bool rt = writer.Write(edge_record);
        assert(rt == true); // 鏉╂瑦顐奸崘娆忕箑妞ょ粯鍨氶崝鐕傜磼
      }
      auto new_edge_record_opt = ways[min_way_index].NextEdgeRecord();
      if(new_edge_record_opt == std::nullopt) {
        ways[min_way_index].FreeBuffer();
        work_way--;
        if (work_way <= 0) {
          break;
        }
        level_way_ptr += (min_edge_index == 0);
        next_level_way_ptr += (min_edge_index == 1);
        if (min_edge_index == 0 && level_way_ptr < inputs_0_size) {
          ways[level_way_ptr].Init();
          edge_cache[0] = ways[level_way_ptr].NextEdgeRecord().value();
        } else if (min_edge_index == 1 && next_level_way_ptr < way_num) {
          assert(inputs_1_size > 0);
          ways[next_level_way_ptr].Init();
          edge_cache[1] = ways[next_level_way_ptr].NextEdgeRecord().value();
        }
      } else {
        edge_cache[min_edge_index] = new_edge_record_opt.value();
      }

      // find min edge
      if (level_way_ptr == inputs_0_size) {
        min_edge_index = 1;
        min_way_index = next_level_way_ptr;
        assert(inputs_1_size > 0);
      } else if (next_level_way_ptr == way_num) {
        min_edge_index = 0;
        min_way_index = level_way_ptr;
      } else {
        assert(inputs_1_size > 0);
        min_edge_index = 0;
        min_way_index = level_way_ptr;
        if (edge_cache[1] < edge_cache[0]) {
          min_edge_index = 1;
          min_way_index = next_level_way_ptr;
        }
      }
    }
  }
#endif

  if (!writer.IsClear()) {
    writer.WriteEnd();
  }
  edge_cache.clear();
}

// The goal is to find some boundary keys so that we can evenly partition
// the compaction input data into max_subcompactions ranges.
// For every input file, we ask TableReader to estimate 128 anchor points
// that evenly partition the input file into 128 ranges and the range
// sizes. This can be calculated by scanning index blocks of the file.
// Once we have the anchor points for all the input files, we merge them
// together and try to find keys dividing ranges evenly.
// For example, if we have two input files, and each returns following
// ranges:
//   File1: (a1, 1000), (b1, 1200), (c1, 1100)
//   File2: (a2, 1100), (b2, 1000), (c2, 1000)
// We total sort the keys to following:
//  (a1, 1000), (a2, 1100), (b1, 1200), (b2, 1000), (c1, 1100), (c2, 1000)
// We calculate the total size by adding up all ranges' size, which is 6400.
// If we would like to partition into 2 subcompactions, the target of the
// range size is 3200. Based on the size, we take "b1" as the partition key
// since the first three ranges would hit 3200.
//
// Note that the ranges are actually overlapping. For example, in the example
// above, the range ending with "b1" is overlapping with the range ending with
// "b2". So the size 1000+1100+1200 is an underestimation of data size up to
// "b1". In extreme cases where we only compact N L0 files, a range can
// overlap with N-1 other ranges. Since we requested a relatively large number
// (128) of ranges from each input files, even N range overlapping would
// cause relatively small inaccuracy.
// ref: rocksdb/db/compaction/compaction_job.cc
void Compaction::GenSubcompactionBoundaries(
                                        std::vector<WayAnchor>& all_wayAnchors,
                                        std::vector<VertexId_t>& boundaries) {
  //  娓氬顩ч敍姘嚠娴滃孩鏋冩禒绉?閸愬懎顔愭俊鍌欑瑓閿?, 2, 3, 4, 5, 6, 7
  //    鐎佃鐦℃稉顏呮瀮娴犳儼绻樼悰灞藉瀻閸? all_anchors = {(3,2), (5,2), (7,1)}
  //    閹碘偓閺堝鏋冩禒鍫曞厴闁潧鎯婂銈呭瀻閸撹尙鍋? boundaries = {3, 5, 7}
  //    閺嶈宓乥oundaries鐏忓敄1閸掑棗澹婃稉鍝勬磽濞堢绱癧1,2], [3,4], [5,6], [7].

  std::vector<Anchor> all_anchors;
  uint64_t total_size = 0;
  int segment_num = 16;  // 鎼存棁顕氱拋鍓х枂閻ㄥ嫯鍐绘径鐔枫亣閿涘奔浜掗柆鍨帳閸掑棝鍘ら弮鍓佹畱闂€鍨鐠囶垰妯婇敍灞界紦鐠?28
  // level=0
  for (auto it : inputs_[0]) {
    // std::cout << "  path=" << it->path
    //           << " edge=" << it->header.size
    //           << " index=" << it->header.index_size
    //           << " fid=" << it->header.timeStamp << std::endl;
    size_t edge_num = it->header.size;
    total_size += edge_num;
    size_t index_num = it->header.index_size;
    size_t edge_num_per_anchor = edge_num / segment_num;
    size_t range_size = 0;
    std::vector<Index>& indexes = it->indexes;
    EdgeOffset_t offset = indexes[0].offset;
    VertexId_t src = indexes[0].key;
    for (int j = 0; j < index_num; j++) {
      EdgeOffset_t now_offset = indexes[j].offset;
      assert(now_offset >= offset);
      range_size =  (now_offset - offset) / sizeof(EdgeBody_t);
      if (range_size > edge_num_per_anchor) {
        all_anchors.emplace_back(src, range_size);
        range_size = 0;
        offset = now_offset;
        src = indexes[j].key;
      }
    }
    if (range_size > 0) {
      all_anchors.emplace_back(src, range_size);
    }
  }

  // level=1
  for (auto it : inputs_[1]) {
    // std::cout << "  inputs_=" << 1
    //           << " path=" << it->path
    //           << " edge=" << it->header.size
    //           << " index=" << it->header.index_size
    //           << " fid=" << it->header.timeStamp << std::endl;
    size_t edge_num = it->header.size;
    total_size += edge_num;
    size_t index_num = it->header.index_size;
    size_t edge_num_per_anchor = edge_num / segment_num;
    size_t range_size = 0;
    char* indexBuf = it->GetIndex();
    EdgeOffset_t offset = *(EdgeOffset_t*)(indexBuf + 8);
    VertexId_t src = *(VertexId_t*)(indexBuf);
    for (int j = 0; j < index_num; j++) {
      EdgeOffset_t now_offset = *(EdgeOffset_t*)(indexBuf + 12*j + 8);
      range_size =  (now_offset - offset) / sizeof(EdgeBody_t);
      if (range_size > edge_num_per_anchor) {
        all_anchors.emplace_back(src, range_size);
        range_size = 0;
        offset = now_offset;
        src = *(VertexId_t*)(indexBuf + 12*j);
      }
    }
    if (range_size > 0) {
      all_anchors.emplace_back(src, range_size);
    }
    delete[] indexBuf;
  }

  std::sort(
      all_anchors.begin(), all_anchors.end(),
      [](const Anchor& a, const Anchor& b){
        return a.begin < b.begin;
      });

  // Remove duplicated entries from boundaries.
  all_anchors.erase(
      std::unique(all_anchors.begin(), all_anchors.end(),
                  [](Anchor& a, Anchor& b) {
                    return a.begin == b.begin;
                  }),
      all_anchors.end());

  uint64_t num_planned_subcompactions = max_subcompactions_;

  assert(num_planned_subcompactions >= 1);

  // One worker needs no partition boundaries. Still build/sort the input
  // anchors below so it uses the same merge/publish path as parallel L0.
  if (num_planned_subcompactions > 1) {
  // Group the ranges into subcompactions
  size_t max_edge_num_per_file =
                              (MAX_EFILE_SiZE - HEADER_SIZE - SST_CAPACITY_RESERVE)
                              / (sizeof(EdgeBody_t) + sizeof(Index));
  uint64_t target_range_size = std::max(
      total_size / num_planned_subcompactions, max_edge_num_per_file);
  // std::cout << " target_range_size=" << target_range_size
  //           << " total_size=" << total_size
  //           << " max_edge_num_per_file=" << max_edge_num_per_file
  //           << std::endl;
  assert(target_range_size > 0); // tiny inputs can stay in one range

  uint64_t next_threshold = target_range_size;
  uint64_t cumulative_size = 0;
  uint64_t num_actual_subcompactions = 1U;
  for (Anchor& anchor : all_anchors) {
    cumulative_size += anchor.range_size;
    if (cumulative_size > next_threshold) {
      next_threshold += target_range_size;
      num_actual_subcompactions++;
      boundaries.push_back(anchor.begin);
    }
    if (num_actual_subcompactions == num_planned_subcompactions) {
      break;
    }
  }
  }

  // for (auto& anchor : all_anchors) {
  //   anchor.print();
  // }

  // for (auto bd : boundaries) {
  //   std::cout << " bd=" << bd << std::endl;
  // }

  // 閼惧嘲褰囧В蹇庨嚋閺傚洣娆㈡稉顓烆嚠鎼存梻娈慳nchor
  // level=0
  for (auto it : inputs_[0]) {
    if (it->header.index_size <= 1) {
      continue;
    }
    size_t range_size = 0;
    EdgeOffset_t offset = it->indexes[0].offset;
    VertexId_t src = it->indexes[0].key;
    int j = 0;
    int last_index_id = 0;
    for (auto bd : boundaries) {
      j = it->low_bound(bd, 0, it->indexes.size()-1);
      if (j == 0 || bd < src || j == last_index_id) {
        continue;
      }
      // assert(bd <= it->indexes[j].key);
      VertexId_t now_key = it->indexes[j].key;
      EdgeOffset_t now_offset = it->indexes[j].offset;
      range_size = now_offset - offset; // / sizeof(EdgeBody_t);
      // [begin, end]
      assert(j >= 1);
      VertexId_t end_key = it->indexes[j-1].key;
      all_wayAnchors.emplace_back(src,
                              // now_key,
                              end_key,
                              offset,
                              last_index_id * sizeof(Index)
                                + it->header.size * sizeof(EdgeBody_t),
                              j - last_index_id,
                              range_size,
                              it->path,
                              it->header.timeStamp,
                              true);
      assert(range_size > 0);
      offset = now_offset;
      src = now_key;
      last_index_id = j;
      if (j == it->header.index_size-1) {
        break;
      }
    }
    // 婢跺嫮鎮妔stable閸欘亝婀佹稉鈧稉顏勫帗缁辩姴鎷伴崜鈺€缍戦惃鍕付閸氬簼绔撮柈銊ュ瀻
    if (j < it->header.index_size - 1){// || last_index_id == 0) {
      j = it->header.index_size - 1;
      range_size = (it->indexes[j].offset - offset); // / sizeof(EdgeBody_t);
      assert(j >= 1);
      VertexId_t end_key = it->indexes[j-1].key;
      all_wayAnchors.emplace_back(src,
                              // VertexId_t(it->indexes[j].key),
                              end_key,
                              offset,
                              last_index_id * sizeof(Index)
                                + it->header.size * sizeof(EdgeBody_t),
                              j - last_index_id,
                              range_size,
                              it->path,
                              it->header.timeStamp,
                              true);
      assert(range_size > 0);
    }
  }
  // level=1
  for (auto it : inputs_[1]) {
    if (it->header.index_size <= 1) {
      continue;
    }
    size_t range_size = 0;
    char* indexBuf = it->GetIndex();
    // EdgeOffset_t offset = it->indexes[0].offset;
    // VertexId_t src = it->indexes[0].key;
    VertexId_t src = *(VertexId_t*)(indexBuf);
    EdgeOffset_t offset = *(EdgeOffset_t*)(indexBuf + 8);
    int j = 0;
    int last_index_id = 0;
    for (auto bd : boundaries) {
      j = it->low_bound(bd, 0, it->header.index_size-1, indexBuf);
      if (j == 0 || bd < src || j == last_index_id) {
        continue;
      }
      // assert(bd <= it->indexes[j].key);
      VertexId_t now_key = *(VertexId_t*)(indexBuf + 12*j);
      EdgeOffset_t now_offset = *(EdgeOffset_t*)(indexBuf + 12*j + 8);
      range_size = (now_offset - offset); // / sizeof(EdgeBody_t);
      assert(j >= 1);
      VertexId_t end_key = *(VertexId_t*)(indexBuf + 12*(j-1));
      all_wayAnchors.emplace_back(src,
                              // now_key,
                              end_key,
                              offset,
                              last_index_id * sizeof(Index)
                                + it->header.size * sizeof(EdgeBody_t),
                              j - last_index_id,
                              range_size,
                              it->path,
                              it->header.timeStamp,
                              false);
      assert(range_size > 0);
      offset = now_offset;
      src = now_key;
      last_index_id = j;
      if (j == it->header.index_size-1) {
        break;
      }
    }
    if (j < it->header.index_size - 1){// || last_index_id == 0) {
      j = it->header.index_size - 1;
      VertexId_t now_key = *(VertexId_t*)(indexBuf + 12*j);
      EdgeOffset_t now_offset = *(EdgeOffset_t*)(indexBuf + 12*j + 8);
      range_size = (now_offset - offset); // / sizeof(EdgeBody_t);
      assert(j >= 1);
      VertexId_t end_key = *(VertexId_t*)(indexBuf + 12*(j-1));
      all_wayAnchors.emplace_back(src,
                              // now_key,
                              end_key,
                              offset,
                              last_index_id * sizeof(Index)
                                + it->header.size * sizeof(EdgeBody_t),
                              j - last_index_id,
                              range_size,
                              it->path,
                              it->header.timeStamp,
                              false);
      assert(range_size > 0);
    }
    delete[] indexBuf;
  }

  std::sort(
      all_wayAnchors.begin(), all_wayAnchors.end(),
      [](const WayAnchor& a, const WayAnchor& b){
        return a.begin < b.begin;
      });

  // for (auto& anchor : all_wayAnchors) {
  //   anchor.print();  // debug
  // }
}

/// 閺夈儲绨禍搴℃倱娑撯偓娑擃亝鏋冩禒鍓佹畱way鎼存棁顕氶崷銊ュ瀻闁板秵妞傞敍宀冪箻鐞涘苯鎮庨獮鑸靛灇娑撯偓娑撶崄ay.
/// 鐏忓敋ays闁插矂娼伴惃鍕樋娑撶崄ay鏉╂稖顢戞径姘崇熅瑜版帒鑻熼敍灞借嫙娑撴棃娓剁憰浣解偓鍐閸掗濞囬悽銊ょ娴滄稑鍙曢崗鍗炲綁闁插繑妞傞敍灞肩箽鐠囦胶鍤庣粙瀣暔閸?
void Compaction::ProcessMultiWaysCompaction(std::vector<Way>& ways,
                                           const int level) {
  // std::cout << " in ProcessKeyValueCompaction, ways.size="
  //           << ways.size() << std::endl;
  // std::cout << "Thread ID: " << std::this_thread::get_id()
  //           << " is executing." << std::endl;

  int way_num = ways.size();
  assert(way_num > 0);
  int level_way_ptr = 0;
  std::vector<bool> way_status(way_num, true);
  int work_way = way_num;
  std::vector<EdgeRecord> edge_cache;
  edge_cache.reserve(way_num); // 濞夈劍鍓伴敍姘崇箹闁插苯顦跨痪璺ㄢ柤鐠嬪啰鏁ら敍宀勬付鐟曚礁宕熼悪顒佺€柅?

  for (int i = 0; i < way_num; i++) {
    ways[i].Init();
    edge_cache.emplace_back(ways[i].NextEdgeRecord().value());
  }

  // find min edge
  int min_way_index = level_way_ptr;
  int ptr = level_way_ptr + 1;
  while (ptr < way_num) {
    if (edge_cache[ptr] < edge_cache[min_way_index]) {
      min_way_index = ptr;
    }
    ptr++;
  }

  uint64_t temp_currentTime = __sync_fetch_and_add(&currentTime, 1);
  auto writer = SSTableWriter(fileMetaCache_, vid_to_levelIndex,
                              vid_to_mullevelIndex_,
                              vertex_futexes, vertex_rwlocks_,
                              vertex_max_level_,
                              min_level_0_fid_,
                              level, buffer_manager,
                              tablecache_mutex_,
                              version_edit_,
                              sstdata_manager_, maintenance_io_ ? &maintenance_io_->leveled[level+1] : nullptr);
  writer.Init(eFileName(temp_currentTime),
              pFileName(temp_currentTime),
              edge_cache[min_way_index].src_,
              temp_currentTime);

  for (int i = 0; i < ways.size(); i++) {
    if (ways[i].Is_input_0()) {
      writer.InsertInput0Fid(ways[i].GetFildId());
    }
  }

#ifdef DEL_EDGE_SEPARATE
  std::vector<bool> way_have_del_edge(way_num, false);
  std::vector<EidToTimeMap*> way_map(way_num, nullptr);
  for (int i = 0; i < ways.size(); i++) {
    EidToTimeMap* deleted_edge_map;
    bool have_del_edge = del_record_manager_.find_eidmap(ways[i].GetFildId(),
                                                         deleted_edge_map);
    if (have_del_edge == true) {
      // std::cout << "+fid have a map." << std::endl;
      way_have_del_edge[i] = true;
      way_map[i] = deleted_edge_map;
    } else {
      // std::cout << " no find a map." << std::endl;
    }
  }
#endif

  int debug_num = 0;
  while(work_way > 0) {
    auto& edge_record = edge_cache[min_way_index];
    // edge_record.print(); // debug

#ifdef DEL_EDGE_SEPARATE
    // Merge the deleted records of this edge, if they exist.
    edge_record.print();
    // DelRecordManage& del_record_manager;
    if (way_have_del_edge[min_way_index] == true) {
      SequenceNumber_t eid = edge_record.seq_;
      SequenceNumber_t del_time;
      if (del_record_manager_.get_time(way_map[min_way_index], eid, del_time)) {
        // std::cout << " find eid->time: " << eid << "->" << del_time << std::endl;

        // FIXME: 濞夈劍鍓版潻娆撳櫡閻╁瓨甯撮崚鐘绘珟閸欘垵鍏樼€佃壈鍤ч弻鎰昂閺屻儴顕楅崷銊︽拱閺傚洣娆㈤崣顖濐潌閸撳稄绱濋弮鐘崇《鐠囪鍩屾潻娆愭蒋鐠佹澘缍?
        //   鎼存棁顕氶崗鍫ｎ唶瑜版洩绱濋悞璺烘倵鐎瑰本鍨氶崥搴礉閺傜増鏋冩禒璺哄讲鐟欎椒绠ｉ崥搴″灩闂勩倓浜掗崣濠冪垼鐠佹壆娈戦弫鐗堝祦閿涘苯鑻熸稉鍝勫晸閸忋儳娈戦崚鐘绘珟鐠佹澘缍嶆潪顒傂?
        //   閸掔増鏌婇惃鍕値楠炲墎鏁撻幋鎰畱閺傚洣娆㈡稉顓ㄧ礉濮濄倖妞傞崣顖欎簰閸掔娀娅庣亸杈╂畱hashmap娴?
        //   娑撹桨绨￠柆鍨帳鏉╂瑩鍣烽崚鐘绘珟閸氬函绱濈€佃壈鍤х悮顐㈠従娴犳牜鍤庣粙瀣梾濞村鍩岀€瑰綊鍣烘稉铏光敄閿涘瞼鍔ч崥搴ゎ嚢閸掓壆鈹栭惃?
        //   閹碘偓娴犮儱褰叉禒銉ュ帥閸旂姳閲滈崡鐘辩秴缁楋讣绱濇穱婵婄槈娑撳秳绱扮悮顐㈠灩闂?
        del_record_manager_.del_eid_frome_eidmap(way_map[min_way_index], eid);

#ifndef REAL_DELETE
        // write edge to output file
        // 鏉╂瑩鍣烽惃鍕拱閹板繑妲搁敍灞芥躬閸樼喎顫愰幓鎺戝弳閻ㄥ嫯绔熼崜宥夋桨閹绘帒鍙嗘稉鈧弶鈥冲灩闂勩倛绔熼惃鍕唶瑜版洩绱濇潻娆愮壉鐏忓崬鎷癛ocksDB鏉╄棄濮為崚鐘绘珟鏉堝湱娈?
        // 閹垮秳缍旂猾璁虫妧閿涘奔绲鹃弰顖氬従鐎圭偛褰叉禒銉┾偓澶嬪: 1.閻╁瓨甯村〒鍛倞鐠嬪啳绻栭弶陇绔?閸楀磭婀″锝呭灩闂?; 2.缂佹瑥甯慨瀣珶edge_record
        // 閺嶅洩顔囨担宥囩枂娴?鐏忚精顢戞禍鍡礉娑旂喎褰叉禒銉ょ箽鐠囦浇顕伴崣鏍ㄦ娑撳秳绱扮拠璇插絿鐎瑰啨鈧?
        // EdgeRecord del_edge_record(edge_record.src_,
        //                            edge_record.dst_,
        //                            del_time, "", 1);
        // if(!writer.Write(del_edge_record)) { // if output file full
        //     // print_ssTable(eFileName(level+1, currentTime));
        //     temp_currentTime = __sync_fetch_and_add(&currentTime, 1);
        //     writer.Init(eFileName(temp_currentTime),
        //                 pFileName(temp_currentTime),
        //                 edge_record.src_,
        //                 temp_currentTime);
        //     bool rt = writer.Write(edge_record);
        //     assert(rt == true); // 鏉╂瑦顐奸崘娆忕箑妞ょ粯鍨氶崝鐕傜磼
        // }
        // 娑撳娼伴柅澶嬪: 2
        edge_record.marker_ = true;
#endif
      }
    }
#endif

#ifndef REAL_DELETE
    // write edge to output file
    if(!writer.Write(edge_record)) { // if output file full
#else
    if(!way_have_del_edge[min_way_index] && !writer.Write(edge_record)) { // if output file full
#endif
        temp_currentTime = __sync_fetch_and_add(&currentTime, 1);
        writer.Init(eFileName(temp_currentTime),
                    pFileName(temp_currentTime),
                    edge_record.src_,
                    temp_currentTime);
        bool rt = writer.Write(edge_record);
        assert(rt == true); // 鏉╂瑦顐奸崘娆忕箑妞ょ粯鍨氶崝鐕傜磼
    }

    auto new_edge_record_opt = ways[min_way_index].NextEdgeRecord();
    if(new_edge_record_opt == std::nullopt) {
      way_status[min_way_index] = false;
      ways[min_way_index].FreeBuffer();
      work_way--;
      if (work_way <= 0) {
        break;
      }
    } else {
      edge_cache[min_way_index] = new_edge_record_opt.value();
    }

    // find min edge
    int ptr = level_way_ptr;
    bool is_first = true;
    while (ptr < way_num) {
      if (is_first && way_status[ptr]) {
        min_way_index = ptr;
        ptr++;
        is_first = false;
        continue;
      }
      if (way_status[ptr] && edge_cache[ptr] < edge_cache[min_way_index]) {
        min_way_index = ptr;
      }
      ptr++;
    }
    assert(way_status[min_way_index] == true);
  }

  if (!writer.IsClear()) {
    writer.WriteEnd();
  }
  edge_cache.clear();
}

/// 鐏忓敋ays闁插矂娼伴惃鍕樋娑撶崄ay鏉╂稖顢戞径姘崇熅瑜版帒鑻熼敍灞借嫙娑撴棃娓剁憰浣解偓鍐閸掗濞囬悽銊ょ娴滄稑鍙曢崗鍗炲綁闁插繑妞傞敍灞肩箽鐠囦胶鍤庣粙瀣暔閸?
/// 鐏忓棙婀佹惔蹇曟畱閺傚洣娆㈡潻娑滎攽閺佸鎮婇崚鏉挎倱娑撯偓娑撶崄ay娑擃叏绱濋崙蹇撶毌瑜版帒鑻熺捄顖涙殶
/// 瑜版捇鎷＄€电evel-0娑撳窅evel-1閸氬牆鑻熼弮璁圭礉閻炲棜顔戞稉濠冩付婢堆嗙熅閺侀璐? memtable_num + 1 鐠?
void Compaction::ProcessMultiWaysCompactionOpt(const int level,
                                      std::vector<WayAnchor>& all_wayAnchors,
                                      int anchor_begin,
                                      int anchor_end) {
  // std::cout << " ProcessMultiWaysCompactionOpt" << std::endl;
  assert(level == 0); // If level >= 1, it is better to use two-way compaction
  assert(all_wayAnchors.size() > 0);
  assert(anchor_begin < anchor_end);
  std::vector<VertexId_t> end_per_way;
  std::vector<std::vector<Way>> mulways;
  // WayAnchor: [begin, end], 閺勵垰鍙忛梻顓炲隘闂?
  for (int i = anchor_begin; i < anchor_end; i++) {
    auto& anchor = all_wayAnchors[i];
    bool found = false;
    for (int way_id = 0; way_id < end_per_way.size(); way_id++) {
      if (anchor.begin > end_per_way[way_id]) {
        // anchor.print();
        end_per_way[way_id] = anchor.end;
        mulways[way_id].emplace_back(buffer_manager,
                                      anchor.index_num + 1, // +閸濄劌鍙?
                                      anchor.index_start_offset,
                                      anchor.range_size/sizeof(EdgeBody_t)+1, // +閸濄劌鍙?
                                      anchor.path, // 閼板啳妾婚崚鐘绘珟閿涘奔绮爁id閹恒劍鏌?
                                      anchor.fid,
                                      anchor.is_input_0);
        found = true;
        break;
      }
    }
    if (found == false) {
        // anchor.print();
        end_per_way.push_back(anchor.end);
        mulways.push_back(std::vector<Way>());
        mulways[mulways.size()-1].emplace_back(buffer_manager,
                                        anchor.index_num + 1, // +閸濄劌鍙?
                                        anchor.index_start_offset,
                                        anchor.range_size/sizeof(EdgeBody_t)+1, // +閸濄劌鍙?
                                        anchor.path, // 閼板啳妾婚崚鐘绘珟閿涘奔绮爁id閹恒劍鏌?
                                        anchor.fid,
                                        anchor.is_input_0);
    }
  }

  // for (auto& t_ways : mulways) {
  //   std::cout << " this is a way: " << std::endl;
  //   for (auto& t_t_ways: t_ways) {
  //     std::cout << "   fid: " << t_t_ways.GetFildId() << std::endl;
  //   }
  // }

  int way_num = mulways.size();
  assert(way_num > 0);
  assert(way_num <= getLevelMaxSize(level) + 1);
  int level_way_ptr = 0;
  std::vector<bool> way_status(way_num, true);
  std::vector<int> way_ptr(way_num, 0);
  int work_way = way_num;
  std::vector<EdgeRecord> edge_cache;
  edge_cache.reserve(way_num); // 濞夈劍鍓伴敍姘崇箹闁插苯顦跨痪璺ㄢ柤鐠嬪啰鏁ら敍宀勬付鐟曚礁宕熼悪顒佺€柅?

  for (int i = 0; i < way_num; i++) {
    mulways[i][way_ptr[i]].Init();
    edge_cache.emplace_back(mulways[i][way_ptr[i]].NextEdgeRecord().value());
    // edge_cache[i].print();
  }

  // find min edge
  int min_way_index = level_way_ptr;
  int ptr = level_way_ptr + 1;
  while (ptr < way_num) {
    if (edge_cache[ptr] < edge_cache[min_way_index]) {
      min_way_index = ptr;
    }
    ptr++;
  }

  uint64_t temp_currentTime = __sync_fetch_and_add(&currentTime, 1);
  auto writer = SSTableWriter(fileMetaCache_, vid_to_levelIndex,
                              vid_to_mullevelIndex_,
                              vertex_futexes, vertex_rwlocks_,
                              vertex_max_level_,
                              min_level_0_fid_,
                              level, buffer_manager,
                              tablecache_mutex_,
                              version_edit_,
                              sstdata_manager_, maintenance_io_ ? &maintenance_io_->leveled[level+1] : nullptr);
  writer.Init(eFileName(temp_currentTime),
              pFileName(temp_currentTime),
              edge_cache[min_way_index].src_,
              temp_currentTime);

  std::vector<std::vector<int>> level_1_index(mulways.size());

  for (int i = 0; i < mulways.size(); i++) {
    for (int j = 0; j < mulways[i].size(); ++j){
      if (mulways[i][j].Is_input_0()) {
        writer.InsertInput0Fid(mulways[i][j].GetFildId());
      } else {
        level_1_index[i].emplace_back(j);
      }
    }
  }

#ifdef DEL_EDGE_SEPARATE
  // A logical merge way can span several input files. Cache each real Way's
  // map once, so advancing way_ptr selects the correct fid without a lookup
  // per edge. Map objects remain alive for the lifetime of the store.
  std::vector<std::vector<EidToTimeMap*>> input_deletion_maps(way_num);
  for (int i = 0; i < way_num; ++i) {
    input_deletion_maps[i].resize(mulways[i].size(), nullptr);
    for (size_t j = 0; j < mulways[i].size(); ++j) {
      del_record_manager_.find_eidmap(mulways[i][j].GetFildId(),
                                    input_deletion_maps[i][j]);
    }
  }
#endif

  int debug_num = 0;
  while(work_way > 0) {
    // edge_record.print(); // debug
    uint32_t cur_vertex = edge_cache[min_way_index].src_;
    while (work_way > 0 && cur_vertex == edge_cache[min_way_index].src_ ) {
      auto& edge_record = edge_cache[min_way_index];
      #ifdef MERGE_LARGE_VERTEX
      if (!mulways[min_way_index][way_ptr[min_way_index]].Is_input_0()){
#ifdef MMAP_DIFF_SIZE_LEVEL_INDEX
        // Lightweight level-1 fid lookup for the pull/skip decision.
        int fileID = vid_to_mullevelIndex_->get_file_id_by_level(
            edge_cache[min_way_index].src_, 1);
#else
        MulLevelIndex& findex = vid_to_mullevelIndex_[edge_cache[min_way_index].src_];
        int fileID = findex.get_fileID(0);
#endif
        if (fileID == INVALID_File_ID) {
          while (edge_cache[min_way_index].src_ == cur_vertex) {
//            printf("level 1 skip: %lu %lu, %d\n", edge_cache[min_way_index].src_, edge_cache[min_way_index].dst_,
//                   min_way_index);
#ifdef MERGE_LARGE_VERTEX_DEBUG
            std::cout << "level 1 skip: "
                      << " " << edge_cache[min_way_index].src_
                      << " " << edge_cache[min_way_index].dst_
                      << " " << edge_cache[min_way_index].seq_
                      << ", " << min_way_index << std::endl;
#endif


            auto new_edge_record_opt = mulways[min_way_index][way_ptr[min_way_index]].NextEdgeRecord();
            if(new_edge_record_opt == std::nullopt) {
              mulways[min_way_index][way_ptr[min_way_index]].FreeBuffer();
              way_ptr[min_way_index]++;
              if (way_ptr[min_way_index] == mulways[min_way_index].size()) {
                way_status[min_way_index] = false;
                work_way--;
                if (work_way <= 0) {
                  break;
                }
              } else {
                mulways[min_way_index][way_ptr[min_way_index]].Init();
                edge_cache[min_way_index] =
                        mulways[min_way_index][way_ptr[min_way_index]].NextEdgeRecord()
                                .value();
              }
              break;
            } else {
              edge_cache[min_way_index] = new_edge_record_opt.value();
            }
          }
          if (work_way <= 0){
            break;
          }
          int ptr = level_way_ptr;
          bool is_first = true;
          while (ptr < way_num) {
            if (is_first && way_status[ptr]) {
              min_way_index = ptr;
              ptr++;
              is_first = false;
              continue;
            }
            if (way_status[ptr] && edge_cache[ptr] < edge_cache[min_way_index]) {
              min_way_index = ptr;
            }
            ptr++;
          }
          // edge_record still refers to the skipped way's cache slot, which
          // now holds that way's next vertex. Re-enter the loop so the new
          // minimum is re-read: writing edge_record here wrote another
          // vertex's record and dropped this one's L0 record.
          continue;
        }
      }
      #endif

#ifdef DEL_EDGE_SEPARATE
      auto* input_deletions =
          input_deletion_maps[min_way_index][way_ptr[min_way_index]];
      SequenceNumber_t delete_time = 0;
      const bool has_separate_delete = input_deletions &&
          del_record_manager_.get_time(input_deletions, edge_record.seq_, delete_time);
#ifdef REAL_DELETE
      // Preserve the legacy physical-delete mode; the default build keeps
      // records and their deletion times for historical reads instead.
      if (has_separate_delete)
        del_record_manager_.del_eid_frome_eidmap(input_deletions, edge_record.seq_);
#endif
#endif

      // write edge to output file
#ifndef REAL_DELETE
      if(!writer.Write(edge_record)) { // if output file full
#else
      if(!input_deletions && !writer.Write(edge_record)) { // legacy physical-delete mode
#endif
        temp_currentTime = __sync_fetch_and_add(&currentTime, 1);
        writer.Init(eFileName(temp_currentTime),
                    pFileName(temp_currentTime),
                    edge_record.src_,
                    temp_currentTime);
        bool rt = writer.Write(edge_record);
        assert(rt == true);
      }

#if defined(DEL_EDGE_SEPARATE) && !defined(REAL_DELETE)
      // Match whole-file compaction: retain the original sequence/marker and
      // copy the delete time only after Write succeeds, including a rollover.
      // Old fid mappings remain needed by retained checkpoint versions.
      if (has_separate_delete)
        del_record_manager_.put_fid_and_record(temp_currentTime,
                                             edge_record.seq_, delete_time);
#endif

      int curr_ptr = way_ptr[min_way_index];
      auto new_edge_record_opt = mulways[min_way_index][curr_ptr].NextEdgeRecord();
      if(new_edge_record_opt == std::nullopt) {
        mulways[min_way_index][curr_ptr].FreeBuffer();
        way_ptr[min_way_index]++;
        if (way_ptr[min_way_index] == mulways[min_way_index].size()) {
          way_status[min_way_index] = false;
          work_way--;
          if (work_way <= 0) {
            break;
          }
        } else {
          mulways[min_way_index][way_ptr[min_way_index]].Init();
          edge_cache[min_way_index] =
                  mulways[min_way_index][way_ptr[min_way_index]].NextEdgeRecord()
                          .value();
        }
      } else {
        edge_cache[min_way_index] = new_edge_record_opt.value();
      }

      // find min edge
      int ptr = level_way_ptr;
      bool is_first = true;
      while (ptr < way_num) {
        if (is_first && way_status[ptr]) {
          min_way_index = ptr;
          ptr++;
          is_first = false;
          continue;
        }
        if (way_status[ptr] && edge_cache[ptr] < edge_cache[min_way_index]) {
          min_way_index = ptr;
        }
        ptr++;
      }
      assert(way_status[min_way_index] == true);
    }
  }

  if (!writer.IsClear()) {
    writer.WriteEnd();
  }
  assert(edge_cache.size() == way_num);
  edge_cache.clear();
}

/// 1.鐏忓棙澧嶉張澶庣翻閸忋儳娈憇st鏉╂稖顢戦崚鍡楀閹存劒绔存禍娑樼毈閻ㄥ埦iece
/// 2.閺嶈宓乮ndex鏉╂稖顢戦崚鍥у閿涘奔绻氱拠浣圭槨娑撶尩iece鏉堝湱娈戦弫浼村櫤婢堆嗗毀閻╁摜鐡?
/// 3.鐏忓棙澧嶉張澶屾畱piece鏉╂稖顢戦幒鎺戠碍閿涘瞼鍔ч崥搴ㄢ偓澶嬪閸ュ搫鐣炬径褍鐨惃鍕箾缂佺捀iece閺夈儳鈥樼€规碍娓剁紒鍫㈡畱anchor閵?
/// 4.婵″倷缍嶇拋鈺傜槨娑撶寴nchor鏉╂稖顢戠拠缁樻瀮娴犳湹浜掗崣濠傛値楠炶绱?
///   鐏忓棗甯担绺瞐y閻ㄥ嫬鐔€绾偓娑撳绱濋棁鈧憰浣割杻閸旂姳绔存稉顏呮瀮娴犺泛浜哥粔濠氬櫤閿涘矁顔€濮ｅ繋閲滈弬鍥︽鐠囨槒鍤滃杈╂畱闁劌鍨庨敍灞芥倱閺冩儼顔曠純鐢ge/index
///   缁涘娈戞径褍鐨妴?
/// ToDo: 濮ｅ繋閲渨ays闁插矂娼伴悳鏉挎躬閺勵垱婀佹径姘毌娑撶尩iece鐏忚鲸婀侀崙鐘遍嚋way, 鏉╂瑥顕€佃壈鍤ф径姘崇熅瑜版帒鑻熸潏鍐╁弮閿涘奔绔存稉顏勫讲娴犮儱浠涢惃鍕喘
///       閸栨牗妲搁敍灞界殺閸氬奔绔存稉顏呮瀮娴犲墎娈戞径姘嚋way merge閹存劒绔存稉鐛乤y, 閸ョ姳璐熺€瑰啩婊戞稉鈧€规碍妞傞張澶婄碍娑撴棁绻涚紒顓犳畱閵?
void Compaction::DoSubCompactionWork(const int level) {
  std::cout << " subcompaction "
            << " max_subcompactions_=" << max_subcompactions_
            << std::endl;
  assert(level == 0);
  MaintenanceIOJob io_job(maintenance_io_ ? &maintenance_io_->leveled[level+1] : nullptr, 0);
  for (const auto& inputs : inputs_)
    for (auto* file : inputs) io_job.AddInput(file->path);

  std::vector<WayAnchor> all_wayAnchors;
  std::vector<VertexId_t> boundaries;  // the boundaries for each subcompaction
  GenSubcompactionBoundaries(all_wayAnchors, boundaries);

  int selected_level_file_num = inputs_[0].size();        // debug
  int intersect_next_level_file_num = inputs_[1].size();  // debug



  if (FLAGS_support_mulversion == false) {
    RemoveCache(level, 0, true);
    RemoveCache(level + 1, 1, true);
    RemoveFile();
  } else {
    // ToDo: 鎼存棁顕氭稉宥囨暏閸掔娀娅庨敍灞藉涧闂団偓鐟曚礁鐨ilemeta unref閸楀啿褰?
    RemoveCache(level, 0, false);
    RemoveCache(level + 1, 1, false);
  }

  // if (fileMetaCache_.size() > level + 1) {
  //   std::cout << " selected_level_file_num=" << selected_level_file_num
  //             << " intersect_next_level_file_num="
  //             << intersect_next_level_file_num
  //             << " intersect_rate=" << (intersect_next_level_file_num*1.0
  //               /(intersect_next_level_file_num
  //                 + fileMetaCache_[level+1]->size()))
  //             << std::endl;
  // }

  //---------------------------------------------------------------------------/
  // build subcompaction thread
  const size_t num_threads = boundaries.size(); // additional workers, plus this thread
  assert(max_subcompactions_ >= 1);
  assert(num_threads + 1 <= max_subcompactions_);

  // Launch a thread for each of subcompactions 1...num_threads-1
  std::vector<std::thread> thread_pool;
  thread_pool.reserve(num_threads);
  std::vector<std::vector<Way>> sub_ways(num_threads);

  bool opt = true;
  if (opt == false) {
    int cnt = 0;
    int thead_id = 0;
    for (VertexId_t bd : boundaries) {
      // std::cout << " bd:" << bd << std::endl;
      for (int i = cnt; i < all_wayAnchors.size(); i++, cnt++) {
        WayAnchor& anchor = all_wayAnchors[i];
        if (anchor.begin >= bd) {
          break;
        }
        // anchor.print(); // debug
        sub_ways[thead_id].emplace_back(buffer_manager,
                                        anchor.index_num + 1, // +閸濄劌鍙?
                                        anchor.index_start_offset,
                                        anchor.range_size/sizeof(EdgeBody_t)+1, // +閸濄劌鍙?
                                        anchor.path, // 閼板啳妾婚崚鐘绘珟閿涘奔绮爁id閹恒劍鏌?
                                        anchor.fid,
                                        anchor.is_input_0);
        // std::this_thread::sleep_for(std::chrono::seconds(1)); // debug
      }
      thread_pool.emplace_back(&Compaction::ProcessMultiWaysCompaction, this,
                              std::ref(sub_ways[thead_id++]),
                              level);
    }

    // std::this_thread::sleep_for(std::chrono::seconds(1)); // debug

    // std::cout << " bd:" << std::endl;
    for (int i = cnt; i < all_wayAnchors.size(); i++, cnt++) {
      WayAnchor& anchor = all_wayAnchors[i];
      // anchor.print(); // debug
      ways.emplace_back(buffer_manager,
                        anchor.index_num + 1, // +閸濄劌鍙?
                        anchor.index_start_offset,
                        anchor.range_size/sizeof(EdgeBody_t)+1, // +閸濄劌鍙?
                        anchor.path,
                        anchor.fid,
                        anchor.is_input_0);
    }
    // Always schedule the first subcompaction (whether or not there are also
    // others) in the current thread to be efficient with resources
    ProcessMultiWaysCompaction(ways, level);
  } else {
    int cnt = 0;
    int thead_id = 0;
    int anchor_begin = 0;
    int anchor_end = 0;
    // [begin, end)
    for (VertexId_t bd : boundaries) {
      anchor_begin = cnt;
      for (int i = cnt; i < all_wayAnchors.size(); i++, cnt++) {
        WayAnchor& anchor = all_wayAnchors[i];
        anchor_end = i;
        if (anchor.begin >= bd) {
          break;
        }
        // anchor.print(); // debug
      }
      thread_pool.emplace_back(&Compaction::ProcessMultiWaysCompactionOpt, this,
                              // std::ref(sub_ways[thead_id++]),
                              level, std::ref(all_wayAnchors),
                              anchor_begin, anchor_end);
      // std::this_thread::sleep_for(std::chrono::seconds(5)); // debug
    }

    // std::this_thread::sleep_for(std::chrono::seconds(5)); // debug

    // Always schedule the first subcompaction (whether or not there are also
    // others) in the current thread to be efficient with resources
    ProcessMultiWaysCompactionOpt(level, all_wayAnchors, cnt,
                                  all_wayAnchors.size());
  }

  // Wait for all other threads (if there are any) to finish execution
  for (auto& thread : thread_pool) {
    thread.join();
  }
  //----------------------------------------------------------------------------
  std::cout << " finish subcompacton." << std::endl;
}

/// 閹笛嗩攽閻喐顒滈惃鍕竾缂傗晞绻冪粙瀣剁礉鐏忓棗顦挎稉鐛乤y闁插矂娼伴惃鍕瀮娴犳儼绻樼悰灞芥値楠?
/// 閸忚渹缍嬮崑姘《閿?
///   1.level-0閻ㄥ嫭澧嶉張澶嬫瀮娴犲爼娓堕崥灞炬閸欏倷绗岄幒鎺戠碍閿涘苯娲滄稉鍝勭暊娴犵憖ange閺堝姘﹂崣澶涚幢
///   2.level>=1鐏炲倻娈戦弬鍥︽閸掓瑥褰ч棁鈧憰浣风箽閹镐椒绔寸捄顖ょ礉鏉╂稖顢戞潻鐐电敾閹殿偅寮块崡鍐插讲閿?
///   3.opt-1: 閸欘垯浜掓潻娑滎攽閺傚洣娆㈤崚鍥у閿涘苯褰叉禒銉ヨ嫙鐞涘矉绱濋獮璺哄櫤鐏忔垵寮稉搴℃値楠炲墎娈憇st(range閺囨潙鐨禍?;
///        ref: https://github.com/facebook/rocksdb/wiki/Leveled-Compaction
///   4.opt-2: 閸╄桨绨崶鍓ф畱鐠囶厺绠熼柅姘崇箖濡偓濞村鐦℃稉鐛乤y閻ㄥ嫰銆婇悙鐧哥礉閺夈儱濮為崗銉ュ涧閸戣櫣骞囬崷銊ょ娑撶崄ay闁插矂娼伴惃鍕厙娑擃亪銆婇悙鍦畱閹碘偓閺堝绔?
///     閸氬本妞傞崣顖欎簰閸戝繐鐨痵rc妞ゅ墎鍋ｉ惃鍕槷鏉堝啯顐奸弫鑸偓淇掗崣顖欎簰閸忓牏绮虹拋鈥茬瑓濮ｅ繗鐭鹃惃鍓唎urce閻愰€涙唉闂嗗棴绱濋崣顖濆厴閺堝鐥呴張澶婄箑鐟曚箽
///       娓氬顩? a->[b,c,d], b->e
///           b->[c], d->e
///           c->[d], e->f
///   5.opt-3: way閻ㄥ嫮鈹栭梻鏉戠安鐠囥儱褰叉禒銉ф暏娑擃亜鍞寸€涙ɑ鐫滄潻娑滎攽缁狅紕鎮?
///       - 闁灝鍘ら崡鐘垫暏鏉╁洤顦跨粚娲？閸滃瞼鈹栭梻瀵告畱闁插秴顦查悽瀹狀嚞閸滃矂鍣撮弨?
///       - index閺佹壆绮嶉惄瀛樺复瀵偓婢额亜銇囬張澶嬫爱鐠愮櫢绱濋崣顖欎簰閺佸瓨鍨歷ector閸斻劍鈧焦澧跨仦?
///   6.opt-4: 鐎甸€涚艾level>=1, 鎼存棁顕氶崡鏇犲婢跺嫮鎮婇敍灞芥皑閺勵垯绔存稉顏冪癌鐠侯垰缍婇獮? 娑撱倛鐭鹃崣顖欎簰閼板啳妾婚崢缁樺竴edge_cache閵?
///   7.opt-5: 瑜版悆nputs_[1]娑撹櫣鈹栭弮璁圭礉鎼存棁顕氶惄瀛樺复鐏忓棗鍙鹃幐顏勫煂level+1.
///       - 婵″倹鐏夐弰鐥〆vel=0, 閸掓瑤绮燾ache娑擃厾娈慽ndex閺嬪嫬缂搇evel_index
///       - 婵″倹鐏夐弰鐥〆vel>=1,閸掓瑤绮犻弬鍥︽娑擃叀顕伴崣鏉媙dex閺嬪嫬缂搇evel_index
void Compaction::ProcessCompactionWork(const int level,
                                       const int inputs_0_size,
                                       const int inputs_1_size,
                                       std::vector<EdgeRecord>& edge_cache,
                                       std::vector<Way>& ways) {

  MaintenanceIOJob io_job(maintenance_io_ ? &maintenance_io_->leveled[level+1] : nullptr, 0);
  for (const auto& way : ways) io_job.AddInput(way.GetPath());

  // std::cout << "test------------------2------------------------" << std::endl;
  // std::cout << " level=" << level << std::endl;
  if (level >= 1) {
    int max_level = fileMetaCache_.size() - 1;
    while (max_level > 0) {
      if (!fileMetaCache_[max_level]->empty()){
        break;
      }
      --max_level;
    }
    #ifdef MERGE_LARGE_VERTEX
    if (level > 1 && level == max_level - 1) {
      BottomCompactionWork(level, inputs_0_size, inputs_1_size, edge_cache, ways, &io_job);
      return;
    }
    #endif
    DoCompactionWorkTwoWay(level, inputs_0_size,
                           inputs_1_size, edge_cache, ways, &io_job);
    return;
    // level = max_level - 1
  }

  // 娑撳娼伴弰顖氼樋鐠侯垰缍婇獮?
  
  // std::cout << "test------------------4------------------------" << std::endl;
  // std::cout << "ProcessCompactionWork " << level << std::endl;
  int way_num = inputs_0_size + inputs_1_size;
  int level_way_ptr = 0;
  int next_level_way_ptr = inputs_0_size;
  std::vector<bool> way_status(way_num, true);
  int work_way = way_num;

  for (int i = 0; i < inputs_0_size; i++) {
    ways[i].Init();
    edge_cache.emplace_back(ways[i].NextEdgeRecord().value());
  }
  if (inputs_1_size > 0) {
    ways[next_level_way_ptr].Init();
    edge_cache.emplace_back(ways[next_level_way_ptr].NextEdgeRecord().value());
  }

  // find min edge
  int min_way_index = level_way_ptr;
  int ptr = level_way_ptr + 1;
  while (ptr < inputs_0_size) {
    if (edge_cache[ptr] < edge_cache[min_way_index]) {
      min_way_index = ptr;
    }
    ptr++;
  }
  if (next_level_way_ptr < way_num
      && edge_cache[next_level_way_ptr] < edge_cache[min_way_index]) {
    min_way_index = next_level_way_ptr;
  }

  auto writer = SSTableWriter(fileMetaCache_, vid_to_levelIndex,
                              vid_to_mullevelIndex_,
                              vertex_futexes, vertex_rwlocks_,
                              vertex_max_level_,
                              min_level_0_fid_,
                              level, buffer_manager,
                              tablecache_mutex_,
                              version_edit_,
                              sstdata_manager_, maintenance_io_ ? &maintenance_io_->leveled[level+1] : nullptr);
  uint64_t temp_currentTime = __sync_fetch_and_add(&currentTime, 1);
  writer.Init(eFileName(temp_currentTime),
              pFileName(temp_currentTime),
              edge_cache[min_way_index].src_,
              temp_currentTime);
  for (int i = 0; i < inputs_0_size; i++) {
    writer.InsertInput0Fid(ways[i].GetFildId());
  }

#ifdef DEL_EDGE_SEPARATE
  std::vector<bool> way_have_del_edge(way_num, false);
  std::vector<EidToTimeMap*> way_map(way_num, nullptr);
  for (int i = 0; i < ways.size(); i++) {
    EidToTimeMap* deleted_edge_map;
    bool have_del_edge = del_record_manager_.find_eidmap(ways[i].GetFildId(),
                                                         deleted_edge_map);
    if (have_del_edge == true) {
      // std::cout << "+fid have a map." << std::endl;
      way_have_del_edge[i] = true;
      way_map[i] = deleted_edge_map;
    } else {
      // std::cout << " no find a map." << std::endl;
    }
  }
#endif

  int debug_num = 0;
  while(work_way > 0) {
    VertexId_t cur_vertex = edge_cache[min_way_index].src_;
//    if (edge_cache[min_way_index].seq_ == 2209) {
//      std::cout << 2209 << std::endl;
//    }
    if (next_level_way_ptr < way_num
      && edge_cache[next_level_way_ptr].src_ == cur_vertex
#ifdef MMAP_DIFF_SIZE_LEVEL_INDEX
      && vid_to_mullevelIndex_->get_file_id_by_level(cur_vertex, 1)
             == INVALID_File_ID) {
#else
      && vid_to_mullevelIndex_[cur_vertex].get_fileID(0) == INVALID_File_ID) {
#endif
      while (edge_cache[next_level_way_ptr].src_ == cur_vertex) {
        #ifdef MERGE_LARGE_VERTEX_DEBUG
        std::cout << "PWC skip: "
                  << edge_cache[next_level_way_ptr].src_ << " "
                  << edge_cache[next_level_way_ptr].dst_ << " "
                  << edge_cache[next_level_way_ptr].seq_ << " "
                  << level + 1 << std::endl;
        #endif
        auto new_edge_record_opt = ways[next_level_way_ptr].NextEdgeRecord();
        if (edge_cache[next_level_way_ptr].seq_ == 1217) {
          std::cout << next_level_way_ptr << "\n" << ways[next_level_way_ptr].GetFildId() << std::endl;
        }
        if(new_edge_record_opt == std::nullopt) {
          way_status[next_level_way_ptr] = false;
          ways[next_level_way_ptr].FreeBuffer();
          work_way--;
          if (work_way <= 0) {
            break;
          }
//            if (min_way_index == next_level_way_ptr && next_level_way_ptr < way_num - 1) {
          next_level_way_ptr++;
          if (next_level_way_ptr < way_num) {
            ways[next_level_way_ptr].Init();
            edge_cache.emplace_back(ways[next_level_way_ptr].NextEdgeRecord().value());
          }
          break;
        } else {
          edge_cache[next_level_way_ptr] = new_edge_record_opt.value();
        }
      }
      // find min edge
      int ptr = level_way_ptr;
      bool is_first = true;
      while (ptr < inputs_0_size) {
        if (is_first && way_status[ptr]) {
          min_way_index = ptr;
          ptr++;
          is_first = false;
          continue;
        }
        if (way_status[ptr] && edge_cache[ptr] < edge_cache[min_way_index]) {
          min_way_index = ptr;
        }
        ptr++;
      }
      if (next_level_way_ptr < way_num && way_status[next_level_way_ptr]) {
        if (is_first || edge_cache[next_level_way_ptr] < edge_cache[min_way_index]) {
          min_way_index = next_level_way_ptr;
        }
      }
      continue;
    }
    while (work_way > 0 && edge_cache[min_way_index].src_ == cur_vertex){
      auto& edge_record = edge_cache[min_way_index];
#ifdef DEL_EDGE_SEPARATE
      // Merge the deleted records of this edge, if they exist.
      //   婵″倹鐏夋稉宥夋付鐟曚椒绻氶悾娆忓坊閸欒尪顔囪ぐ鏇礉閸欘垯浜掗惄瀛樺复閸掔娀娅?

      // FIXME: 閹烘帒绨弮璺虹安鐠囥儴鈧啳妾绘稉宥堝厴閻潙娼栭崚鐘绘珟閺嶅洩顔囨稉搴″灩闂勩倛绔熼惃鍕祲闁? 瑜版挷绔存稉顏呮蒋閺堝顦挎稉顏嗗閺堫剚妞傛导姘毉閻滈绗傛潻鐗堝剰閸?
      //   婢跺嫮鎮婇崝鐐寸《閿涙艾顩ч弸婊冪秼閸撳秴鍟撻惃鍕珶閺勵垯绔撮弶鈥冲灩闂勩倛顔囪ぐ鏇熸閿涘奔绻氱拠浣风瑓濞嗏€冲晸閸忋儳娈戞潏閫涚鐎规碍妲哥€瑰啫鎮楅棃銏㈡畱閿涘苯宓嗘穱婵囧瘮
      //   min_way_index娑撳秴褰夌亸杈攽娴?

      // edge_record.print();
      // DelRecordManage& del_record_manager;
      if (way_have_del_edge[min_way_index] == true) {
        SequenceNumber_t eid = edge_record.seq_;
        SequenceNumber_t del_time;
        if (del_record_manager_.get_time(way_map[min_way_index], eid, del_time)) {
          // std::cout << " find eid->time: " << eid << "->" << del_time << std::endl;

          // FIXME: 濞夈劍鍓版潻娆撳櫡閻╁瓨甯撮崚鐘绘珟閸欘垵鍏樼€佃壈鍤ч弻鎰昂閺屻儴顕楅崷銊︽拱閺傚洣娆㈤崣顖濐潌閸撳稄绱濋弮鐘崇《鐠囪鍩屾潻娆愭蒋鐠佹澘缍?
          //   鎼存棁顕氶崗鍫ｎ唶瑜版洩绱濋悞璺烘倵鐎瑰本鍨氶崥搴礉閺傜増鏋冩禒璺哄讲鐟欎椒绠ｉ崥搴″灩闂勩倓浜掗崣濠冪垼鐠佹壆娈戦弫鐗堝祦閿涘苯鑻熸稉鍝勫晸閸忋儳娈戦崚鐘绘珟鐠佹澘缍嶆潪顒傂?
          //   閸掔増鏌婇惃鍕値楠炲墎鏁撻幋鎰畱閺傚洣娆㈡稉顓ㄧ礉濮濄倖妞傞崣顖欎簰閸掔娀娅庣亸杈╂畱hashmap娴?
          //   娑撹桨绨￠柆鍨帳鏉╂瑩鍣烽崚鐘绘珟閸氬函绱濈€佃壈鍤х悮顐㈠従娴犳牜鍤庣粙瀣梾濞村鍩岀€瑰綊鍣烘稉铏光敄閿涘瞼鍔ч崥搴ゎ嚢閸掓壆鈹栭惃?
          //   閹碘偓娴犮儱褰叉禒銉ュ帥閸旂姳閲滈崡鐘辩秴缁楋讣绱濇穱婵婄槈娑撳秳绱扮悮顐㈠灩闂?
          del_record_manager_.del_eid_frome_eidmap(way_map[min_way_index], eid);

#ifndef REAL_DELETE
          // write edge to output file
          // 鏉╂瑩鍣烽惃鍕拱閹板繑妲搁敍灞芥躬閸樼喎顫愰幓鎺戝弳閻ㄥ嫯绔熼崜宥夋桨閹绘帒鍙嗘稉鈧弶鈥冲灩闂勩倛绔熼惃鍕唶瑜版洩绱濇潻娆愮壉鐏忓崬鎷癛ocksDB鏉╄棄濮為崚鐘绘珟鏉堝湱娈?
          // 閹垮秳缍旂猾璁虫妧閿涘奔绲鹃弰顖氬従鐎圭偛褰叉禒銉┾偓澶嬪: 1.閻╁瓨甯村〒鍛倞鐠嬪啳绻栭弶陇绔?閸楀磭婀″锝呭灩闂?; 2.缂佹瑥甯慨瀣珶edge_record
          // 閺嶅洩顔囨担宥囩枂娴?鐏忚精顢戞禍鍡礉娑旂喎褰叉禒銉ょ箽鐠囦浇顕伴崣鏍ㄦ娑撳秳绱扮拠璇插絿鐎瑰啨鈧?
          // EdgeRecord del_edge_record(edge_record.src_,
          //                            edge_record.dst_,
          //                            del_time, "", 1);
          // if(!writer.Write(del_edge_record)) { // if output file full
          //     // print_ssTable(eFileName(level+1, currentTime));
          //     temp_currentTime = __sync_fetch_and_add(&currentTime, 1);
          //     writer.Init(eFileName(temp_currentTime),
          //                 pFileName(temp_currentTime),
          //                 edge_record.src_,
          //                 temp_currentTime);
          //     bool rt = writer.Write(edge_record);
          //     assert(rt == true); // 鏉╂瑦顐奸崘娆忕箑妞ょ粯鍨氶崝鐕傜磼
          // }
          // 娑撳娼伴柅澶嬪: 2
          edge_record.marker_ = true;
#endif
        }
      }
#endif

      // write edge to output file
#ifndef REAL_DELETE
      if(!writer.Write(edge_record)) { // if output file full
#else
        if(!way_have_del_edge[min_way_index] && !writer.Write(edge_record)) { // if output file full
#endif
        // print_ssTable(eFileName(level+1, currentTime));
        temp_currentTime = __sync_fetch_and_add(&currentTime, 1);
        writer.Init(eFileName(temp_currentTime),
                    pFileName(temp_currentTime),
                    edge_record.src_,
                    temp_currentTime);
        bool rt = writer.Write(edge_record);
        assert(rt == true); // 鏉╂瑦顐奸崘娆忕箑妞ょ粯鍨氶崝鐕傜磼
      }
#ifdef MERGE_LARGE_VERTEX_DEBUG
      std::cout << "PWC: "
                << edge_record.src_ << " "
                << edge_record.dst_ << " "
                << edge_record.seq_ << " "
                << level + (min_way_index == next_level_way_ptr) << std::endl;
#endif
      auto new_edge_record_opt = ways[min_way_index].NextEdgeRecord();

#ifdef DEL_EDGE_SEPARATE
      if (edge_record.marker_ == true) {
        assert(new_edge_record_opt != std::nullopt);
        edge_cache[min_way_index] = new_edge_record_opt.value();
        continue; // 娣囨繃瀵旈崚鐘绘珟閺嶅洩顔囬崥搴ㄦ桨閻ㄥ嫯绔熼崪灞剧垼鐠佹澘婀稉鈧挧?
      }
#endif

      if(new_edge_record_opt == std::nullopt) {
        way_status[min_way_index] = false;
        ways[min_way_index].FreeBuffer();
        work_way--;
        if (work_way <= 0) {
          break;
        }
        if (min_way_index == next_level_way_ptr) {
          next_level_way_ptr++;
          if (next_level_way_ptr < way_num) {
            ways[next_level_way_ptr].Init();
            edge_cache.emplace_back(ways[next_level_way_ptr].NextEdgeRecord().value());
          }
        }
      } else {
        edge_cache[min_way_index] = new_edge_record_opt.value();
      }

      // find min edge
      int ptr = level_way_ptr;
      bool is_first = true;
      while (ptr < inputs_0_size) {
        if (is_first && way_status[ptr]) {
          min_way_index = ptr;
          ptr++;
          is_first = false;
          continue;
        }
        if (way_status[ptr] && edge_cache[ptr] < edge_cache[min_way_index]) {
          min_way_index = ptr;
        }
        ptr++;
      }
      if (next_level_way_ptr < way_num && way_status[next_level_way_ptr]) {
        if (is_first || edge_cache[next_level_way_ptr] < edge_cache[min_way_index]) {
          min_way_index = next_level_way_ptr;
        }
      }
      assert(way_status[min_way_index] == true);
    }
  }

//  while(work_way > 0) {
//    auto& edge_record = edge_cache[min_way_index];
//
//#ifdef DEL_EDGE_SEPARATE
//    // Merge the deleted records of this edge, if they exist.
//    //   婵″倹鐏夋稉宥夋付鐟曚椒绻氶悾娆忓坊閸欒尪顔囪ぐ鏇礉閸欘垯浜掗惄瀛樺复閸掔娀娅?
//
//    // FIXME: 閹烘帒绨弮璺虹安鐠囥儴鈧啳妾绘稉宥堝厴閻潙娼栭崚鐘绘珟閺嶅洩顔囨稉搴″灩闂勩倛绔熼惃鍕祲闁? 瑜版挷绔存稉顏呮蒋閺堝顦挎稉顏嗗閺堫剚妞傛导姘毉閻滈绗傛潻鐗堝剰閸?
//    //   婢跺嫮鎮婇崝鐐寸《閿涙艾顩ч弸婊冪秼閸撳秴鍟撻惃鍕珶閺勵垯绔撮弶鈥冲灩闂勩倛顔囪ぐ鏇熸閿涘奔绻氱拠浣风瑓濞嗏€冲晸閸忋儳娈戞潏閫涚鐎规碍妲哥€瑰啫鎮楅棃銏㈡畱閿涘苯宓嗘穱婵囧瘮
//    //   min_way_index娑撳秴褰夌亸杈攽娴?
//
//    // edge_record.print();
//    // DelRecordManage& del_record_manager;
//    if (way_have_del_edge[min_way_index] == true) {
//      SequenceNumber_t eid = edge_record.seq_;
//      SequenceNumber_t del_time;
//      if (del_record_manager_.get_time(way_map[min_way_index], eid, del_time)) {
//        // std::cout << " find eid->time: " << eid << "->" << del_time << std::endl;
//
//        EdgeRecord del_edge_record(edge_record.src_,
//                                   edge_record.dst_,
//                                   del_time, "", 1);
//        // del_edge_record.print();
//        // std::cout << " way_map[min_way_index].size="
//        //           << way_map[min_way_index]->size()
//        //           << std::endl;
//
//        // 濞夈劍鍓版潻娆撳櫡閻╁瓨甯撮崚鐘绘珟閸欘垵鍏樼€佃壈鍤ч弻鎰昂閺屻儴顕楅崷銊︽拱閺傚洣娆㈤崣顖濐潌閸撳稄绱濋弮鐘崇《鐠囪鍩屾潻娆愭蒋鐠佹澘缍?
//        del_record_manager_.del_eid_frome_eidmap(way_map[min_way_index], eid);
//#ifndef REAL_DELETE
//        // write edge to output file
//        if(!writer.Write(del_edge_record)) { // if output file full
//          // print_ssTable(eFileName(level+1, currentTime));
//          temp_currentTime = __sync_fetch_and_add(&currentTime, 1);
//          writer.Init(eFileName(temp_currentTime),
//                      pFileName(temp_currentTime),
//                      edge_record.src_,
//                      temp_currentTime);
//          bool rt = writer.Write(edge_record);
//          assert(rt == true); // 鏉╂瑦顐奸崘娆忕箑妞ょ粯鍨氶崝鐕傜磼
//        }
//#endif
//      }
//    }
//#endif
//
//    // write edge to output file
//#ifndef REAL_DELETE
//    if(!writer.Write(edge_record)) { // if output file full
//#else
//      if(!way_have_del_edge[min_way_index] && !writer.Write(edge_record)) { // if output file full
//#endif
//      // print_ssTable(eFileName(level+1, currentTime));
//      temp_currentTime = __sync_fetch_and_add(&currentTime, 1);
//      writer.Init(eFileName(temp_currentTime),
//                  pFileName(temp_currentTime),
//                  edge_record.src_,
//                  temp_currentTime);
//      bool rt = writer.Write(edge_record);
//      assert(rt == true); // 鏉╂瑦顐奸崘娆忕箑妞ょ粯鍨氶崝鐕傜磼
//    }
//
//    auto new_edge_record_opt = ways[min_way_index].NextEdgeRecord();
//
//#ifdef DEL_EDGE_SEPARATE
//    if (edge_record.marker_ == true) {
//      assert(new_edge_record_opt != std::nullopt);
//      edge_cache[min_way_index] = new_edge_record_opt.value();
//      continue; // 娣囨繃瀵旈崚鐘绘珟閺嶅洩顔囬崥搴ㄦ桨閻ㄥ嫯绔熼崪灞剧垼鐠佹澘婀稉鈧挧?
//    }
//#endif
//
//    if(new_edge_record_opt == std::nullopt) {
//      way_status[min_way_index] = false;
//      ways[min_way_index].FreeBuffer();
//      work_way--;
//      if (work_way <= 0) {
//        break;
//      }
//      if (min_way_index == next_level_way_ptr && next_level_way_ptr < way_num - 1) {
//        next_level_way_ptr++;
//        ways[next_level_way_ptr].Init();
//        edge_cache.emplace_back(ways[next_level_way_ptr].NextEdgeRecord().value());
//      }
//    } else {
//      edge_cache[min_way_index] = new_edge_record_opt.value();
//    }
//
//    // find min edge
//    int ptr = level_way_ptr;
//    bool is_first = true;
//    while (ptr < inputs_0_size) {
//      if (is_first && way_status[ptr]) {
//        min_way_index = ptr;
//        ptr++;
//        is_first = false;
//        continue;
//      }
//      if (way_status[ptr] && edge_cache[ptr] < edge_cache[min_way_index]) {
//        min_way_index = ptr;
//      }
//      ptr++;
//    }
//    if (next_level_way_ptr < way_num && way_status[next_level_way_ptr]) {
//      if (is_first || edge_cache[next_level_way_ptr] < edge_cache[min_way_index]) {
//        min_way_index = next_level_way_ptr;
//      }
//    }
//    assert(way_status[min_way_index] == true);
//  }

  if (!writer.IsClear()) {
    writer.WriteEnd();
  }
  edge_cache.clear();
  //std::cout << "---------compaction_time=" << compaction_time << std::endl;
}

/// 濮濄倕鍤遍弫棰佺矌娴犲懐鏁ゆ禍搴＄秼level>=1閺?
/// 鐏忓攨t閻ㄥ埐evel_index娴犲窅evel婢跺秴鍩楅崚鐧糴vel+1,楠炶埖绔荤粚绨俥vel.
void Compaction::UpdataLevelIndex(SSTableCache* it, const int level) {
  std::ifstream file(it->path, std::ios::binary);
  if (!file) {
      printf("Fail to open file %s\n", it->path.c_str());
      exit(-1);
  }
  // std::cout << " path=" << it->path << " level=" << level << std::endl;
  int64_t index_length = it->header.index_size;
  char *indexBuf = new char[index_length * 12];
  file.seekg(it->header.size * sizeof(lsmgraph::EdgeBody_t), std::ios::beg);

  file.read(indexBuf, index_length * 12);
  int j = 0;
  // update levelindex
  assert(level > 0);
  for(int32_t i = 0; i < index_length - 1; ++i) {
    VertexId_t key = *(uint64_t*)(indexBuf + 12*i);
    write_max(&vertex_max_level_[key], Level_t(level+2));
    if (FLAGS_support_mulversion== false) {
      int index_id = key * LEVEL_INDEX_SIZE + level - 1;
      // todo: 闂団偓鐟曚礁濮為柨?
      memcpy(&vid_to_levelIndex[index_id+1], &vid_to_levelIndex[index_id],
             sizeof(LevelIndex));
      vid_to_levelIndex[index_id].set_fileID(INVALID_File_ID);
    } else {
  #ifdef MMAP_DIFF_SIZE_LEVEL_INDEX
      // 閺堫剝宸濈亸杈ㄦЦ娣囶喗鏁艰ぐ鎾冲缁便垹绱╂稉顓☆唶瑜版洜娈憀evel_id
      vertex_rwlocks_[key].WriteLock();
      char* ptr = vid_to_mullevelIndex_->get_level_index_ptr_by_vid(key);
      int level_num = vid_to_mullevelIndex_->get_level_num_by_vid(key);
      if (level_num > 0) {
        MulLevelIndexWithDiffSize level_index
            = MulLevelIndexWithDiffSize(ptr, level_num);
        for (int i = 0; i < level_num; ++i) {
          if (level_index.get_level_id(i) == level) {
            level_index.set_level_id(i, level+1); // 鐏忓攱evel鐏炲倹鏁奸幋鎭杄vel+1鐏?
            break;
          }
        }
      }
      vertex_rwlocks_[key].WriteUnlock();
  #elif defined(MMAP_COLD_HOT_LEVEL_INDEX)
      VertexId_t array_id= 0;
      int old_level_num = 0;
      char* ptr = vid_to_mullevelIndex_->
          get_level_index_ptr_by_vid(key, old_level_num, array_id);
      if (ptr != nullptr) {
        MulLevelIndexWithDiffSize level_index 
            = MulLevelIndexWithDiffSize(ptr, old_level_num);
        for (int i = 0; i < old_level_num; ++i) {
          if (level_index.get_level_id(i) == level) {
            level_index.set_level_id(i, level+1); // 鐏忓攱evel鐏炲倹鏁奸幋鎭杄vel+1鐏?
            break;
          }
        }
      }
  #else
      vertex_rwlocks_[key].WriteLock();
      MulLevelIndex& findex = vid_to_mullevelIndex_[key];
  #ifdef MERGE_LARGE_VERTEX_DEBUG
      if (key == 97) {
       printf("adjust %d to %d\n", level, level + 1 );
       for (int i = 0; i < 4; ++i){
         printf("fid: %d, offset: %d, next offset: %d\n",
                findex.get_fileID(i),
                findex.get_offset(i),
                findex.get_next_offset(i));
       }
      }
  #endif
      findex.set_fileID(level, findex.get_fileID(level-1));
      findex.set_offset(level, findex.get_offset(level-1));
      findex.set_next_offset(level, findex.get_next_offset(level-1));
      findex.set_fileID(level-1, INVALID_File_ID);
      vertex_rwlocks_[key].WriteUnlock();
  #endif
    }
  }

  delete[] indexBuf;
  file.close();
}

/// 婵″倹鐏塱nputs_[1].size==0娑撴攳evel>0閺冭绱濋崚娆庣瑝闂団偓鐟曚礁鎮庨獮璁圭礉閻╁瓨甯寸亸鍞卬puts_[0]閸愬懐娈戦弬鍥︽閻╁瓨甯寸拫鍐╂殻娑?
/// level+1鐏炲倹鏋冩禒璺哄祮閸? 濞夈劍鍓伴棁鈧憰浣规纯閺傜櫦evel_index.
void Compaction::DirectAdjustLevel(const int level) {
  assert(level >= 1);
  assert(level + 1 < fileMetaCache_.size());
  // if (level + 1 >= fileMetaCache_.size()) {
  //   fileMetaCache_.push_back(std::vector<SSTableCache*>());
  // }
  // add inputs[0] to level+1
  for (auto it : inputs_[0]) {
    fileMetaCache_[level+1]->emplace_back(it);
    // build file levelindex
    UpdataLevelIndex(it, level); // ToDo: get index from sst file.
  }
  std::sort(fileMetaCache_[level+1]->begin(), fileMetaCache_[level+1]->end(),
    [](const SSTableCache *a, const SSTableCache *b){
      return (a->header).minKey < (b->header).minKey; // Sort minkey from small to large
  });
  // clear inputs[0] from level
  RemoveCache(level, 0, false);
}


void Compaction::PreCompaction(const int level, std::vector<Way>& ways) {
  int selected_level_file_num = inputs_[0].size();
  int intersect_next_level_file_num = inputs_[1].size();

  for (auto it : inputs_[0]) {
    ways.emplace_back(it, buffer_manager);
  }
  for (auto it : inputs_[1]) {
    ways.emplace_back(it, buffer_manager);
  }

  if (FLAGS_support_mulversion == false) {
    RemoveCache(level, 0, true);
    RemoveCache(level + 1, 1, true);
    RemoveFile();
  } else {
    // 鎼存棁顕氭稉宥囨暏閸掔娀娅庨敍灞藉涧闂団偓鐟曚礁鐨ilemeta unref閸楀啿褰?
    // std::cout << " DoSubCompactionWork --- removefile" << std::endl;
    RemoveCache(level, 0, false);
    RemoveCache(level + 1, 1, false);
  }

  // if (fileMetaCache_.size() > level + 1) {
  //   std::cout << " selected_level_file_num=" << selected_level_file_num
  //             << " intersect_next_level_file_num=" << intersect_next_level_file_num
  //             << " intersect_rate=" << (intersect_next_level_file_num*1.0 /(intersect_next_level_file_num + fileMetaCache_[level+1]->size()))
  //             << std::endl;
  // }
}

/// 鏉╂稖顢戦弲顕€鈧氨娈戦崢瀣級閿涘苯鐨nputs_[0]閸滃nputs_[1]閸愬懎顔愰弬鍥︽楠炶泛鍩宭evel鐏?
void Compaction::DoGeneralCompactionWork(const int level) {
  // Keep the selected inputs and writer/publication rules, but use the L0
  // anchor merge even with a single worker. The old general L0 merge loses
  // adjacency ranges on overlapping checkpoint files (including full reads).
  if (level == 0) {
    DoSubCompactionWork(level);
    return;
  }
  int reseve_size = inputs_[0].size() + inputs_[1].size();
  assert(reseve_size > 0);
  if(cache_max_size < reseve_size) {
      cache_max_size = reseve_size;
      ways.reserve(cache_max_size);
  }

  int inputs_0_num = inputs_[0].size();
  int inputs_1_num = inputs_[1].size();

  PreCompaction(level, ways);

  // level-0鐏忓彉绗夐崥顖氬З婢舵氨鍤庣粙瀣╃啊, 閸ョ姳璐熼崺鐑樻拱娑撳﹪鍏樻禍銈呭级閿涘奔绔村▎鈥虫皑婢剁喍绨?
  if ((!(max_subcompactions_ > 1
       && (fileMetaCache_[level]->size() > getLevelMaxSize(level)))
      || level == 0)) {
    ProcessCompactionWork(level,
                          inputs_0_num,
                          inputs_1_num,
                          edge_cache,
                          ways);
  } else {
    // 濞夈劍鍓? 鏉╂瑩鍣锋俊鍌涚亯鐟曚浇鈧啳妾籰evel_0閺冨墎娈戦幆鍛枌閿涘畺ileMetaCache_[0]閺勵垰鎯佹稊鐔兼付鐟曚礁褰夐敍?
    //       闁插秵鏌婇懢宄板絿閺勵垰鎯佹导姘箒閻楀牊婀伴崘鑼崐閿涚喐妲搁崥锕€濂栭崫宥夆偓澶嬫瀮娴犲墎娈戝锝団€橀幀褝绱?-娑撳秷鍏橀柌宥嗘煀閼惧嘲褰囬敍灞芥礈娑撳搫顦跨痪璺ㄢ柤閸氬牆鑻?
    //       闂団偓鐟曚椒绻氱拠浣圭槨娑擃亞鍤庣粙瀣╃瑝閼充粙鍣搁崣鐙呯礉鏉╂瑦鐗遍崣顖濆厴娴兼艾顕遍懛鎾櫢閸欑姰鈧?
    assert(level > 0);

    // 婢舵氨鍤庣粙瀣槱閻炲棴绱?
    // std::cout << " multi-thread compaction..." << std::endl;
    // Launch a thread for each of subcompactions 1...num_threads-1
    std::vector<std::thread> thread_pool;
    thread_pool.reserve(max_subcompactions_);

    VertexId_t all_start, all_limit;
    GetRange2(inputs_[0], inputs_[1], all_start, all_limit);
    VertexId_t first_compaction_min_key = all_start;
    // Ranges this step's tasks write. Tasks run at once and all write level + 1,
    // so an extra task must stay out of them. An overlap pick starts anywhere,
    // so a task that wraps past the last file can land inside the first task's
    // range; its output would then overlap in level + 1 and lose edges.
    std::vector<std::pair<VertexId_t, VertexId_t>> reserved{{all_start, all_limit}};

    // thread_pool.emplace_back(&Compaction::ProcessCompactionWork, this,
    //                          level,
    //                          inputs_0_num,
    //                          inputs_1_num,
    //                          std::ref(edge_cache),
    //                          std::ref(ways));

    // 闁俺绻僱evel+1鐏炲倻娈戦張鈧径褍鈧厧骞撶涵顔肩暰level鐏炲倻娈戦弫鐗堝祦閿涘苯鍟€濞喡ょ箻鐞涘苯甯囩紓?
    std::vector<std::vector<Way>> sub_ways;
    std::vector<std::vector<EdgeRecord>> sub_edge_caches;
    std::vector<int> inputs_0_num_vec;
    std::vector<int> inputs_1_num_vec;
    sub_ways.reserve(max_subcompactions_);
    sub_edge_caches.reserve(max_subcompactions_);
    inputs_0_num_vec.reserve(max_subcompactions_);
    inputs_1_num_vec.reserve(max_subcompactions_);
    int thread_id = 0;

    thread_pool.emplace_back(&Compaction::ProcessCompactionWork, this,
                             level,
                             inputs_0_num,
                             inputs_1_num,
                             std::ref(edge_cache),
                             std::ref(ways));

    // 婵″倹鐏夎ぐ鎾冲level閺傚洣娆㈤惃鍕殶闁插繋绶烽悞鎯扮Т鏉╁洣绨￠梼鍫濃偓纭风礉閸掓瑩娓剁憰浣烘埛缂侇厼甯囩紓?
    while (fileMetaCache_[level]->size() > getLevelMaxSize(level)
           && thread_id < max_subcompactions_) {
      compact_pointer_[level] = last_merge_max_key_;
      // std::cout << " last_merge_max_key_=" << last_merge_max_key_ << std::endl;

      // std::this_thread::sleep_for(std::chrono::milliseconds(1)); // debug

      inputs_[0].clear();
      inputs_[1].clear();
      merged_fids_[0].clear();
      merged_fids_[1].clear();
      bool is_reverse = false;

      {
        // 闂団偓鐟曚礁濮為柨渚婄礉閸ョ姳璐熼張澶屽殠缁嬪婀鈧琹evel+1鐏炲倸鍟撻弬鍥︽閿涘矁鈧矁绻栭崕鍧楁付鐟曚椒绮爈evel+1閼惧嘲褰囬弬鍥︽
        // TODO:鎼存棁顕氶崣顖欎簰閺囧绮忕划鎺戝閸旂娀鏀ｉ敍灞芥躬鐠嬪啰鏁ら惃鍕勾閺?
        std::lock_guard<std::mutex> lock(*tablecache_mutex_[level]);
        std::lock_guard<std::mutex> lock2(*tablecache_mutex_[level+1]);
        is_reverse = PickCompactioFile(level, false);
      }

      {
        VertexId_t all_start, all_limit;
        GetRange2(inputs_[0], inputs_[1], all_start, all_limit);
        if (is_reverse && all_limit < first_compaction_min_key) {
          std::cout << "skip the result." << std::endl;
          break;
        }
        bool taken = false;
        for (const auto& r : reserved)
          taken = taken || (all_start <= r.second && all_limit >= r.first);
        if (taken) {
          ++l1_step_stats_.parallel_range_skips;
          break;  // left for a later step
        }
        reserved.emplace_back(all_start, all_limit);
      }
      if (level == 1) {  // this path never relabels: it always merges
        ++l1_step_stats_.steps;
        l1_step_stats_.l2_input_files += inputs_[1].size();
      } else if (level == 2) {
        ++l1_step_stats_.l2_steps;
      }
      sub_ways.emplace_back(std::vector<Way>());
      sub_edge_caches.emplace_back(std::vector<EdgeRecord>());

      // ToDo: 婵″倹鐏塱nputs_[1].size==0, 閸掓瑥褰叉禒銉ㄢ偓鍐閻╁瓨甯寸粔璇插З閺傚洣娆㈤敍灞肩瑝闂団偓鐟曚礁鎮庨獮鑸垫惙娴?

      for (auto it : inputs_[0]) {
        merged_fids_[0].insert(it->header.timeStamp);
        if (FLAGS_support_mulversion == true) {
          delete_filemeta_set_.push_back(it);
        }
      }
      for (auto it : inputs_[1]) {
        merged_fids_[1].insert(it->header.timeStamp);
        if (FLAGS_support_mulversion == true) {
          delete_filemeta_set_.push_back(it);
        }
      }

      int inputs_0_num = inputs_[0].size();
      int inputs_1_num = inputs_[1].size();

      PreCompaction(level, sub_ways[thread_id]);

      inputs_0_num_vec.emplace_back(inputs_0_num);
      inputs_1_num_vec.emplace_back(inputs_1_num);

      // thread_pool.emplace_back(&Compaction::ProcessCompactionWork, this,
      //                           level,
      //                           inputs_0_num,
      //                           inputs_1_num,
      //                           std::ref(sub_edge_caches[thread_id]),
      //                           std::ref(sub_ways[thread_id]));
      thread_id++;
    }

    for (int t_id = 0; t_id < thread_id; t_id++) {
      // std::this_thread::sleep_for(std::chrono::milliseconds(500)); // debug
      thread_pool.emplace_back(&Compaction::ProcessCompactionWork, this,
                                level,
                                inputs_0_num_vec[t_id],
                                inputs_1_num_vec[t_id],
                                std::ref(sub_edge_caches[t_id]),
                                std::ref(sub_ways[t_id]));
    }

    // Wait for all other threads (if there are any) to finish execution
    for (auto& thread : thread_pool) {
      thread.join();
    }
  }
}


/// 閸欏倽鈧儽eveldb鐎圭偟骞囬敍?
///   1.閸忓牅绮爈evel鐏炲倿鈧瀚ㄩ悧鐟扮暰閻ㄥ墕st,閻掕泛鎮楅幍鎯у煂閺堫剙鐪版稉搴濈娴溿倝娉﹂惃鍕瀮娴犺绱濋懢宄扮繁閼煎啫娲縖a, b]閿涘苯鍟€娴犲窅evel+1鐏炲倽骞?
///     閸欐牔绗孾a,b]閺堝姘﹂梿鍡欐畱閺傚洣娆㈤敍宀冨箯閸欐潝evel閸滃evel+1鐏炲倷绗傞柅澶嬪閻ㄥ墕st閹碘偓鐟曞棛娲婇惃鍕瘱閸ョ⒌a', b'],鐏忔繆鐦担?
///     閻劏顕氶懠鍐ㄦ纯閸愬秵顐奸弴瀛樻煀level鐏炲倻娈戦弬鍥︽閿涘苯鐨㈢悮顐ｆ煀閼煎啫娲跨憰鍡欐磰閻ㄥ嫭鏋冩禒璺哄晙濞嗏€冲閸忋儻绱遍弴瀛樻煀鐎瑰本妲搁崥锕€寮甸崘宥嗩偧閺囧瓨鏌?
///     level+1鐏炲倸鎲块敍鐔荤箹闁插矂鈧帒缍婃稉瀣箵鐏忚鲸鐥呯€瑰奔绨￠敍?
///   2.閺嶈宓侀柅澶嬪閻ㄥ嫭鏋冩禒鑸电€铏规暏娴滃骸鎮庨獮鍓佹畱way; (todo: 婵″倹鐏塴evel+1濞屸剝婀侀弬鍥︽閿涘苯鍨惄瀛樺复娑撳些閿涘本妫ら棁鈧崥鍫濊嫙)
///   3.濞撳懐鎮奵ache娑擃叀顫﹂柅澶嬪閸氬牆鑻熼惃鍕瀮娴犺绱?
///   4.閹笛嗩攽閸氬牆鑻熼敍?
///   5.濞撳懐鎮婄壕浣烘磸娑撳﹨顫﹂柅澶嬪閸氬牆鑻熼惃鍕瀮娴犺绱?
void Compaction::BackgroundCompaction() {
    // std::cout << "DoCompactionWork..." << std::endl;
    int level=0;

    // 鐎甸€涚艾level-0闂団偓鐟曚礁鍘涢懢宄板絿curr_version閺傚洣娆?
    if (FLAGS_support_mulversion == true && level == 0) {
      l0_versionset_->VersionLock();
      fileMetaCache_[0] = l0_versionset_->GetCurrent()->GetLevel0Files();
      l0_versionset_->VersionUnLock();
    }

    if (FLAGS_support_mulversion == false && delete_fids_set_.Size() > 100) {
      printf("Note: delete_fids_set_.size()=%ld\n", delete_fids_set_.Size());
      RealRemoveFile();
    }

#ifdef WRITE_STALL_TEST
    int file_num = 0;
    for (auto it : fileMetaCache_) {
      file_num += it->size();
    }
    auto start = std::chrono::high_resolution_clock::now();
#endif


    while(true) {
        if(level >= fileMetaCache_.size()
           || fileMetaCache_[level]->size() < getLevelMaxSize(level)
           || level + 1 >= MAX_LEVEL) {
          break;
        }

        inputs_[0].clear();
        inputs_[1].clear();
        ways.clear();
        merged_fids_[0].clear();
        merged_fids_[1].clear();
        delete_filemeta_set_.clear();
        bool need_del_file = true;
        min_level_0_fid_ = 0;

        // 鐎甸€涚艾level-0闂団偓鐟曚礁鍘涢懢宄板絿curr_version閺傚洣娆?
        if (FLAGS_support_mulversion == true && level == 0) {
          l0_versionset_->VersionLock();
          fileMetaCache_[0] = l0_versionset_->GetCurrent()->GetLevel0Files();
          l0_versionset_->VersionUnLock();
        }

        {
          // 闂団偓鐟曚礁濮為柨渚婄礉閸ョ姳璐熼張澶屽殠缁嬪婀鈧琹evel+1鐏炲倸鍟撻弬鍥︽閿涘矁鈧矁绻栭崕鍧楁付鐟曚椒绮爈evel+1閼惧嘲褰囬弬鍥︽
          // TODO:鎼存棁顕氶崣顖欎簰閺囧绮忕划鎺戝閸旂娀鏀ｉ敍灞芥躬鐠嬪啰鏁ら惃鍕勾閺?
          std::lock_guard<std::mutex> lock(*tablecache_mutex_[level]);
          std::lock_guard<std::mutex> lock2(*tablecache_mutex_[level+1]);
          PickCompactioFile(level, true);
        }
        if (level_step_hook_ && !inputs_[0].empty()) {
          // The src range this step rewrites or moves into level + 1.
          VertexId_t first = 0, last = 0;
          GetRange(inputs_[0], first, last);
          if (!inputs_[1].empty()) {
            VertexId_t lo = 0, hi = 0;
            GetRange(inputs_[1], lo, hi);
            first = std::min(first, lo); last = std::max(last, hi);
          }
          level_step_hook_(level, first, last);
        }
        if (level == 1 && !inputs_[0].empty()) {
          ++l1_step_stats_.steps;
          l1_step_stats_.l2_input_files += inputs_[1].size();
          if (inputs_[1].empty()) ++l1_step_stats_.direct_moves;
        } else if (level == 2 && !inputs_[0].empty()) {
          ++l1_step_stats_.l2_steps;
          if (inputs_[1].empty()) ++l1_step_stats_.l2_direct_moves;
        }

        // std::cout << "\n\n+++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++"
        //           << " start compact..."
        //           << std::endl;

        // debug
        if (0) {
          std::cout << "\n level=" << level << std::endl;
          for (auto it : inputs_[0]) {
            std::cout << "  input_0 fid=" << it->header.timeStamp
                      << "  minkey=" << it->header.minKey
                      << "  maxkey=" << it->header.maxKey
                      << "  index_size=" << it->header.index_size
                      << "  edgenum=" << it->header.size
                      << "  ref=" << it->Getref()
                      << std::endl;
          }
          for (auto it : inputs_[1]) {
            std::cout << "  input_1 fid=" << it->header.timeStamp
                      << "  minkey=" << it->header.minKey
                      << "  maxkey=" << it->header.maxKey
                      << "  index_size=" << it->header.index_size
                      << "  edgenum=" << it->header.size
                      << "  ref=" << it->Getref()
                      << std::endl;
          }
        }

        for (auto it : inputs_[0]) {
          assert(it->Getref() > 0);
          merged_fids_[0].insert(it->header.timeStamp);
          #ifndef MULTI_LEVEL_VERSION
          if (FLAGS_support_mulversion == true && level == 0) {
            version_edit_.RemoveFile(it->header.timeStamp);
            if (min_level_0_fid_ < it->header.timeStamp) {
              min_level_0_fid_ = it->header.timeStamp;
            }
          }
          #else
          if (FLAGS_support_mulversion == true ) {
            version_edit_.RemoveFile(it->header.timeStamp);
            if ( level == 0 && min_level_0_fid_ < it->header.timeStamp) {
              min_level_0_fid_ = it->header.timeStamp;
            }
          }
          #endif
          if (FLAGS_support_mulversion == true) {
            delete_filemeta_set_.push_back(it);
            // std::cout << " add delete_fid=" << level
            //           << " fid=" << it->header.timeStamp
            //           << " ref=" << it->Getref()
            //           << std::endl;
          }
//           if (level >= 1)
//           print_ssTable(it->path); // debug
        }
        for (auto it : inputs_[1]) {
          assert(it->Getref() > 0);
          merged_fids_[1].insert(it->header.timeStamp);
          #ifdef MULTI_LEVEL_VERSION
          if (FLAGS_support_mulversion == true ) {
            version_edit_.RemoveFile(it->header.timeStamp);
          }
          #endif
          if (FLAGS_support_mulversion == true) {
            delete_filemeta_set_.push_back(it);
            // std::cout << " add delete_fid=" << level
            //           << " fid=" << it->header.timeStamp
            //           << " ref=" << it->Getref()
            //           << std::endl;
          }
        }

        if (level > 0 && inputs_[1].size() == 0) {
          // std::cout << " DirectAdjustLevel~~~~" << std::endl;
          DirectAdjustLevel(level);
          need_del_file = false;
        }
        // Level-0 compaction uses the parallel subcompaction whenever
        // max_subcompactions > 1, even with MERGE_LARGE_VERTEX defined: the
        // large-vertex pull logic lives in ProcessMultiWaysCompactionOpt (the
        // parallel merge) and in BottomCompactionWork for bottom levels, so
        // both the write-phase speedup and the read-side large-vertex layout
        // are preserved.
        else if (level == 0 && max_subcompactions_ > 1) {
          std::cout << "DoSubCompactionWork: " << level << std::endl;
          DoSubCompactionWork(level);
        }
        else {
      #ifdef MERGE_LARGE_VERTEX_DEBUG
          std::cout << "DoGeneralCompactionWork: " << level << std::endl;
      #endif
          DoGeneralCompactionWork(level);
        }

      #ifdef MULTI_LEVEL_VERSION
        if (FLAGS_support_mulversion == true ) {
      #else
        if (FLAGS_support_mulversion == true && level == 0) {
      #endif
          // update version
          Version* v = new Version(l0_versionset_);

          // l0_versionset_->VersionLock();
          // l0_versionset_->LogAndApply(version_edit_, v);
          // fileMetaCache_[0] = l0_versionset_->GetCurrent()->GetLevel0Files();
          // l0_versionset_->VersionUnLock();

          l0_versionset_->VersionLock();

          l0_versionset_->LogAndApply(version_edit_, v);
          fileMetaCache_[0] = l0_versionset_->GetCurrent()->GetLevel0Files();

          std::shared_ptr<VersionAndMemTable>
                old_vm = std::atomic_load(&sv_.version_memtable);
          std::shared_ptr<VersionAndMemTable> new_vm
              = std::make_shared<VersionAndMemTable>();
          new_vm->batch_insert_tb(old_vm->menTables);
          new_vm->batch_insert_large_tb(old_vm->largeMemTables); // 淇濈暀澶у害鐐筂emTable鍒版柊鐗堟湰閾句腑锛岄槻姝ompaction鍚庝涪澶?
          new_vm->set_vs(l0_versionset_->GetCurrent());
          std::atomic_store(&sv_.version_memtable, new_vm);

          global_version_id_.fetch_add(1, std::memory_order_acquire);

          l0_versionset_->VersionUnLock();
        }

        // 鎼存棁顕氶崷鈺無mpaction鐎瑰矉绱濈€电nput_娑擃厾娈慺iledeta鏉╂稖顢憉nref, 閸楀磭婀″锝呭灩闂?
      #ifndef MULTI_LEVEL_VERSION
        if (FLAGS_support_mulversion == true && need_del_file == true) {
          // std::cout << "\n delete compaction file:" << std::endl;
          for (auto it : delete_filemeta_set_) {
            // std::cout << " Unref: input_0, level=" << level
            //           << " fid=" << it->header.timeStamp
            //           << " ref=" << it->Getref() 
            //           << std::endl;
            it->Unref();
          }
        }
      #endif

        // std::cout << " level=" << level
        //           << " file_size=" << fileMetaCache_[level]->size()
        //           << " level+1=" << (level+1)
        //           << " file_size=" << fileMetaCache_[level+1]->size()
        //           << std::endl;
        if (fileMetaCache_[level]->size() > getLevelMaxSize(level)) {
          continue; // 娣囨繆鐦夊В蹇庣鐏炲倹鏆熼柌蹇撴値濞?
        }
        level++;
    }
#ifdef WRITE_STALL_TEST
    auto end = std::chrono::high_resolution_clock::now();
    std::chrono::duration<double, std::micro> elapsed = end - start;
    timings.emplace_back(file_num, elapsed.count());
#endif
}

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

      property->resize(length);            // 鐠嬪啯鏆ｆ潏鎾冲毉鐎涙顑佹稉鑼畱婢堆冪毈娴犮儱顔愮痪铏瀮娴犺泛鍞寸€?
      p_file.seekg(prop_pointer_);
      p_file.read(&(*property)[0], length);  // 娴犲孩鏋冩禒鏈佃厬鐠囪褰囬幐鍥х暰閺佷即鍣洪惃鍕摟缁?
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


void Compaction::ForceCompactL0() {
  // Force compact all L0 files regardless of threshold
  int max_rounds = 100;
  while (!fileMetaCache_[0]->empty() && max_rounds-- > 0) {
    // Refresh L0 file list for multi-version
    if (FLAGS_support_mulversion == true) {
      l0_versionset_->VersionLock();
      fileMetaCache_[0] = l0_versionset_->GetCurrent()->GetLevel0Files();
      l0_versionset_->VersionUnLock();
    }
    if (fileMetaCache_[0]->empty()) break;

    // Acquire compaction lock
    if (!SetState(false, true)) {
      std::this_thread::sleep_for(std::chrono::milliseconds(50));
      continue;
    }

    // Clear work state
    inputs_[0].clear();
    inputs_[1].clear();
    ways.clear();
    merged_fids_[0].clear();
    merged_fids_[1].clear();
    delete_filemeta_set_.clear();
    min_level_0_fid_ = 0;
    version_edit_.Clear();

    // Pick files from L0
    {
      std::lock_guard<std::mutex> lock(*tablecache_mutex_[0]);
      if (fileMetaCache_[0]->empty()) { SetState(true, false); break; }
      inputs_[0].push_back((*fileMetaCache_[0])[0]);
      VertexId_t smallest = (*fileMetaCache_[0])[0]->header.minKey;
      VertexId_t largest  = (*fileMetaCache_[0])[0]->header.maxKey;
      GetOverlappingInputs(0, smallest, largest, &inputs_[0]);
    }

    // Find overlapping L1 files
    if (fileMetaCache_.size() > 1) {
      SetupOtherInputs(0, false);
    }

    // Mark input files for removal
    for (auto it : inputs_[0]) {
      merged_fids_[0].insert(it->header.timeStamp);
      if (FLAGS_support_mulversion == true) {
        version_edit_.RemoveFile(it->header.timeStamp);
        if (min_level_0_fid_ < it->header.timeStamp) min_level_0_fid_ = it->header.timeStamp;
        delete_filemeta_set_.push_back(it);
      }
    }
    for (auto it : inputs_[1]) {
      merged_fids_[1].insert(it->header.timeStamp);
      if (FLAGS_support_mulversion == true) {
        version_edit_.RemoveFile(it->header.timeStamp);
        delete_filemeta_set_.push_back(it);
      }
    }

    // Run compaction (same choices as BackgroundCompaction for level 0)
    if (max_subcompactions_ > 1) {
      DoSubCompactionWork(0);
    } else {
      DoGeneralCompactionWork(0);
    }

    // Update version metadata if multi-version
    if (FLAGS_support_mulversion == true) {
      l0_versionset_->VersionLock();
      Version* v = new Version(l0_versionset_);
      l0_versionset_->LogAndApply(version_edit_, v);
      fileMetaCache_[0] = l0_versionset_->GetCurrent()->GetLevel0Files();
      std::shared_ptr<VersionAndMemTable> old_vm = std::atomic_load(&sv_.version_memtable);
      std::shared_ptr<VersionAndMemTable> new_vm = std::make_shared<VersionAndMemTable>();
      new_vm->batch_insert_tb(old_vm->menTables);
      new_vm->batch_insert_large_tb(old_vm->largeMemTables);
      new_vm->set_vs(l0_versionset_->GetCurrent());
      std::atomic_store(&sv_.version_memtable, new_vm);
      global_version_id_.fetch_add(1, std::memory_order_acquire);
      l0_versionset_->VersionUnLock();
    }

    // Unref compacted file metadata (multi-version only needs unref, not delete here)
    #ifndef MULTI_LEVEL_VERSION
    if (FLAGS_support_mulversion == true) {
      for (auto it : delete_filemeta_set_) { it->Unref(); }
    }
    #endif

    SetState(true, false);
  }
}
void Compaction::MaybeScheduleCompaction() {

#ifdef DEBUG_COST
std::chrono::steady_clock::time_point t1 = std::chrono::steady_clock::now();
#endif

  // std::cout << " \n Maybe Compact..." << std::endl;
  int curr_level_0file_num = 0;
  if (FLAGS_support_mulversion == true) {
    curr_level_0file_num =
      l0_versionset_->GetCurrent()->GetLevel0Files()->size();
  } else {
    curr_level_0file_num = fileMetaCache_[0]->size();
  }

  bool state = GetState();
  if (curr_level_0file_num >= getLevelMaxSize(0) &&
      !state && SetState(false, true)) {

    const auto compaction_started = std::chrono::steady_clock::now();

#ifdef WRITE_STALL
    bool large(false);
    int i = 1;
    while( i < fileMetaCache_.size() && ((double) fileMetaCache_[i]->size() / (double) getLevelMaxSize(i) ) > 0.8 ){
      ++i;
    }
    if (i-1 >= 2) {
      ++large_job_;
      if (large_job_ > max_job_num_){
        max_job_num_ = large_job_.load();
        printf("max job: %d\n", max_job_num_.load());
      }
      large = true;
    }
#endif

    try {
      BackgroundCompaction();
    } catch (...) {
#ifdef WRITE_STALL
      if (large) {
        --large_job_;
      }
#endif
      SetState(true, false);
      throw;
    }

    const auto compaction_finished = std::chrono::steady_clock::now();
    const auto compaction_us = std::chrono::duration_cast<
        std::chrono::microseconds>(compaction_finished - compaction_started)
                                   .count();
    completed_compaction_count_.fetch_add(1, std::memory_order_relaxed);
    completed_compaction_time_us_.fetch_add(
        static_cast<uint64_t>(compaction_us), std::memory_order_relaxed);

#ifdef WRITE_STALL
    if (large){
      --large_job_;
    }
#endif

    if (after_compaction_hook_) {
      try {
        after_compaction_hook_();
      } catch (...) {
        SetState(true, false);
        throw;
      }
    }

    SetState(true, false);
    // std::cout << "\n Finish DoCompactionWork." << std::endl;
  }

#ifdef DEBUG_COST
std::chrono::steady_clock::time_point t2 = std::chrono::steady_clock::now();
std::chrono::duration<double> time_span = std::chrono::duration_cast<std::chrono::duration<double>>(t2 - t1);
// compaction_time += time_span.count();;
write_add(&compaction_time, time_span.count());
#endif


}
void Compaction::BottomCompactionWork(const int level, const int inputs_0_size, const int inputs_1_size,
                                            std::vector<EdgeRecord> &edge_cache, std::vector<Way> &ways, MaintenanceIOJob* io_job) {
  int way_num = inputs_0_size + inputs_1_size;
  int level_way_ptr = 0;
  int next_level_way_ptr = inputs_0_size;
  int work_way = way_num;
  // std::cout << "BottomCompactionWork " << level << std::endl;

  // std::cout << "test------------------3------------------------" << std::endl;
  // std::cout << "inputs_0_size=" << inputs_0_size
  //           << " inputs_1_size=" << inputs_1_size
  //           << std::endl;

  // std::cout << "Note running here....." << std::endl;


  edge_cache.resize(2);
  if (inputs_0_size > 0) {
    ways[level_way_ptr].Init();
    edge_cache[0] = ways[level_way_ptr].NextEdgeRecord().value();
  }
  if (inputs_1_size > 0) {
    ways[next_level_way_ptr].Init();
    edge_cache[1] = ways[next_level_way_ptr].NextEdgeRecord().value();
  }

  // find min edge
  int min_edge_index = 0;
  int min_way_index = level_way_ptr;
  if (inputs_1_size > 0 && edge_cache[1] < edge_cache[0]) {
    min_edge_index = 1;
    min_way_index = next_level_way_ptr;
  }

  auto writer = SSTableWriter(fileMetaCache_, vid_to_levelIndex,
                              vid_to_mullevelIndex_,
                              vertex_futexes, vertex_rwlocks_,
                              vertex_max_level_,
                              min_level_0_fid_,
                              level, buffer_manager,
                              tablecache_mutex_,
                              version_edit_,
                              sstdata_manager_, maintenance_io_ ? &maintenance_io_->leveled[level+1] : nullptr);
  uint64_t temp_currentTime = __sync_fetch_and_add(&currentTime, 1);
  writer.Init(eFileName(temp_currentTime),
              pFileName(temp_currentTime),
              edge_cache[min_edge_index].src_,
              temp_currentTime);
  for (int i = 0; i < inputs_0_size; i++) {
    writer.InsertInput0Fid(ways[i].GetFildId());
  }

#ifdef DEL_EDGE_SEPARATE
  std::vector<bool> way_have_del_edge(way_num, false);
  std::vector<EidToTimeMap*> way_map(way_num, nullptr);
  for (int i = 0; i < ways.size(); i++) {
    EidToTimeMap* deleted_edge_map;
    bool have_del_edge = del_record_manager_.find_eidmap(ways[i].GetFildId(),
                                                         deleted_edge_map);
    if (have_del_edge == true) {
      // std::cout << "+fid have a map." << std::endl;
      way_have_del_edge[i] = true;
      way_map[i] = deleted_edge_map;
    } else {
      // std::cout << " no find a map." << std::endl;
    }
  }
#endif
  std::vector<std::pair<uint32_t, uint32_t>> src_level; // need to setting invalid after writting
  while (work_way > 0) {// one loop process the neighbors of one source
#ifdef MMAP_DIFF_SIZE_LEVEL_INDEX
    MulLevelIndex fidx; fidx.init();
    {
      int lv = vid_to_mullevelIndex_->get_level_num_by_vid(
          edge_cache[min_edge_index].src_);
      if (lv > 0) {
        MulLevelIndexWithDiffSize li(
            vid_to_mullevelIndex_->get_level_index_ptr_by_vid(
                edge_cache[min_edge_index].src_), lv);
        li.copy_to_old_index(fidx);
      }
    }
#else
    MulLevelIndex& fidx = vid_to_mullevelIndex_[edge_cache[min_edge_index].src_];
#endif
    int fileID {};
    uint32_t neighbor_num(0);
    for (int levelID = 0; levelID < 5; ++levelID) {
      fileID = fidx.get_fileID(levelID);
      if (fileID == INVALID_File_ID) {
        continue;
      }
      uint32_t offset = fidx.get_offset(levelID);
      uint32_t next_offset = fidx.get_next_offset(levelID);
      assert(next_offset >= offset);
      uint32_t adj_size = (next_offset - offset) / sizeof(EdgeBody_t);
      neighbor_num += adj_size;
    }
    VertexId_t cur_vertex = edge_cache[min_edge_index].src_;
    // A deepest-level input can hold a copy that a three-layer job already
    // moved (an L2 slice it borrowed, whose file was later moved down whole).
    // Its records are current only if this vertex's slot at that level is
    // exactly this file and range; skip them otherwise, as the upper side is
    // skipped below. Without this they would be published again. The check
    // is the one 6fad88d (chz-merge-work-1) applied to both sides.
    if (next_level_way_ptr < way_num && edge_cache[1].src_ == cur_vertex) {
      Way& deep = ways[next_level_way_ptr];
      if (fidx.get_fileID(level) != deep.GetFildId() ||
          fidx.get_offset(level) != deep.VertexBegin() ||
          fidx.get_next_offset(level) != deep.VertexEnd()) {
        while (next_level_way_ptr < way_num && edge_cache[1].src_ == cur_vertex) {
          auto next = ways[next_level_way_ptr].NextEdgeRecord();
          if (next) { edge_cache[1] = next.value(); continue; }
          ways[next_level_way_ptr].FreeBuffer();
          work_way--;
          if (++next_level_way_ptr < way_num) {
            ways[next_level_way_ptr].Init();
            edge_cache[1] = ways[next_level_way_ptr].NextEdgeRecord().value();
          }
          break;
        }
        if (work_way <= 0) {
          break;
        }
        if (level_way_ptr >= inputs_0_size) {
          min_edge_index = 1; min_way_index = next_level_way_ptr;
        } else if (next_level_way_ptr >= way_num) {
          min_edge_index = 0; min_way_index = level_way_ptr;
        } else {
          min_edge_index = edge_cache[1] < edge_cache[0] ? 1 : 0;
          min_way_index = min_edge_index ? next_level_way_ptr : level_way_ptr;
        }
        continue;
      }
    }
    if (neighbor_num < FLAGS_large_vertex) { // two way merge
      if (fidx.get_fileID(level - 1) == INVALID_File_ID) {
        while (work_way > 0 && level_way_ptr < inputs_0_size && edge_cache[0].src_ ==  cur_vertex) {
          auto new_edge_opt = ways[level_way_ptr].NextEdgeRecord();
          if (new_edge_opt == std::nullopt) {
            ways[level_way_ptr].FreeBuffer();
            work_way--;
            if (work_way <= 0) {
              break;
            }
            level_way_ptr++;
            if (level_way_ptr < inputs_0_size) {
              ways[level_way_ptr].Init();
              edge_cache[0] = ways[level_way_ptr].NextEdgeRecord().value();
            }
            break;
          } else {
            edge_cache[0] = new_edge_opt.value();
          }
        }
        if (level_way_ptr == inputs_0_size) {
          min_edge_index = 1;
          min_way_index = next_level_way_ptr;
          assert(inputs_1_size > 0);
        } else if (next_level_way_ptr == way_num) {
          min_edge_index = 0;
          min_way_index = level_way_ptr;
        } else {
          assert(inputs_1_size > 0);
          min_edge_index = 0;
          min_way_index = level_way_ptr;
          if (edge_cache[1] < edge_cache[0]) {
            min_edge_index = 1;
            min_way_index = next_level_way_ptr;
          }
        }
      }
      while (work_way > 0 && cur_vertex == edge_cache[min_edge_index].src_) {
        auto& edge_record = edge_cache[min_edge_index];
#ifdef DEL_EDGE_SEPARATE
        if (way_have_del_edge[min_way_index] == true
            && edge_record.marker_ == false) {
          SequenceNumber_t eid = edge_record.seq_;
          SequenceNumber_t del_time;
          if (del_record_manager_.get_time(way_map[min_way_index], eid, del_time)) {
            // std::cout << " find eid->time: " << eid << "->" << del_time << std::endl;

            // FIXME: 濞夈劍鍓版潻娆撳櫡閻╁瓨甯撮崚鐘绘珟閸欘垵鍏樼€佃壈鍤ч弻鎰昂閺屻儴顕楅崷銊︽拱閺傚洣娆㈤崣顖濐潌閸撳稄绱濋弮鐘崇《鐠囪鍩屾潻娆愭蒋鐠佹澘缍?
            //   鎼存棁顕氶崗鍫ｎ唶瑜版洩绱濋悞璺烘倵鐎瑰本鍨氶崥搴礉閺傜増鏋冩禒璺哄讲鐟欎椒绠ｉ崥搴″灩闂勩倓浜掗崣濠冪垼鐠佹壆娈戦弫鐗堝祦閿涘苯鑻熸稉鍝勫晸閸忋儳娈戦崚鐘绘珟鐠佹澘缍嶆潪顒傂?
            //   閸掔増鏌婇惃鍕値楠炲墎鏁撻幋鎰畱閺傚洣娆㈡稉顓ㄧ礉濮濄倖妞傞崣顖欎簰閸掔娀娅庣亸杈╂畱hashmap娴?
            //   娑撹桨绨￠柆鍨帳鏉╂瑩鍣烽崚鐘绘珟閸氬函绱濈€佃壈鍤х悮顐㈠従娴犳牜鍤庣粙瀣梾濞村鍩岀€瑰綊鍣烘稉铏光敄閿涘瞼鍔ч崥搴ゎ嚢閸掓壆鈹栭惃?
            //   閹碘偓娴犮儱褰叉禒銉ュ帥閸旂姳閲滈崡鐘辩秴缁楋讣绱濇穱婵婄槈娑撳秳绱扮悮顐㈠灩闂?
            del_record_manager_.del_eid_frome_eidmap(way_map[min_way_index], eid);
            
            // write edge to output file
            // 鏉╂瑩鍣烽惃鍕拱閹板繑妲搁敍灞芥躬閸樼喎顫愰幓鎺戝弳閻ㄥ嫯绔熼崜宥夋桨閹绘帒鍙嗘稉鈧弶鈥冲灩闂勩倛绔熼惃鍕唶瑜版洩绱濇潻娆愮壉鐏忓崬鎷癛ocksDB鏉╄棄濮為崚鐘绘珟鏉堝湱娈?
            // 閹垮秳缍旂猾璁虫妧閿涘奔绲鹃弰顖氬従鐎圭偛褰叉禒銉┾偓澶嬪: 1.閻╁瓨甯村〒鍛倞鐠嬪啳绻栭弶陇绔?閸楀磭婀″锝呭灩闂?; 2.缂佹瑥甯慨瀣珶edge_record
            // 閺嶅洩顔囨担宥囩枂娴?鐏忚精顢戞禍鍡礉娑旂喎褰叉禒銉ょ箽鐠囦浇顕伴崣鏍ㄦ娑撳秳绱扮拠璇插絿鐎瑰啨鈧?
            // EdgeRecord del_edge_record(edge_record.src_,
            //                            edge_record.dst_,
            //                            del_time, "", 1);
            // if(!writer.Write(del_edge_record)) { // if output file full
            //     // print_ssTable(eFileName(level+1, currentTime));
            //     temp_currentTime = __sync_fetch_and_add(&currentTime, 1);
            //     writer.Init(eFileName(temp_currentTime),
            //                 pFileName(temp_currentTime),
            //                 edge_record.src_,
            //                 temp_currentTime);
            //     bool rt = writer.Write(edge_record);
            //     assert(rt == true); // 鏉╂瑦顐奸崘娆忕箑妞ょ粯鍨氶崝鐕傜磼
            // }
            // 娑撳娼伴柅澶嬪: 2
            edge_record.marker_ = true;
          }
        }
#endif
      if(!writer.Write(edge_record)) { // if output file full
          temp_currentTime = __sync_fetch_and_add(&currentTime, 1);
          writer.Init(eFileName(temp_currentTime),
                      pFileName(temp_currentTime),
                      edge_record.src_,
                      temp_currentTime);
          bool rt = writer.Write(edge_record);
          assert(rt == true); // 鏉╂瑦顐奸崘娆忕箑妞ょ粯鍨氶崝鐕傜磼
        }
        #ifdef MERGE_LARGE_VERTEX_DEBUG
        std::cout << "1bottom level: "
                  << edge_record.src_
                  << " " << edge_record.dst_
                  << " " << edge_record.seq_
                  << " " << level + min_edge_index << std::endl;
        #endif
        auto new_edge_record_opt = ways[min_way_index].NextEdgeRecord();
        if(new_edge_record_opt == std::nullopt) {
          ways[min_way_index].FreeBuffer();
          work_way--;
          if (work_way <= 0) {
            break;
          }
          level_way_ptr += (min_edge_index == 0);
          next_level_way_ptr += (min_edge_index == 1);
          if (min_edge_index == 0 && level_way_ptr < inputs_0_size) {
            ways[level_way_ptr].Init();
            edge_cache[0] = ways[level_way_ptr].NextEdgeRecord().value();
          } else if (min_edge_index == 1 && next_level_way_ptr < way_num) {
            assert(inputs_1_size > 0);
            ways[next_level_way_ptr].Init();
            edge_cache[1] = ways[next_level_way_ptr].NextEdgeRecord().value();
          }
        } else {
          edge_cache[min_edge_index] = new_edge_record_opt.value();
        }

        // find min edge
        if (level_way_ptr == inputs_0_size) {
          min_edge_index = 1;
          min_way_index = next_level_way_ptr;
          assert(inputs_1_size > 0);
        } else if (next_level_way_ptr == way_num) {
          min_edge_index = 0;
          min_way_index = level_way_ptr;
        } else {
          assert(inputs_1_size > 0);
          min_edge_index = 0;
          min_way_index = level_way_ptr;
          if (edge_cache[1] < edge_cache[0]) {
            min_edge_index = 1;
            min_way_index = next_level_way_ptr;
          }
        }
      }

    } else { // multi way merge
      #ifdef MERGE_LARGE_VERTEX_DEBUG
      printf("level: %d, src: %d, neighbor: %d\n", level, cur_vertex, neighbor_num);
      #endif
      std::vector<SSTEdgeIterator> iter_set;
      std::vector<int> upper_level;
      std::vector<EdgeRecord> upper_level_edge_cache;
      iter_set.reserve(level);
      upper_level_edge_cache.reserve(level);

      int upper_min_index = -1;

#ifdef DEL_EDGE_SEPARATE
      std::vector<bool> upper_level_have_del(level, false);
      std::vector<EidToTimeMap*> upper_level_del_map(level, nullptr);
#endif

      for (int i = 0; i < level - 1; ++i) {
        uint32_t fileID = fidx.get_fileID(i);
        if (fileID == INVALID_File_ID) {
          continue;
        }
        src_level.emplace_back(cur_vertex, i);
        uint32_t offset = fidx.get_offset(i);
        uint32_t next_offset = fidx.get_next_offset(i);
        SSTDataCache* sstcache;
        try {
           sstcache = sstdata_manager_.get_data(fileID);
           if (io_job) io_job->AddRange(BorrowedSliceBytes(sstcache, offset, next_offset));
        } catch (...) {
          for(int i = 0; i < fileMetaCache_.size(); ++i) {
            int level_file_num = fileMetaCache_[i]->size();
            for(auto it = fileMetaCache_[i]->begin();
                it != fileMetaCache_[i]->end(); ++it) {
              lsmgraph::print_ssTable((*it)->path, 100000);
              std::cout << "  level=" << i
                        << " minkey=" << (*it)->header.minKey
                        << " maxkey=" << (*it)->header.maxKey
                        << " fid=" << (*it)->header.timeStamp
                        << " ref=" << (*it)->Getref()
                        << " index_num=" << (*it)->header.index_size
                        << std::endl;
            }
            std::cout << " level_id=" << i
                      << " file_num=" << fileMetaCache_[i]->size()
                      << std::endl;
          }
          std::cout << "Bottom Error" << std::endl;
          exit(-1);
        }
        iter_set.emplace_back(
                (EdgeBody_t *) (sstcache->GetEdgeData() + offset),
                sstcache->GetPropertyData(),
                (next_offset - offset) / sizeof (EdgeBody_t),
                fileID);
        if (!iter_set.back().valid()) {
          continue;
        }
        #ifdef MERGE_LARGE_VERTEX_DEBUG
        if (cur_vertex == 1) {
          fidx.print();
        }
        printf("dst: %lu, seq: %ld\n",
               iter_set.back().dst_id(),
               iter_set.back().sequence());
        #endif
        upper_level_edge_cache.emplace_back(cur_vertex,
                                            iter_set.back().dst_id(),
                                            iter_set.back().sequence(),
                                            iter_set.back().edge_slice_data(),
                                            iter_set.back().marker());
        upper_level.emplace_back(i + 1);
        #ifdef MERGE_LARGE_VERTEX_DEBUG
        printf("source: %lu, level: %d,, edge num: %zu \n", cur_vertex, i + 1, iter_set.back().size());
        #endif
#ifdef DEL_EDGE_SEPARATE
        EidToTimeMap* deleted_edge_map;
        bool have_del_edge = del_record_manager_.find_eidmap(fileID, deleted_edge_map);
        if (have_del_edge) {
          upper_level_have_del[iter_set.size() - 1] = true;
          assert(deleted_edge_map != nullptr);
          upper_level_del_map[iter_set.size() - 1] = deleted_edge_map;
        }
        if (upper_min_index < 0) {
          upper_min_index = 0;
        }else if ( upper_level_edge_cache.back() < upper_level_edge_cache[upper_min_index] ) {
          upper_min_index = upper_level_edge_cache.size() - 1;
        }
#endif
      }
      if (fidx.get_fileID(level - 1) == INVALID_File_ID) {
        while (work_way > 0 && level_way_ptr < inputs_0_size && edge_cache[0].src_ ==  cur_vertex) {
          auto new_edge_opt = ways[level_way_ptr].NextEdgeRecord();
          if (new_edge_opt == std::nullopt) {
            ways[level_way_ptr].FreeBuffer();
            work_way--;
            if (work_way <= 0) {
              break;
            }
            level_way_ptr++;
            if (level_way_ptr < inputs_0_size) {
              ways[level_way_ptr].Init();
              edge_cache[0] = ways[level_way_ptr].NextEdgeRecord().value();
            }
            break;
          } else {
            edge_cache[0] = new_edge_opt.value();
          }
        }
        if (level_way_ptr == inputs_0_size) {
          min_edge_index = 1;
          min_way_index = next_level_way_ptr;
          assert(inputs_1_size > 0);
        } else if (next_level_way_ptr == way_num) {
          min_edge_index = 0;
          min_way_index = level_way_ptr;
        } else {
          assert(inputs_1_size > 0);
          min_edge_index = 0;
          min_way_index = level_way_ptr;
          if (edge_cache[1] < edge_cache[0]) {
            min_edge_index = 1;
            min_way_index = next_level_way_ptr;
          }
        }
      }
      while (upper_min_index >= 0
      &&  upper_level_edge_cache[upper_min_index] < edge_cache[min_edge_index] ) {
        EdgeRecord &upper_record = upper_level_edge_cache[upper_min_index];
        SequenceNumber_t del_time;
        if (upper_level_have_del[upper_min_index] && del_record_manager_.get_time(upper_level_del_map[upper_min_index],
                                                                              upper_record
        .seq_, del_time)) {
          upper_record.seq_ = del_time;
          upper_record.marker_ = 1;
          del_record_manager_.del_eid_frome_eidmap(upper_level_del_map[upper_min_index], upper_record.seq_);

        }
        if (!writer.Write(upper_record)) {
//          lsmgraph::print_ssTable(eFileName(temp_currentTime), 10000);
//          std::cout << "---------------" << std::endl;
          temp_currentTime = __sync_fetch_and_add(&currentTime, 1);
          writer.Init(eFileName(temp_currentTime),
                      pFileName(temp_currentTime),
                      upper_record.src_,
                      temp_currentTime);
          bool rt = writer.Write(upper_record);
          assert(rt == true); // 鏉╂瑦顐奸崘娆忕箑妞ょ粯鍨氶崝鐕傜磼
        }
        #ifdef MERGE_LARGE_VERTEX_DEBUG
        printf("1upper level: %lu %lu %lu %d\n",
               upper_record.src_,
               upper_record.dst_,
               upper_record.seq_,
               upper_level[upper_min_index]);
        #endif
        if (iter_set[upper_min_index].valid()) {
          iter_set[upper_min_index].next();
          upper_level_edge_cache[upper_min_index] = {cur_vertex,
                                                     iter_set[upper_min_index].dst_id(),
                                                     iter_set[upper_min_index].sequence(),
                                                     iter_set[upper_min_index].edge_slice_data(),
                                                     iter_set[upper_min_index].marker()};
        }
        // select smallest edge
        upper_min_index = -1;
        for (int i = 0 ; i < upper_level_edge_cache.size(); ++i) {
          if(iter_set[i].valid()) {
            upper_min_index = i;
            break;
          }
        }
        for (int i = upper_min_index + 1; i < upper_level_edge_cache.size(); ++i) {
          if (iter_set[i].valid() && upper_level_edge_cache[i] < upper_level_edge_cache[upper_min_index] ) {
            upper_min_index = i;
          }
        }
      }


      while (work_way > 0 && cur_vertex == edge_cache[min_edge_index].src_) {
        auto edge_record = edge_cache[min_edge_index];
#ifdef DEL_EDGE_SEPARATE
        EidToTimeMap* input_deletions = way_map[min_way_index];
        if (input_deletions != nullptr && !edge_record.marker_) {
          SequenceNumber_t eid = edge_record.seq_;
          SequenceNumber_t del_time;
          if (del_record_manager_.get_time(input_deletions, eid, del_time)) {
            // std::cout << " find eid->time: " << eid << "->" << del_time << std::endl;

            // FIXME: 濞夈劍鍓版潻娆撳櫡閻╁瓨甯撮崚鐘绘珟閸欘垵鍏樼€佃壈鍤ч弻鎰昂閺屻儴顕楅崷銊︽拱閺傚洣娆㈤崣顖濐潌閸撳稄绱濋弮鐘崇《鐠囪鍩屾潻娆愭蒋鐠佹澘缍?
            //   鎼存棁顕氶崗鍫ｎ唶瑜版洩绱濋悞璺烘倵鐎瑰本鍨氶崥搴礉閺傜増鏋冩禒璺哄讲鐟欎椒绠ｉ崥搴″灩闂勩倓浜掗崣濠冪垼鐠佹壆娈戦弫鐗堝祦閿涘苯鑻熸稉鍝勫晸閸忋儳娈戦崚鐘绘珟鐠佹澘缍嶆潪顒傂?
            //   閸掔増鏌婇惃鍕値楠炲墎鏁撻幋鎰畱閺傚洣娆㈡稉顓ㄧ礉濮濄倖妞傞崣顖欎簰閸掔娀娅庣亸杈╂畱hashmap娴?
            //   娑撹桨绨￠柆鍨帳鏉╂瑩鍣烽崚鐘绘珟閸氬函绱濈€佃壈鍤х悮顐㈠従娴犳牜鍤庣粙瀣梾濞村鍩岀€瑰綊鍣烘稉铏光敄閿涘瞼鍔ч崥搴ゎ嚢閸掓壆鈹栭惃?
            //   閹碘偓娴犮儱褰叉禒銉ュ帥閸旂姳閲滈崡鐘辩秴缁楋讣绱濇穱婵婄槈娑撳秳绱扮悮顐㈠灩闂?
            del_record_manager_.del_eid_frome_eidmap(input_deletions, eid);
            // write edge to output file
            // 鏉╂瑩鍣烽惃鍕拱閹板繑妲搁敍灞芥躬閸樼喎顫愰幓鎺戝弳閻ㄥ嫯绔熼崜宥夋桨閹绘帒鍙嗘稉鈧弶鈥冲灩闂勩倛绔熼惃鍕唶瑜版洩绱濇潻娆愮壉鐏忓崬鎷癛ocksDB鏉╄棄濮為崚鐘绘珟鏉堝湱娈?
            // 閹垮秳缍旂猾璁虫妧閿涘奔绲鹃弰顖氬従鐎圭偛褰叉禒銉┾偓澶嬪: 1.閻╁瓨甯村〒鍛倞鐠嬪啳绻栭弶陇绔?閸楀磭婀″锝呭灩闂?; 2.缂佹瑥甯慨瀣珶edge_record
            // 閺嶅洩顔囨担宥囩枂娴?鐏忚精顢戞禍鍡礉娑旂喎褰叉禒銉ょ箽鐠囦浇顕伴崣鏍ㄦ娑撳秳绱扮拠璇插絿鐎瑰啨鈧?
            // EdgeRecord del_edge_record(edge_record.src_,
            //                            edge_record.dst_,
            //                            del_time, "", 1);
            // if(!writer.Write(del_edge_record)) { // if output file full
            //     // print_ssTable(eFileName(level+1, currentTime));
            //     temp_currentTime = __sync_fetch_and_add(&currentTime, 1);
            //     writer.Init(eFileName(temp_currentTime),
            //                 pFileName(temp_currentTime),
            //                 edge_record.src_,
            //                 temp_currentTime);
            //     bool rt = writer.Write(edge_record);
            //     assert(rt == true); // 鏉╂瑦顐奸崘娆忕箑妞ょ粯鍨氶崝鐕傜磼
            // }
            // 娑撳娼伴柅澶嬪: 2
            edge_record.marker_ = true;
          }
        }
#endif
        if(!writer.Write(edge_record)) { // if output file full
//          lsmgraph::print_ssTable(eFileName(temp_currentTime), 10000);
//          std::cout << "---------------" << std::endl;
          temp_currentTime = __sync_fetch_and_add(&currentTime, 1);
          writer.Init(eFileName(temp_currentTime),
                      pFileName(temp_currentTime),
                      edge_record.src_,
                      temp_currentTime);
          bool rt = writer.Write(edge_record);
          assert(rt == true); // 鏉╂瑦顐奸崘娆忕箑妞ょ粯鍨氶崝鐕傜磼
        }
        #ifdef MERGE_LARGE_VERTEX_DEBUG
        std::cout << "2bottom level: "
                  << edge_record.src_
                  << " " << edge_record.dst_
                  << " " << edge_record.seq_
                  << " " << level + min_edge_index << std::endl;
        #endif
        auto new_edge_record_opt = ways[min_way_index].NextEdgeRecord();
        if(new_edge_record_opt == std::nullopt) {
          ways[min_way_index].FreeBuffer();
          work_way--;
          if (work_way <= 0) {
            break;
          }
          level_way_ptr += (min_edge_index == 0);
          next_level_way_ptr += (min_edge_index == 1);
          if (min_edge_index == 0 && level_way_ptr < inputs_0_size) {
            ways[level_way_ptr].Init();
            edge_cache[0] = ways[level_way_ptr].NextEdgeRecord().value();
          } else if (min_edge_index == 1 && next_level_way_ptr < way_num) {
            assert(inputs_1_size > 0);
            ways[next_level_way_ptr].Init();
            edge_cache[1] = ways[next_level_way_ptr].NextEdgeRecord().value();
          }
        } else {
          edge_cache[min_edge_index] = new_edge_record_opt.value();
        }
//        printf("bottom level: %lu\n",  edge_record.seq_);

        // find min edge
        if (level_way_ptr == inputs_0_size) {
          min_edge_index = 1;
          min_way_index = next_level_way_ptr;
          assert(inputs_1_size > 0);
        } else if (next_level_way_ptr == way_num) {
          min_edge_index = 0;
          min_way_index = level_way_ptr;
        } else {
          assert(inputs_1_size > 0);
          min_edge_index = 0;
          min_way_index = level_way_ptr;
          if (edge_cache[1] < edge_cache[0]) {
            min_edge_index = 1;
            min_way_index = next_level_way_ptr;
          }
        }
        while (upper_min_index >= 0
               &&  upper_level_edge_cache[upper_min_index] < edge_cache[min_edge_index] ) {
          EdgeRecord &upper_record = upper_level_edge_cache[upper_min_index];
          SequenceNumber_t del_time;
          if (upper_level_have_del[upper_min_index] && del_record_manager_.get_time(upper_level_del_map[upper_min_index],
                                                                       upper_record.seq_, del_time)) {
            upper_record.seq_ = del_time;
            upper_record.marker_ = 1;
            del_record_manager_.del_eid_frome_eidmap(upper_level_del_map[upper_min_index], upper_record.seq_);

          }
          if (!writer.Write(upper_record)) {
//            lsmgraph::print_ssTable(eFileName(temp_currentTime), 10000);
//            std::cout << "---------------" << std::endl;
            temp_currentTime = __sync_fetch_and_add(&currentTime, 1);
            writer.Init(eFileName(temp_currentTime),
                        pFileName(temp_currentTime),
                        upper_record.src_,
                        temp_currentTime);
            bool rt = writer.Write(upper_record);
            assert(rt == true); // 鏉╂瑦顐奸崘娆忕箑妞ょ粯鍨氶崝鐕傜磼
          }
          #ifdef MERGE_LARGE_VERTEX_DEBUG
          printf("2upper level: %lu %lu %lu %d\n",
                 upper_record.src_,
                 upper_record.dst_,
                 upper_record.seq_,
                 upper_level[upper_min_index]);
//          printf("2cur level: %lu %lu %lu\n",
//                 edge_cache[min_edge_index].src_,
//                 edge_cache[min_edge_index].dst_,
//                 edge_cache[min_edge_index].seq_);
          #endif
          if (iter_set[upper_min_index].valid()) {
            iter_set[upper_min_index].next();
            upper_level_edge_cache[upper_min_index] = {cur_vertex,
                                                       iter_set[upper_min_index].dst_id(),
                                                       iter_set[upper_min_index].sequence(),
                                                       iter_set[upper_min_index].edge_slice_data(),
                                                       iter_set[upper_min_index].marker()};
          }
          // select smallest edge
          upper_min_index = -1;
          int second_min = 0;
          for (int i = 0; i < upper_level_edge_cache.size(); ++i) {
            if (iter_set[i].valid()) {
              upper_min_index = i;
              second_min = i;
              break;
            }
          }
          for (int i = upper_min_index + 1; i < upper_level_edge_cache.size(); ++i) {
            if (iter_set[i].valid()
            && upper_level_edge_cache[i] < upper_level_edge_cache[upper_min_index]) {
              second_min = upper_min_index;
              upper_min_index = i;
            }
          }
          #ifdef MERGE_LARGE_VERTEX_DEBUG
//          printf("2second min: %lu %lu %lu\n",
//                 upper_level_edge_cache[second_min].src_,
//                 upper_level_edge_cache[second_min].dst_,
//                 upper_level_edge_cache[second_min].seq_);
          #endif
        }
      }

      while (upper_min_index >= 0) {
        EdgeRecord &upper_record = upper_level_edge_cache[upper_min_index];
        SequenceNumber_t del_time;
        if (upper_level_have_del[upper_min_index] && del_record_manager_.get_time(upper_level_del_map[upper_min_index],
                                                                                  upper_record
                                                                                          .seq_, del_time)) {
          upper_record.seq_ = del_time;
          upper_record.marker_ = 1;
          del_record_manager_.del_eid_frome_eidmap(upper_level_del_map[upper_min_index], upper_record.seq_);

        }
        if (!writer.Write(upper_record)) {
//          lsmgraph::print_ssTable(eFileName(temp_currentTime), 10000);
//          std::cout << "---------------" << std::endl;
          temp_currentTime = __sync_fetch_and_add(&currentTime, 1);
          writer.Init(eFileName(temp_currentTime),
                      pFileName(temp_currentTime),
                      upper_record.src_,
                      temp_currentTime);
          bool rt = writer.Write(upper_record);
          assert(rt == true); // 鏉╂瑦顐奸崘娆忕箑妞ょ粯鍨氶崝鐕傜磼
        }
        #ifdef MERGE_LARGE_VERTEX_DEBUG
        printf("3upper level: %lu %lu %lu %d\n",
               upper_record.src_,
               upper_record.dst_,
               upper_record.seq_,
               upper_level[upper_min_index]);
        #endif
        if (iter_set[upper_min_index].valid()) {
          iter_set[upper_min_index].next();
          upper_level_edge_cache[upper_min_index] = {cur_vertex,
                                                     iter_set[upper_min_index].dst_id(),
                                                     iter_set[upper_min_index].sequence(),
                                                     iter_set[upper_min_index].edge_slice_data(),
                                                     iter_set[upper_min_index].marker()};
        }
        // select smallest edge
        upper_min_index = -1;
        for(int i = 0; i < upper_level_edge_cache.size(); ++i) {
          if(iter_set[i].valid()) {
            upper_min_index = i;
            break;
          }
        }
        for (int i = upper_min_index + 1; i < upper_level_edge_cache.size(); ++i) {
          if (iter_set[i].valid() && upper_level_edge_cache[upper_min_index] < edge_cache[min_edge_index] ) {
            upper_min_index = i;
          }
        }
      }


//      for (int i = 0; i < level - 1; ++i) {
//        uint32_t fileID = findex.get_fileID(i);
//        if (fileID == INVALID_File_ID) {
//          continue;
//        }
////        uint32_t offset = findex.get_offset(i);
////        findex.set_next_offset(i, offset);
//        findex.set_fileID(i, INVALID_File_ID);
//        printf("invalid file: %d\n", fileID);
//      }
    }
  }
  if (!writer.IsClear()) {
    writer.WriteEnd();
  }
  edge_cache.clear();

  for (int i = 0; i < src_level.size(); ++i) {
    auto [src, invalid_level] = src_level[i];
    vertex_rwlocks_[src].WriteLock();
#ifdef MMAP_DIFF_SIZE_LEVEL_INDEX
    {
      int lv = vid_to_mullevelIndex_->get_level_num_by_vid(src);
      if (lv > 0) {
        MulLevelIndexWithDiffSize li(
            vid_to_mullevelIndex_->get_level_index_ptr_by_vid(src), lv);
        // invalid_level is a materialized position (0-based); with
        // copy_to_old_index placing entries by level_id, position i maps to
        // level i+1. Clear the variable-size slot whose level_id matches
        // (the slot index is NOT the level, so position-based set_fileID
        // would clear the wrong entry).
        for (int s = 0; s < lv; s++) {
          if (li.get_level_id(s) == (uint32_t)(invalid_level + 1)) {
            li.set_fileID(s, INVALID_File_ID);
            break;
          }
        }
      }
    }
#else
    MulLevelIndex& fidx  = vid_to_mullevelIndex_[src];

//    assert(fidx.get_fileID(invalid_level) != INVALID_File_ID);
    if (fidx.get_fileID(invalid_level) != INVALID_File_ID) {
//      std::cout << "file has been setted invalid" << std::endl;
    }

    #ifdef MERGE_LARGE_VERTEX_DEBUG
    printf("invalid file: %u, level: %u, src: %u, offset: %u, next offset: %u\n", fidx.get_fileID(invalid_level),
           invalid_level,
           src,
           fidx.get_offset(invalid_level),
           fidx.get_next_offset(invalid_level));
    for (int i = 0; i < 4; ++i){
      printf("fid: %d, offset: %d, next offset: %d\n",
             fidx.get_fileID(i),
             fidx.get_offset(i),
             fidx.get_next_offset(i));
    }
    #endif
    fidx.set_fileID(invalid_level, INVALID_File_ID);
#endif
    vertex_rwlocks_[src].WriteUnlock();
  }

}

} // lsmgraph namespace
