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
#include <tbb/concurrent_hash_map.h>
#include <cassert>
#include <iostream>
#include <mutex>
#include "core/types.h"
#include "core/cache/fid_table.h"

namespace lsmgraph {

using EidToTimeMap = tbb::concurrent_hash_map<SequenceNumber_t, 
                                              SequenceNumber_t>;

// find_eidmap runs for every SST input of every get_edges call, almost
// always on a file without deletes. The fid -> map index is a lock-free table
// (two loads, no shared writes); only creating a file's map takes mutex_.
// Maps live until destruction, so returned pointers never dangle.
class DelRecordManage {
private:
  FidTable<EidToTimeMap> fidMap;
  std::mutex mutex_;

public:
  DelRecordManage() {

  }

  ~DelRecordManage() {
    fidMap.for_each([](FileId_t, EidToTimeMap* mp) { delete mp; });
  }

  size_t size() {
    std::lock_guard<std::mutex> lock(mutex_);
    return fidMap.size();
  }

  void put_fid_and_record(FileId_t fid, SequenceNumber_t eid, 
                          SequenceNumber_t time) {
      EidToTimeMap* mp = fidMap.get(fid);
      if (mp == nullptr) {
          std::lock_guard<std::mutex> lock(mutex_);
          mp = fidMap.get(fid);
          if (mp == nullptr) {
              mp = new EidToTimeMap();
              fidMap.exchange(fid, mp);
          }
      }
      // Insert record into the EidToTimeMap
      mp->insert(std::make_pair(eid, time));
  }

  bool find_eidmap(FileId_t fid, EidToTimeMap* &mp) {
    EidToTimeMap* found = fidMap.get(fid);
    if (found == nullptr || found->size() == 0) {
      return false;
    }
    mp = found;
    return true;
  }

  bool get_time(EidToTimeMap* mp, SequenceNumber_t eid, 
                SequenceNumber_t& time) {
    assert(mp != nullptr);
    EidToTimeMap::const_accessor ca;
    if(!mp->find(ca, eid)) {
      return false;
    }
    time = ca->second;
    return true;
  }

  void del_eid_frome_eidmap(EidToTimeMap* mp, SequenceNumber_t eid) {
    assert(mp != nullptr);
    mp->erase(eid);
  }

  void clean() {
    // fid: {eid: time}
    // std::vector<FileId_t> keysToDelete;
    // for (auto it = fidMap.begin(); it != fidMap.end(); ++it) {
    //     FidToRecordMap::const_accessor ca;
    //     if (fidMap.find(ca, it->first)) {
    //         if (ca->second->size() == 0) {
    //             keysToDelete.push_back(it->first);
    //         }
    //     }
    // }
    // for (const auto& key : keysToDelete) {
    //   FidToRecordMap::accessor a;
    //   if (fidMap.find(a, key)) {
    //       delete a->second; // Free the dynamically allocated memory
    //       fidMap.erase(a); // Then erase the key from the map
    //   }
    // }
  }

  void prinf() {
    size_t fild_size = 0;
    size_t eid_size = 0;
    std::lock_guard<std::mutex> lock(mutex_);
    fidMap.for_each([&](FileId_t, EidToTimeMap* mp) {
      fild_size++;
      eid_size += mp->size();
    });
    std::cout << "fild_size=" << fild_size
              << " eid_size=" << eid_size
              << std::endl;
  }

};

} // end lsmgraph