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

#ifndef CONFIG_H_
#define CONFIG_H_

#include "core/DataStructs.h"
#include <gflags/gflags.h>

#define USE_DIRECTEDIO   // in query

// #define WRITE_STALL       // to reduce write stall
// #define WRITE_STALL_TEST  // test reduce write stall

namespace lsmgraph
{
    #define MAX_TABLE_SIZE (64*(1<<20)/1) //(10280 + 24 * 7) //32*(1<<20)  // 2M
    // Bloom filters have been removed. This virtual reserve keeps the
    // memtable/efile capacity and the compaction file-full threshold identical
    // to the previous bloom-enabled layout (max_edge_num ~3990003), so removing
    // the on-disk filter region does not silently grow capacity, change flush
    // timing, or re-expose the write-path overflow seen in the work18 bloom-off
    // experiment.
    #define SST_CAPACITY_RESERVE (26150110/8)
    const int HEADER_SIZE = sizeof(Header);

    /************************** compaction config *****************************/
    // set th level num and efile size for each level.
    const size_t BODY_BUFFER_SIZE = (4*(1<<20) / sizeof(EdgeBody_t)); //1024000;
    const size_t PROPERTY_BUFFER_SIZE = (4*(1<<20)); // 约定: buffer容量必须大于单条边属性！！！
    const size_t MAX_EFILE_SiZE = 64*(1<<20)/1; /// 64*(1<<20); // xMB  // debug: (10280 + 24 * 7)
    const int MAX_INDEX_NUM = (MAX_TABLE_SIZE - HEADER_SIZE - SST_CAPACITY_RESERVE) / sizeof(EdgeBody_t) + 1; //哨兵; //assumption: an efile has less than 4096 indexes // 注意！！！！！！MAX_TABLE_SIZE这个值会导致浪费！！！！！
    const int LEVEL_FILE_RATIO = 10; // default 10
    
    static int BINARY_THRESHOLD_FIND_EDGE = 20; // find_edge_from_file_with_cache

    // count time
    // static double query_time_mem = 0;
    // static double query_time_file = 0;
    // static double query_time_find_index = 0;
    // static double query_time_find_edge = 0;
    // static double query_time_find_property = 0;
    // static double find_all_iterator = 0;
    // static double compaction_time = 0;
    // static double get_curr_version_time = 0;
    // static double iterate_memtable = 0; // level-0 find
    // static double iterate_level_0 = 0; // level-0 find
    // static double iterate_level_1 = 0; // level-0 find
    // static double iterate_find_first = 0; // level-0 find
    // static double put_memtable_time_per = -1; // insert to memtable time of each time
    // static double put_memtable_time_sum = 0; // insert to memtable time

    extern double query_time_mem;
    extern double query_time_file;
    extern double query_time_find_index;
    extern double query_time_find_edge;
    extern double query_time_find_property;
    extern double find_all_iterator;
    extern double compaction_time;
    extern double get_curr_version_time;
    extern double iterate_memtable; // level-0 find
    extern double iterate_level_0; // level-0 find
    extern double iterate_level_1; // level-0 find
    extern double iterate_find_first; // level-0 find
    extern double iterate_check_entry_valid; // check_entry_valid
    extern double put_memtable_time_per; // insert to memtable time of each time
    extern double put_memtable_time_sum; // insert to memtable time
} // namespace lsmgraph


#endif  // CONFIG_H_
