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

#ifndef TYPES_H_
#define TYPES_H_

#include <stdint.h>
#include <array>
#include <limits>
#include <shared_mutex>
// #include "include/slice.h"
#include "util/lock.h"

#define DEL_EDGE_SEPARATE  // use delete edge hashmap
// #define REAL_DELETE // 在compaction时直接删除该�?//#define OPT_MERGE_MULTI_LEVEL  // merge multi-level for small degree vertex
#define MERGE_LARGE_VERTEX    // merge large vertex on last level by pull pre-level


namespace lsmgraph
{

    using VertexId_t = uint64_t;                      // vertex id
    using SequenceNumber_t = int64_t;                 // timestamp 
    using VertexProperty_t = std::array<char, 8>;    // vertex property
    // using VertexProperty_t = std::string;             // vertex property
    using VertexOffset_t = uint32_t;                  // vertex address offset_

    using EdgeOffset_t = uint32_t;                    // edge address offset_
    using Marker_t = bool;                            // marker bit

    // using EdgeProperty_t = std::string_view;          // edge property
    using EdgeProperty_t = std::string;               // edge property
    using EdgePropertyOffset_t = uint32_t;            // edge property address offset_

    // Iterator-local projection: dst/seq/marker and visibility stay unchanged.
    // Topology reads do not expose or materialize property payloads.
    enum class SSTReadPattern { kDefault, kScan };
    enum class EdgeProjection { kFull, kTopologyOnly };

    struct BucketDstRange {
        VertexId_t begin = 0;
        VertexId_t end = std::numeric_limits<VertexId_t>::max();  // exclusive, reserved sentinel
        bool contains(VertexId_t dst) const { return begin <= dst && dst < end; }
    };

    struct EdgePrefetchStats {
        uint64_t vertices = 0;  // frontier sources with a matching fragment
        uint64_t ranges = 0;    // page ranges requested
        uint64_t bytes = 0;     // page-aligned bytes, including merged gaps
    };

    struct ScanPrefetchStats {
        uint64_t windows = 0;
        uint64_t ranges = 0;
        uint64_t bytes = 0;
        uint64_t errors = 0;
        uint64_t retired_files = 0;
        uint64_t limited_windows = 0;
    };

    using FileId_t = uint32_t;

    using RWLock_t = CASRWLock;

    using Level_t = int8_t;

    constexpr static uintptr_t NULLPOINTER = 0;

    enum Status : unsigned char {
        kOk = 0,
        kDelete = 1,
        kNotFound = 2
    };

    const VertexId_t INVALID_VERTEX_ID = ((VertexId_t)UINT16_MAX << 32) + UINT32_MAX;
    const FileId_t INVALID_File_ID = std::numeric_limits<FileId_t>::max() >> 1;
    const SequenceNumber_t MAX_SEQ_ID = 
            // std::numeric_limits<SequenceNumber_t>::max();
            ((VertexId_t)UINT16_MAX << 32) + UINT32_MAX;

} // namespace lsmgraph


#endif  // TYPES_H_
