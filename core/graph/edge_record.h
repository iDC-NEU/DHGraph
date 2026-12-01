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

#include "core/SSTEdgeIterator.h"

namespace lsmgraph {

struct EdgeRecord {
    VertexId_t src_;
    VertexId_t dst_;
    SequenceNumber_t seq_;
    Slice prop_;
    Marker_t marker_;

    EdgeRecord() {}

    EdgeRecord(VertexId_t src, VertexId_t dst, SequenceNumber_t seq,
               Slice prop, Marker_t marker)
               : src_(src), dst_(dst), seq_(seq), prop_(prop), marker_(marker){}

    EdgeRecord(VertexId_t src, const EdgeBody_t &edge_body, const Slice &prop)
               : src_(src), 
                 dst_(edge_body.get_dst()), 
                 seq_(edge_body.get_seq()),
                 marker_(edge_body.get_marker()), prop_(prop){}

    void SetValue(VertexId_t src, VertexId_t dst, SequenceNumber_t seq,
                  Slice prop, Marker_t marker) {
      src_ = src;
      dst_ = dst;
      seq_ = seq;
      prop_ = prop;
      marker_ = marker;
    }

    bool operator<(const EdgeRecord& rhs) const {
        if (src_ < rhs.src_) {
            return true;
        } else if (src_ == rhs.src_) {
            if (dst_ < rhs.dst_) {
                return true;
            } else if (dst_ == rhs.dst_) {
                return seq_ > rhs.seq_; // The newer the time, the higher the front.
            }
        }
        return false;
    }

    bool operator>(const SSTEdgeIterator& rhs) const {
        if (dst_ > rhs.dst_id()) {
            return true;
        } else if (dst_ == rhs.dst_id()) {
            return seq_ < rhs.sequence(); // The newer the time, the higher the front.
        }
        return false;
    }
    // debug
    void print(std::string label = "") const {
      if (label != "")
        printf("print edge information (%s):\n", label.c_str());
        std::cout << "  src_: " << src_ 
                  << "  dst_: " << dst_ 
                  << "  seq_: " << seq_
                  << "  marker_: " << marker_
                  << "  prop_: " << prop_.ToString()
                  << std::endl;
    }
};

}