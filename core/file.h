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
#ifndef FILE_H_
#define FILE_H_

#include <algorithm>
// #include "MemTable.h"
#include <iostream>
#include <fstream>

namespace lsmgraph {

/// @brief Read all information about the target edge, including property, 
///        from the given edge offset.
/// @param file 
/// @param edge 
/// @param it 
/// @param obj_offset: offset of edge
/// @param  
static void get_edge_frome_file(std::ifstream& file, Edge& edge,
                          uint32_t obj_offset, 
                          std::string& efile_path, 
                          size_t all_edge_num,
                          std::string* property);


 static void print_ssTable(std::string path, int print_size = 20);



}  // namespace lsmgraph

#endif  // FILE_H_