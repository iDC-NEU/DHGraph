// #pragma once

#ifndef COMMON_FUNC_H_
#define COMMON_FUNC_H_

#include <string>

namespace lsmgraph
{

std::string eFileName(uint64_t currentTime);

std::string pFileName(uint64_t currentTime);

int getLevelMaxSize(int level);

} // namespace lsmgraph

#endif  // COMMON_FUNC_H_