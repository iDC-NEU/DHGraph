#pragma once

#include <cerrno>
#include <cstring>
#include <iostream>
#include <string>
#include <system_error>

namespace lsmgraph {

// Reports a failed file operation on stderr, so the path and the original
// errno reach the log even if a caller catches the exception, then throws it.
[[noreturn]] inline void ThrowFileError(const std::string& operation,
                                        const std::string& path, int error) {
  std::cerr << "[FILE_ERROR] op=" << operation << " path=" << path
            << " errno=" << error << " (" << std::strerror(error) << ")"
            << std::endl;
  throw std::system_error(error, std::generic_category(),
                          operation + " failed. path=" + path +
                              " errno=" + std::to_string(error));
}

}  // namespace lsmgraph
