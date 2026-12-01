#pragma once

#include <iostream>
#include <fcntl.h>
#include <sys/mman.h>
#include <unistd.h>
#include <cstring>
#include <chrono>

class MmapFileIO {
public:
    MmapFileIO(const std::string& filename, size_t size) 
                                        : fd_(-1), data_(nullptr), size_(size) {
        // 打开文件
        fd_ = open(filename.c_str(), O_RDWR | O_CREAT, 0644);
        if (fd_ == -1) {
            std::cerr << "Failed to open file." << std::endl;
            return;
        }

        if (ftruncate(fd_, size) != 0)
          throw std::runtime_error("ftruncate block file error.");

        // 映射文件到内存
        data_ = static_cast<char*>(mmap(nullptr, size_, 
                                   PROT_READ | PROT_WRITE, MAP_SHARED, fd_, 0));
        if (data_ == MAP_FAILED) {
            std::cerr << "Failed to map file to memory." << std::endl;
            close(fd_);
            return;
        }
    }

    ~MmapFileIO() {
        if (data_) {
            munmap(data_, size_);
        }
        if (fd_ != -1) {
            close(fd_);
        }
    }

    ssize_t Read(void* buffer, size_t size, off_t offset) {
        if (data_ == nullptr) {
            return -1;
        }

        if (offset < 0 || offset + size > size_) {
            return -1;
        }

        std::memcpy(buffer, data_ + offset, size);
        return size;
    }

    ssize_t Write(const void* buffer, size_t size, off_t offset) {
        if (data_ == nullptr) {
            return -1;
        }

        if (offset < 0 || offset + size > size_) {
            return -1;
        }

        std::memcpy(data_ + offset, buffer, size);
        return size;
    }

private:
    int fd_;
    char* data_;
    size_t size_;
};