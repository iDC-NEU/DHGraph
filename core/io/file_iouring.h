#pragma once

#include <iostream>
#include <string>
#include <fcntl.h>
#include <cstring>
#include <liburing.h>

class IoUringFileIO {
public:
    IoUringFileIO(const std::string& filename) : fd_(-1) {
        // 初始化 io_uring
        if (io_uring_queue_init(QUEUE_DEPTH, &ring_, 0) < 0) {
            std::cerr << "Failed to initialize io_uring." << std::endl;
            return;
        }

        // 打开文件
        fd_ = open(filename.c_str(), O_RDWR | O_CREAT, 0644);
        if (fd_ == -1) {
            std::cerr << "Failed to open file." << std::endl;
            return;
        }
    }

    ~IoUringFileIO() {
        close(fd_);
        io_uring_queue_exit(&ring_);
    }

    ssize_t AsyncRead(void* buffer, size_t size, off_t offset) {
        struct io_uring_sqe* sqe = io_uring_get_sqe(&ring_);
        io_uring_prep_read(sqe, fd_, buffer, size, offset);
        return SubmitAndWait();
    }

    ssize_t AsyncWrite(const void* buffer, size_t size, off_t offset) {
        struct io_uring_sqe* sqe = io_uring_get_sqe(&ring_);
        io_uring_prep_write(sqe, fd_, buffer, size, offset);
        return SubmitAndWait();
    }

private:
    static const int QUEUE_DEPTH = 32; // 队列深度

    int fd_;
    io_uring ring_;

    ssize_t SubmitAndWait() {
        io_uring_submit(&ring_);
        struct io_uring_cqe* cqe;
        io_uring_wait_cqe(&ring_, &cqe);
        ssize_t result = cqe->res;
        io_uring_cqe_seen(&ring_, cqe);
        return result;
    }
};