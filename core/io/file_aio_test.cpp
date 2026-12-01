#include <iostream>
#include <string>
#include <fcntl.h>
#include <cstring>
#include <liburing.h>
#include <chrono>
#include "file_iouring.h"

int main() {
    const std::string filename = "test.txt";
    IoUringFileIO io_uring_file(filename);

    // const char* message = "Hello, IoUring FileIO!";
    auto start_write = std::chrono::high_resolution_clock::now();
    size_t message_size = 4 * (1 << 20);
    char message[message_size];
    ssize_t bytes_written = io_uring_file.AsyncWrite(message, message_size, 0);
    if (bytes_written == -1) {
        std::cerr << "Async write failed." << std::endl;
        return 1;
    }
    auto end_write = std::chrono::high_resolution_clock::now();
    std::cout << "Async write completed. Bytes written: " << bytes_written << std::endl;

    // 读取数据
    char buffer[1<<20];
    auto start_read = std::chrono::high_resolution_clock::now();
    ssize_t bytes_read = io_uring_file.AsyncRead(buffer, sizeof(buffer), 0);
    auto end_read = std::chrono::high_resolution_clock::now();
    if (bytes_read == -1) {
        std::cerr << "Async read failed." << std::endl;
        return 1;
    }
    // std::cout << "Async read completed. Data read: " << buffer << std::endl;


    // 计算写入和读取时间
    auto write_duration = std::chrono::duration_cast<std::chrono::microseconds>(end_write - start_write);
    auto read_duration = std::chrono::duration_cast<std::chrono::microseconds>(end_read - start_read);

    std::cout << "Async Write time: " << write_duration.count() << " microseconds" << std::endl;
    std::cout << "Async Read time: " << read_duration.count() << " microseconds" << std::endl;

    return 0;
}
// g++ file_aio_test.cpp  -luring && ./a.out