#include <iostream>
#include <string>
#include <fcntl.h>
#include <sys/mman.h>
#include <unistd.h>
#include <cstring>
#include <chrono>
#include <fcntl.h>
#include <sys/mman.h>
#include <unistd.h>

#include "file_mmap.h"

int main() {
    const std::string filename = "example.txt";

    // const char* message = "Hello, Mmap FileIO!";
    size_t message_size = 4 * (1 << 20);
    MmapFileIO mmap_file(filename, message_size);
    char message[message_size];
    auto start_write = std::chrono::high_resolution_clock::now();
    ssize_t bytes_written = mmap_file.Write(message, message_size, 0);
    auto end_write = std::chrono::high_resolution_clock::now();
    if (bytes_written == -1) {
        std::cerr << "Write failed." << std::endl;
        return 1;
    }

    std::cout << "Write completed. Bytes written: " << bytes_written << std::endl;

    char buffer[1<<20];
    auto start_read = std::chrono::high_resolution_clock::now();
    ssize_t bytes_read = mmap_file.Read(buffer, sizeof(buffer), 0);
    auto end_read = std::chrono::high_resolution_clock::now();
    if (bytes_read == -1) {
        std::cerr << "Failed to read from file." << std::endl;
        return 1;
    }

    // 打印读取的数据
    std::cout << "Read " << bytes_read << " bytes: " << std::endl;
    // std::cout << std::string(buffer, bytes_read) << std::endl;

    // 计算写入和读取时间
    auto write_duration = std::chrono::duration_cast<std::chrono::microseconds>(end_write - start_write);
    auto read_duration = std::chrono::duration_cast<std::chrono::microseconds>(end_read - start_read);

    std::cout << "Mmap Write time: " << write_duration.count() << " microseconds" << std::endl;
    std::cout << "Mmap Read time: " << read_duration.count() << " microseconds" << std::endl;
    return 0;
}
