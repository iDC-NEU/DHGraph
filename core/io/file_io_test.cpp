#include <iostream>
#include <string>
#include <vector>
#include <cstring>
#include <unistd.h>
#include <fcntl.h>
#include <chrono>

#include "file_io.h"

int main() {
    FileIO file("example.txt");

    // 打开文件以进行写入
    if (file.Open(O_WRONLY | O_CREAT | O_TRUNC) == false) {
        std::cerr << "Failed to open file for writing." << std::endl;
        return 1;
    }

    // 写入数据
    // std::string message = "Hello, FileIO!";
    size_t message_size = 4 * (1 << 20);
    char message[message_size];
    auto start_write = std::chrono::high_resolution_clock::now();
    ssize_t bytes_written = file.Write(message, message_size);
    auto end_write = std::chrono::high_resolution_clock::now();
    if (bytes_written == -1) {
        std::cerr << "Failed to write to file." << std::endl;
        return 1;
    }

    // 关闭文件
    file.Close();

    // 打开文件以进行读取
    if (file.Open(O_RDONLY) == false) {
        std::cerr << "Failed to open file for reading." << std::endl;
        return 1;
    }

    // 读取数据
    char buffer[1<<20];
    auto start_read = std::chrono::high_resolution_clock::now();
    ssize_t bytes_read = file.Read(buffer, sizeof(buffer));
    auto end_read = std::chrono::high_resolution_clock::now();
    if (bytes_read == -1) {
        std::cerr << "Failed to read from file." << std::endl;
        return 1;
    }

    // 打印读取的数据
    std::cout << "Read " << bytes_read << " bytes: " << std::endl;
    // std::cout << std::string(buffer, bytes_read) << std::endl;

    // 关闭文件
    file.Close();

    // 计算写入和读取时间
    auto write_duration = std::chrono::duration_cast<std::chrono::microseconds>(end_write - start_write);
    auto read_duration = std::chrono::duration_cast<std::chrono::microseconds>(end_read - start_read);

    std::cout << "Write time: " << write_duration.count() << " microseconds" << std::endl;
    std::cout << "Read time: " << read_duration.count() << " microseconds" << std::endl;

    return 0;
}
