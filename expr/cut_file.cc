#include <iostream>
#include <fstream>
#include <sys/mman.h>
#include <climits>
#include <cstring>
#include <fcntl.h>
#include <unistd.h>
#include <vector>


/**
 * 
 * 统计数据集中,顶点的出度分布情况
 * 
*/

using vertex_t = int64_t;

// 定义度数区间的结构体
struct DegreeInterval {
    vertex_t start;
    vertex_t end;
};

// 统计度数分布
void countDegreeDistribution(vertex_t* data, size_t edge_num) {
    size_t base = edge_num * 0.8;
    // 打开文件: .base.e.b,  .update.e.b
    

    // 遍历数据，统计度数
    for (size_t i = 0; i < edge_num; i += 2) {
        vertex_t src = data[i];
        vertex_t dst = data[i+1];
        if (i / 2 < base) {
            // 写  base
        } else {
            // 写 update 
        }
    }
    
    std::cout << " vertex_num=" << max_v_id << std::endl;
}

int main(int argc, char* argv[]) {
    if (argc < 2) {
        std::cerr << "Usage: " << argv[0] << " <file_path>" << std::endl;
        return 1;
    }
    
    const char* filename = argv[1];
    
    // 使用系统函数 open 打开文件
    int fd = open(filename, O_RDONLY);
    if (fd == -1) {
        std::cerr << "Failed to open file." << std::endl;
        return 1;
    }
    
    // 获取文件大小
    off_t size = lseek(fd, 0, SEEK_END);
    lseek(fd, 0, SEEK_SET);

    size_t edge_num = size/(2*sizeof(vertex_t));
    std::cout << " edge_num=" << edge_num << std::endl;
    
    // 创建内存映射
    vertex_t* data = 
       static_cast<vertex_t *>(mmap(NULL, size, PROT_READ, MAP_PRIVATE, fd, 0));
    if (data == MAP_FAILED) {
        std::cerr << "Failed to create memory mapping." << std::endl;
        return 1;
    }
    
    // 统计度数分布
    cutfile(data, edge_num);
    
    // 解除内存映射
    munmap(data, size);
    
    // 关闭文件
    close(fd);
    
    return 0;
}

