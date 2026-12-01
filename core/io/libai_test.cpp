#include <fcntl.h>
#include <libaio.h>
#include <stdio.h>
#include <stdlib.h>
#include <unistd.h>

constexpr size_t BUF_SIZE  = 4096;
constexpr auto   FILE_NAME = "../example.txt";

int main() {
  io_context_t    ctx;
  struct iocb     io;
  struct iocb    *p = &io;
  void           *data;
  struct io_event events;
  int             fd, ret;

  // 打开文件
  fd = open(FILE_NAME, O_RDONLY);
  if (fd < 0) {
    perror("open");
    return 1;
  }

  // 初始化异步I/O上下文
  ret = io_setup(1, &ctx);
  if (ret < 0) {
    printf("%d\n", ret);
    perror("io_setup");
    close(fd);
    return 1;
  }

  // 为读取操作分配缓冲区
  data = aligned_alloc(512, BUF_SIZE);

  // 准备异步读取请求
  io_prep_pread(&io, fd, data, BUF_SIZE, 0);

  // 提交异步读取请求
  ret = io_submit(ctx, 1, &p);
  if (ret != 1) {
    perror("io_submit");
    io_destroy(ctx);
    free(data);
    close(fd);
    return 1;
  }

  // 等待异步读取操作完成
  ret = io_getevents(ctx, 1, 1, &events, NULL);
  if (ret != 1) {
    perror("io_getevents");
    io_destroy(ctx);
    free(data);
    close(fd);
    return 1;
  }

  // 打印读取到的数据
  printf("Read %d bytes: %s\n", events.res, ( char * )data);

  // 清理资源
  io_destroy(ctx);
  free(data);
  close(fd);

  return 0;
}