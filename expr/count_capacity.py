level_0_file_num = 2
step = 10
max_level_num = 5
max_file_size = 64
edge_size = 24 # Byte

file_sum_num = 0
file_sum_size = 0

for i in range(max_level_num):
    file_num = level_0_file_num * (step ** (i))
    file_sum_num += file_num
    file_sum_size += file_num * max_file_size

    print('level_%d: file_num=%7d, file_size=%10d M, sum_size=%6.2f G, edge_num=%12d' \
       % (i, file_num, (file_num * max_file_size), file_sum_size/(1024), file_sum_size * 1024 * 1024 / edge_size))
