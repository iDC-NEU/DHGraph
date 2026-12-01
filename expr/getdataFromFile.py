'''
  将需要整理的文本: cat log_file |grep .*@.*
  将： @sys: 这一行到 @mmap file size 这一行，可以做个一起复制，例如下面的例子
  复制到data内,然后运行代码: python3 getdata.py
  将输出的结果文件 ./data.txt 中的内容, 复制到excel中即可
'''

import re
import sys

data = '''
@sys: Rocksdb
@version: 
@dataset_name: uk-2007
@thread_num: 16
@usable_mem: 16
@limit_mem: 66G
@exe_app: test_graph_apps
@cmd: sudo cgexec -g memory:test ./test_graph_apps -dataset_name=uk-2007 -alg_app=scan,bfs,sssp,khop,ppr -max_subcompactions=8 -max_background_compactions=8 -thread_num=16 -shuffle_edge=true -dataset_path=/dataset/uk-2007/uk-2007.e.b.random.b -cache_size=8 -max_background_flushes=8 -open_statistics=false -open_perf=false -test_times=1 -read_p=1000000 -khop=2 -khop_num=1000 -ppr_threshold=0.0001 -ppr_maxstep=50 -source=2148150 -db=/data/rocksdb
 @space_cost(M): 50382.6
  @node_num: 105153953
  @edge_num: 3301876564
  @Load dataset Memory usage(GB): 49.255
  @Insert Vertex time: 0
  @Vertex Memory usage(GB): 0
  @inc_edge_rate: 0.8
  @write_thread_num: 16
  @Insert edge time1: 34412.3
  ....
  @sssp: 0.163926
 @khop_0_cancelled_write_bytes(GB): 0.00
 @khop_0_rchar(GB): 0.00
 @khop_0_read_bytes(GB): 11.45
 @khop_0_syscr(GB): 0.00
 @khop_0_syscw(GB): 0.00
 @khop_0_wchar(GB): 1.93
 @khop_0_write_bytes(GB): 1.93
  @khop: 1115.12
 @mmap file size: 21G
@sys: LSMgraph
@version: 
@dataset_name: uk-2007
@thread_num: 16
@usable_mem: 16
@limit_mem: 66G
@exe_app: test_graph_apps
@cmd: sudo cgexec -g memory:test ./test_graph_apps -dataset_name=uk-2007 -alg_app=scan,bfs,sssp,khop,ppr -max_subcompactions=8 -max_background_compactions=8 -thread_num=16 -shuffle_edge=true -dataset_path=/dataset/uk-2007/uk-2007.e.b.random.b -cache_size=8 -max_background_flushes=8 -open_statistics=false -open_perf=false -test_times=1 -read_p=1000000 -khop=2 -khop_num=1000 -ppr_threshold=0.0001 -ppr_maxstep=50 -source=2148150 -db=/data/rocksdb
 @space_cost(M): 50382.6
  @node_num: 105153953
  @edge_num: 3301876564
  @Load dataset Memory usage(GB): 49.255
  @Insert Vertex time: 0
  @Vertex Memory usage(GB): 0
  @inc_edge_rate: 0.8
  @write_thread_num: 16
  @Insert edge time1: 34412.3
  ....
  @sssp: 0.163926
 @khop_0_cancelled_write_bytes(GB): 0.00
 @khop_0_rchar(GB): 0.00
 @khop_0_read_bytes(GB): 11.45
 @khop_0_syscr(GB): 0.00
 @khop_0_syscw(GB): 0.00
 @khop_0_wchar(GB): 1.93
 @khop_0_write_bytes(GB): 1.93
  @khop: 1115.12
 @khop_0_write_bytes(GB): 0.00
  @khop: 55.9845
  @khop query_time_mem:0
  @khop  query_time_file:0
  @khop    query_time_find_index: 0
  @khop    query_time_find_edge: 0
  @khop    query_time_find_property: 0
  @khop    find_all_iterator:0
  @khop  compaction_time:3295.83
  @khop  get_curr_version_time:197.556
  @khop  iterate_memtable:41.2969
  @khop  iterate_level_0:25.9814
  @khop  iterate_level_1:424.428
  @khop  iterate_find_first:259.108
 @mmap file size: 21G
'''

# 检查参数数量是否大于1
if len(sys.argv) < 2:
    print("请提供文件路径作为第一个参数")
    sys.exit(1)
print("文件路径：", sys.argv[1])

# 接收第一个参数
data_path = sys.argv[1]

# 读取文件内容
with open(data_path, 'r') as f:
    data = f.read()

# 使用正则表达式找到匹配项并存储在字典中
# 提取下方文本格式中的：{'thread_num': 32, 'Query': 230.513}
# '@[thread_num]=[32], @[Query]: [230.513]'
def get_map(txt):
  txt = '@dataset_name: ' + txt
  pattern = r'@([^:\n]+): ([^\n]+)'
  # pattern = r'@([^:\n]+):\s*([^:\n]+)'
  print(txt)
  matches = re.findall(pattern, txt)
  result_dict = {key: value for key, value in matches}
  return result_dict

# 提取下方文本格式中的：[thread_num, Query]
# '@[thread_num]=32, @[Query]: 230.513'
# def get_head(txt):
#   pattern = r'@([^:\n]+): [^\n]+'
#   matches = re.findall(pattern, txt)
#   unique_list = []
#   for item in matches:
#     if item not in unique_list:
#         print(item)
#         unique_list.append(item)
#   return unique_list

def get_head(txt):
    pattern = r'@([^:\n]+): [^\n]+'
    # pattern = r'@([^:\n]+):\s*([^:\n]+)'
    matches = re.finditer(pattern, txt)
    unique_list = []
    for match in matches:
        item = match.group(1)
        if item not in unique_list:
            print(item)
            unique_list.append(item)
    return unique_list

# 提取下方文本格式中的：[32, 230.513]
# '@thread_num=[32], @Query: [230.513]'
def get_col(col_index, txt):
  col_index = col_index.replace('(', '\(')
  col_index = col_index.replace(')', '\)')
  pattern = r'@%s: ([^\n]+)' % col_index
  matches = re.findall(pattern, txt)
  return matches

# items_list = data.strip('\n').split('@dataset_name: ')

# print(len(items_list))
# print(items_list)

# # 打印结果
# for item in items_list:
#   print('-------')
#   result_dict = get_map(item)
#   for key, value in result_dict.items():
#       print(f"{key}: {value}")
#   head = get_head(item)
#   print('head:', head)

head_list = get_head(data)
# print(head_list)

save_path = 'data.txt'
f = open(save_path, 'w+')

for col_index in head_list:
  row = get_col(col_index, data)
  # print(row)
  # print(col_index.replace(' ', '|'), end="\t")
  f.write(col_index + '\t')
  for item in row:
    print(item.replace(' ', '|'), end="\t")
    f.write(item + '\t')
  print()
  f.write('\n')

print('\nResult write to: ', save_path)

f.close()

# cmd: python3 /home/yusong/code/LSMGraph/expr/getdataFromFile.py log_hot_level_all_data_0325