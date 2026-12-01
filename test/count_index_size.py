import math

n = 0 # vertex num
m = 0 # edge num
MAX_LEVEL_NUM = 5
EDGE_SIZE = 16 # byte

graph_list = [('twitter-2010', 41652230,1468365182), \
              ('Friendster', 68349467,2586147869), \
              ('uk-2007', 105153953,3301876564), \
              ('it-2004', 41291594,1150725436), \
              ('fb-current', 721100043,137325050412)]

for dataset, n, m in graph_list:
  MB = 1024*1024
  print('-----------------------------------------')
  print('dataset=%s' % (dataset))
  print('degree= %.2f edge_num=%d vertex_num=%d' % (m/n, m, n))

  # bloom filter + data block index + (磁盘文件将需要存储点的ID: + n * 8)
  bloom_filter = 10 * n * (MAX_LEVEL_NUM-1) / 8 
  block_index = ((EDGE_SIZE * m + n * 8) / (4*1024)) * (8 + 4) # (max_vid, offset) # 有问题，为什么需要乘以L
  print(' bloom_filter= %2.f' % bloom_filter)
  print(' block_index = %2.f' % block_index)
  block_index_find_count = math.log2((EDGE_SIZE * m + n * 8) / (4*1024))
  print(' block_index_find_count= %1.f' % block_index_find_count)
  bf_space = bloom_filter + block_index
  print('bloomfil_space= %2.f' % bf_space)


  # multi-level index
  # each node: level_0_fid 8 bytes + (fid + offset) * (max_level - 1)
  lsmgraph_space = (4 + 8 * (MAX_LEVEL_NUM - 1)) * n
  print('lsmgraph_space= %.2f' % lsmgraph_space)

  print('lsmgraph_space/bf_space = %.2f' % (lsmgraph_space/bf_space))
  print('lsmgraph_space/edge_size= %.4f' % (lsmgraph_space/(m * EDGE_SIZE)))
  print('bloomfil_space/edge_size= %.4f' % (bf_space/(m * EDGE_SIZE)))


  graph_data = m * (EDGE_SIZE + 2)

  print('index/graph_data=%.2f' % (lsmgraph_space / graph_data))


# 	            |V|	|E|	|E|/|V|	|file.b|
# twitter-2010	41652230	1468365182	  35	22G
# Friendster	  68349467	2586147869	  38	39G
# uk-2007	      105153953	3301876564	  31	50G
# it-2004	      41291594	1150725436	  28	18G
# fb-current:   721100043 137325050412  190