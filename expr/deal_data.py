'''
   social_network/dynamic/person_knows_person_0_0.csv 按照时间排序，提取每条边
'''
import pandas as pd

file_path = '/mnt2/neu/yusong/dataset/ldbc/social_network-csv_basic-sf100/dynamic/person_knows_person_0_0.csv'

# 读取CSV文件并指定分隔符为"|"，将第一行作为列名，同时将'creationDate'列解析为日期时间类型
df = pd.read_csv(file_path, sep='|', header=0, parse_dates=['creationDate'])

# 按照'creationDate'列进行排序
df_sorted = df.sort_values(by='creationDate')

# 输出排序后的数据
print(df_sorted.head)

# 将'Person.id'和'Person.id'这两列写入文件，不输出索引列
df_sorted[['Person.id', 'Person.id.1']].to_csv(file_path + '.order', sep=' ', index=False, header=False)


'''
  将数据中顶点的id重新编号,但是保持原始顶点id的大小关系
'''
# g++ reorder.cpp -lgflags -lglog -o deal_dataset && ./deal_dataset -weight=0 -base_edge=/mnt2/neu/yusong/dataset/ldbc/social_network-csv_basic-sf1000/dynamic/person_knows_person_0_0.csv.order -out_edge=/mnt2/neu/yusong/dataset/ldbc/social_network-csv_basic-sf1000/dynamic/person_knows_person_0_0.csv.order -type=keep_order