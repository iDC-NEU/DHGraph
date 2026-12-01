echo -e "\n\nStarting at `date`" | tee -a $schedule

declare -A datasize
datasize["google"]=1
datasize["uk-2002"]=5
datasize["uk-2005"]=14
datasize["uk-2007"]=50
datasize["twitter-2010"]=22
datasize["twitter-mpi"]=29
datasize["twitter"]=22
datasize["graph500-24"]=4
datasize["graph500-26"]=32
datasize["graph500-28"]=64
datasize["sf100_person_knows_person"]=1
datasize["sf1000_person_knows_person"]=3
datasize["UserBehavior"]=2
datasize["friendster"]=39
datasize["graph500-29"]=127
datasize["test"]=1
datasize["it-2004"]=18
datasize["big_id_1b"]=18

declare -A source_node
source_node["google"]=20
source_node["uk-2002"]=0
source_node["uk-2005"]=0
source_node["uk-2007"]=2148150
source_node["twitter-2010"]=0
source_node["twitter"]=0
source_node["twitter-mpi"]=100
source_node["graph500-24"]=0
source_node["graph500-26"]=0
source_node["sf100_person_knows_person"]=0
source_node["sf1000_person_knows_person"]=0
source_node["UserBehavior"]=0
source_node["friendster"]=100
source_node["graph500-29"]=0
source_node["test"]=0
source_node["graph500-28"]=0
source_node["it-2004"]=0
source_node["big_id_1b"]=0

declare -A snapshot_num_map
snapshot_num_map["google"]=10
snapshot_num_map["uk-2002"]=100
snapshot_num_map["uk-2005"]=100
snapshot_num_map["twitter-2010"]=100
snapshot_num_map["friendster"]=200
snapshot_num_map["uk-2007"]=300
snapshot_num_map["graph500-28"]=300
snapshot_num_map["it-2004"]=100
snapshot_num_map["big_id_1b"]=100

# com
test_times=1              # 代码运行次数
read_p=10000000000 #00000            # 测试qeury的比例
del_rate=0               # 删除比例，如果为0，表示不删除，推荐比例1/20
com_limit_mem=16          # 分配的内存大小(G)
thread_list="16" #4 8 16 32 1 2" # 线程数量，默认16
com_dataset_name="google it-2004 twitter-2010 friendster uk-2007" # it-2004" #it-2004 twitter-2010 friendster uk-2007 # it-2004 uk-2005 # 测试数据集
root_sdd_path=/data       # 各个系统存储数据的位置
alg_app=scan,sssp #khop #scan,bfs,sssp,khop,ppr #,pagerank #,tc # 测试算法
khop=1
khop_num=100
open_rw_concurrent=0

# llama
llama_exe=benchmark-persistent  # 注意: -wd 是删除时用的 benchmark-persistent-wd

# selection 1: 用于本地跑代码
# dataset_path=/data_old/dataset
# source ${shell_root}/common/memory.sh      # node2

# selection 2: 用于云服务器跑代码
dataset_path=/dataset  # 存放数据集的路径，可能需要修改
source ${shell_root}/common/memory_aliyun.sh # ssd-aliyun, aliyun

echo "-------------------------------------------------------------------------"
echo "-"
echo "- data_path=${dataset_path}"
echo "-"
echo "-------------------------------------------------------------------------"

mkdir ${root_sdd_path}/lmdb
mkdir ${root_sdd_path}/lsmgraph_data
mkdir ${root_sdd_path}/lsmgraph_mmap
mkdir ${root_sdd_path}/mbf_dataset
mkdir ${root_sdd_path}/rocksdb_simple_example
mkdir ${root_sdd_path}/livegraph
mkdir ${root_sdd_path}/llama
mkdir ${root_sdd_path}/rocksdb