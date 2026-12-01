# perf record -F 99 -a -g -- sudo cgexec -g memory:test ~/code/LSMGraph/build/test_read_write -dataset_name=google -large_vertex=128 -alg_app=no -max_subcompactions=8 -thread_num=16 -shuffle_edge=true -dataset_path=/data_old/dataset/google/google.e.b.random.b -memtable_num=2 -db_path=/data/lsmgraph_data/google -support_mulversion=1 -test_times=1 -read_p=10000000000 -del_rate=0 -reserve_node=1 -khop=1 -khop_num=100 -ppr_threshold=0.0001 -ppr_maxstep=50 -source=20 -multi_level_merge_degree=5 -LOAD_OLD_DATA=0 -open_rw_concurrent=0

# perf record -F 99 -a -g -- sudo cgexec -g memory:test ~/code/LSMGraph/build/test_read_write -dataset_name=it-2004 -large_vertex=128 -alg_app=no -max_subcompactions=8 -thread_num=16 -shuffle_edge=true -dataset_path=/data_old/dataset/it-2004/it-2004.e.b.random.b -memtable_num=2 -db_path=/data/lsmgraph_data/it-2004 -support_mulversion=1 -test_times=1 -read_p=10000000000 -del_rate=20 -reserve_node=1 -khop=1 -khop_num=100 -ppr_threshold=0.0001 -ppr_maxstep=50 -source=0 -multi_level_merge_degree=5 -LOAD_OLD_DATA=0 -open_rw_concurrent=0

# 注意: 1.如果命令带cgexec时需要先将其内存配置成对应数据集需要的大小
#      2.camke 编译时加: -fno-omit-frame-pointer

# perf record -F 99 -a -g -- sleep 60
perf script > out.perf

~/software/FlameGraph/stackcollapse-perf.pl out.perf > out.folded

~/software/FlameGraph/flamegraph.pl out.folded > out.svg