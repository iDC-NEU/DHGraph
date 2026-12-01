#!/bin/bash

sys_path=/home/yusong/code/LSMGraph/build

cd ${sys_path}

for source in 0 3 10 1000
do
  sudo cgexec -g memory:test ./test_read_write -dataset_name=uk-2007 -alg_app=scan,bfs,sssp,khop,ppr -max_subcompactions=8 -thread_num=16 -shuffle_edge=true -dataset_path=/dataset/uk-2007/uk-2007.e.b.random.b -memtable_num=2 -db_path=/data/lsmgraph_data/uk-2007 -support_mulversion=1 -test_times=1 -read_p=1000000 -reserve_node=1 -khop=2 -khop_num=1000 -ppr_threshold=0.0001 -ppr_maxstep=50 -source=${source}
done

