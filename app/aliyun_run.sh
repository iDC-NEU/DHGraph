#!/bin/bash

mem_path=/sys/fs/cgroup/memory/test
sys_path=/mnt2/neu/yusong/code/LSMGraph/build

alg_app=all
exe_app=test_read_write # test_transaction test_graph_apps test_read_write
suffix=.random.b

echo "Starting at `date`" | tee -a $schedule
echo "@version: `git rev-parse --short HEAD`"

for dataset_name in google #google uk-2002 graph500-24
do
    for limit_mem in 64G #500M 1G 2G 4G 8G 16G 32G 64G
    do
        for thread_num in 16 #1 2 4 8 16 32
        do
        echo -e '\n\n--------------------------start----------------------------'
        echo 'Running...'
        cd ${mem_path}
        # limit_mem=500M
        echo "@limit_mem: ${limit_mem}"
        sudo sh -c "echo ${limit_mem} > memory.limit_in_bytes"
        eval "cat memory.limit_in_bytes"

        cd ${sys_path}
        make ${exe_app}
        dataset_path="/mnt2/neu/yusong/dataset/large/${dataset_name}/${dataset_name}.e.b${suffix}"
        cmd="sudo cgexec -g memory:test /bin/time -v -p 
              ./${exe_app} \
              -dataset_name=${dataset_name} \
              -alg_app=${alg_app} \
              -max_subcompactions=8 \
              -thread_num=${thread_num} \
              -shuffle_edge=true \
              -dataset_path=${dataset_path} \
              -memtable_num=2 \
              -db_path=/data/lsmgraph_data/${dataset_name} \
              -support_mulversion=1" 
        echo "@cmd: " $cmd
        eval $cmd
        echo '---------------------------------end-----------------------------'
        done
    done
done

# nohup sudo cgexec -g memory:test /bin/time -v -p ./test_graph_apps -dataset_name=google &>> log &