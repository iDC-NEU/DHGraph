#!/bin/bash

shell_root=/mnt2/neu/yusong/code/LSMGraph/sys_shell
sys_path=/mnt2/neu/yusong/code/LSMGraph/build
dataset_path=/mnt2/neu/yusong/dataset/large
db_path=/data/lsmgraph_data

alg_app=all
exe_app=test_read_write # test_transaction test_graph_apps test_read_write
suffix=.random.b

echo "Starting at `date`" | tee -a $schedule

source ${shell_root}/common/dataset_size_map.sh
source ${shell_root}/common/memory_aliyun.sh

mkdir ${sys_path}
cd ${sys_path}
cmake ..

alg_app=scan,sssp #,bfs,sssp,pagerank #,khop,tc
com_limit_mem=16
read_p=10000000000
dataset_path=/mnt2/neu/yusong/dataset/large

for dataset_name in google #uk-2005 twitter #twitter uk-2005 friendster #twitter-2010 #graph500-26 #graph500-29 google uk-2002 ljournal-2008 hollywood-2009 sf100_person_knows_person twitter-2010 graph500-24 graph500-26 uk-2007 uk-2005 friendster
do
    for limit_mem in ${com_limit_mem} #32G 16G 12G #32G 16G #24G 16G #24G 16G #500M 1G 2G 4G 8G 16G 32G 64G
    do
        for thread_num in 16 #2 4 8 16 32 64 #1 2 4 8 16 32 64 128 256 #1 2 4 8 16 32
        do
        for reserve_node in 2 #0 1 2 4 6 8 #16 32
        do
            for del_rate in 0 #10 20 30 50
            do
            echo -e '\n\n--------------------------start----------------------------'
            echo 'Running...'
            echo '@sys: LSMGraph'
            echo "@version: `git rev-parse --short HEAD`"
            echo "@dataset_name: ${dataset_name}"
            echo "@thread_num: ${thread_num}"

            set_limit_memory ${limit_mem} ${dataset_name}

            echo "@exe_app: ${exe_app}"

            cd ${sys_path}
            make -j4 ${exe_app}
            dataset_file="${dataset_path}/${dataset_name}/${dataset_name}.e.b${suffix}"
            cmd="sudo cgexec -g memory:test /usr/bin/time -v -p 
                 ./${exe_app} \
                 -dataset_name=${dataset_name} \
                 -alg_app=${alg_app} \
                 -max_subcompactions=8 \
                 -thread_num=${thread_num} \
                 -shuffle_edge=true \
                 -dataset_path=${dataset_file} \
                 -memtable_num=2 \
                 -db_path=${db_path}/${dataset_name} \
                 -support_mulversion=1 \
                 -test_times=${test_times} \
                 -read_p=${read_p} \
                 -del_rate=${del_rate} \
                 -reserve_node=${reserve_node} \
                 -khop=2 \
                 -khop_num=1000 \
                 -ppr_threshold=0.0001 \
                 -ppr_maxstep=50 \
                 -source=${source_node[${dataset_name}]} \
                 -multi_level_merge_degree=5" 
            echo "@cmd:" $cmd
            eval $cmd
            echo "@reserve_node: ${reserve_node}"

            result=$(du -h ${db_path}/${dataset_name})
            echo $result
            size=$(echo "$result" | awk '{print $1}')
            echo "file num: " `ls ${db_path} -p | grep -v / | wc -l`
            sudo rm -rf ${db_path}/${dataset_name}/*
            echo " @mmap file size: $size"
            echo '---------------------------------end-----------------------------'
            done
        done
        done
    done
done

# nohup ../app/run.sh &>> log_limite_google &
# sudo cgexec -g memory:test /usr/bin/time -v -p ./test_graph_apps -dataset_name=google
