#!/bin/bash

shell_root=/home/yusong/code/LSMGraph/sys_shell
sys_path=/home/yusong/code/lmdb/libraries/liblmdb
dataset_path=/data/dataset

alg_app=all
exe_app=test_transaction # test_transaction test_graph_apps test_read_write
suffix=.random.b

echo "Starting at `date`" | tee -a $schedule

source ${shell_root}/common/dataset_size_map.sh
source ${shell_root}/common/memory.sh

for dataset_name in google #google uk-2002 graph500-24 sf100_person_knows_person twitter-2010
do
    for limit_mem in 2 #500M 1G 2G 4G 8G 16G 32G 64G
    do
        for thread_num in 16 #1 2 4 8 16 32
        do
        echo -e '\n\n--------------------------start----------------------------'
        echo 'Running...'
        echo '@sys: LMDB'
        echo "@version: `git rev-parse --short HEAD`"
        echo "@dataset_name: ${dataset_name}"
        echo "@thread_num: ${thread_num}"
        
        set_limit_memory ${limit_mem} ${dataset_name}

        echo "@exe_app: ${exe_app}"

        cd ${sys_path}
        make -j
        cd app
        g++ -pthread -O3 ${exe_app}.cc ../liblmdb.a -o ${exe_app} -lgflags -fopenmp
        dataset_file="${dataset_path}/${dataset_name}/${dataset_name}.e.b${suffix}"
        cmd="sudo cgexec -g memory:test /usr/bin/time -v -p 
             ./${exe_app} \
             -dataset_name=${dataset_name} \
             -alg_app=${alg_app} \
             -thread_num=${thread_num} \
             -shuffle_edge=true \
             -dataset_path=${dataset_file} \
             -test_times=${test_times} \
             -read_p=${read_p}"
        echo "@cmd:" $cmd
        eval $cmd

        result=$(du -h /data/lmdb/)
        echo $result
        size=$(echo "$result" | awk '{print $1}')
        echo " @mmap file size: $size"
        echo '---------------------------------end-----------------------------'
        done
    done
done

# nohup sudo cgexec -g memory:test /usr/bin/time -v -p ./test_graph_apps -dataset_name=google &>> log &