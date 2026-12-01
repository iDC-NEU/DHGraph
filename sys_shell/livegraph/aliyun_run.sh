#!/bin/bash

shell_root=/mnt2/neu/yusong/code/LSMGraph/sys_shell
sys_path=/mnt2/neu/yusong/code/LiveGraph/build
dataset_path=/mnt2/neu/yusong/dataset/large
db_path=/data/livegraph

alg_app=all
exe_app=test_transaction # test_transaction test_graph_apps test_read_write
suffix=.random.b

echo "Starting at `date`" | tee -a $schedule
source ${shell_root}/common/dataset_size_map.sh
source ${shell_root}/common/memory_aliyun.sh

for dataset_name in google #google uk-2002 sf100_person_knows_person twitter-2010
do
    for limit_mem in 12 #32G 24G 16G #32G 16G #64G 64G 32G 32G 24G 24G 20G 20G 
    do
        for thread_num in 16 #24 #1 1 2 2 4 4 8 8 16 16 #1 2 4 8 16 32 64 #8 16 32 64
        do
        echo -e '\n\n--------------------------start---------------------------'
        echo 'Running...'
        echo "@version: `git rev-parse --short HEAD`"
        echo "@dataset_name: ${dataset_name}"
        echo "@thread_num: ${thread_num}"
        
        set_limit_memory ${limit_mem} ${dataset_name}

        echo "@exe_app: ${exe_app}"

        cd ${sys_path}
        make ${exe_app}
        dataset_file="${dataset_path}/${dataset_name}/${dataset_name}.e.b${suffix}"
        cmd="sudo cgexec -g memory:test /usr/bin/time -v -p \
             ./${exe_app} \
             -dataset_name=${dataset_name} \
             -alg_app=${alg_app} \
             -thread_num=${thread_num} \
             -shuffle_edge=true \
             -dataset_path=${dataset_file}"
        echo "@cmd:" $cmd
        eval $cmd

        result=$(ls -al -h ${db_path}/${dataset_name}_block.mmap)
        echo ${result}
        size=$(echo "$result" | awk '{print $5}')
        echo "@mmap file size: $size"
        sudo rm ${db_path}/${dataset_name}_block.mmap
        echo '---------------------------------end-----------------------------'
        done
    done
done

# nohup ../app/run.sh &>> log_limite_google &
# sudo cgexec -g memory:test /usr/bin/time -v -p ./test_graph_apps -dataset_name=google