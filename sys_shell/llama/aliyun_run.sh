#!/bin/bash

shell_root=/mnt2/neu/yusong/code/LSMGraph/sys_shell
sys_path=/mnt2/neu/yusong/code/llama/
dataset_path=/data/dataset
db=/data/llama

alg_app=all
exe_app=benchmark-persistent # test_transaction test_graph_apps test_read_write
suffix=.random.b

echo "Starting at `date`" | tee -a $schedule

source ${shell_root}/common/dataset_size_map.sh
source ${shell_root}/common/memory_aliyun.sh

for dataset_name in google #google uk-2002 sf100_person_knows_person twitter-2010
do
    for limit_mem in 1 #32G 24G 16G #32G 16G #64G 64G 32G 32G 24G 24G 20G 20G 
    do
        for thread_num in 16 #24
        do
        echo -e '\n\n--------------------------start---------------------------'
        echo 'Running...'
        echo "@version: `git rev-parse --short HEAD`"
        echo "@dataset_name: ${dataset_name}"
        echo "@thread_num: ${thread_num}"
        
        set_limit_memory ${limit_mem} ${dataset_name}

        echo "@exe_app: ${exe_app}"
        if [ -z "${db}" ]; then
        echo "Error: Variable 'db' is empty"
            exit 1
        fi

        cd ${sys_path}
        make ${exe_app}
        dataset_file="${dataset_path}/${dataset_name}/${dataset_name}.e.b${suffix}"
        cmd="sudo cgexec -g memory:test /usr/bin/time -v -p \
             ./bin/${exe_app} \
             -dataset_name=${dataset_name} \
             -alg_app=${alg_app} \
             -thread_num=${thread_num} \
             -shuffle_edge=true \
             -dataset_path=${dataset_file}\
             -db=${db} \
             -snapshot_num=20"
        echo "@cmd:" $cmd
        eval $cmd

        ls -alt -h ${db}
        result=$(du -h ${db})
        echo $result
        size=$(echo "$result" | awk '{print $1}')
        echo " @mmap file size: $size"
        sudo rm ${db}/*
        echo '---------------------------------end-----------------------------'
        done
    done
done