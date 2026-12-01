#!/bin/bash

shell_root=/mnt2/neu/yusong/code/LSMGraph/sys_shell
sys_path=/mnt2/neu/yusong/code/rocksdb/examples/
dataset_path=/mnt2/neu/yusong/dataset/large
db_path=/data/rocksdb

alg_app=all
exe_app=test_graph_apps # test_transaction test_graph_apps
suffix=.random.b

echo "Starting at `date`" | tee -a $schedule

source ${shell_root}/common/dataset_size_map.sh
source ${shell_root}/common/memory_aliyun.sh

for dataset_name in google #uk-2002 #google uk-2002 sf1000_person_knows_person twitter-2010
do
    for limit_mem in 2 #32G 16G #32G 16G #16G #16G #24G 16G #500M 1G 2G 4G 8G 16G 32G 64G
    do
        for thread_num in 16 #1 1 2 2 4 4 8 8 16 16 #1 2 4 8 16 32 64 128 256 #1 2 4 8 16 32
        do
            echo -e '\n\n--------------------------start----------------------------'
            echo 'Running...'
            echo "@version: `git rev-parse --short HEAD`"
            echo "@dataset_name: ${dataset_name}"
            echo "@thread_num: ${thread_num}"

            set_limit_memory ${limit_mem} ${dataset_name}

            cd ${sys_path}
            make ${exe_app}
            dataset_file="${dataset_path}/${dataset_name}/${dataset_name}.e.b${suffix}"
            cmd="sudo cgexec -g memory:test /usr/bin/time -v -p \
                ./${exe_app} \
                -dataset_name=${dataset_name} \
                -dataset_path=${dataset_file} \
                -alg_app=${alg_app} \
                -max_background_compactions=8 \
                -max_subcompactions=8 \
                -thread_num=${thread_num} \
                -shuffle_edge=true \
                -cache_size=16 \
                -max_background_flushes=8 \
                -open_statistics=false \
                -open_perf=false \
                -db=${db_path}"
            echo "@cmd:" $cmd
            eval $cmd

            result=$(du -h ${db_path})
            echo $result
            size=$(echo "$result" | awk '{print $1}')
            ls ${db_path}
            sudo rm -rf ${db_path}/*
            echo " @mmap file size: $size"
            echo '---------------------------------end-----------------------------'
        done
    done
done

# nohup ../app/run.sh &>> log_limite_google &
# sudo cgexec -g memory:test /usr/bin/time -v -p ./test_graph_apps -dataset_name=google