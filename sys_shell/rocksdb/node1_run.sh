#!/bin/bash

shell_root=/home/yusong/code/LSMGraph/sys_shell
sys_path=/home/yusong/code/rocksdb/examples/
db_path=/data/rocksdb

alg_app=all
exe_app=test_graph_apps # test_transaction test_graph_apps
suffix=.random.b

# cd $sys_path
# cd ..
# make static_lib  # 只需要执行一次

source ${shell_root}/common/dataset_size_map.sh

for dataset_name in ${com_dataset_name} #uk-2002 #google uk-2002 sf1000_person_knows_person twitter-2010
do
    for limit_mem in ${com_limit_mem} #32G 16G #32G 16G #16G #16G #24G 16G #500M 1G 2G 4G 8G 16G 32G 64G
    do
        for thread_num in ${thread_list} #16 #1 1 2 2 4 4 8 8 16 16 #1 2 4 8 16 32 64 128 256 #1 2 4 8 16 32
        do
            echo -e '\n\n--------------------------start----------------------------'
            echo 'Running...'
            echo '@sys: Rocksdb'
            echo "@version: `git rev-parse --short HEAD`"
            echo "@dataset_name: ${dataset_name}"
            echo "@thread_num: ${thread_num}"

            set_limit_memory ${limit_mem} ${dataset_name}

            echo "@exe_app: ${exe_app}"

            cd ${sys_path}
            make -j8 ${exe_app}
            # dataset_file="${dataset_path}/${dataset_name}/${dataset_name}.e"
            dataset_file="${dataset_path}/${dataset_name}/${dataset_name}.e.b${suffix}"
            # cmd="sudo cgexec -g memory:test /usr/bin/time -v -p \
            cmd="sudo cgexec -g memory:test \
                ./${exe_app} \
                -dataset_name=${dataset_name} \
                -alg_app=${alg_app} \
                -max_subcompactions=8 \
                -max_background_compactions=8 \
                -thread_num=${thread_num} \
                -shuffle_edge=true \
                -dataset_path=${dataset_file} \
                -cache_size=8 \
                -max_background_flushes=8 \
                -open_statistics=false \
                -open_perf=false \
                -test_times=${test_times} \
                -read_p=${read_p} \
                -del_rate=${del_rate} \
                -khop=${khop} \
                -khop_num=${khop_num} \
                -ppr_threshold=0.0001 \
                -ppr_maxstep=50 \
                -source=${source_node[${dataset_name}]} \
                -db=${db_path} \
                -open_rw_concurrent=${open_rw_concurrent}"
            echo "@cmd:" $cmd
            eval $cmd

            result=$(du -h ${db_path})
            echo $result
            size=$(echo "$result" | awk '{print $1}')
            ls ${db_path}
            if [ -z "${db_path}" ]; then
                echo "Error: db_path is empty. Terminating execution."
                exit 1
            fi
            sudo rm -rf ${db_path}/*
            echo " @mmap file size: $size"
            echo '---------------------------------end-----------------------------'
        done
    done
done

# nohup ../app/run.sh &>> log_limite_google &
# sudo cgexec -g memory:test /usr/bin/time -v -p ./test_graph_apps -dataset_name=google