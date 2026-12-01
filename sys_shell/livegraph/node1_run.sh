#!/bin/bash

shell_root=/home/yusong/code/LSMGraph/sys_shell
sys_path=/home/yusong/code/livegraph/build
db_path=/data/livegraph

# alg_app=scan,ppr,pagerank,bfs,sssp,khop,tc
exe_app=test_transaction # test_transaction test_graph_apps test_read_write
suffix=.random.b

source ${shell_root}/common/dataset_size_map.sh

mkdir ${sys_path}
cd ${sys_path}
cmake ..

for dataset_name in ${com_dataset_name} #google uk-2002 sf100_person_knows_person twitter-2010 graph500-26
do
    for limit_mem in ${com_limit_mem} #32G 24G 16G #32G 16G #64G 64G 32G 32G 24G 24G 20G 20G 
    do
        for thread_num in ${thread_list} #16 #24 #1 1 2 2 4 4 8 8 16 16 #1 2 4 8 16 32 64 #8 16 32 64
        do
        echo -e '\n\n--------------------------start---------------------------'
        echo 'Running...'
        echo '@sys: LiveGraph'
        echo "@version: `git rev-parse --short HEAD`"
        echo "@dataset_name: ${dataset_name}"
        echo "@thread_num: ${thread_num}"
        
        set_limit_memory ${limit_mem} ${dataset_name}

        echo "@exe_app: ${exe_app}"

        cd ${sys_path}
        make -j8 ${exe_app}
        dataset_file="${dataset_path}/${dataset_name}/${dataset_name}.e.b${suffix}"

        # cmd="sudo cgexec -g memory:test /usr/bin/time -v -p \
        # cmd="sudo cgexec -g memory:test strace -e trace=read,write -c \
        cmd="sudo cgexec -g memory:test \
             ./${exe_app} \
             -dataset_name=${dataset_name} \
             -alg_app=${alg_app} \
             -thread_num=${thread_num} \
             -shuffle_edge=true \
             -dataset_path=${dataset_file} \
             -test_times=${test_times} \
             -read_p=${read_p} \
             -del_rate=${del_rate} \
             -khop=${khop} \
             -khop_num=${khop_num} \
             -ppr_threshold=0.0001 \
             -ppr_maxstep=50 \
             -source=${source_node[${dataset_name}]} \
             -open_rw_concurrent=${open_rw_concurrent}"
        echo "@cmd:" $cmd
        eval $cmd

        result=$(ls -al -h ${db_path}/${dataset_name}_block.mmap)
        echo ${result}
        size=$(echo "$result" | awk '{print $5}')
        echo "@mmap file size: $size"
        if [ -z "${db_path}" ]; then
            echo "Error: db_path is empty. Terminating execution."
            exit 1
        fi
        sudo rm ${db_path}/${dataset_name}_block.mmap
        echo '---------------------------------end-----------------------------'
        done
    done
done

# nohup ../app/run.sh &>> log_limite_google &
# sudo cgexec -g memory:test /usr/bin/time -v -p ./test_graph_apps -dataset_name=google