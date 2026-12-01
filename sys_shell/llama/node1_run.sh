#!/bin/bash

shell_root=/home/yusong/code/LSMGraph/sys_shell
sys_path=/home/yusong/code/llama/
db=/data/llama

# alg_app=scan,ppr,pagerank,bfs,sssp,khop,tc  # all, scan,khop,bfs,pagerank,sssp,lp,tc
suffix=.random.b

source ${shell_root}/common/dataset_size_map.sh

exe_app=${llama_exe} # test_transaction test_graph_apps test_read_write

cd ${sys_path}
make clean
make -j8 ${exe_app}

for dataset_name in ${com_dataset_name} #google uk-2002 sf100_person_knows_person twitter-2010 graph500-26
do
    for limit_mem in ${com_limit_mem} #32G 24G 16G #32G 16G #64G 64G 32G 32G 24G 24G 20G 20G 
    do
        for thread_num in ${thread_list} #16 #24
        do
        for snapshot_num in ${snapshot_num_map[${dataset_name}]} # 注意: friendster 需要设置为200 #90 #50 100 #20 30 #60 70 80 90 100
        do
            echo -e '\n\n--------------------------start---------------------------'
            echo 'Running...'
            echo '@sys: LLama'
            echo "@version: `git rev-parse --short HEAD`"
            echo "@dataset_name: ${dataset_name}"
            echo "@thread_num: ${thread_num}"
            
            set_limit_memory ${limit_mem} ${dataset_name}

            echo "@exe_app: ${exe_app}"
            if [ -z "${db}" ]; then
                echo "Error: Variable 'db' is empty"
                exit 1
            fi
            sudo rm ${db}/*  # clear old files
            ls -alt -h ${db}

            cd ${sys_path}
            dataset_file="${dataset_path}/${dataset_name}/${dataset_name}.e.b${suffix}"

            # dataset_file=/home/yusong/code/LSMGraph/sys_shell/build/test.e
            # cmd="sudo cgexec -g memory:test /usr/bin/time -v -p \
            # cmd="sudo cgexec -g memory:test strace -e trace=read,write -c \
            cmd="sudo cgexec -g memory:test \
                ./bin/${exe_app} \
                -dataset_name=${dataset_name} \
                -alg_app=${alg_app} \
                -thread_num=${thread_num} \
                -shuffle_edge=true \
                -dataset_path=${dataset_file}\
                -db=${db} \
                -snapshot_num=${snapshot_num} \
                -test_times=${test_times} \
                -read_p=${read_p} \
                -del_rate=${del_rate}
                -khop=${khop} \
                -khop_num=${khop_num} \
                -ppr_threshold=0.0001 \
                -ppr_maxstep=50 \
                -source=${source_node[${dataset_name}]} \
                -open_rw_concurrent=${open_rw_concurrent}"
            echo "@cmd:" $cmd
            eval $cmd

            ls -alt -h ${db}
            result=$(du -h ${db})
            echo $result
            size=$(echo "$result" | awk '{print $1}')
            echo " @mmap file size: $size"
            csr_size=$(find ${db} -name "csr__out__*.dat" -exec du -m {} + | awk '{sum += $1} END {print sum / 1024}')
            echo " @csr file size: $csr_size" # GB
            if [ -z "${db}" ]; then
                echo "Error: db_path is empty. Terminating execution."
                exit 1
            fi
            sudo rm ${db}/*
            echo '---------------------------------end-----------------------------'
            echo " @snapshot_num: $snapshot_num"
        done
        done
    done
done