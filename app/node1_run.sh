#!/bin/bash

mem_path=/sys/fs/cgroup/test
sys_path=/home/yusong/code/LSMGraph/build

alg_app=all
exe_app=test_read_write # test_transaction test_graph_apps test_read_write
suffix=.random.b

echo "Starting at `date`" | tee -a $schedule

declare -A datasize
datasize["google"]=1
datasize["uk-2002"]=5
datasize["uk-2005"]=14
datasize["uk-2007"]=50
datasize["twitter-2010"]=22
datasize["twitter"]=22
datasize["Graph500-24"]=4
datasize["Graph500-26"]=32
datasize["sf100_person_knows_person"]=1

for dataset_name in google #google uk-2002 ljournal-2008 hollywood-2009 sf100_person_knows_person twitter-2010 graph500-24 graph500-26 uk-2007
do
    for limit_mem in 64 #32G 16G 12G #32G 16G #24G 16G #24G 16G #500M 1G 2G 4G 8G 16G 32G 64G
    do
        for thread_num in 16 #2 4 8 16 32 64 #1 2 4 8 16 32 64 128 256 #1 2 4 8 16 32
        do
            echo -e '\n\n--------------------------start----------------------------'
            echo 'Running...'
            echo "@version: `git rev-parse --short HEAD`"
            echo "@dataset_name: ${dataset_name}"
            echo "@thread_num: ${thread_num}"

            cd ${mem_path}
            # limit_mem=500M
            d_size=${datasize[${dataset_name}]} 
            if [[ -z "$d_size" ]]; then
                echo "erro: no '$dataset_name' size"
                exit 1
            fi
            set_size=`expr ${datasize[${dataset_name}]} + $limit_mem`G
            echo $dataset_name, ${d_size}+${limit_mem}=${set_size}
            echo "@limit_mem: ${set_size}"
            sudo cgset -r memory.max=${set_size} test

            echo "@exe_app: ${exe_app}"

            cd ${sys_path}
            make ${exe_app}
            dataset_path="/data/dataset/${dataset_name}/${dataset_name}.e.b${suffix}"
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
                 -support_mulversion=1 \
                 -test_times=1 \
                 -read_p=100000 \
                 -reserve_node=1 \
                 -khop=2 \
                 -khop_num=1000 \
                 -ppr_threshold=0.0001 \
                 -ppr_maxstep=50" 
            echo "@cmd:" $cmd
            eval $cmd

            result=$(du -h /data/lsmgraph_data/${dataset_name})
            echo $result
            size=$(echo "$result" | awk '{print $1}')
            ls /data/lsmgraph_data/${dataset_name}
            sudo rm -rf /data/lsmgraph_data/${dataset_name}/*
            echo " @mmap file size: $size"
            echo '---------------------------------end-----------------------------'
        done
    done
done

# nohup ../app/run.sh &>> log_limite_google &
# sudo cgexec -g memory:test /bin/time -v -p ./test_graph_apps -dataset_name=google
