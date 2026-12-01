#!/bin/bash

shell_root=/home/yusong/code/LSMGraph/sys_shell

cd /home/yusong/code/LSMGraph/sys/mbfgraph/
g++ test_read_write.cpp -o mbf_write -O3 -lgflags -fopenmp 

# alg_app=scan,ppr,pagerank,bfs,sssp,khop,tc  # all, scan,khop,bfs,pagerank,sssp,lp,tc
suffix=.random.b

source ${shell_root}/common/dataset_size_map.sh


for dataset_name in ${com_dataset_name} #google uk-2002 sf100_person_knows_person twitter-2010 graph500-26
do
    for limit_mem in ${com_limit_mem} #32G 24G 16G #32G 16G #64G 64G 32G 32G 24G 24G 20G 20G 
    do
        for thread_num in 1 # ${thread_list} #16 #24
        do
            echo -e '\n\n--------------------------start---------------------------'
            echo 'Running...'
            echo '@sys: LLama'
            echo "@version: `git rev-parse --short HEAD`"
            echo "@dataset_name: ${dataset_name}"
            echo "@thread_num: ${thread_num}"
            
            set_limit_memory ${limit_mem} ${dataset_name}

            echo "@exe_app: mbf"

            cd ${sys_path}
            dataset_file="${dataset_path}/${dataset_name}/${dataset_name}.e.b${suffix}"

            cmd="./mbf_write -dataset_name=${dataset_name} -dataset_path=${dataset_file} -thread_num=${thread_num}"
            echo "@cmd:" $cmd
            eval $cmd

            echo '---------------------------------end-----------------------------'
        done
    done
done