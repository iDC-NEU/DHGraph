#!/bin/bash

shell_root=/home/yusong/code/LSMGraph/sys_shell
sys_path=/home/yusong/code/LSMGraph/build
db_path=/data/lsmgraph_data

exe_app=test_read_write # test_transaction test_graph_apps test_read_write
suffix=.random.b

source ${shell_root}/common/dataset_size_map.sh

mkdir ${sys_path}
cd ${sys_path}
cmake ..

alg_app=scan,bfs,sssp,cc #,cc #,ppr #,khop,tc
com_limit_mem=16
read_p=10000000000
khop=1
khop_num=100

for dataset_name in google #it-2004 #twitter-2010 #big_id_1b #it-2004 #uk-2005 twitter-2010 #friendster uk-2007 #twitter-2010 # twitter-2010 #google uk-2005 twitter-2010 friendster uk-2007 #graph500-28 #uk-2005 twitter-2010 friendster uk-2007 #uk-2002 #twitter-2010 #twitter-2010 #graph500-26 #graph500-29 #uk-2005 twitter-2010 #graph500-26 #uk-2005 graph500-26 #google uk-2002 ljournal-2008 hollywood-2009 sf100_person_knows_person twitter-2010 graph500-24 graph500-26 uk-2005 twitter-2010 friendster uk-2007
do
    for limit_mem in ${com_limit_mem} #32G 16G 12G #32G 16G #24G 16G #24G 16G #500M 1G 2G 4G 8G 16G 32G 64G
    do
        for thread_num in 16 #1 2 4 8 16 32 #64 #1 2 4 8 16 32 64 128 256 #1 2 4 8 16 32
        do
        for reserve_node in 1 #2 #2 4 8 16 32 #16 32
        do
            for del_rate in 0 #10 20 30 50
            do
                for large_vertex in 128 #16 32 64 128 256 512 1024 #16 32 64 128 256 512 1024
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
                make -j8 ${exe_app}
                dataset_file="${dataset_path}/${dataset_name}/${dataset_name}.e.b${suffix}"
                # dataset_file="${dataset_path}/${dataset_name}/${dataset_name}.e"
                # dataset_file="${dataset_path}/${dataset_name}/${dataset_name}.e"
                # dataset_file=/home/yusong/code/LSMGraph/sys_shell/build/test.e

                # cmd="sudo cgexec -g memory:test /usr/bin/time -v -p \
                # cmd="sudo cgexec -g memory:test strace -e trace=read,write -c \
                cmd="sudo cgexec -g memory:test \
                    ./${exe_app} \
                    -dataset_name=${dataset_name} \
                    -large_vertex=${large_vertex} \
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
                    -khop=${khop} \
                    -khop_num=${khop_num} \
                    -ppr_threshold=0.0001 \
                    -ppr_maxstep=50 \
                    -source=${source_node[${dataset_name}]} \
                    -multi_level_merge_degree=5 \
                    -LOAD_OLD_DATA=0 \
                    -open_rw_concurrent=0" 
                echo "@cmd:" $cmd
                eval $cmd
                echo "@reserve_node: ${reserve_node}"

                result=$(du -h ${db_path}/${dataset_name})
                echo $result
                size=$(echo "$result" | awk '{print $1}')
                echo "file num: " `ls ${db_path}/${dataset_name}/ -p | grep -v / | wc -l`
                if [ -z "${db_path}" ]; then
                    echo "Error: db_path is empty. Terminating execution."
                    exit 1
                fi
                sudo rm -rf ${db_path}/${dataset_name}
                echo " @mmap file size: $size"
                echo '---------------------------------end-----------------------------'
                done
            done
        done
        done
    done
done

# nohup ../app/run.sh &>> log_limite_google &
# sudo cgexec -g memory:test /usr/bin/time -v -p ./test_graph_apps -dataset_name=google
