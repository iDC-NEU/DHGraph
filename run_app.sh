#!/bin/bash

cmake -DCOUNT_COST=false ..
make test_graph_apps
# ./test_graph_apps -alg_app=tc -dataset_name=google


dataset_names=(uk-2002 uk-2005) #google uk-2002 uk-2005)
alg_app=(bfs tc) # bfs tc

for app in ${alg_app[@]}
do
  for dataset_name in ${dataset_names[@]}
  do
    echo -e "\n\n"
    time=$(date "+%Y-%m-%d %H:%M:%S")
    echo -e "${time}\n"

    echo "#sys: LSMGraph"
    cd /mnt2/neu/yusong/code/LSMGraph/build
    cmd="./test_graph_apps -alg_app=${app} -OPEN_SSTDATA_CACHE=true -USE_INDEX_ARRAY=true -LOAD_OLD_DATA=false -dataset_name=${dataset_name}"
    echo "#cmd: $cmd" 
    eval $cmd
  done

  echo -e "\n\n-------------------------------------------------------------------"

  for dataset_name in ${dataset_names[@]}
  do
    echo -e "\n\n"
    time=$(date "+%Y-%m-%d %H:%M:%S")
    echo -e "${time}\n"

    echo "#sys: LiveGraph"
    cd /mnt2/neu/yusong/code/LiveGraph/build
    cmd="./test_graph_apps -alg_app=${app} -dataset_name=${dataset_name}"
    echo "#cmd: $cmd" 
    eval $cmd
  done
done

# ./test_graph_apps -OPEN_SSTDATA_CACHE=true -USE_INDEX_ARRAY=true -LOAD_OLD_DATA=0 -dataset_name=google -alg_app=bfs
# 