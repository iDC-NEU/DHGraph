#!/bin/bash

cmake -DCOUNT_COST=false ..
make test_graph_apps
# ./test_graph_apps -alg_app=tc -dataset_name=google


dataset_names=(google uk-2002 uk-2005)
app=tc

for dataset_name in ${dataset_names[@]}
do
  echo -e "\n\n"
  time=$(date "+%Y-%m-%d %H:%M:%S")
  echo -e "${time}\n"

  echo "#sys: LSMGraph"
  cd /mnt2/neu/yusong/code/LSMGraph/build
  cmd="./test_query_an_edge -OPEN_SSTDATA_CACHE=true -USE_INDEX_ARRAY=true -dataset_name=${dataset_name}"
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
  cmd="./test_query_an_edge -dataset_name=${dataset_name} -fresh_rate=2" # fresh_rate>1
  echo "#cmd: $cmd" 
  eval $cmd
done
