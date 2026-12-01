#!/bin/bash

# nohup ../run_sys.sh &>> ../expr/log_uk-2005_fresh_0710 &
# kill -9 $(pidof test_query_fresh_edge)

echo -e "\n\n-------------------------------------------------------------------"

# echo -e "\n\n"
# time=$(date "+%Y-%m-%d %H:%M:%S")
# echo -e "${time}\n"

# echo "#sys: LSMGraph"
# cd /mnt2/neu/yusong/code/LSMGraph/build
# ./test_query_fresh_edge -fresh_rate=1 -OPEN_SSTDATA_CACHE=true -USE_INDEX_ARRAY=true
# ./test_query_fresh_edge -fresh_rate=0.5 -OPEN_SSTDATA_CACHE=true -USE_INDEX_ARRAY=true
# ./test_query_fresh_edge -fresh_rate=0.2 -OPEN_SSTDATA_CACHE=true -USE_INDEX_ARRAY=true
# ./test_query_fresh_edge -fresh_rate=0.1 -OPEN_SSTDATA_CACHE=true -USE_INDEX_ARRAY=true
# ./test_query_fresh_edge -fresh_rate=0.01 -OPEN_SSTDATA_CACHE=true -USE_INDEX_ARRAY=true
# ./test_query_fresh_edge -fresh_rate=0.001 -OPEN_SSTDATA_CACHE=true -USE_INDEX_ARRAY=true
# ./test_query_fresh_edge -fresh_rate=0.0001 -OPEN_SSTDATA_CACHE=true -USE_INDEX_ARRAY=true

# echo -e "\n\n-------------------------------------------------------------------"
# echo "#sys: LiveGraph"
# cd /mnt2/neu/yusong/code/LiveGraph/build
# ./tests

dataset_name_array=(google) # uk-2002 uk-2005)
fresh_rate_array=(1 0.5 0.2 0.1 0.01 0.001 0.0001)

for dataset_name in ${dataset_name_array[@]}
do
  for fresh_rate in ${fresh_rate_array[@]}
  do
    echo -e "\n\n"
    time=$(date "+%Y-%m-%d %H:%M:%S")
    echo -e "${time}\n"

    echo "#sys: LSMGraph"
    cd /mnt2/neu/yusong/code/LSMGraph/build
    cmd="./test_query_fresh_edge -OPEN_SSTDATA_CACHE=true -USE_INDEX_ARRAY=true -fresh_rate=${fresh_rate} -dataset_name=${dataset_name}"
    echo "#cmd: $cmd" 
    eval $cmd
  done

  echo -e "\n\n-------------------------------------------------------------------"

  for fresh_rate in ${fresh_rate_array[@]}
  do
    echo -e "\n\n"
    time=$(date "+%Y-%m-%d %H:%M:%S")
    echo -e "${time}\n"

    echo "#sys: LiveGraph"
    cd /mnt2/neu/yusong/code/LiveGraph/build
    cmd="./test_query_an_edge -fresh_rate=${fresh_rate} -dataset_name=${dataset_name}"
    echo "#cmd: $cmd" 
    eval $cmd
  done
done