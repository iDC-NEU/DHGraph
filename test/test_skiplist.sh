#!/bin/bash
avgdeg=(1 2 4 8 16 32 64 128 256 512 1024)

cd /home/yusong/code/LSMGraph/build
make test_skiplist
for avgdegnum in ${avgdeg[@]}
do
    echo -e "\n\n----------- degree=${avgdegnum}\n"
    dataset="/data/diff_avgdegree/avgdegree_${avgdegnum}_new.e"
    input_edge=${dataset} 
    ./test_skiplist ${input_edge} -reserve_node=2
done
